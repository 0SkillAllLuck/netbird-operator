// SPDX-License-Identifier: BSD-3-Clause

package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/netip"
	"regexp"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	netbird "github.com/netbirdio/netbird/shared/management/client/rest"
	"github.com/netbirdio/netbird/shared/management/http/api"
)

// Annotations on an HTTPRoute that configure its proxy services. A route is not
// published without proxyAuthAnnotation, and an unknown annotation with the
// prefix is an error, so that a typo cannot expose a backend.
const (
	proxyAnnotationPrefix = "netbird.io/proxy-"

	// proxyAuthAnnotation is "none", or any of "sso", "password", "pin" and
	// "header" separated by commas, of which a visitor needs one.
	proxyAuthAnnotation = proxyAnnotationPrefix + "auth"
	// proxyAuthSecretAnnotation names the Secret in the route's namespace that
	// holds the password, pin and header keys.
	proxyAuthSecretAnnotation = proxyAnnotationPrefix + "auth-secret"
	// proxyAuthHeaderAnnotation names the request header that has to have the
	// value of the Secret's header key. It is for clients that cannot fill in a
	// login page, such as an uptime monitor.
	proxyAuthHeaderAnnotation = proxyAnnotationPrefix + "auth-header"
	// proxySSOGroupsAnnotation limits SSO to members of these NetBird groups.
	// Without it, SSO admits every user of the account.
	proxySSOGroupsAnnotation = proxyAnnotationPrefix + "sso-groups"

	proxyAllowedCIDRsAnnotation     = proxyAnnotationPrefix + "allowed-cidrs"
	proxyBlockedCIDRsAnnotation     = proxyAnnotationPrefix + "blocked-cidrs"
	proxyAllowedCountriesAnnotation = proxyAnnotationPrefix + "allowed-countries"
	proxyBlockedCountriesAnnotation = proxyAnnotationPrefix + "blocked-countries"
	proxyCrowdSecAnnotation         = proxyAnnotationPrefix + "crowdsec"

	proxyPasswordKey = "password"
	proxyPINKey      = "pin"
	proxyHeaderKey   = "header"
)

var proxyAnnotations = []string{
	proxyAuthAnnotation,
	proxyAuthSecretAnnotation,
	proxyAuthHeaderAnnotation,
	proxySSOGroupsAnnotation,
	proxyAllowedCIDRsAnnotation,
	proxyBlockedCIDRsAnnotation,
	proxyAllowedCountriesAnnotation,
	proxyBlockedCountriesAnnotation,
	proxyCrowdSecAnnotation,
}

var pinRegexp = regexp.MustCompile(`^[0-9]{6}$`)

// invalidRouteError is a problem with the route or what it refers to, as opposed
// to a failure to find out. The route must not stay published with it.
type invalidRouteError struct {
	msg string
}

func (e *invalidRouteError) Error() string {
	return e.msg
}

func invalidRoute(format string, args ...any) error {
	return &invalidRouteError{msg: fmt.Sprintf(format, args...)}
}

// asInvalidRoute returns the invalidRouteError in err. A request the management
// API turns down for its content counts as one.
func asInvalidRoute(err error) (*invalidRouteError, bool) {
	var invalid *invalidRouteError
	if errors.As(err, &invalid) {
		return invalid, true
	}
	var apiErr *netbird.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.StatusCode {
		case http.StatusBadRequest, http.StatusPreconditionFailed, http.StatusUnprocessableEntity:
			return &invalidRouteError{msg: "rejected by NetBird: " + apiErr.Message}, true
		}
	}
	return nil, false
}

// proxySettings are the parts of a proxy service that decide who gets through.
type proxySettings struct {
	auth         api.ServiceAuthConfig
	restrictions api.AccessRestrictions
}

// validateRouteRules rejects what the proxy service would not honor. It sends
// every request for the hostname to the backend, so dropping a match or a filter
// would expose more than the route says.
func validateRouteRules(hr *gwv1.HTTPRoute) error {
	for i, rule := range hr.Spec.Rules {
		if len(rule.Filters) > 0 {
			return invalidRoute("rule %d: filters are not supported", i)
		}
		for _, match := range rule.Matches {
			if !matchesEverything(match) {
				return invalidRoute("rule %d: only a match on every path is supported", i)
			}
		}
		for _, ref := range rule.BackendRefs {
			if len(ref.Filters) > 0 {
				return invalidRoute("rule %d: filters are not supported", i)
			}
			if (ref.Group != nil && *ref.Group != "") || (ref.Kind != nil && *ref.Kind != "Service") {
				return invalidRoute("rule %d: backend %s is not a Service", i, ref.Name)
			}
			if ref.Namespace != nil && string(*ref.Namespace) != hr.Namespace {
				return invalidRoute("rule %d: backend %s is in another namespace", i, ref.Name)
			}
		}
	}
	return nil
}

func matchesEverything(match gwv1.HTTPRouteMatch) bool {
	if match.Method != nil || len(match.Headers) > 0 || len(match.QueryParams) > 0 {
		return false
	}
	if match.Path == nil {
		return true
	}
	prefix := match.Path.Type == nil || *match.Path.Type == gwv1.PathMatchPathPrefix
	return prefix && (match.Path.Value == nil || *match.Path.Value == "/")
}

// proxySettingsForRoute reads the proxy settings from the route's annotations.
func (r *HTTPRouteReconciler) proxySettingsForRoute(ctx context.Context, hr *gwv1.HTTPRoute) (proxySettings, error) {
	for _, key := range slices.Sorted(maps.Keys(hr.Annotations)) {
		if strings.HasPrefix(key, proxyAnnotationPrefix) && !slices.Contains(proxyAnnotations, key) {
			return proxySettings{}, invalidRoute("unknown annotation %s", key)
		}
	}

	auth, err := r.proxyAuth(ctx, hr)
	if err != nil {
		return proxySettings{}, err
	}
	restrictions, err := proxyRestrictions(hr.Annotations)
	if err != nil {
		return proxySettings{}, err
	}
	return proxySettings{auth: auth, restrictions: restrictions}, nil
}

func (r *HTTPRouteReconciler) proxyAuth(ctx context.Context, hr *gwv1.HTTPRoute) (api.ServiceAuthConfig, error) {
	auth := api.ServiceAuthConfig{}

	methods, err := listAnnotation(hr.Annotations, proxyAuthAnnotation)
	if err != nil {
		return auth, err
	}
	if len(methods) == 0 {
		return auth, invalidRoute("annotation %s is required, set it to none to publish without a login", proxyAuthAnnotation)
	}
	if slices.Contains(methods, "none") && len(methods) > 1 {
		return auth, invalidRoute("annotation %s: none cannot be combined with a login", proxyAuthAnnotation)
	}

	var secret *corev1.Secret
	for _, method := range methods {
		switch method {
		case "none":
		case "sso":
			groupIDs, err := r.ssoGroupIDs(ctx, hr)
			if err != nil {
				return auth, err
			}
			auth.BearerAuth = &api.BearerAuthConfig{Enabled: true, DistributionGroups: &groupIDs}
		case proxyPasswordKey, proxyPINKey, proxyHeaderKey:
			if secret == nil {
				secret, err = r.proxyAuthSecret(ctx, hr)
				if err != nil {
					return auth, err
				}
			}
			value := string(secret.Data[method])
			if value == "" {
				return auth, invalidRoute("Secret %s has no key %s", secret.Name, method)
			}
			switch method {
			case proxyPasswordKey:
				auth.PasswordAuth = &api.PasswordAuthConfig{Enabled: true, Password: value}
			case proxyPINKey:
				// The login page takes no other PIN, and the API does not say so.
				if !pinRegexp.MatchString(value) {
					return auth, invalidRoute("Secret %s: the pin must be 6 digits", secret.Name)
				}
				auth.PinAuth = &api.PINAuthConfig{Enabled: true, Pin: value}
			case proxyHeaderKey:
				name := hr.Annotations[proxyAuthHeaderAnnotation]
				if name == "" {
					return auth, invalidRoute("annotation %s is required for the header login", proxyAuthHeaderAnnotation)
				}
				auth.HeaderAuths = &[]api.HeaderAuthConfig{{Enabled: true, Header: name, Value: value}}
			}
		default:
			return auth, invalidRoute("annotation %s: unknown login %q", proxyAuthAnnotation, method)
		}
	}

	// These would do nothing, which is not what whoever set them expects.
	if _, ok := hr.Annotations[proxySSOGroupsAnnotation]; ok && auth.BearerAuth == nil {
		return auth, invalidRoute("annotation %s needs the sso login", proxySSOGroupsAnnotation)
	}
	if _, ok := hr.Annotations[proxyAuthHeaderAnnotation]; ok && auth.HeaderAuths == nil {
		return auth, invalidRoute("annotation %s needs the header login", proxyAuthHeaderAnnotation)
	}
	if _, ok := hr.Annotations[proxyAuthSecretAnnotation]; ok && secret == nil {
		return auth, invalidRoute("annotation %s needs the password, pin or header login", proxyAuthSecretAnnotation)
	}
	return auth, nil
}

func (r *HTTPRouteReconciler) proxyAuthSecret(ctx context.Context, hr *gwv1.HTTPRoute) (*corev1.Secret, error) {
	name := hr.Annotations[proxyAuthSecretAnnotation]
	if name == "" {
		return nil, invalidRoute("annotation %s is required for a password, pin or header", proxyAuthSecretAnnotation)
	}
	secret := &corev1.Secret{}
	err := r.Get(ctx, client.ObjectKey{Namespace: hr.Namespace, Name: name}, secret)
	if kerrors.IsNotFound(err) {
		return nil, invalidRoute("Secret %s does not exist", name)
	}
	if err != nil {
		return nil, err
	}
	return secret, nil
}

func (r *HTTPRouteReconciler) ssoGroupIDs(ctx context.Context, hr *gwv1.HTTPRoute) ([]string, error) {
	names, err := listAnnotation(hr.Annotations, proxySSOGroupsAnnotation)
	if err != nil {
		return nil, err
	}
	ids := []string{}
	if len(names) == 0 {
		return ids, nil
	}
	groups, err := r.Netbird.Groups.List(ctx)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		i := slices.IndexFunc(groups, func(group api.Group) bool { return group.Name == name })
		if i < 0 {
			return nil, invalidRoute("NetBird group %q does not exist", name)
		}
		ids = append(ids, groups[i].Id)
	}
	return ids, nil
}

func proxyRestrictions(annotations map[string]string) (api.AccessRestrictions, error) {
	res := api.AccessRestrictions{}
	for key, field := range map[string]**[]string{
		proxyAllowedCIDRsAnnotation:     &res.AllowedCidrs,
		proxyBlockedCIDRsAnnotation:     &res.BlockedCidrs,
		proxyAllowedCountriesAnnotation: &res.AllowedCountries,
		proxyBlockedCountriesAnnotation: &res.BlockedCountries,
	} {
		values, err := listAnnotation(annotations, key)
		if err != nil {
			return res, err
		}
		if len(values) == 0 {
			continue
		}
		for _, value := range values {
			if key == proxyAllowedCIDRsAnnotation || key == proxyBlockedCIDRsAnnotation {
				if prefix, err := netip.ParsePrefix(value); err != nil || prefix != prefix.Masked() {
					return res, invalidRoute("annotation %s: %q is not a CIDR", key, value)
				}
			} else if len(value) != 2 {
				return res, invalidRoute("annotation %s: %q is not a two-letter country code", key, value)
			}
		}
		*field = &values
	}
	if value, ok := annotations[proxyCrowdSecAnnotation]; ok {
		mode := api.AccessRestrictionsCrowdsecMode(value)
		if !mode.Valid() {
			return res, invalidRoute("annotation %s: unknown mode %q", proxyCrowdSecAnnotation, value)
		}
		res.CrowdsecMode = &mode
	}
	return res, nil
}

// listAnnotation splits a comma-separated annotation. One that is set but empty
// is an error, since for the restrictions that would mean no restriction.
func listAnnotation(annotations map[string]string, key string) ([]string, error) {
	raw, ok := annotations[key]
	if !ok {
		return nil, nil
	}
	values := []string{}
	for value := range strings.SplitSeq(raw, ",") {
		value = strings.TrimSpace(value)
		if value == "" {
			return nil, invalidRoute("annotation %s has an empty entry", key)
		}
		values = append(values, value)
	}
	return values, nil
}
