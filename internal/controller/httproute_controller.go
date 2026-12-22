// SPDX-License-Identifier: BSD-3-Clause

package controller

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/fluxcd/pkg/runtime/conditions"
	"github.com/fluxcd/pkg/runtime/patch"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	netbird "github.com/netbirdio/netbird/shared/management/client/rest"
	"github.com/netbirdio/netbird/shared/management/http/api"

	nbv1alpha1 "github.com/netbirdio/kubernetes-operator/api/v1alpha1"
	"github.com/netbirdio/kubernetes-operator/internal/gatewayutil"
	"github.com/netbirdio/kubernetes-operator/internal/k8sutil"
	nbv1alpha1ac "github.com/netbirdio/kubernetes-operator/pkg/applyconfigurations/api/v1alpha1"
)

const (
	HTTPRouteFinalizer = "gateway.netbird.io/httproute"

	// publishedHostnamesAnnotation records the hostnames a route has, or is about
	// to have, proxy services for. They have to go when the route drops them.
	publishedHostnamesAnnotation = "gateway.netbird.io/published-hostnames"

	gatewayRequeueAfter = 5 * time.Second
)

// httpRouteBackend is a Service port an HTTPRoute sends requests to. The proxy
// targets the Service's network resource on that port.
type httpRouteBackend struct {
	service string
	port    int
}

// backendRefPort returns the Service port a backendRef names. Gateway API
// requires one for a Service, so 0, which leaves the port to NetBird, only
// stands for a reference to some other kind.
func backendRefPort(port *gwv1.PortNumber) int {
	if port == nil {
		return 0
	}
	return int(*port)
}

type HTTPRouteReconciler struct {
	client.Client

	Netbird *netbird.Client
}

func (r *HTTPRouteReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := ctrl.Log.WithName("HTTPRoute").WithValues("namespace", req.Namespace, "name", req.Name)

	hr := &gwv1.HTTPRoute{}
	err := r.Get(ctx, req.NamespacedName, hr)
	if err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	sp := patch.NewSerialPatcher(hr, r.Client)

	if !hr.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.release(ctx, sp, hr)
	}

	parent, gw, err := r.parentGateway(ctx, hr)
	if err != nil {
		return ctrl.Result{}, err
	}
	if gw == nil {
		// The route may have named one of our Gateways before.
		return ctrl.Result{}, r.release(ctx, sp, hr)
	}

	result, err := r.publish(ctx, sp, hr, gw)
	if invalid, ok := asInvalidRoute(err); ok {
		logger.Info("route is not published", "reason", invalid.Error())
		if err := r.withdraw(ctx, sp, hr, nil); err != nil {
			return ctrl.Result{}, err
		}
		// What is wrong may be in NetBird, which there is nothing to watch for.
		return ctrl.Result{RequeueAfter: time.Minute}, r.setAccepted(ctx, hr, parent, invalid)
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if !result.IsZero() {
		return result, nil
	}
	return ctrl.Result{}, r.setAccepted(ctx, hr, parent, nil)
}

// parentGateway returns the first of the route's parents that is a Gateway of
// this controller, or nil if there is none.
func (r *HTTPRouteReconciler) parentGateway(ctx context.Context, hr *gwv1.HTTPRoute) (gwv1.ParentReference, *gwv1.Gateway, error) {
	for _, parent := range hr.Spec.ParentRefs {
		gw, err := gatewayutil.GetParentGateway(ctx, r.Client, parent, hr.Namespace, GatewayControllerName)
		if err != nil {
			return parent, nil, err
		}
		if gw != nil {
			return parent, gw, nil
		}
	}
	return gwv1.ParentReference{}, nil, nil
}

// publish creates or updates the proxy services for the route's hostnames, and
// deletes those of hostnames it no longer has. It returns an invalidRouteError
// when the route must not be published the way it is.
func (r *HTTPRouteReconciler) publish(ctx context.Context, sp *patch.SerialPatcher, hr *gwv1.HTTPRoute, gw *gwv1.Gateway) (ctrl.Result, error) {
	// Ahead of anything that may have to wait, so that a route whose login
	// became invalid is withdrawn right away.
	err := validateRouteRules(hr)
	if err != nil {
		return ctrl.Result{}, err
	}
	settings, err := r.proxySettingsForRoute(ctx, hr)
	if err != nil {
		return ctrl.Result{}, err
	}

	if !meta.IsStatusConditionTrue(gw.Status.Conditions, string(gwv1.GatewayConditionProgrammed)) {
		// The Gateway is watched.
		return ctrl.Result{RequeueAfter: gatewayRequeueAfter}, nil
	}
	netRouter, err := gatewayutil.GetGatewayNetworkRouter(ctx, r.Client, gw)
	if err != nil {
		return ctrl.Result{}, err
	}

	hostnames := []string{}
	for _, hostname := range hr.Spec.Hostnames {
		hostnames = append(hostnames, string(hostname))
	}
	// Recorded before the services exist, so that none is ever left behind.
	published := publishedHostnames(hr)
	for _, hostname := range hostnames {
		if !slices.Contains(published, hostname) {
			published = append(published, hostname)
		}
	}
	controllerutil.AddFinalizer(hr, k8sutil.Finalizer("httproute"))
	setPublishedHostnames(hr, published)
	err = sp.Patch(ctx, hr)
	if err != nil {
		return ctrl.Result{}, err
	}

	targets, ready, err := r.proxyTargets(ctx, hr, netRouter)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ready {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}

	proxyServices, err := r.Netbird.ReverseProxyServices.List(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	proxyIdx := proxyServicesByDomain(proxyServices)
	for _, hostname := range hostnames {
		proxyReq := api.ServiceRequest{
			Domain:             hostname,
			Enabled:            true,
			Name:               hostname,
			Mode:               new(api.ServiceRequestModeHttp),
			PassHostHeader:     new(true),
			RewriteRedirects:   new(false),
			Targets:            &targets,
			Auth:               &settings.auth,
			AccessRestrictions: &settings.restrictions,
		}
		err := r.applyProxyService(ctx, proxyReq, proxyIdx[hostname])
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, r.withdraw(ctx, sp, hr, hostnames)
}

// proxyTargets creates a NetworkResource for each of the route's backends and
// returns the proxy targets for them. It reports false while one is not ready.
func (r *HTTPRouteReconciler) proxyTargets(ctx context.Context, hr *gwv1.HTTPRoute, netRouter *nbv1alpha1.NetworkRouter) ([]api.ServiceTarget, bool, error) {
	var backends []httpRouteBackend
	for _, rule := range hr.Spec.Rules {
		for _, ref := range rule.BackendRefs {
			backend := httpRouteBackend{service: string(ref.Name), port: backendRefPort(ref.Port)}
			if !slices.Contains(backends, backend) {
				backends = append(backends, backend)
			}
		}
	}

	ownerRef, err := k8sutil.OwnerReference(hr, r.Scheme())
	if err != nil {
		return nil, false, err
	}
	targets := []api.ServiceTarget{}
	for _, backend := range backends {
		svc := &corev1.Service{}
		err := r.Get(ctx, client.ObjectKey{Namespace: hr.Namespace, Name: backend.service}, svc)
		if err != nil {
			return nil, false, err
		}
		controllerRef, err := k8sutil.ControllerReference(svc, r.Scheme())
		if err != nil {
			return nil, false, err
		}
		netResourceAC := nbv1alpha1ac.NetworkResource(svc.Name, svc.Namespace).
			WithOwnerReferences(controllerRef.WithBlockOwnerDeletion(false), ownerRef).
			WithSpec(
				nbv1alpha1ac.NetworkResourceSpec().
					WithNetworkRouterRef(nbv1alpha1ac.CrossNamespaceReference().WithName(netRouter.Name).WithNamespace(netRouter.Namespace)).
					WithServiceRef(corev1.LocalObjectReference{Name: svc.Name}),
			)
		// Routes to the same Service share the resource. Applied under one name,
		// each would take the owner reference of the others away.
		err = r.Client.Apply(ctx, netResourceAC, client.ForceOwnership, client.FieldOwner("netbird-operator-httproute-"+string(hr.UID)))
		if err != nil {
			return nil, false, err
		}

		netResource := &nbv1alpha1.NetworkResource{}
		err = r.Get(ctx, client.ObjectKeyFromObject(svc), netResource)
		if kerrors.IsNotFound(err) {
			// The cache has not seen it yet.
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		if !conditions.IsTrue(netResource, nbv1alpha1.ReadyCondition) || netResource.Status.ResourceID == "" {
			return nil, false, nil
		}
		targets = append(targets, api.ServiceTarget{
			Enabled:    true,
			TargetId:   netResource.Status.ResourceID,
			Port:       backend.port,
			Protocol:   api.ServiceTargetProtocolHttp,
			TargetType: api.ServiceTargetTargetTypeHost,
		})
	}
	return targets, true, nil
}

// withdraw deletes the proxy services of every hostname this route published,
// other than the ones to keep.
func (r *HTTPRouteReconciler) withdraw(ctx context.Context, sp *patch.SerialPatcher, hr *gwv1.HTTPRoute, keep []string) error {
	published := publishedHostnames(hr)
	if !slices.ContainsFunc(published, func(hostname string) bool { return !slices.Contains(keep, hostname) }) {
		return nil
	}
	proxyServices, err := r.Netbird.ReverseProxyServices.List(ctx)
	if err != nil {
		return err
	}
	proxyIdx := proxyServicesByDomain(proxyServices)
	for _, hostname := range published {
		if slices.Contains(keep, hostname) {
			continue
		}
		for _, id := range proxyIdx[hostname] {
			err := r.Netbird.ReverseProxyServices.Delete(ctx, id)
			if err != nil && !netbird.IsNotFound(err) {
				return err
			}
		}
	}
	setPublishedHostnames(hr, keep)
	return sp.Patch(ctx, hr)
}

// release undoes everything done for the route.
func (r *HTTPRouteReconciler) release(ctx context.Context, sp *patch.SerialPatcher, hr *gwv1.HTTPRoute) error {
	if !controllerutil.ContainsFinalizer(hr, k8sutil.Finalizer("httproute")) {
		return nil
	}
	err := r.withdraw(ctx, sp, hr, nil)
	if err != nil {
		return err
	}

	netResources := &nbv1alpha1.NetworkResourceList{}
	err = r.List(ctx, netResources, client.InNamespace(hr.Namespace))
	if err != nil {
		return err
	}
	for _, netResource := range netResources.Items {
		owned, err := controllerutil.HasOwnerReference(netResource.OwnerReferences, hr, r.Scheme())
		if err != nil {
			return err
		}
		if !owned {
			continue
		}
		err = controllerutil.RemoveOwnerReference(hr, &netResource, r.Scheme())
		if err != nil {
			return err
		}
		// The Service controls it, any other owner is a route that still needs it.
		if len(netResource.OwnerReferences) > 1 {
			err = r.Update(ctx, &netResource)
		} else {
			err = r.Delete(ctx, &netResource, client.Preconditions{ResourceVersion: &netResource.ResourceVersion})
		}
		if client.IgnoreNotFound(err) != nil {
			return err
		}
	}

	delete(hr.Annotations, publishedHostnamesAnnotation)
	controllerutil.RemoveFinalizer(hr, k8sutil.Finalizer("httproute"))
	return sp.Patch(ctx, hr)
}

// publishedHostnames returns the hostnames that may have a proxy service because
// of this route.
func publishedHostnames(hr *gwv1.HTTPRoute) []string {
	raw, ok := hr.Annotations[publishedHostnamesAnnotation]
	if ok {
		return strings.FieldsFunc(raw, func(c rune) bool { return c == ',' })
	}
	if !controllerutil.ContainsFinalizer(hr, k8sutil.Finalizer("httproute")) {
		return nil
	}
	// Published by a version that kept no record.
	hostnames := []string{}
	for _, hostname := range hr.Spec.Hostnames {
		hostnames = append(hostnames, string(hostname))
	}
	return hostnames
}

func setPublishedHostnames(hr *gwv1.HTTPRoute, hostnames []string) {
	if hr.Annotations == nil {
		hr.Annotations = map[string]string{}
	}
	hr.Annotations[publishedHostnamesAnnotation] = strings.Join(hostnames, ",")
}

// setAccepted reports on the route whether it is published, and why not.
func (r *HTTPRouteReconciler) setAccepted(ctx context.Context, hr *gwv1.HTTPRoute, parent gwv1.ParentReference, invalid *invalidRouteError) error {
	cond := metav1.Condition{
		Type:               string(gwv1.RouteConditionAccepted),
		Status:             metav1.ConditionTrue,
		Reason:             string(gwv1.RouteReasonAccepted),
		ObservedGeneration: hr.Generation,
	}
	if invalid != nil {
		cond.Status = metav1.ConditionFalse
		cond.Reason = string(gwv1.RouteReasonUnsupportedValue)
		cond.Message = "Not published: " + invalid.Error()
	}

	latest := &gwv1.HTTPRoute{}
	err := r.Get(ctx, client.ObjectKeyFromObject(hr), latest)
	if err != nil {
		return client.IgnoreNotFound(err)
	}
	// The list is shared with the controllers of the route's other parents, so
	// keep their entries and fail on a conflict instead of overwriting them.
	base := latest.DeepCopy()
	i := slices.IndexFunc(latest.Status.Parents, func(status gwv1.RouteParentStatus) bool {
		return status.ControllerName == GatewayControllerName && equality.Semantic.DeepEqual(status.ParentRef, parent)
	})
	if i < 0 {
		latest.Status.Parents = append(latest.Status.Parents, gwv1.RouteParentStatus{
			ParentRef:      parent,
			ControllerName: GatewayControllerName,
		})
		i = len(latest.Status.Parents) - 1
	}
	if !meta.SetStatusCondition(&latest.Status.Parents[i].Conditions, cond) {
		return nil
	}
	return r.Status().Patch(ctx, latest, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

// applyProxyService makes the request the one proxy service for its domain. It
// updates the first of the existing services and deletes the rest, which older
// versions of this controller left behind by creating a service on every
// reconcile.
func (r *HTTPRouteReconciler) applyProxyService(ctx context.Context, req api.ServiceRequest, existing []string) error {
	if len(existing) == 0 {
		_, err := r.Netbird.ReverseProxyServices.Create(ctx, req)
		return err
	}
	if _, err := r.Netbird.ReverseProxyServices.Update(ctx, existing[0], req); err != nil {
		return err
	}
	for _, id := range existing[1:] {
		err := r.Netbird.ReverseProxyServices.Delete(ctx, id)
		if err != nil && !netbird.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// proxyServicesByDomain indexes proxy service IDs by the domain they serve.
func proxyServicesByDomain(services []api.Service) map[string][]string {
	idx := map[string][]string{}
	for _, svc := range services {
		idx[svc.Domain] = append(idx[svc.Domain], svc.Id)
	}
	return idx
}

// SetupWithManager sets up the controller with the Manager. A route is skipped
// while its Gateway is not programmed, so a change to a Gateway reconciles the
// routes that reference it. So does a change to the Secret with their login, and
// to the NetworkResources they target.
func (r *HTTPRouteReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		// Status updates, of which other controllers make some too, change nothing here.
		For(&gwv1.HTTPRoute{}, builder.WithPredicates(predicate.Or(predicate.GenerationChangedPredicate{}, predicate.AnnotationChangedPredicate{}))).
		Watches(&gwv1.Gateway{}, handler.EnqueueRequestsFromMapFunc(r.routesForGateway)).
		Watches(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.routesForSecret)).
		Watches(&nbv1alpha1.NetworkResource{}, handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(), &gwv1.HTTPRoute{})).
		Complete(r)
}

// routesForGateway returns a request for every HTTPRoute that references the
// Gateway.
func (r *HTTPRouteReconciler) routesForGateway(ctx context.Context, obj client.Object) []reconcile.Request {
	gw, ok := obj.(*gwv1.Gateway)
	if !ok {
		return nil
	}
	routes := &gwv1.HTTPRouteList{}
	if err := r.List(ctx, routes); err != nil {
		ctrl.Log.WithName("HTTPRoute").Error(err, "list routes for gateway", "namespace", gw.Namespace, "name", gw.Name)
		return nil
	}
	var reqs []reconcile.Request
	for i := range routes.Items {
		route := &routes.Items[i]
		if gatewayutil.ReferencesGateway(route.Spec.ParentRefs, route.Namespace, gw) {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(route)})
		}
	}
	return reqs
}

// routesForSecret returns a request for every HTTPRoute that takes its login from
// the Secret.
func (r *HTTPRouteReconciler) routesForSecret(ctx context.Context, obj client.Object) []reconcile.Request {
	routes := &gwv1.HTTPRouteList{}
	if err := r.List(ctx, routes, client.InNamespace(obj.GetNamespace())); err != nil {
		ctrl.Log.WithName("HTTPRoute").Error(err, "list routes for secret", "namespace", obj.GetNamespace(), "name", obj.GetName())
		return nil
	}
	var reqs []reconcile.Request
	for i := range routes.Items {
		route := &routes.Items[i]
		if route.Annotations[proxyAuthSecretAnnotation] == obj.GetName() {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(route)})
		}
	}
	return reqs
}
