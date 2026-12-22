// SPDX-License-Identifier: BSD-3-Clause

package controller

import (
	"context"
	"maps"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	"github.com/netbirdio/netbird/shared/management/http/api"

	nbv1alpha1 "github.com/netbirdio/kubernetes-operator/api/v1alpha1"
	"github.com/netbirdio/kubernetes-operator/internal/netbirdmock"
)

var _ = Describe("HTTPRoute Controller", func() {
	Context("When reconciling a resource", func() {
		ctx := context.Background()
		const hostname = "web.example.com"

		var rec *HTTPRouteReconciler
		var route client.ObjectKey

		BeforeEach(func() {
			rec = &HTTPRouteReconciler{
				Client:  k8sClient,
				Netbird: netbirdmock.Client(),
			}

			// envtest runs no namespace controller, so a deleted namespace never goes
			// away and each spec needs its own.
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "httproute-" + rand.String(5)}}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())
			route = client.ObjectKey{Namespace: ns.Name, Name: "web"}

			gwc := &gwv1.GatewayClass{
				ObjectMeta: metav1.ObjectMeta{Name: "netbird-" + rand.String(5)},
				Spec:       gwv1.GatewayClassSpec{ControllerName: GatewayControllerName},
			}
			Expect(k8sClient.Create(ctx, gwc)).To(Succeed())
			netRouter := &nbv1alpha1.NetworkRouter{
				ObjectMeta: metav1.ObjectMeta{Name: "router", Namespace: ns.Name},
			}
			Expect(k8sClient.Create(ctx, netRouter)).To(Succeed())
			gw := &gwv1.Gateway{
				ObjectMeta: metav1.ObjectMeta{Name: "gateway", Namespace: ns.Name},
				Spec: gwv1.GatewaySpec{
					GatewayClassName: gwv1.ObjectName(gwc.Name),
					Listeners: []gwv1.Listener{
						{Name: gwv1.SectionName(netRouter.Name), Protocol: "gateway.netbird.io/NetworkRouter", Port: 1},
					},
				},
			}
			Expect(k8sClient.Create(ctx, gw)).To(Succeed())
			meta.SetStatusCondition(&gw.Status.Conditions, metav1.Condition{
				Type:   string(gwv1.GatewayConditionProgrammed),
				Status: metav1.ConditionTrue,
				Reason: string(gwv1.GatewayReasonProgrammed),
			})
			Expect(k8sClient.Status().Update(ctx, gw)).To(Succeed())

			svc := &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns.Name},
				Spec: corev1.ServiceSpec{
					Ports: []corev1.ServicePort{{Name: "http", Port: 8080}},
				},
			}
			Expect(k8sClient.Create(ctx, svc)).To(Succeed())
			hr := &gwv1.HTTPRoute{
				ObjectMeta: metav1.ObjectMeta{
					Name:        route.Name,
					Namespace:   route.Namespace,
					Annotations: map[string]string{proxyAuthAnnotation: "none"},
				},
				Spec: gwv1.HTTPRouteSpec{
					CommonRouteSpec: gwv1.CommonRouteSpec{
						ParentRefs: []gwv1.ParentReference{{Name: gwv1.ObjectName(gw.Name)}},
					},
					Hostnames: []gwv1.Hostname{hostname},
					Rules: []gwv1.HTTPRouteRule{
						{
							BackendRefs: []gwv1.HTTPBackendRef{
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{
									Name: gwv1.ObjectName(svc.Name),
									Port: new(gwv1.PortNumber(8080)),
								}}},
							},
						},
					},
				},
			}
			Expect(k8sClient.Create(ctx, hr)).To(Succeed())

			// The first pass creates the NetworkResource for the backend and waits
			// for it. Its own controller does not run here, so mark it ready.
			_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: route})
			Expect(err).NotTo(HaveOccurred())
			netResource := &nbv1alpha1.NetworkResource{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: svc.Name}, netResource)).To(Succeed())
			netResource.Status.ResourceID = "resource-1"
			meta.SetStatusCondition(&netResource.Status.Conditions, metav1.Condition{
				Type:   nbv1alpha1.ReadyCondition,
				Status: metav1.ConditionTrue,
				Reason: nbv1alpha1.ReconciledReason,
			})
			Expect(k8sClient.Status().Update(ctx, netResource)).To(Succeed())
		})

		proxyServices := func() []api.Service {
			services, err := rec.Netbird.ReverseProxyServices.List(ctx)
			Expect(err).NotTo(HaveOccurred())
			return services
		}

		reconcileRoute := func() {
			GinkgoHelper()
			_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: route})
			Expect(err).NotTo(HaveOccurred())
		}

		// updateRoute changes the route the way its author would.
		updateRoute := func(change func(*gwv1.HTTPRoute)) {
			GinkgoHelper()
			hr := &gwv1.HTTPRoute{}
			Expect(k8sClient.Get(ctx, route, hr)).To(Succeed())
			change(hr)
			Expect(k8sClient.Update(ctx, hr)).To(Succeed())
		}

		annotate := func(annotations map[string]string) {
			GinkgoHelper()
			updateRoute(func(hr *gwv1.HTTPRoute) {
				delete(hr.Annotations, proxyAuthAnnotation)
				maps.Copy(hr.Annotations, annotations)
			})
		}

		accepted := func() *metav1.Condition {
			GinkgoHelper()
			hr := &gwv1.HTTPRoute{}
			Expect(k8sClient.Get(ctx, route, hr)).To(Succeed())
			for _, parent := range hr.Status.Parents {
				if parent.ControllerName == GatewayControllerName {
					return meta.FindStatusCondition(parent.Conditions, string(gwv1.RouteConditionAccepted))
				}
			}
			return nil
		}

		createSecret := func(data map[string]string) {
			GinkgoHelper()
			Expect(k8sClient.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "login", Namespace: route.Namespace},
				StringData: data,
			})).To(Succeed())
		}

		It("publishes with the login and restrictions from the annotations", func() {
			group, err := rec.Netbird.Groups.Create(ctx, api.GroupRequest{Name: "friends"})
			Expect(err).NotTo(HaveOccurred())
			createSecret(map[string]string{"password": "hunter2", "pin": "123456", "header": "s3cret"})
			annotate(map[string]string{
				proxyAuthAnnotation:             "sso, password, pin, header",
				proxyAuthHeaderAnnotation:       "X-Monitor",
				proxyAuthSecretAnnotation:       "login",
				proxySSOGroupsAnnotation:        "friends",
				proxyAllowedCountriesAnnotation: "CH,DE",
				proxyBlockedCIDRsAnnotation:     "203.0.113.0/24",
				proxyCrowdSecAnnotation:         "enforce",
			})
			// Every reconcile sends the whole service, so none may drop them.
			for range 2 {
				reconcileRoute()

				services := proxyServices()
				Expect(services).To(HaveLen(1))
				Expect(services[0].Auth).To(Equal(api.ServiceAuthConfig{
					BearerAuth:   &api.BearerAuthConfig{Enabled: true, DistributionGroups: &[]string{group.Id}},
					PasswordAuth: &api.PasswordAuthConfig{Enabled: true, Password: "hunter2"},
					PinAuth:      &api.PINAuthConfig{Enabled: true, Pin: "123456"},
					HeaderAuths:  &[]api.HeaderAuthConfig{{Enabled: true, Header: "X-Monitor", Value: "s3cret"}},
				}))
				Expect(services[0].AccessRestrictions).To(Equal(&api.AccessRestrictions{
					AllowedCountries: &[]string{"CH", "DE"},
					BlockedCidrs:     &[]string{"203.0.113.0/24"},
					CrowdsecMode:     new(api.AccessRestrictionsCrowdsecModeEnforce),
				}))
				Expect(services[0].PassHostHeader).To(HaveValue(BeTrue()))
			}
			Expect(accepted().Status).To(Equal(metav1.ConditionTrue))
		})

		DescribeTable("withdraws a published route that became invalid",
			func(change func(*gwv1.HTTPRoute), reason string) {
				reconcileRoute()
				Expect(proxyServices()).To(HaveLen(1))

				updateRoute(change)
				reconcileRoute()

				Expect(proxyServices()).To(BeEmpty())
				Expect(accepted().Status).To(Equal(metav1.ConditionFalse))
				Expect(accepted().Message).To(ContainSubstring(reason))
			},
			Entry("no login setting", func(hr *gwv1.HTTPRoute) {
				delete(hr.Annotations, proxyAuthAnnotation)
			}, "is required"),
			Entry("a misspelled annotation", func(hr *gwv1.HTTPRoute) {
				hr.Annotations["netbird.io/proxy-allowed-country"] = "CH"
			}, "unknown annotation"),
			Entry("an unknown login", func(hr *gwv1.HTTPRoute) {
				hr.Annotations[proxyAuthAnnotation] = "oidc"
			}, "unknown login"),
			Entry("none next to a login", func(hr *gwv1.HTTPRoute) {
				hr.Annotations[proxyAuthAnnotation] = "none,sso"
			}, "cannot be combined"),
			Entry("a Secret that does not exist", func(hr *gwv1.HTTPRoute) {
				hr.Annotations[proxyAuthAnnotation] = "password"
				hr.Annotations[proxyAuthSecretAnnotation] = "missing"
			}, "does not exist"),
			Entry("a group that does not exist", func(hr *gwv1.HTTPRoute) {
				hr.Annotations[proxyAuthAnnotation] = "sso"
				hr.Annotations[proxySSOGroupsAnnotation] = "nobody"
			}, "does not exist"),
			Entry("a header name without the login", func(hr *gwv1.HTTPRoute) {
				hr.Annotations[proxyAuthHeaderAnnotation] = "X-Monitor"
			}, "needs the header login"),
			Entry("groups without sso", func(hr *gwv1.HTTPRoute) {
				hr.Annotations[proxySSOGroupsAnnotation] = "friends"
			}, "needs the sso login"),
			Entry("an empty restriction", func(hr *gwv1.HTTPRoute) {
				hr.Annotations[proxyAllowedCountriesAnnotation] = ""
			}, "empty entry"),
			Entry("a path match", func(hr *gwv1.HTTPRoute) {
				hr.Spec.Rules[0].Matches = []gwv1.HTTPRouteMatch{
					{Path: &gwv1.HTTPPathMatch{Type: new(gwv1.PathMatchExact), Value: new("/webhook")}},
				}
			}, "every path"),
			Entry("a filter", func(hr *gwv1.HTTPRoute) {
				hr.Spec.Rules[0].Filters = []gwv1.HTTPRouteFilter{{
					Type:                  gwv1.HTTPRouteFilterRequestHeaderModifier,
					RequestHeaderModifier: &gwv1.HTTPHeaderFilter{Remove: []string{"X-Test"}},
				}}
			}, "filters are not supported"),
			Entry("a backend in another namespace", func(hr *gwv1.HTTPRoute) {
				hr.Spec.Rules[0].BackendRefs[0].Namespace = new(gwv1.Namespace("other"))
			}, "another namespace"),
		)

		It("withdraws a route whose Secret lost the password", func() {
			createSecret(map[string]string{"password": "hunter2"})
			annotate(map[string]string{proxyAuthAnnotation: "password", proxyAuthSecretAnnotation: "login"})
			reconcileRoute()
			Expect(proxyServices()).To(HaveLen(1))

			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: route.Namespace, Name: "login"}, secret)).To(Succeed())
			Expect(rec.routesForSecret(ctx, secret)).To(ConsistOf(reconcile.Request{NamespacedName: route}))
			secret.Data = nil
			Expect(k8sClient.Update(ctx, secret)).To(Succeed())
			reconcileRoute()
			Expect(proxyServices()).To(BeEmpty())
		})

		It("refuses a header login without the name of the header", func() {
			createSecret(map[string]string{"header": "s3cret"})
			annotate(map[string]string{proxyAuthAnnotation: "header", proxyAuthSecretAnnotation: "login"})
			reconcileRoute()
			Expect(proxyServices()).To(BeEmpty())
			Expect(accepted().Message).To(ContainSubstring(proxyAuthHeaderAnnotation))
		})

		It("refuses a PIN the login page would not take", func() {
			createSecret(map[string]string{"pin": "1234"})
			annotate(map[string]string{proxyAuthAnnotation: "pin", proxyAuthSecretAnnotation: "login"})
			reconcileRoute()
			Expect(proxyServices()).To(BeEmpty())
			Expect(accepted().Message).To(ContainSubstring("6 digits"))
		})

		It("leaves a service it did not publish alone while the route is invalid", func() {
			annotate(nil)
			// BeforeEach recorded the hostname, as a route that was valid would.
			updateRoute(func(hr *gwv1.HTTPRoute) { hr.Annotations[publishedHostnamesAnnotation] = "" })
			_, err := rec.Netbird.ReverseProxyServices.Create(ctx, api.ServiceRequest{Domain: hostname, Name: "by hand"})
			Expect(err).NotTo(HaveOccurred())

			reconcileRoute()
			Expect(proxyServices()).To(HaveLen(1))
			Expect(accepted().Status).To(Equal(metav1.ConditionFalse))
		})

		It("deletes the service of a hostname the route dropped", func() {
			reconcileRoute()
			updateRoute(func(hr *gwv1.HTTPRoute) { hr.Spec.Hostnames = []gwv1.Hostname{"new.example.com"} })
			reconcileRoute()

			services := proxyServices()
			Expect(services).To(HaveLen(1))
			Expect(services[0].Domain).To(Equal("new.example.com"))
		})

		It("unpublishes a route that no longer names the Gateway", func() {
			reconcileRoute()
			updateRoute(func(hr *gwv1.HTTPRoute) { hr.Spec.ParentRefs = nil })
			reconcileRoute()

			Expect(proxyServices()).To(BeEmpty())
			hr := &gwv1.HTTPRoute{}
			Expect(k8sClient.Get(ctx, route, hr)).To(Succeed())
			Expect(hr.Finalizers).To(BeEmpty())
			err := k8sClient.Get(ctx, client.ObjectKey{Namespace: route.Namespace, Name: "web"}, &nbv1alpha1.NetworkResource{})
			Expect(kerrors.IsNotFound(err)).To(BeTrue())
		})

		It("shares the network resource of a Service with another route", func() {
			reconcileRoute()
			hr := &gwv1.HTTPRoute{}
			Expect(k8sClient.Get(ctx, route, hr)).To(Succeed())
			other := &gwv1.HTTPRoute{
				ObjectMeta: metav1.ObjectMeta{Name: "monitor", Namespace: route.Namespace, Annotations: map[string]string{
					proxyAuthAnnotation:         "none",
					proxyAllowedCIDRsAnnotation: "203.0.113.7/32",
				}},
				Spec: *hr.Spec.DeepCopy(),
			}
			other.Spec.Hostnames = []gwv1.Hostname{"monitor.example.com"}
			Expect(k8sClient.Create(ctx, other)).To(Succeed())
			reconcileOther := func() {
				GinkgoHelper()
				_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(other)})
				Expect(err).NotTo(HaveOccurred())
			}
			reconcileOther()

			// Taking turns must settle, as every change to the resource reconciles
			// both routes again.
			netResource := &nbv1alpha1.NetworkResource{}
			key := client.ObjectKey{Namespace: route.Namespace, Name: "web"}
			Expect(k8sClient.Get(ctx, key, netResource)).To(Succeed())
			Expect(netResource.OwnerReferences).To(HaveLen(3))
			version := netResource.ResourceVersion
			reconcileRoute()
			reconcileOther()
			Expect(k8sClient.Get(ctx, key, netResource)).To(Succeed())
			Expect(netResource.ResourceVersion).To(Equal(version))
			Expect(proxyServices()).To(HaveLen(2))

			Expect(k8sClient.Delete(ctx, other)).To(Succeed())
			reconcileOther()
			Expect(k8sClient.Get(ctx, key, netResource)).To(Succeed())
			Expect(netResource.OwnerReferences).To(HaveLen(2))
			Expect(proxyServices()).To(HaveLen(1))
			Expect(proxyServices()[0].Domain).To(Equal(hostname))
		})

		It("unpublishes a deleted route", func() {
			reconcileRoute()
			hr := &gwv1.HTTPRoute{}
			Expect(k8sClient.Get(ctx, route, hr)).To(Succeed())
			Expect(k8sClient.Delete(ctx, hr)).To(Succeed())
			reconcileRoute()

			Expect(proxyServices()).To(BeEmpty())
			Expect(kerrors.IsNotFound(k8sClient.Get(ctx, route, hr))).To(BeTrue())
		})

		It("keeps the status other controllers set on the route", func() {
			hr := &gwv1.HTTPRoute{}
			Expect(k8sClient.Get(ctx, route, hr)).To(Succeed())
			hr.Status.Parents = []gwv1.RouteParentStatus{{
				ParentRef:      gwv1.ParentReference{Name: "internal"},
				ControllerName: "io.cilium/gateway-controller",
				Conditions: []metav1.Condition{{
					Type: "Accepted", Status: metav1.ConditionTrue, Reason: "Accepted", LastTransitionTime: metav1.Now(),
				}},
			}}
			Expect(k8sClient.Status().Update(ctx, hr)).To(Succeed())

			reconcileRoute()
			Expect(k8sClient.Get(ctx, route, hr)).To(Succeed())
			Expect(hr.Status.Parents).To(HaveLen(2))
			Expect(accepted().Status).To(Equal(metav1.ConditionTrue))
		})

		It("keeps one proxy service per hostname across reconciles", func() {
			for range 3 {
				_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: route})
				Expect(err).NotTo(HaveOccurred())
			}

			services := proxyServices()
			Expect(services).To(HaveLen(1))
			Expect(services[0].Domain).To(Equal(hostname))
			Expect(services[0].Targets).To(HaveLen(1))
			Expect(services[0].Targets[0].TargetId).To(Equal("resource-1"))
		})

		It("removes duplicate proxy services for a hostname", func() {
			for range 3 {
				_, err := rec.Netbird.ReverseProxyServices.Create(ctx, api.ServiceRequest{Domain: hostname, Name: hostname})
				Expect(err).NotTo(HaveOccurred())
			}

			_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: route})
			Expect(err).NotTo(HaveOccurred())

			services := proxyServices()
			Expect(services).To(HaveLen(1))
			Expect(services[0].Targets).To(HaveLen(1))
			Expect(services[0].Targets[0].TargetId).To(Equal("resource-1"))
		})

		It("targets the Service port the backendRef names", func() {
			_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: route})
			Expect(err).NotTo(HaveOccurred())

			services := proxyServices()
			Expect(services).To(HaveLen(1))
			Expect(services[0].Targets).To(HaveLen(1))
			Expect(services[0].Targets[0].Port).To(Equal(8080))
		})

		It("reconciles the routes that reference a changed Gateway", func() {
			gw := &gwv1.Gateway{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: route.Namespace, Name: "gateway"}, gw)).To(Succeed())

			// A route in another namespace that names a Gateway of the same name
			// means the one in its own namespace, so it must not be reconciled.
			otherNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "httproute-" + rand.String(5)}}
			Expect(k8sClient.Create(ctx, otherNS)).To(Succeed())
			other := &gwv1.HTTPRoute{
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: otherNS.Name},
				Spec: gwv1.HTTPRouteSpec{
					CommonRouteSpec: gwv1.CommonRouteSpec{
						ParentRefs: []gwv1.ParentReference{{Name: gwv1.ObjectName(gw.Name)}},
					},
				},
			}
			Expect(k8sClient.Create(ctx, other)).To(Succeed())

			Expect(rec.routesForGateway(ctx, gw)).To(ConsistOf(reconcile.Request{NamespacedName: route}))
		})
	})
})
