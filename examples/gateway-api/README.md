# Gateway API

This example walks you through how to setup a Netbird Gateway API and expose Nginx through the Netbird proxy service.

Build image locally and load it into Kind.
```shell
make build-image
kind load docker-image ghcr.io/netbirdio/kubernetes-operator:dev
```

Install the Gateway API CRDs.

```shell
kubectl apply --server-side -f https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.5.0/experimental-install.yaml
```

Create Netbird namespace and API key secret.

```shell
kubectl create namespace netbird
kubectl -n netbird create secret generic netbird-mgmt-api-key --from-literal NB_API_KEY=${NETBIRD_API_KEY}
```

Install the Kubernetes Operator. Make sure to use the customized values to enable Gateway API support. This assumes you have already created a secret containing a Netbird API key.

```shell
helm upgrade --install --create-namespace -f ./examples/gateway-api/values.yaml -n netbird netbird-operator ./helm/kubernetes-operator
```

Create the gateway along with the routing peer. This will deploy Netbird clients that route traffic into the cluster.

```shell
kubectl apply -f ./examples/gateway-api/gateway.yaml
```

Deploy the test Nginx application along with a HTTPRoute. The HTTPRoute will expose the service through Netbirds public proxy.

```shell
kubectl apply -f ./examples/gateway-api/nginx.yaml
```

### Logins and restrictions

Annotations on the HTTPRoute decide who gets through the proxy. They are the only source: every reconcile replaces what was set in the dashboard.

| Annotation | Value |
|---|---|
| `netbird.io/proxy-auth` | Required. `none`, or any of `sso`, `password`, `pin` and `header`, separated by commas. The visitor needs one of them. |
| `netbird.io/proxy-auth-secret` | Name of the Secret in the namespace of the route with the keys `password`, `pin` and `header`. The PIN has 6 digits. |
| `netbird.io/proxy-auth-header` | Name of the request header that has to have the value of the `header` key. For clients that cannot fill in a login page, such as an uptime monitor. |
| `netbird.io/proxy-sso-groups` | NetBird groups that may log in with `sso`. Everyone in the account may without it. |
| `netbird.io/proxy-allowed-countries`, `netbird.io/proxy-blocked-countries` | Two-letter country codes. |
| `netbird.io/proxy-allowed-cidrs`, `netbird.io/proxy-blocked-cidrs` | CIDRs. |
| `netbird.io/proxy-crowdsec` | `off`, `observe` or `enforce`. |

A route is not published, or no longer, when `netbird.io/proxy-auth` is missing, when one of these annotations is misspelled or invalid, or when the Secret or a group does not exist. The same goes for a route with a filter, with a match on anything but every path, or with a backend in another namespace, none of which the proxy would honor. The `Accepted` condition in the status of the route says why.

Removing the hostname or the Gateway from a route deletes the proxy service.

A visitor has to pass all of the restrictions, so allowed CIDRs do not make an exception from the allowed countries. To let in an uptime monitor from elsewhere, give it a second route to the same Service with its own hostname and only `netbird.io/proxy-allowed-cidrs`.

Expose the Kubernetes API server service as a network resource in Netbird.

```shell
kubectl apply -f ./examples/gateway-api/kubernetes.yaml
```
