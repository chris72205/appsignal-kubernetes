# AppSignal for Kubernetes

AppSignal for Kubernetes collects and sends metrics about your Kubernetes cluster to your AppSignal account.

## Installation

First, set up your AppSignal API key (find your _App-specific_ API key in [App settings](https://appsignal.com/redirect-to/app?to=info)) by creating a secret:

    kubectl create secret generic appsignal --from-literal=api-key=00000000-0000-0000-0000-000000000000 --namespace appsignal

### Using kubectl

Install AppSignal for Kubernetes by applying the deployment manifest:

    kubectl apply -f https://raw.githubusercontent.com/appsignal/appsignal-kubernetes/main/deployment.yaml

This will create the `appsignal` namespace and deploy AppSignal for Kubernetes in that namespace.

### Using Helm

Add the AppSignal Helm repository and install the chart:

    helm repo add appsignal-kubernetes https://appsignal.github.io/appsignal-kubernetes
    helm install appsignal-kubernetes appsignal-kubernetes/appsignal-kubernetes --create-namespace --namespace appsignal

## Reporting namespaces to different apps

By default, AppSignal for Kubernetes sends the metrics for the whole cluster to the app that the API key belongs to. To report to several apps from one cluster, give it a map of namespaces to API keys instead, in the form `namespace=key,namespace=key`. Each key is the _App-specific_ API key of the app that should receive that namespace. Add the map to the secret under the `namespace-api-key-map` key:

    kubectl create secret generic appsignal --from-literal=namespace-api-key-map=web=00000000-0000-0000-0000-000000000000,jobs=11111111-1111-1111-1111-111111111111 --namespace appsignal

When a map is set:

- Pod and volume metrics are only sent to the app that the pod's namespace is mapped to. Several namespaces can be mapped to the same API key.
- Metrics for pods in namespaces that are not in the map are not sent anywhere.
- Node metrics are sent to every app in the map.
- The `api-key` value in the secret is ignored and can be left out.

The map is read from the `APPSIGNAL_NAMESPACE_API_KEY_MAP` environment variable. With Helm, the secret name and key it is read from can be changed with the `appsignal.namespaceApiKeyMapSecretName` and `appsignal.namespaceApiKeyMapSecretKey` values.

## Cluster Metrics

AppSignal for Kubernetes will start sending Kubernetes metrics automatically.

After installing AppSignal for Kubernetes, AppSignal's Host Metrics are automatically replaced with Cluster Metrics to display cluster metrics.

## Development

### Publish new releases

To publish a new release, follow these steps:

- Trigger a new workflow via this [workflow](https://github.com/appsignal/appsignal-kubernetes/actions/workflows/publish_release.yaml).

The last tag will used as the new version published to the [appsignal/appsignal-kubernetes](https://hub.docker.com/repository/docker/appsignal/appsignal-kubernetes/tags) image on Docker Hub.

## Support

Please don't hesitate to [contact us](mailto:support@appsignal.com) if we can assist you in getting AppSignal for Kubernetes setup.
