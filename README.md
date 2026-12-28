# Kubernetes TypeScript — Control plane and worker nodes for Node.js

Run a Kubernetes-compatible cluster in Node.js. Manage namespaces, Pods and other workloads through the API server, CLI or an embedded TypeScript application.

Node.js 22.13+ · [`kubernetes-typescript` on npm](https://www.npmjs.com/package/kubernetes-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/kubernetes-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/kubernetes-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Install the package and start an in-memory control plane on macOS or Linux. The generated token grants local administrator access. Keep it private.

```sh
mkdir kube-demo
cd kube-demo
npm install kubernetes-typescript
export KUBERNETES_API_TOKEN="$(node -p "require('node:crypto').randomBytes(32).toString('hex')")"
KUBERNETES_STORAGE_BACKEND=memory npx kubernetes &
```

Once the server is listening, run both checks in the same shell.

```sh
curl --fail --show-error http://127.0.0.1:6443/readyz
curl --fail -H "Authorization: Bearer $KUBERNETES_API_TOKEN" \
  http://127.0.0.1:6443/api/v1/namespaces
```

The readiness endpoint returns `ok`, and the second request returns a `NamespaceList`. In a job-control shell, run `fg` and press Ctrl+C to close the temporary cluster.

## Guides

[PowerShell setup](https://github.com/Lakehouse-Typescript/kubernetes-typescript/blob/main/GUIDE.md#start-in-powershell) · [Embedded API](https://github.com/Lakehouse-Typescript/kubernetes-typescript/blob/main/GUIDE.md#embedded-api) · [Persistent etcd storage](docs/operations.md#control-plane-services) · [Cluster operations](docs/operations.md) · [Development](https://github.com/Lakehouse-Typescript/kubernetes-typescript/blob/main/GUIDE.md#development)
