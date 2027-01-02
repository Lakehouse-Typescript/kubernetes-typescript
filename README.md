# Kubernetes TypeScript - Run a control plane and worker nodes in Node.js

Run a Kubernetes-compatible control plane and worker nodes in Node.js. Create namespaces and manage Pods through the API server, the CLI or a TypeScript application.

Node.js 22.13+ · [`kubernetes-typescript` on npm](https://www.npmjs.com/package/kubernetes-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/kubernetes-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/kubernetes-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Start an in-memory control plane on macOS or Linux, check readiness and list its namespaces. The generated token grants local administrator access, so keep it private.

```sh
mkdir kube-demo
cd kube-demo
npm install kubernetes-typescript
export KUBERNETES_API_TOKEN="$(node -p "require('node:crypto').randomBytes(32).toString('hex')")"
KUBERNETES_STORAGE_BACKEND=memory npx kubernetes &
```

Once the server starts, use the same shell to check readiness and list namespaces.

```sh
curl --fail --show-error http://127.0.0.1:6443/readyz
curl --fail -H "Authorization: Bearer $KUBERNETES_API_TOKEN" \
  http://127.0.0.1:6443/api/v1/namespaces
```

The first request returns `ok` when the server is ready. The second uses your token and returns a `NamespaceList`.

The control plane keeps its state in memory until you stop it. In a shell with job control, run `fg` and press Ctrl+C.

## Command line

Use `npx kubectl-ts --help` for client operations and `npx kubernetes-ts --help` for the server. Both accept `--version`. The explicit aliases keep the local client and server easy to distinguish from other installations.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `kubernetes`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

Run `npm run` to list the other tools. For example, `npm run --silent cli:kubectl -- --help` shows the options for `kubectl`.

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `kubernetes` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/kubernetes" --version
```

## Guides

[PowerShell setup](https://github.com/Lakehouse-Typescript/kubernetes-typescript/blob/main/GUIDE.md#start-in-powershell) · [Embedded API](https://github.com/Lakehouse-Typescript/kubernetes-typescript/blob/main/GUIDE.md#embedded-api) · [Persistent etcd storage](docs/operations.md#control-plane-services) · [Cluster operations](docs/operations.md) · [Development](https://github.com/Lakehouse-Typescript/kubernetes-typescript/blob/main/GUIDE.md#development)
