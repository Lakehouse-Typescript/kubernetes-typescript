# Kubernetes TypeScript

A Kubernetes-compatible control plane and node agent written in TypeScript.
Built-in APIs target Kubernetes v1.37.

[Quick start](#quick-start) · [Commands](#commands) · [Guides](#guides) ·
[Development](#development) · [Changelog](CHANGELOG.md) · [License](#license)

## Quick start

You need Node.js 22.13.0 or newer and npm.

Create a project directory and install the package:

```sh
mkdir kube-demo
cd kube-demo
npm install kubernetes-typescript
```

Start a local control plane with in-memory storage:

```sh
# macOS or Linux
export KUBERNETES_API_TOKEN="$(node -p "require('node:crypto').randomBytes(32).toString('hex')")"
KUBERNETES_STORAGE_BACKEND=memory npx kubernetes-typescript
```

In PowerShell, use:

```powershell
$env:KUBERNETES_API_TOKEN = node -p "require('node:crypto').randomBytes(32).toString('hex')"
$env:KUBERNETES_STORAGE_BACKEND = "memory"
npx kubernetes-typescript
```

The token grants local cluster-administrator access. Configure clients with it
as a bearer token to create and update resources. Keep the token private.
For example, with the same environment variable in the client terminal, run

```sh
curl -H "Authorization: Bearer $KUBERNETES_API_TOKEN" http://127.0.0.1:6443/api/v1/namespaces
```

The API server listens on `127.0.0.1:6443` by default. In another terminal,
check that it is ready:

```sh
curl --fail --show-error http://127.0.0.1:6443/readyz
```

The response is `ok`. Memory storage keeps objects until the process stops.
The server uses etcd by default. Set `ETCD_ENDPOINTS` for persistent storage or
`KUBERNETES_STORAGE_BACKEND=memory` for a temporary cluster. See
[cluster operations](docs/operations.md#control-plane-services).

To run Pods with projected ServiceAccount tokens, configure
`KUBERNETES_SERVICE_ACCOUNT_SIGNING_KEY_FILE` and
`KUBERNETES_SERVICE_ACCOUNT_ISSUER`. Set `KUBERNETES_ROOT_CA_FILE` to the
CA that signs the API server certificate so Pods can verify the server.
The [ServiceAccount credentials guide](docs/operations.md#serviceaccount-credentials)
describes these settings and API server TLS.

## Embedded API

Applications can start the API server and use the in-memory object store
through supported package entry points:

```ts
import { startApiServer } from "kubernetes-typescript/server";
import { MemoryObjectStore } from "kubernetes-typescript/storage";

const server = await startApiServer({
  host: "127.0.0.1",
  port: 0,
  advertiseAddress: "127.0.0.1",
  store: new MemoryObjectStore(),
});

console.log(`Listening on ${server.address?.address}:${server.address?.port}`);
await server.close();
```

When `port` is `0`, `server.address` reports the assigned TCP address after
startup. `KubeApiServerOptions` and the `ObjectStore` contract are exported
from their matching subpaths as well.

## Commands

| Command | Purpose |
| --- | --- |
| `kubernetes-typescript` | Start the control plane and API server. |
| `kubernetes-typescript-node` | Start node services for a worker. |
| `kubernetes-typescript-proxy` | Start the Service proxy. |
| `kubernetes-typescript-backup` | Save, verify, and restore etcd snapshots. |

Run the first three commands with `--help` for a short usage message. Configure
each service with environment variables described in the guides.

## Guides

Start with the [guide index](docs/index.md) or open a topic directly:

- [Cluster operations](docs/operations.md) — start and configure services.
- [Cluster configuration](docs/cluster-configuration.md) — set API behavior,
  storage, and node options.
- [Architecture](docs/architecture.md) — understand the main components.
- [Current implementation](docs/implementation.md) — see implemented behavior.
- [Roadmap](ROADMAP.md) — review planned work.

## Development

Use Node.js 22.13.0 or newer, then run:

```sh
npm ci
npm run typecheck
npm run lint
npm test
npm run build
```

See [local development](docs/development.md) for coverage and integration
checks.

## License

Apache License 2.0. See [LICENSE](LICENSE).
