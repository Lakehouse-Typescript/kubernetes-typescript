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
KUBERNETES_STORAGE_BACKEND=memory npx kubernetes-typescript
```

In PowerShell, use:

```powershell
$env:KUBERNETES_STORAGE_BACKEND = "memory"
npx kubernetes-typescript
```

The API server listens on `127.0.0.1:6443` by default. In another terminal,
check that it is ready:

```sh
curl --fail --show-error http://127.0.0.1:6443/readyz
```

The response is `ok`. Memory storage keeps objects until the process stops.
For persistent storage, connect the control plane to etcd. See
[cluster operations](docs/operations.md#control-plane-services).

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
