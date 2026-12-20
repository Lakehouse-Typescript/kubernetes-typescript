# Kubernetes TypeScript

A Kubernetes-compatible cluster implementation written in TypeScript, targeting the Kubernetes v1.37 API contract.

[Quick start](#quick-start) · [Guides](#guides) · [Development](#development) · [License](#license)

## Quick start

Use Node.js 22 or later. Start a disposable control plane with in-memory
storage from a new project directory.

```sh
npm install kubernetes-typescript
KUBERNETES_STORAGE_BACKEND=memory npx kubernetes-typescript
```

In another terminal, check readiness.

```sh
curl --fail --show-error http://127.0.0.1:6443/readyz
```

The response is `ok`. In-memory objects last for the process lifetime. For
persistent storage, connect the control plane to etcd as described in
[cluster operations](docs/operations.md#start-the-cluster).

## Guides

[Guide index](docs/index.md)

- [Architecture](docs/architecture.md)
- [Cluster configuration](docs/cluster-configuration.md)
- [Cluster operations](docs/operations.md)
- [Current implementation](docs/implementation.md)
- [Project roadmap](ROADMAP.md)

## Development

```sh
npm ci
npm run typecheck
npm run lint
npm test
npm run build
```

See [local development](docs/development.md) for coverage and integration checks.

## License

Apache License 2.0. See [LICENSE](LICENSE).
