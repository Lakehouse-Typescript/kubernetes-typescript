# Local development

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use Node.js 22.13.0 or newer and npm. The standard checks run locally, independently of a cluster
or an etcd service.

## Standard checks

Install the locked dependencies and run the checks:

```sh
npm ci
npm run typecheck
npm run lint
npm test
npm run build
```

These are the checks used by the GitHub Actions workflow. `npm test` includes
the isolated control-plane tests.

## Coverage

Run `npm run coverage` to measure handwritten production TypeScript. The command
checks 99% targets for lines, statements, functions, and branches, and saves its
report under `coverage/`. Coverage is a separate local check.

## Integration checks

Run `npm run test:conformance` for control-plane integration checks with a
temporary in-memory cluster. The [compatibility guide](conformance.md) describes
the live-cluster, CRI, and upstream conformance workflows.

To run tests against etcd, set `KUBERNETES_TEST_ETCD_ENDPOINT` to a test etcd v3
HTTP gateway, then run `npm test`. The checks use unique key prefixes and remove
their test objects afterward.
