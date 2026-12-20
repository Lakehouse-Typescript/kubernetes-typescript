# Local development

On this page

- [Local checks](#local-checks)

## Local checks

Configure node reservations with the [node lifecycle
settings](node-lifecycle.md#node-reservations).

Requirements: Node.js 22 or newer, npm, and etcd v3 with its HTTP gateway available.

Run the project checks with `npm run typecheck`, `npm run lint`, `npm test`, and
`npm run build`.

Run `npm run coverage` to measure the handwritten production TypeScript and check the
99% line, statement, function, and branch targets. Reports are saved under `coverage/`.
Type checking and protocol fixtures validate the generated CRI bindings.

Run `npm run test:conformance` for the isolated control-plane integration checks. The
[compatibility verification guide](conformance.md) covers live cluster checks and the
upstream conformance suite.

To include the etcd integration checks, set `KUBERNETES_TEST_ETCD_ENDPOINT` to a test
etcd v3 HTTP gateway and run `npm test`. The checks use unique key prefixes and remove
their test objects afterward.
