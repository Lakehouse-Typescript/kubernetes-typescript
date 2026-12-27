# Kubernetes TypeScript — Control plane and worker nodes

Run a Kubernetes-compatible cluster in TypeScript with a control plane and worker nodes. Use the built-in APIs targeting Kubernetes v1.37 to manage workloads through the CLI or an embedded application.

Node.js 22.13.0+ · [`kubernetes-typescript` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#quick-start) · [Embedded API](#embedded-api) · [Features](https://github.com/Lakehouse-Typescript/kubernetes-typescript/blob/main/FEATURES.md) · [Commands](#commands) · [Guides](#guides) ·
[Development](#development) · [License](#license)

## Quick start

Use Node.js 22.13.0 or newer and npm. The example starts a temporary control
plane on the loopback interface. To keep cluster objects between runs, see
[the etcd configuration](docs/operations.md#control-plane-services).

Create a project directory and install the package.

```sh
mkdir kube-demo
cd kube-demo
npm install kubernetes-typescript
```

On macOS or Linux, generate an administrator token and start the control plane in the background.

```sh
# macOS or Linux
export KUBERNETES_API_TOKEN="$(node -p "require('node:crypto').randomBytes(32).toString('hex')")"
KUBERNETES_STORAGE_BACKEND=memory npx kubernetes &
```

In PowerShell, run the following commands in the foreground.

```powershell
$env:KUBERNETES_API_TOKEN = node -p "require('node:crypto').randomBytes(32).toString('hex')"
$env:KUBERNETES_STORAGE_BACKEND = "memory"
npx kubernetes
```

The token grants local cluster-administrator access. Keep it private.

The API server listens on `127.0.0.1:6443` by default. On macOS and Linux,
the server runs in the background so you can use the same terminal for
both checks. In PowerShell, open a second terminal for the readiness check.

```sh
curl --fail --show-error http://127.0.0.1:6443/readyz
```

The response is `ok`. On macOS and Linux, use the token from the first
command to list namespaces.

```sh
curl --fail -H "Authorization: Bearer $KUBERNETES_API_TOKEN" \
  http://127.0.0.1:6443/api/v1/namespaces
```

The response contains a `NamespaceList`. Memory storage keeps objects until
the process stops. In a job-control shell, use `fg` and press Ctrl+C to
stop the background server.

For a large namespace list, start with `/api/v1/namespaces?limit=100`.
When `metadata.continue` contains a token, URL-encode it as the `continue`
parameter on the next request. Keep the same limit and selectors and
stop when the server returns an empty or absent token.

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

Use the `/server` and `/storage` entry points to start a temporary API server
inside your application. Port `0` lets the operating system choose a free port.

Save this as `example.mts` and run `node --experimental-strip-types example.mts`.
The server prints its temporary loopback address and then closes.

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

### Embedded control plane

Use `createCluster` to run the API server, scheduler and controllers together.
Each cluster uses its own in-memory store by default and listens on an
allocated loopback port.

```ts
import { createCluster } from "kubernetes-typescript";

const cluster = await createCluster({ apiServer: { bearerToken: "local-token" } });
console.log(cluster.server.address);
await cluster.close();
```

Pass an `apiServer.store` to use another object store. The optional
`environment` object configures control-plane components using the same
settings as the CLI. Set `componentServers: true` to expose component health
endpoints.

### List large collections

Use `listPages()` to read a snapshot one page at a time. This example counts
running Pods without keeping the entire list in memory.

```ts
import { KubernetesApiClient } from "kubernetes-typescript/client";

const client = new KubernetesApiClient("http://127.0.0.1:6443", process.env.KUBERNETES_API_TOKEN!);
let count = 0;
for await (const page of client.listPages("/api/v1/pods?fieldSelector=status.phase%3DRunning&limit=250")) {
  count += page.items.length;
}
console.log(count);
```

The default page size is 500. The client preserves selectors and only requests
the next page when the loop advances. Pass an `AbortSignal` as the second
argument to cancel. If the server returns HTTP 410, discard the partial result
and start a fresh list. Use `list()` for a single request.

### Keep a local cache up to date

`listAndWatch()` collects every page before yielding a `SNAPSHOT`. It then
watches from that snapshot's resource version. If the version expires,
replace the cache with the next snapshot so that deleted objects disappear.

```ts
import { KubernetesApiClient } from "kubernetes-typescript/client";

type Pod = { metadata: { name: string } };
const client = new KubernetesApiClient("http://127.0.0.1:6443", process.env.KUBERNETES_API_TOKEN!);
const names = new Set<string>();
const path = "/api/v1/namespaces/default/pods?labelSelector=app%3Dweb";
for await (const change of client.listAndWatch<Pod>(path, AbortSignal.timeout(60_000))) {
  if (change.type === "SNAPSHOT") {
    names.clear();
    for (const pod of change.items) names.add(pod.metadata.name);
  } else if (change.type === "DELETED") {
    names.delete(change.object.metadata.name);
  } else if (change.type !== "BOOKMARK") {
    names.add(change.object.metadata.name);
  }
  console.log(names.size);
}
```

A reconnect can replay events, so use updates that are safe to repeat.
See [list and watch recovery](docs/api-list-watch.md#keeping-a-local-cache)
for memory use, supported filters and error handling.

### Recover a create after a connection interruption

A timeout leaves the outcome open. The API server may have stored the object
before the connection closed. For a retryable create, choose a stable
`metadata.name` such as `order-799` and save a unique operation ID in an
annotation such as `orders.example.com/request-id` before the first POST.
Keep the name, namespace, operation ID and intended fields together across retries.

1. After a timeout or an `AlreadyExists` response, GET the named object in
   the original namespace.
2. If the operation ID and intended fields match, record the returned UID and
   resource version. Treat a different operation or payload as a conflict.
3. For a 404, retry the same named create with bounded backoff when recreation
   is safe. For an unavailable API, keep the operation pending and read again.
4. For an update, read the latest object and compare the desired state before
   submitting a change with its current `metadata.resourceVersion`.

For operations that trigger external effects, store the operation ID and
receipt in a durable ledger. This also covers a create followed by deletion
before the recovery read.

## Commands

Run `kubernetes` for the control plane and `kubectl` for the client.
The server aliases are `kubernetes-ts` and `kubernetes-typescript`.
The client aliases are `kubectl-ts` and `kubectl-typescript`.

| Command | Purpose |
| --- | --- |
| `kubernetes` | Start the control plane and API server. |
| `kubernetes-typescript-node` | Start node services for a worker. |
| `kubernetes-typescript-proxy` | Start the Service proxy. |
| `kubernetes-typescript-backup` | Save, verify, and restore etcd snapshots. |
| `kubectl` | Discover, get, create, apply and delete resources, and check rollout status. |

Configure `kubectl` with `KUBERNETES_API_URL` and
`KUBERNETES_API_TOKEN`, or pass `--server` and `--token`. Run
`kubectl --help` for commands and options.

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

## Recover a slow watch

With `maxBufferedEvents: 100`, a consumer that stops reading while its queue
is full can receive `Gone` (HTTP 410). Treat that as a request for a fresh
snapshot. For example, a controller that last applied version `120` can
recover with these steps.

1. List the same namespace with the same selectors and reconcile the entire list, including removals.
2. Save the list's `metadata.resourceVersion`, for example `"154"`.
3. Open the replacement watch with `resourceVersion: "154"`. Save subsequent versions after applying each event.

For a transport interruption, resume from the last applied version first.
Treat versions as opaque strings. A `Gone` response takes you back to the list step.

## Own an embedded cluster

Use `createCluster` from `kubernetes-typescript` for a cluster with background
controllers and scheduling. Its promise resolves to a `ClusterHandle`. Pass that
type to helpers that use `cluster.server` and call `await cluster.close()` in
the owner's `finally` block. For an API-only test, use `kubernetes-typescript/server`
and close the API server directly.

## Resource cleanup

Use `await using` with `KubeApiServer` to call `close()` on scope exit.

Keep the API server in scope while the cluster serves requests. Cleanup waits for the
server shutdown promise.

## Narrow caught errors

Import `isKubernetesApiError` from `kubernetes-typescript/errors`.
`isKubernetesApiError(error, 404)` narrows `error.statusCode` to `404`. Pass
several values to match any of them, or just `error` to match the class.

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

### Check a cached pod list

Read successive pages while pods move between nodes or receive status
updates. The fixtures check page order, membership and counts alongside watch
bookmarks at transaction boundaries.

```sh
node --import tsx --test tests/cached-pod-pages.test.ts
```

## License

Apache License 2.0. See [LICENSE](LICENSE).

[lh-pkg]: https://www.npmjs.com/package/kubernetes-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
