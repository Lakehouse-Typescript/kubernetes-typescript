# Compatibility verification

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

On this page

- [Isolated control-plane checks](#isolated-control-plane-checks)
- [Real CRI smoke check](#real-cri-smoke-check)
- [Isolated cluster check](#isolated-cluster-check)
- [Isolated two-node check](#isolated-two-node-check)
- [StatefulSet storage and adoption](#statefulset-storage-and-adoption)
- [Workload revision hashes](#workload-revision-hashes)
- [API lifecycle and watches](#api-lifecycle-and-watches)
- [Storage API lifecycle](#storage-api-lifecycle)
- [DNS and Service transitions](#dns-and-service-transitions)
- [Disruption budgets and eviction](#disruption-budgets-and-eviction)
- [Admission and conversion webhooks](#admission-and-conversion-webhooks)
- [Node lifecycle and environment](#node-lifecycle-and-environment)
- [Scheduler events](#scheduler-events)
- [Variable expansion and subPaths](#variable-expansion-and-subpaths)
- [Downward API volumes](#downward-api-volumes)
- [API discovery and admission](#api-discovery-and-admission)
- [Service routing and affinity](#service-routing-and-affinity)
- [Certificate and trust projections](#certificate-and-trust-projections)
- [Workload lifecycle and retention](#workload-lifecycle-and-retention)
- [Garbage collection and admission](#garbage-collection-and-admission)
- [Indexed Jobs](#indexed-jobs)
- [Node lifecycle and API operations](#node-lifecycle-and-api-operations)
- [Kubectl commands](#kubectl-commands)
- [Node API resources](#node-api-resources)
- [Storage projections and subpaths](#storage-projections-and-subpaths)
- [Application controllers and node count](#application-controllers-and-node-count)
- [Pod networking](#pod-networking)
- [DNS and API proxying](#dns-and-api-proxying)
- [Live cluster checks](#live-cluster-checks)
- [Init containers and history compaction](#init-containers-and-history-compaction)
- [EmptyDir volumes](#emptydir-volumes)
- [Pod generation and ephemeral containers](#pod-generation-and-ephemeral-containers)
- [Node lifecycle and probes](#node-lifecycle-and-probes)
- [StatefulSet scaling](#statefulset-scaling)
- [Taint eviction](#taint-eviction)
- [Service endpoint latency](#service-endpoint-latency)
- [Upstream conformance suite](#upstream-conformance-suite)

The API server's `/version` response accepts `KUBERNETES_GIT_COMMIT`, `KUBERNETES_GIT_TREE_STATE`, and `KUBERNETES_BUILD_DATE` for build provenance. The commit defaults to an all-zero object ID and the tree state to `unknown` when the source tree omits build metadata.

## Isolated control-plane checks

Run `npm run test:conformance` to exercise the API server, scheduler, Deployment, ReplicaSet, Job, Service endpoint, and garbage collection controllers together. The test uses a temporary in-memory cluster and simulates node readiness and Pod status. It also runs with `npm test`.

The regular suite also exercises Pod reconciliation over CRI gRPC and the Kubernetes API, including startup, in-place resource updates, and cleanup. This check uses a simulated runtime and runs with ordinary user privileges.

## Real CRI smoke check

Set `KUBERNETES_TEST_CRI_ENDPOINT` and `KUBERNETES_TEST_CRI_IMAGE`, then run `npm run test:cri` against a dedicated runtime. The image must already be present and provide `/bin/sh` and `sleep`. The check starts a host-network Pod, executes a command in its container, reconciles it again, and removes the Pod's runtime resources.

On Linux, `npm run test:cri:isolated` builds a local image and starts a temporary containerd instance in isolated user, mount, network, and PID namespaces. It requires a systemd user session with cgroup delegation, containerd with version 3 configuration support, runc, BusyBox, a static C toolchain, and the standard Linux namespace and mount tools. The temporary runtime adapts UTS and IPC namespaces for single-ID user mappings. The check covers the CRI lifecycle and exec through the API and node reconciliation paths. NetworkPolicy and full cluster conformance require a dedicated cluster.

The isolated runtime maps a single user and group ID. Workloads requiring other IDs, including upstream cases that set `runAsUser: 1000`, need a cluster with a suitable ID mapping.

For those cases, the opt-in privileged runner uses the Linux host's UID and GID
space. Run it from a root shell in a disposable Linux VM with systemd, cgroup
delegation, and the same tools and CNI binaries as the isolated runner. It
creates a delegated systemd scope and separate mount, network, and PID
namespaces. Use trusted image archives for this mode.

~~~sh
KUBERNETES_SMOKE_PRIVILEGED=true \
KUBERNETES_SMOKE_CNI_BIN_DIR=/path/to/cni/bin \
npm run test:cluster:multinode
~~~

Privileged runs use the overlayfs snapshotter by default, and isolated
single-ID runs use the native snapshotter. Set `KUBERNETES_SMOKE_SNAPSHOTTER`
to `overlayfs` or `native` to select the snapshotter for both node runtimes.
Overlayfs uses copy-on-write layers and keeps large conformance runs within a
smaller scratch-space budget.
Privileged runs use containerd's default runtime specification. Single-ID runs
adapt the specification to their user namespace.

The isolated cluster configures nodes to accept host swap. Set `KUBERNETES_NODE_CONFIG_FILE` to supply a node configuration for the check.

For parallel upstream e2e runs, set `KUBERNETES_SMOKE_GINKGO_BINARY` to the
Ginkgo CLI version used to build the e2e binary. The runner defaults to four
processes and preserves Ginkgo's serial spec ordering. Set
`KUBERNETES_SMOKE_E2E_PROCS` to adjust the process count.

~~~sh
KUBERNETES_SMOKE_E2E_BINARY=/path/to/e2e.test \
KUBERNETES_SMOKE_GINKGO_BINARY=/path/to/ginkgo \
KUBERNETES_SMOKE_E2E_PROCS=4 \
KUBERNETES_SMOKE_E2E_FOCUS='\[Conformance\]' \
KUBERNETES_SMOKE_E2E_TIMEOUT=6h \
KUBERNETES_SMOKE_E2E_REPORT_DIR=/path/to/reports \
KUBERNETES_SMOKE_PRIVILEGED=true \
KUBERNETES_SMOKE_CNI_BIN_DIR=/path/to/cni/bin \
npm run test:cluster:multinode
~~~

Native NFS volumes on Linux require the host NFS mount utilities, kernel NFS support, and access to the export. The NFS unit checks exercise mount commands and lifecycle with a simulated mount table. A live export is needed to verify the kernel and server integration.

Run the read-only live check in a dedicated Linux mount namespace with mount privileges.

```sh
KUBERNETES_TEST_NFS_SERVER=nfs.example.test \
KUBERNETES_TEST_NFS_EXPORT=/exports/test \
npx tsx --test tests/storage/drivers/nfs-volume-live.test.ts
```

Set `KUBERNETES_SMOKE_CNI_BIN_DIR` to a directory containing the CNI `bridge` and `host-local` binaries to exercise Pod networking as well. The isolated check creates a bridge, assigns a Pod IP, and requests an HTTP endpoint from the surrounding network namespace. The local image includes the BusyBox HTTP server for this check. The upstream [CNI plugins](https://github.com/containernetworking/plugins) provide both binaries.

Set `KUBERNETES_SMOKE_SERVICE_PROXY=true` alongside the CNI directory to verify ClusterIP routing through the Linux iptables Service proxy. Set `KUBERNETES_SMOKE_NETWORK_POLICY=true` as well to verify ingress and egress denial and allowance between two Pods. These options require the IPv4 and IPv6 iptables save and restore tools. The helper programs rules inside its isolated network namespace and adds a temporary source NAT rule for routed Service replies. Direct Pod-to-Pod enforcement across a Linux bridge requires bridge netfilter or an equivalent CNI datapath.

Set `KUBERNETES_SMOKE_CLUSTER_DNS=true` to run the cluster DNS listener and resolve the Service by its full and short names from the client Pod.

Set `KUBERNETES_SMOKE_NFTABLES=true` to exercise the nftables Service proxy and NetworkPolicy backends. This option requires the `nft` command and Service routing.

```sh
KUBERNETES_SMOKE_CNI_BIN_DIR=/path/to/cni/bin \
KUBERNETES_SMOKE_SERVICE_PROXY=true \
KUBERNETES_SMOKE_NETWORK_POLICY=true \
KUBERNETES_SMOKE_CLUSTER_DNS=true npm run test:cri:isolated
```

The external runtime check can also exercise Pod networking with `KUBERNETES_TEST_CRI_POD_NETWORK=true`. Its image needs `mkdir` and `httpd` on the executable path, and the test host needs access to the Pod IP on port 18080.

## Isolated cluster check

With the same Linux prerequisites and CNI binaries, run the API server, scheduler, controllers, node service, and Service proxy together.

```sh
KUBERNETES_SMOKE_CNI_BIN_DIR=/path/to/cni/bin npm run test:cluster:isolated
```

The check schedules a two-replica Deployment, verifies readiness and Service access by DNS from a Pod, rolls out a template change, scales the workload, and waits for namespace and runtime cleanup. Set `KUBERNETES_SMOKE_NFTABLES=true` to use nftables. The cluster and its resources live in the helper's isolated namespaces and temporary directories.

Set `KUBERNETES_SMOKE_KUBECTL=true` to verify `kubectl logs`, `kubectl exec`, client-side and server-side apply, and rollout status. This option requires `kubectl` and `openssl` and creates temporary TLS certificates for the API and node endpoints.

## Isolated two-node check

Run the two-node check with the same CNI binaries. It starts a separate runtime, node service, and Service proxy in each node network namespace, with routed Pod subnets between them.

Include the standard CNI `portmap` binary alongside `bridge` and `host-local` to exercise host-port mappings. The isolated setup chains it automatically when present.

```sh
KUBERNETES_SMOKE_CNI_BIN_DIR=/path/to/cni/bin npm run test:cluster:multinode
```

The check schedules a Pod on each node and verifies direct Pod access and Service DNS in both directions. It waits for namespace and runtime cleanup. Set `KUBERNETES_SMOKE_NETWORK_POLICY=true` to verify cross-node ingress and egress enforcement. Set `KUBERNETES_SMOKE_NFTABLES=true` to use nftables. The setup also uses `nsenter`, `sysctl`, and `openssl`.

Set `KUBERNETES_SMOKE_DUAL_STACK=true` to configure IPv4 and IPv6 on both
nodes and Pod networks. The check verifies both address families on Pods,
host-network Pods, and Services, and routes traffic across nodes over IPv6.

~~~sh
KUBERNETES_SMOKE_CNI_BIN_DIR=/path/to/cni/bin KUBERNETES_SMOKE_DUAL_STACK=true npm run test:cluster:multinode
~~~

Twenty-one upstream v1.37 dual-stack feature checks passed on this fixture.
The selection covers Node and Pod addresses, Service allocation in either
family order, HTTP and UDP routing, endpoint updates, and session affinity.
Use the agnhost, busybox, and pause archives described below.

~~~sh
export KUBERNETES_SMOKE_DUAL_STACK=true
export KUBERNETES_SMOKE_E2E_FOCUS='IPv6DualStack.*(should have at least one dual-stack node|should create pod|should create a single stack service|should create service with|should be able to reach pod|should function for (pod-Service|node-Service|endpoint-Service): (http|udp)|should update endpoints: (http|udp)|should function for client IP based session affinity: (http|udp)|should be able to handle large requests: (http|udp))'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

Set `KUBERNETES_SMOKE_ETCD_BINARY` to an absolute path to an etcd v3 executable to run the two-node cluster with a temporary etcd member. The member listens on loopback inside the isolated network namespace and stores its data alongside the other temporary cluster files.

Seven upstream v1.37 API checks passed with etcd v3.6.5, covering Job and ResourceQuota status, ConfigMap lifecycle, and CRD OpenAPI publication. Set the etcd binary and use the following focus with the image archives described below.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='Job should apply changes to a job status|ResourceQuota should apply changes to a resourcequota status|ConfigMap should run through a ConfigMap lifecycle|CustomResourcePublishOpenAPI.*works for CRD'
~~~

The two-node setup can run a focused selection of the upstream Kubernetes e2e suite. Supply the executable from the matching Kubernetes release and a report directory to retain results. Place the matching `kubectl` release on `PATH` for CLI checks.
Set `KUBERNETES_SMOKE_E2E_REPO_ROOT` to the matching Kubernetes source checkout
for checks that read test manifests.

```sh
KUBERNETES_SMOKE_CNI_BIN_DIR=/path/to/cni/bin \
KUBERNETES_SMOKE_E2E_BINARY=/path/to/e2e.test \
KUBERNETES_SMOKE_E2E_REPORT_DIR=/path/to/reports \
npm run test:cluster:multinode
```

Set `KUBERNETES_SMOKE_E2E_FOCUS` to a Ginkgo focus expression and `KUBERNETES_SMOKE_E2E_TIMEOUT` to a Go duration. The default selection covers CRD resources, ConfigMap watches, and namespace patching. The isolated network uses a locally built test image, so workload tests require images available to both runtimes.

Set `KUBERNETES_SMOKE_E2E_FAIL_FAST=false` to collect results from the entire
selection. Reports are written to the configured report directory. The v1.37
API selection below passed ten upstream tests on the isolated two-node cluster.
The fixture checks that the focus expression selects at least one specification.

```sh
export KUBERNETES_SMOKE_E2E_FOCUS='CustomResourceDefinition Watch|server version should find|Namespaces should apply|Namespaces should ensure that all services are removed|ConfigMap should be immutable|Secrets should be immutable|ConfigMap should fail to create|Secrets should fail to create'
```

For workload tests, preload OCI archives into both node runtimes using the
colon-separated `KUBERNETES_SMOKE_IMAGE_ARCHIVES` setting. The image helper
downloads a Linux platform from the public Kubernetes registry and verifies
each blob digest. It requires Python 3.11 or newer and `curl`.

```sh
python3 scripts/pull-smoke-image.py registry.k8s.io/e2e-test-images/agnhost:2.66.1 /tmp/agnhost.oci.tar
export KUBERNETES_SMOKE_IMAGE_ARCHIVES=/tmp/agnhost.oci.tar
```

For a single-ID user namespace, prepare a root-owned copy before importing an
image with mixed file ownership. The helper preserves the file contents and
permissions and updates the OCI layer digests. Use the original image on hosts
with full ID mappings when checking file ownership behavior.

```sh
python3 scripts/prepare-rootless-image.py --flatten /tmp/agnhost.oci.tar /tmp/agnhost-rootless.oci.tar
export KUBERNETES_SMOKE_IMAGE_ARCHIVES=/tmp/agnhost-rootless.oci.tar
```

The optional `--flatten` flag combines layers to reduce native snapshotter
copying during imports. Omit it to retain the original layer structure.
For an image that declares a nonzero default user, `--run-as-root` changes
the image's default UID and GID to zero for single-ID environments. Use
original images when testing non-root container behavior.

Set `KUBERNETES_SMOKE_REGISTRY_MIRROR=true` to serve the supplied OCI archives
through a read-only registry inside the isolated network. The runtime can then
resolve and pull the same images for `Always` pull policies. Supply a tagged,
single-platform archive for each image used by the selected checks.

For larger selections, set `KUBERNETES_SMOKE_REGISTRY_ARCHIVES` to the
colon-separated archive catalog served by the mirror. Set
`KUBERNETES_SMOKE_IMAGE_ARCHIVES` to the smaller set of images to preload on
both nodes. The runtimes pull the remaining images from the mirror as needed.

The v1.37 Linux amd64 catalog prepares the public upstream fixture images with
pinned platform-manifest digests. The helper verifies the reference, platform,
manifest, configuration, and layers when it reuses an archive. It prints the
archive paths in the format accepted by the mirror.

~~~sh
export KUBERNETES_SMOKE_REGISTRY_ARCHIVES="$(python3 scripts/prepare-conformance-images.py /path/to/image-cache)"
export KUBERNETES_SMOKE_REGISTRY_MIRROR=true
export KUBERNETES_SMOKE_IMAGE_ARCHIVES=/path/to/image-cache/e2e-test-images_agnhost-2.66.1.oci.tar:/path/to/image-cache/e2e-test-images_busybox-1.37.0-2.oci.tar:/path/to/image-cache/pause-3.10.2.oci.tar
~~~

Use `--catalog /path/to/catalog.json` to prepare a catalog for another platform
or a selection with additional CSI images. Catalogs contain a `platform` and
an `images` array with `image` and `manifestDigest` entries.

The following selection passed 18 upstream v1.37 checks on the isolated
two-node cluster. It covers CRDs, namespaces, ConfigMaps, Secrets, and Pod
volume and environment consumption. Prepare the three images in a temporary
directory and make them available to both runtimes.

~~~sh
python3 scripts/pull-smoke-image.py registry.k8s.io/e2e-test-images/agnhost:2.66.1 /tmp/agnhost.oci.tar
python3 scripts/pull-smoke-image.py registry.k8s.io/e2e-test-images/busybox:1.37.0-2 /tmp/busybox.oci.tar
python3 scripts/pull-smoke-image.py registry.k8s.io/pause:3.10.2 /tmp/pause.oci.tar
python3 scripts/prepare-rootless-image.py --flatten /tmp/agnhost.oci.tar /tmp/agnhost-rootless.oci.tar
python3 scripts/prepare-rootless-image.py --flatten /tmp/busybox.oci.tar /tmp/busybox-rootless.oci.tar
python3 scripts/prepare-rootless-image.py --flatten --run-as-root /tmp/pause.oci.tar /tmp/pause-rootless.oci.tar
export KUBERNETES_SMOKE_IMAGE_ARCHIVES=/tmp/agnhost-rootless.oci.tar:/tmp/busybox-rootless.oci.tar:/tmp/pause-rootless.oci.tar
export KUBERNETES_SMOKE_E2E_FOCUS='CustomResourceDefinition resources|CustomResourceDefinition Watch|Namespaces should apply|Namespaces should patch|Namespaces should ensure that all (services|pods) are removed|ConfigMap should run through a ConfigMap lifecycle|Secrets should patch a secret|ConfigMap should be consumable via environment variable|ConfigMap should be consumable from pods in volume .Conformance.|Secrets should be consumable from pods in volume .Conformance.|Secrets should be consumable via environment variable|OpenAPIV3 should publish OpenAPI V3 for CustomResourceDefinition'
KUBERNETES_SMOKE_CNI_BIN_DIR=/path/to/cni/bin \
KUBERNETES_SMOKE_E2E_BINARY=/path/to/e2e.test \
KUBERNETES_SMOKE_E2E_REPORT_DIR=/path/to/reports \
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

The following workload selection passed seven upstream v1.37 checks on the
isolated two-node cluster. It covers Deployment scaling, rolling updates and
rollover, Job completion, StatefulSet scaling, and DaemonSet lifecycle.
After preparing the three images above, prepare the additional workload images.

~~~sh
python3 scripts/pull-smoke-image.py registry.k8s.io/e2e-test-images/agnhost:2.55 /tmp/agnhost-2.55.oci.tar
python3 scripts/prepare-rootless-image.py --flatten --run-as-root /tmp/agnhost-2.55.oci.tar /tmp/agnhost-2.55-root.oci.tar
python3 scripts/pull-smoke-image.py registry.k8s.io/e2e-test-images/nginx:1.27.0-2 /tmp/nginx-1.27.oci.tar
python3 scripts/prepare-rootless-image.py --run-as-root /tmp/nginx-1.27.oci.tar /tmp/nginx-1.27-root.oci.tar
python3 scripts/pull-smoke-image.py registry.k8s.io/e2e-test-images/nginx:1.28.0-2 /tmp/nginx-1.28.oci.tar
python3 scripts/prepare-rootless-image.py --run-as-root /tmp/nginx-1.28.oci.tar /tmp/nginx-1.28-root.oci.tar
export KUBERNETES_SMOKE_IMAGE_ARCHIVES=/tmp/agnhost-rootless.oci.tar:/tmp/agnhost-2.55-root.oci.tar:/tmp/busybox-rootless.oci.tar:/tmp/pause-rootless.oci.tar:/tmp/nginx-1.27-root.oci.tar:/tmp/nginx-1.28-root.oci.tar
export KUBERNETES_SMOKE_E2E_FOCUS='Deployment should run the lifecycle of a Deployment|Deployment Deployment should have a working scale subresource|Deployment RollingUpdateDeployment should delete old pods and create new ones|Deployment deployment should support rollover|Job should run a job to completion when tasks succeed|StatefulSet Basic StatefulSet functionality .* should have a working scale subresource|Daemon set should run and stop simple daemon'
KUBERNETES_SMOKE_CNI_BIN_DIR=/path/to/cni/bin \
KUBERNETES_SMOKE_E2E_BINARY=/path/to/e2e.test \
KUBERNETES_SMOKE_E2E_REPORT_DIR=/path/to/reports \
npm run test:cluster:multinode
~~~

## StatefulSet storage and adoption

Three upstream v1.37 checks passed for StatefulSet identity, Pod adoption and
release, and rolling updates with PVCs. The isolated fixture creates a default
StorageClass and temporary hostPath volumes with the Delete reclaim policy.
Use the workload images and cluster settings described above.

~~~sh
export KUBERNETES_SMOKE_STATIC_STORAGE=true
export KUBERNETES_SMOKE_E2E_FOCUS='StatefulSet Basic StatefulSet functionality .* should adopt matching orphans|StatefulSet Basic StatefulSet functionality .* should provide basic identity|StatefulSet Basic StatefulSet functionality .* should perform rolling updates and roll backs of template modifications with PVCs'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

The fixture keeps its temporary volume directories beneath `/tmp`, where the
local hostPath deleter handles development volumes.

## Workload revision hashes

Deployment and DaemonSet hashes use the v1.37 PodTemplateSpec field layout.
StatefulSet revisions contain the strategic replacement patch and use the
upstream ControllerRevision hash. Revision patches use Go-compatible JSON
ordering and escaping over JSON and Protobuf. The reference vectors cover Go
serialization, canonical quantities, collision counts, and revision hashes.

Regenerate the schema and reference vectors with Go 1.26 or newer.

~~~sh
node scripts/generate-workload-hash-schema.mjs --vectors
npx tsx --test tests/controllers/workloads/workload-hash.test.ts tests/controllers/workloads/workload-controller-hashes.test.ts tests/controllers/workloads/workload-revision-wire.test.ts
~~~

Two further upstream v1.37 checks passed on the isolated two-node cluster
for DaemonSet rolling revision matching and Deployment proportional scaling.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='Deployment deployment should support proportional scaling|Daemon set should update pod when spec was updated and update strategy is RollingUpdate'
~~~

Nine further upstream v1.37 workload checks passed on the isolated two-node
cluster. They cover CronJob replacement and scheduled timestamps, DaemonSet
OnDelete, rollback and surge, Deployment history cleanup, and StatefulSet
canary and rolling updates with rollback.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='CronJob should replace jobs when ReplaceConcurrent|CronJob should set the cronjob-scheduled-timestamp annotation on a job|Daemon set should not update pod when spec was updated|Daemon set should rollback without unnecessary restarts|Daemon set should surge pods onto nodes|Deployment deployment should delete old replica sets|StatefulSet Basic StatefulSet functionality .* should perform rolling updates and roll backs of template modifications .Conformance.|StatefulSet Basic StatefulSet functionality .* should perform canary updates and phased rolling updates of template modifications .Conformance.|StatefulSet Basic StatefulSet functionality .* should implement legacy replacement'
~~~

ReplicaSet scale-down follows the upstream order for Pod assignment, phase,
readiness, deletion-cost annotations, node distribution, readiness age,
container restarts, and creation age. The `PodDeletionCost` feature gate
controls annotation validation and cost-based ordering.

The following network selection passed nine upstream v1.37 checks on the
isolated two-node cluster. It covers HTTP and UDP endpoint connectivity,
endpoint updates, shared selectors, and Service type transitions. Prepare the
agnhost, busybox, and pause images described above, including the agnhost 2.55
image used by the networking checks.

~~~sh
export KUBERNETES_SMOKE_IMAGE_ARCHIVES=/tmp/agnhost-rootless.oci.tar:/tmp/agnhost-2.55-root.oci.tar:/tmp/busybox-rootless.oci.tar:/tmp/pause-rootless.oci.tar
export KUBERNETES_SMOKE_E2E_FOCUS='Networking Granular Checks: Services should function for endpoint-Service: (http|udp)|Networking Granular Checks: Services should function for multiple endpoint-Services with same selector|Networking Granular Checks: Services should update endpoints: (http|udp)|Services should be able to change the type from (ClusterIP to ExternalName|ExternalName to ClusterIP|ExternalName to NodePort|NodePort to ExternalName)'
KUBERNETES_SMOKE_CNI_BIN_DIR=/path/to/cni/bin \
KUBERNETES_SMOKE_E2E_BINARY=/path/to/e2e.test \
KUBERNETES_SMOKE_E2E_REPORT_DIR=/path/to/reports \
npm run test:cluster:multinode
~~~

Eight upstream v1.37 port-forwarding checks passed on the isolated two-node
cluster. They cover data exchange and WebSocket forwarding with listeners on
both the loopback and wildcard addresses. The same image archives support this
selection.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='Kubectl Port forwarding With a server listening on (0.0.0.0|localhost)'
KUBERNETES_SMOKE_CNI_BIN_DIR=/path/to/cni/bin \
KUBERNETES_SMOKE_E2E_BINARY=/path/to/e2e.test \
KUBERNETES_SMOKE_E2E_REPORT_DIR=/path/to/reports \
npm run test:cluster:multinode
~~~

Six upstream v1.37 DNS checks passed on the isolated two-node cluster. They
cover cluster hosts entries, Service and Pod names, subdomains, ExternalName
Services, and configurable Pod nameservers. Prepare the additional glibc image
alongside the agnhost, busybox, and pause archives described above.

~~~sh
python3 scripts/pull-smoke-image.py registry.k8s.io/e2e-test-images/glibc-dns-testing:2.1.1 /tmp/glibc-dns.oci.tar
python3 scripts/prepare-rootless-image.py --flatten --run-as-root /tmp/glibc-dns.oci.tar /tmp/glibc-dns-root.oci.tar
export KUBERNETES_SMOKE_IMAGE_ARCHIVES=/tmp/agnhost-rootless.oci.tar:/tmp/glibc-dns-root.oci.tar:/tmp/busybox-rootless.oci.tar:/tmp/pause-rootless.oci.tar
export KUBERNETES_SMOKE_E2E_FOCUS='DNS should provide (/etc/hosts entries for the cluster|DNS for services|DNS for pods for Hostname|DNS for pods for Subdomain|DNS for ExternalName services)|DNS should support configurable pod DNS nameservers'
KUBERNETES_SMOKE_CNI_BIN_DIR=/path/to/cni/bin \
KUBERNETES_SMOKE_E2E_BINARY=/path/to/e2e.test \
KUBERNETES_SMOKE_E2E_REPORT_DIR=/path/to/reports \
KUBERNETES_SMOKE_E2E_TIMEOUT=15m npm run test:cluster:multinode
~~~

Nine upstream v1.37 ServiceAccount checks passed on the isolated two-node
cluster. The selection covers token mounting and review, projected tokens,
automount settings, the account lifecycle, root CA publication, and issuer
discovery. Use the agnhost, busybox, and pause archives described above.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-auth\] ServiceAccounts (should mount an API token into pods|should mount projected service account token|should create a serviceAccountToken|should guarantee kube-root-ca|should run through the lifecycle|should update a ServiceAccount|should allow opting out|ServiceAccountIssuerDiscovery|no secret-based)'
~~~

Three upstream termination-message checks passed for file and log fallback
behavior. Run the following selection with the same archives.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-node\] Container Runtime blackbox test on terminated container should report termination message (as empty|from file|from log output|if TerminationMessagePath is set \[Conformance\])'
~~~

Four upstream v1.37 authentication checks and four aggregated discovery checks
passed on the isolated two-node cluster. They cover client certificate issuance,
self-subject reviews, and discovery for built-in resources and CRDs.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='Certificates API.*should support (CSR API operations|building a client with a CSR)|SelfSubjectReview|AggregatedDiscovery'
~~~

Seven field-validation checks and three admission-webhook checks passed with the
same archives. The selections cover duplicate and unknown fields, webhook
timeouts, ConfigMap mutation, and webhook configuration protection.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='FieldValidation|AdmissionWebhook.*should (honor timeout|mutate configmap|not be able to mutate or prevent deletion of webhook configuration objects)'
~~~

Three garbage-collection and quota checks passed for cyclic ownership,
Deployment orphaning, and ResourceQuota status updates. The orphaning check
also uses the nginx 1.27 archive described above.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='should apply changes to a resourcequota status|should orphan RS created by deployment|should not be blocked by dependency circle'
~~~

Twelve upstream v1.37 checks passed for CRD OpenAPI publication, Job
adoption, indexed failure handling, and Job success policies. Use the agnhost,
busybox, and pause archives described above.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='CustomResourcePublishOpenAPI.*(removes definition|updates the published spec|works for CRD|works for multiple CRDs)|Job should adopt matching orphans|Job should mark indexes as failed when the FailIndex|Job with successPolicy succeededCount rule'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

The CRD short-name collision check also passed in an isolated run with a
fresh kubectl discovery cache.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='kubectl explain works for CR with the same resource name as built-in object'
npm run test:cluster:multinode
~~~

Seven additional upstream Job checks passed for indexed execution, failure
policies, success policies, and the Job lifecycle.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='Job should terminate job execution when the number of failed indexes exceeds maxFailedIndexes|Job with successPolicy should succeeded when all indexes succeeded|Job with successPolicy succeededIndexes rule|Job should execute all indexes despite some failing|Job should allow to use the pod failure policy on exit code to fail the job early|Job should allow to use a pod failure policy to ignore failure matching on DisruptionTarget condition|Job should manage the lifecycle of a job'
npm run test:cluster:multinode
~~~

Ten upstream v1.37 checks passed for Job status, CronJob API operations,
ResourceQuota lifecycle and accounting, and LimitRange operations. The
agnhost, busybox, and pause archives above support this selection.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='Job should apply changes to a job status|CronJob should support CronJob API operations|ResourceQuota should (create a ResourceQuota and ensure its status is promptly calculated|manage the lifecycle of a ResourceQuota|be able to update and delete ResourceQuota|create a ResourceQuota and capture the life of a (secret|configMap|service))|LimitRange should (list, patch and delete a LimitRange by collection|create a LimitRange with defaults and ensure pod has those defaults applied)'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

The ResourceQuota selection below passed all 12 upstream v1.37 checks with
resource watches enabled. The controller also reconciles changes made during
watch startup.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='ResourceQuota.*\[Conformance\]'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## API lifecycle and watches

Eighteen upstream v1.37 checks passed for Service status, PriorityClass,
API priority and fairness, admission policy APIs, namespace operations, watch
ordering and resumption, and server version discovery. The isolated cluster
can run this selection with the pause archive.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='Services should complete a service status lifecycle|SchedulerPreemption PriorityClass endpoints|API priority and fairness should support (FlowSchema|PriorityLevelConfiguration) API operations|MutatingAdmissionPolicy.* should support (MutatingAdmissionPolicy|MutatingAdmissionPolicyBinding) API operations|ValidatingAdmissionPolicy.* should support (ValidatingAdmissionPolicy|ValidatingAdmissionPolicyBinding) API operations|Namespaces should (apply a finalizer|apply an update|apply changes to a namespace status|patch a Namespace)|Watchers should (be able to restart watching|be able to start watching|observe add, update|observe an object deletion|receive events on concurrent watches)|server version should find the server version'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Storage API lifecycle

Ten upstream v1.37 checks passed for CSI drivers, inline volume sources, CSI
nodes and capacity, PersistentVolumes and claims, StorageClasses,
VolumeAttachments, and VolumeAttributesClasses. The selection uses the pause
archive on the isolated two-node cluster.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='CSIInlineVolumes should (run through the lifecycle of a CSIDriver|support CSIVolumeSource in Pod API)|CSINodes CSI Conformance should run through the lifecycle of a csinode|CSIStorageCapacity should support CSIStorageCapacities API operations|StorageClasses CSI Conformance should run through the lifecycle of a StorageClass|VolumeAttachment Conformance should (apply changes to a volumeattachment status|run through the lifecycle of a VolumeAttachment)|VolumeAttributesClass.* should run through the lifecycle of a VolumeAttributesClass|PersistentVolumes CSI Conformance should (apply changes to a pv/pvc status|run through the lifecycle of a PV and a PVC)'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## DNS and Service transitions

Ten upstream v1.37 checks passed for cluster DNS, Pod hostnames and
subdomains, ExternalName resolution, DNS settings, and Service type
transitions. The DNS checks also use the glibc DNS testing archive.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-network\] DNS should (provide /etc/hosts entries for the cluster|provide DNS for (ExternalName services|pods for (Hostname|Subdomain)|services)|support configurable pod DNS nameservers)|Services should be able to change the type from (ClusterIP to ExternalName|ExternalName to ClusterIP|ExternalName to NodePort|NodePort to ExternalName)'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Disruption budgets and eviction

Eighteen upstream v1.37 checks passed for PodDisruptionBudget status,
percentage and absolute budgets, eviction admission, and unhealthy Pod policies.
Use the agnhost, busybox, and pause archives described above.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='DisruptionController.*should'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Admission and conversion webhooks

Twenty-five upstream v1.37 checks passed for admission webhook discovery,
configuration, mutation, validation, timeouts, and CRD conversion. Use the
agnhost, busybox, and pause archives described above.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='AdmissionWebhook.*should|CustomResourceConversionWebhook'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Node lifecycle and environment

Twenty-three upstream v1.37 checks passed for container lifecycle hooks,
image command overrides, and Downward API environment variables. Use the
agnhost, busybox, and pause archives described above.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS="Container Lifecycle Hook when create a pod with lifecycle hook should execute (poststart|prestop) (exec|http|https) hook properly|Containers should (be able to override the image.s default (arguments|command)|be able to override the image.s default command and arguments|use the image defaults if command and args are blank)|Downward API should provide (container.s limits.cpu/memory and requests.cpu/memory as env vars|default limits.cpu/memory from node allocatable|host IP and pod IP as an env var if pod uses host network|host IP as an env var|hostIPs as an env var|pod UID as env vars|pod name, namespace and IP address as env vars)"
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Scheduler events

The upstream v1.37 node-selector rejection check passed on the isolated
two-node cluster. It observes the `FailedScheduling` warning and confirms
that the Pod remains unbound.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='SchedulerPredicates validates that NodeSelector is respected if not matching'
npm run test:cluster:multinode
~~~

## Variable expansion and subPaths

Five upstream v1.37 checks passed for environment and command expansion,
including creation and mounting of nested `subPathExpr` directories. Use the
busybox and pause archives described above.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='Variable Expansion.*(should allow|should succeed in writing subpaths)'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Downward API volumes

Twenty-two upstream v1.37 checks passed for standalone and projected Downward
API volumes. They cover Pod metadata, container resource values, node
allocatable defaults, file modes, and updates to running Pods. Use the
agnhost, busybox, and pause archives described above.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS="(Downward API volume|Projected downwardAPI) should (provide (podname only|container's (cpu|memory) (limit|request)|node allocatable)|set (DefaultMode on files|mode on item file)|update (annotations|labels) on modification)"
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## API discovery and admission

Nine upstream v1.37 checks passed for preferred-version discovery, list
chunking, Table negotiation, storage-version migration, admission policies,
certificate requests, and subject reviews. Use the pause archive and the nginx
image for the admission mutation check.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='Servers with support for API chunking should return chunks of results for list calls|Servers with support for Table transformation should return a 406|StorageVersionMigration CRUD Tests|MutatingAdmissionPolicy.*should mutate a Deployment with annotations|ValidatingAdmissionPolicy.*should (allow expressions to refer variables|validate against a Deployment)|Certificates API.*should support CSR API operations|SubjectReview should support SubjectReview API operations|Discovery should validate PreferredVersion for each APIGroup'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

Twenty-five additional upstream v1.37 checks passed for aggregated discovery,
CRD lifecycle and OpenAPI publication, and field validation.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='(AggregatedDiscovery|CustomResourcePublishOpenAPI|CustomResourceDefinition resources|FieldValidation).*\[Conformance\]'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Service routing and affinity

Nine upstream v1.37 checks passed for endpoint routing, NodePort, ClientIP
affinity, and the Service proxy name label. A second run passed ten checks
covering API server endpoints, custom EndpointSlices, affinity transitions,
proxy selection, and quota reconciliation with etcd.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='API Server should (have Endpoints and EndpointSlices pointing to API Server|provide secure master service)|EndpointSlice should support a Service with multiple (endpoint IPs|ports) specified in multiple EndpointSlices|Services should (have session affinity work for|be able to switch session affinity for|implement service.kubernetes.io/service-proxy-name)|ResourceQuota should create a ResourceQuota and ensure its status is promptly calculated'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Certificate and trust projections

Seventeen upstream v1.37 checks passed across the isolated two-node runs.
They cover certificate request operations, issuance, expiration validation,
SPIFFE annotations, trust bundle selection, and an mTLS connection. Use the
agnhost, busybox, and pause archives described above with the local registry
mirror for `Always` image pulls.

~~~sh
export KUBERNETES_SMOKE_REGISTRY_MIRROR=true
export KUBERNETES_SMOKE_E2E_FOCUS='PodCertificateRequest API|Projected PodCertificate|ClusterTrustBundle.*(CRUD Tests certificates.k8s.io/v1 ClusterTrustBundles|should be able to mount a single ClusterTrustBundle|should be able to specify multiple CTB volumes|should be capable to mount multiple trust bundles|should prevent a pod from starting if:)'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Workload lifecycle and retention

Six upstream v1.37 checks passed for ControllerRevision lifecycle, CronJob
scheduling, StatefulSet eviction recovery, and StatefulSet collection deletion.
Use the workload archives described above. The CronJob checks run on their
scheduled minute boundaries.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='ControllerRevision should manage the lifecycle|CronJob should not schedule jobs when suspended|CronJob should not schedule new jobs when ForbidConcurrent|CronJob should schedule multiple jobs concurrently|StatefulSet Basic StatefulSet functionality .* (Should recreate evicted statefulset|should list, patch and delete a collection of StatefulSets)'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false KUBERNETES_SMOKE_E2E_TIMEOUT=25m npm run test:cluster:multinode
~~~

## Garbage collection and admission

Seven upstream v1.37 checks passed for foreground and orphan garbage collection
and Deployment mutation policies. The garbage-collection run used
`KUBERNETES_NODE_MAX_PODS=20` to keep the test workload small. Use the workload
archives and the registry mirror described above.

~~~sh
export KUBERNETES_NODE_MAX_PODS=20
export KUBERNETES_SMOKE_REGISTRY_MIRROR=true
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-api-machinery\] Garbage collector should (delete RS created by deployment|delete pods created by rc|keep the rc around|orphan RS created by deployment|orphan pods created by rc).*\[Conformance\]|\[sig-api-machinery\] MutatingAdmissionPolicy .*should mutate a Deployment( with annotations)? \[Conformance\]'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Indexed Jobs

Ten upstream v1.37 checks passed for Job lifecycle, status, indexed hostnames,
per-index failure handling, and success policies. Use the agnhost, busybox, and
pause archives with the registry mirror.

~~~sh
export KUBERNETES_SMOKE_REGISTRY_MIRROR=true
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-apps\] Job (should (create pods for an Indexed job|apply changes to a job status|delete a job|manage the lifecycle of a job|execute all indexes despite some failing|mark indexes as failed|terminate job execution)|with successPolicy).*\[Conformance\]'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Node lifecycle and API operations

Seven upstream v1.37 checks passed for Node lifecycle, ConfigMap and Secret
operations, and RuntimeClass admission. The agnhost, busybox, and pause archives
support this selection.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-node\] (ConfigMap should (fail to create ConfigMap with empty key|run through a ConfigMap lifecycle|update ConfigMap successfully)|Secrets should (fail to create secret due to empty secret key|patch a secret)|Node Lifecycle should run through the lifecycle of a node|RuntimeClass should reject a Pod requesting (a deleted|a non-existent) RuntimeClass).*\[Conformance\]'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Kubectl commands

Seventeen upstream v1.37 checks passed for kubectl client and log commands.
The Update Demo checks also use the Nautilus test image. Prepare it alongside
the workload archives and point the test runner at the Kubernetes source tree
for its command fixtures.

~~~sh
python3 scripts/pull-smoke-image.py registry.k8s.io/e2e-test-images/nautilus:1.8 /tmp/nautilus.oci.tar
python3 scripts/prepare-rootless-image.py --flatten --run-as-root /tmp/nautilus.oci.tar /tmp/nautilus-root.oci.tar
export KUBERNETES_SMOKE_IMAGE_ARCHIVES="$KUBERNETES_SMOKE_IMAGE_ARCHIVES:/tmp/nautilus-root.oci.tar"
export KUBERNETES_SMOKE_E2E_REPO_ROOT=/path/to/kubernetes
export KUBERNETES_SMOKE_REGISTRY_MIRROR=true
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-cli\] Kubectl (client|logs logs).*\[Conformance\]'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Node API resources

Ten upstream v1.37 checks passed for Lease, PodTemplate, RuntimeClass, and DRA
resource API operations. The ResourceClaim check also exercises status patches.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-node\] (\[DRA\] CRUD Tests resource.k8s.io/v1 (DeviceClass|DeviceTaintRule|ResourceClaim|ResourceClaimTemplate|ResourceSlice)|PodTemplates (should delete a collection of pod templates|should replace a pod template|should run the lifecycle of PodTemplates)|RuntimeClass should support RuntimeClasses API operations|Lease lease API should be available).*\[Conformance\]'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Storage projections and subpaths

Thirty-six upstream v1.37 checks passed for ConfigMap, Secret, and projected
volumes, including file modes, live updates, and atomic-writer subpaths. Use
the agnhost, busybox, and pause archives with the registry mirror described
above. This selection covers the checks that use the fixture's user mapping.

~~~sh
export KUBERNETES_SMOKE_REGISTRY_MIRROR=true
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-storage\] (ConfigMap (optional )?updates should be reflected in volume|Projected (configMap|secret) (optional )?updates should be reflected in volume|Secrets (optional )?updates should be reflected in volume|Secrets should be able to mount in a volume regardless of a different secret existing with same name in different namespace|ConfigMap should be immutable|Secrets should be immutable)'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

To select the file-mode and subpath checks from the versioned catalog, build a
focus expression from the matching specification names.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS="$(python3 - <<'PY'
import json, re
with open('upstream/v1.37/conformance.json', encoding='utf-8') as catalog:
    names = json.load(catalog)['specs']
names = [n for n in names if n.startswith('[sig-storage]')
         and any(x in n for x in ['ConfigMap', 'Secrets', 'Projected', 'Subpath'])
         and all(x not in n.lower() for x in ['non-root', 'update', 'immutable',
                                              'different secret', 'downwardapi should provide',
                                              'downwardapi should set'])]
print('|'.join(re.escape(n).replace(r'\ ', ' ') for n in names))
PY
)"
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Application controllers and node count

Eight upstream v1.37 checks passed for DaemonSet recovery and placement, Deployment recreation, Job adoption and failure policies, and two schedulable nodes. The rollout checks use the previous agnhost image alongside the current image, busybox and pause.

~~~sh
export KUBERNETES_SMOKE_REGISTRY_MIRROR=true
export KUBERNETES_SMOKE_E2E_FOCUS='RecreateDeployment should delete old pods|Daemon set should (retry creating failed daemon pods|run and stop complex daemon \[Conformance\])|Job should (adopt matching orphans|allow to use a pod failure policy to ignore failure matching on DisruptionTarget condition|allow to use the pod failure policy on exit code to fail the job early|run a job to completion when tasks sometimes fail and are locally restarted)|should have at least two untainted nodes'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Pod networking

Five upstream v1.37 checks passed for host-port mappings and HTTP and UDP communication between Pods and nodes. Include CNI portmap with bridge and host-local.

~~~sh
export KUBERNETES_SMOKE_REGISTRY_MIRROR=true
export KUBERNETES_SMOKE_E2E_FOCUS='Networking Granular Checks: Pods should function for (intra-pod|node-pod) communication: (http|udp)|HostPort validates that there is no conflict between pods with same hostPort'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## DNS and API proxying

Five upstream v1.37 conformance checks passed for cluster DNS and Pod and Service proxies. Two additional checks passed for node log proxying. Use the agnhost, busybox, pause and glibc DNS archives with the registry mirror.

~~~sh
export KUBERNETES_SMOKE_REGISTRY_MIRROR=true
export KUBERNETES_SMOKE_E2E_FOCUS='DNS should (provide DNS for the cluster|resolve DNS of partial qualified names for services)|Proxy version v1 (A set of valid responses|should proxy)'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Live cluster checks

Use a dedicated cluster with a working container runtime, CNI, DNS, Service proxy, and node streaming endpoint. The kubeconfig identity needs permission to create and delete namespaces and manage workloads inside them. The cluster must be able to pull the test image.

```sh
KUBERNETES_CONFORMANCE_KUBECONFIG=/path/to/dedicated-kubeconfig npm run test:live
```

The check creates a uniquely named namespace, runs two HTTP Pods, verifies readiness and Service connectivity from a Pod, rolls out a template change, scales the Deployment, and deletes the namespace using a UID precondition. Set `KUBERNETES_CONFORMANCE_IMAGE` to use an equivalent `agnhost` image from a local registry. The default image follows the Kubernetes v1.37 end-to-end image list.

## Init containers and history compaction

Four upstream v1.37 init-container cases passed, covering successful and failed
initialization, restart behavior, and waiting application containers. The
compacted-list case also passed with a shorter etcd compaction interval in the
isolated cluster.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-node\] InitContainer .*should'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-api-machinery\] Servers with support for API chunking should support continue listing from the last key'
ETCD_COMPACTION_INTERVAL_MS=10000 npm run test:cluster:multinode
~~~

## EmptyDir volumes

Ten upstream v1.37 cases passed for shared EmptyDir volumes, root file modes,
memory-backed volumes, and wrapper volumes. Non-root cases require a runtime
namespace with subordinate UID and GID mappings.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-storage\] EmptyDir (volumes (pod should support shared volumes|should support \(root,|volume on (default medium|tmpfs) should have the correct mode)|wrapper volumes should not conflict)'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false npm run test:cluster:multinode
~~~

## Pod generation and ephemeral containers

Three upstream v1.37 conformance checks passed for Pod generation, including
499 consecutive Pod spec updates and graceful deletion. The Pod condition
generation check also passed. Use the agnhost, busybox, nginx 1.27 and pause
archives for the generation selection.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-node\] Pods Extended \(pod generation\)'
KUBERNETES_SMOKE_E2E_TIMEOUT=30m npm run test:cluster:multinode
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-node\] Ephemeral Containers.*\[Conformance\]'
npm run test:cluster:multinode
~~~

Two additional conformance checks passed for updating and starting ephemeral
containers. The aggregation sample API server check also passed with the
isolated front-proxy certificate configuration.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-api-machinery\] Aggregator Should be able to support the 1.17 Sample API Server'
npm run test:cluster:multinode
~~~

## Node lifecycle and probes

All ten upstream v1.37 container probe conformance checks passed across the
initial run and a focused liveness restart rerun. The restart run verified the
CRI grace-period deadline. Nine further conformance checks passed for sysctl
validation, preStop, QoS, image volumes, subpath expansion and security context
settings. Two additional checks verified rejection of root users with
`runAsNonRoot`.

~~~sh
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-node\] Probing container.*\[Conformance\]'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false KUBERNETES_SMOKE_E2E_TIMEOUT=45m npm run test:cluster:multinode
~~~

## StatefulSet scaling

Two upstream v1.37 conformance checks passed for ordered and parallel scaling
with unhealthy Pods. The ordered check verifies that scaling pauses until
readiness returns, then completes in ordinal order.

~~~sh
export KUBERNETES_SMOKE_REGISTRY_MIRROR=true
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-apps\] StatefulSet Basic.*(Burst scaling should run to completion even with unhealthy pods|Scaling should happen in predictable order and halt if any stateful pod is unhealthy)'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false KUBERNETES_SMOKE_E2E_TIMEOUT=30m npm run test:cluster:multinode
~~~

## Taint eviction

Two upstream v1.37 conformance checks passed for per-Pod toleration deadlines
and cancellation when a NoExecute taint is removed.

~~~sh
export KUBERNETES_SMOKE_REGISTRY_MIRROR=true
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-node\] NoExecuteTaintManager (Single Pod removing taint cancels eviction|Multiple Pods evicts pods with minTolerationSeconds)'
KUBERNETES_SMOKE_E2E_FAIL_FAST=false KUBERNETES_SMOKE_E2E_TIMEOUT=30m npm run test:cluster:multinode
~~~

## Service endpoint latency

The upstream v1.37 Service endpoint latency check passed on the isolated
two-node cluster. The check creates 200 Services in parallel and measures
the time until their EndpointSlices appear.

~~~sh
export KUBERNETES_SMOKE_REGISTRY_MIRROR=true
export KUBERNETES_SMOKE_E2E_FOCUS='\[sig-network\] Service endpoints latency should not be very high'
npm run test:cluster:multinode
~~~

## Upstream conformance suite

The evidence reporter scores unique v1.37 conformance specifications using
live Ginkgo JUnit reports. It uses the latest executed result for each
specification and counts unselected specifications as skipped. Reports from
focused runs can be combined for investigation. A complete certification run
provides the release evidence. The `--require-all` option also checks for one
successful live suite covering every catalogued specification.

Ginkgo timestamps can omit the time zone. The reporter uses the report file's
completion time for those files. Preserve modification times when copying
reports between machines. Reports with a time zone use their timestamp and
recorded duration.

~~~sh
npm run conformance:report -- /path/to/reports --list-remaining
npm run conformance:report -- /path/to/reports --json --require-all
python3 -m unittest discover -s scripts/tests -p test_conformance_report.py
~~~

For the upstream Kubernetes suite, use a dedicated cluster and a Sonobuoy release compatible with its Kubernetes version. Sonobuoy creates cluster resources and collects a result archive.

```sh
sonobuoy run --wait
results=$(sonobuoy retrieve)
sonobuoy results "$results"
sonobuoy delete --wait
```

See the [Sonobuoy documentation](https://sonobuoy.io/docs/main/) for configuration and the [Kubernetes conformance overview](https://kubernetes.io/blog/2023/10/05/sig-architecture-conformance-spotlight-2023/) for the upstream scope.
