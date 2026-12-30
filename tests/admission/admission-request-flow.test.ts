import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const rbac = "rbac.authorization.k8s.io";
type Reply = { status: number; body: KubernetesObject & { message?: string } };

async function withServer(run: (call: (method: string, path: string, body?: unknown, headers?: Record<string, string>) => Promise<Reply>,
  create: (plural: string, group: string, object: Record<string, unknown>) => Promise<unknown>) => Promise<void>): Promise<void> {
  const directory = await mkdtemp(join(tmpdir(), "admission-flow-"));
  const tokenAuthFile = join(directory, "tokens.csv");
  await writeFile(tokenAuthFile, 'admin,admin,admin-uid,system:masters\nlimited,limited,limited-uid,\n');
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, tokenAuthFile });
  await server.listen();
  try {
    await run(async (method, path, body, headers = {}) => {
      const response = await fetch(`http://127.0.0.1:${server.address!.port}${path}`, {
        method, headers: { authorization: "Bearer admin", ...(body === undefined ? {} : { "content-type": "application/json" }), ...headers },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
      return { status: response.status, body: await response.json() as Reply["body"] };
    }, async (plural, group, object) => {
      const resource = registry.getByPlural(plural, group)!;
      return store.create(resource, { apiVersion: resource.apiVersion, kind: resource.kind, ...object } as KubernetesObject);
    });
  } finally {
    await server.close();
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
}

const pods = "/api/v1/namespaces/default/pods";
const limitRange = (limit: Record<string, unknown>) => ({ metadata: { name: "limits", namespace: "default" }, spec: { limits: [limit] } });

test("resizing a Pod is checked against the LimitRange", async () => withServer(async (call, create) => {
  const resources = (cpu: string) => ({ requests: { cpu }, limits: { cpu } });
  const pod = (await call("POST", pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "web" },
    spec: { containers: [{ name: "web", image: "web", resources: resources("1") }] } })).body;
  await create("limitranges", "", limitRange({ type: "Container", max: { cpu: "2" } }));
  for (const [cpu, query, status] of [["3", "?dryRun=All", 403], ["3", "", 403], ["2", "", 200]] as const) {
    const resized = await call("PATCH", pods + "/web/resize" + query,
      { spec: { containers: [{ name: "web", resources: resources(cpu) }] } }, { "content-type": "application/strategic-merge-patch+json" });
    assert.equal(resized.status, status, JSON.stringify(resized.body));
  }
  assert.ok(pod.metadata.uid);
}));

test("containers added by an admission policy get the built-in defaults", async () => withServer(async (call, create) => {
  await create("limitranges", "", limitRange({ type: "Container", default: { cpu: "500m" }, defaultRequest: { cpu: "100m" } }));
  await create("mutatingadmissionpolicies", "admissionregistration.k8s.io", { metadata: { name: "sidecar" }, spec: {
    failurePolicy: "Fail", reinvocationPolicy: "Never",
    matchConstraints: { resourceRules: [{ apiGroups: [""], apiVersions: ["v1"], operations: ["CREATE"], resources: ["pods"] }] },
    mutations: [{ patchType: "JSONPatch", jsonPatch: { expression:
      '[JSONPatch{op: "add", path: "/spec/containers/-", value: Object.spec.containers{name: "sidecar", image: "sidecar"}}]' } }],
  } });
  await create("mutatingadmissionpolicybindings", "admissionregistration.k8s.io",
    { metadata: { name: "sidecar" }, spec: { policyName: "sidecar" } });
  // A dry run shows the request's own defaults, before the store adds any.
  const created = await call("POST", pods + "?dryRun=All",
    { apiVersion: "v1", kind: "Pod", metadata: { name: "web" }, spec: { containers: [{ name: "web", image: "web" }] } });
  assert.equal(created.status, 201, JSON.stringify(created.body));
  const containers = created.body.spec!.containers as Array<{ name: string; resources: unknown }>;
  assert.deepEqual(containers.map(({ name, resources }) => [name, resources]), ["web", "sidecar"].map((name) =>
    [name, { limits: { cpu: "500m" }, requests: { cpu: "100m" } }]));
}));

test("escalate limited to a name covers applying that Role but not posting it", async () => withServer(async (call, create) => {
  await create("roles", rbac, { metadata: { name: "manager", namespace: "default" }, rules: [
    { apiGroups: [rbac], resources: ["roles"], verbs: ["create", "patch"] },
    { apiGroups: [rbac], resources: ["roles"], verbs: ["escalate"], resourceNames: ["allowed"] },
  ] });
  await create("rolebindings", rbac, { metadata: { name: "manager", namespace: "default" },
    roleRef: { apiGroup: rbac, kind: "Role", name: "manager" }, subjects: [{ apiGroup: rbac, kind: "User", name: "limited" }] });
  const roles = `/apis/${rbac}/v1/namespaces/default/roles`, headers = { authorization: "Bearer limited" };
  const role = (name: string) => ({ apiVersion: rbac + "/v1", kind: "Role", metadata: { name },
    rules: [{ apiGroups: [""], resources: ["secrets"], verbs: ["get"] }] });
  const apply = (name: string) => call("PATCH", `${roles}/${name}?fieldManager=test`, role(name),
    { ...headers, "content-type": "application/apply-patch+yaml" });
  assert.equal((await call("POST", roles, role("allowed"), headers)).status, 403);
  assert.equal((await apply("other")).status, 403);
  const applied = await apply("allowed");
  assert.equal(applied.status, 201, JSON.stringify(applied.body));
}));

test("constrained impersonation covers only the permitted request", async () => withServer(async (call, create) => {
  await create("clusterroles", rbac, { metadata: { name: "impersonator" }, rules: [
    { apiGroups: ["authentication.k8s.io"], resources: ["users"], verbs: ["impersonate:user-info"], resourceNames: ["guest"] },
    { apiGroups: [""], resources: ["configmaps"], verbs: ["impersonate-on:user-info:list"] },
  ] });
  await create("clusterroles", rbac, { metadata: { name: "reader" }, rules: [{ apiGroups: [""], resources: ["configmaps", "secrets"], verbs: ["list"] }] });
  for (const [name, user] of [["impersonator", "limited"], ["reader", "guest"]]) {
    await create("clusterrolebindings", rbac, { metadata: { name }, roleRef: { apiGroup: rbac, kind: "ClusterRole", name },
      subjects: [{ apiGroup: rbac, kind: "User", name: user }] });
  }
  const asGuest = { authorization: "Bearer limited", "impersonate-user": "guest" };
  assert.equal((await call("GET", "/api/v1/configmaps", undefined, asGuest)).status, 200);
  const denied = await call("GET", "/api/v1/secrets", undefined, asGuest);
  assert.equal(denied.status, 403);
  assert.match(denied.body.message!, /User "limited" cannot impersonate-on:user-info:list resource "secrets"/);
  assert.equal((await call("GET", "/api/v1/configmaps", undefined, { ...asGuest, "impersonate-user": "other" })).status, 403);
}));

test("claims grow only when their class allows expansion", async () => withServer(async (call, create) => {
  const claims = "/api/v1/namespaces/default/persistentvolumeclaims";
  await create("storageclasses", "storage.k8s.io", { metadata: { name: "elastic" }, provisioner: "example.com/disk", allowVolumeExpansion: true });
  await create("storageclasses", "storage.k8s.io", { metadata: { name: "fixed" }, provisioner: "example.com/disk", allowVolumeExpansion: false });
  const claim = async (name: string, storageClassName: string, phase = "Bound"): Promise<void> => {
    await create("persistentvolumeclaims", "", { metadata: { name, namespace: "default" },
      spec: { accessModes: ["ReadWriteOnce"], volumeMode: "Filesystem", volumeName: "volume-" + name, storageClassName, resources: { requests: { storage: "1Gi" } } },
      status: { phase } });
  };
  await claim("elastic", "elastic");
  await claim("fixed", "fixed");
  await claim("static", "");
  await claim("pending", "elastic", "Pending");
  const grow = (name: string, storage: string, query = "") => call("PATCH", `${claims}/${name}${query}`,
    { spec: { resources: { requests: { storage } } } }, { "content-type": "application/merge-patch+json" });
  for (const name of ["fixed", "static"]) {
    const refused = await grow(name, "2Gi");
    assert.equal(refused.status, 403, JSON.stringify(refused.body));
    assert.match(refused.body.message ?? "", /the storageclass that provisions the pvc must support resize/);
    assert.equal((await grow(name, "1024Mi")).status, 200);
  }
  assert.match((await grow("pending", "2Gi")).body.message ?? "", /spec is immutable after creation except resources\.requests .* for bound claims/);
  assert.equal((await grow("elastic", "2Gi", "?dryRun=All")).status, 200);
  const grown = await grow("elastic", "2Gi");
  assert.equal(grown.status, 200, JSON.stringify(grown.body));
  assert.deepEqual(grown.body.spec?.resources, { requests: { storage: "2Gi" } });
}));

test("a LimitRange shows the container defaults that follow from its limits", async () => withServer(async (call) => {
  const created = await call("POST", "/api/v1/namespaces/default/limitranges", { apiVersion: "v1", kind: "LimitRange", metadata: { name: "limits" }, spec: { limits: [
    { type: "Container", max: { cpu: "2", memory: "1Gi" }, min: { cpu: "100m", "ephemeral-storage": "1Gi" }, default: { memory: "512Mi" } },
    { type: "Pod", max: { cpu: "4" } },
  ] } });
  assert.equal(created.status, 201, JSON.stringify(created.body));
  const [container, pod] = created.body.spec!.limits as Array<Record<string, unknown>>;
  assert.deepEqual(container!.default, { cpu: "2", memory: "512Mi" });
  assert.deepEqual(container!.defaultRequest, { cpu: "2", memory: "512Mi", "ephemeral-storage": "1Gi" });
  assert.deepEqual(pod, { type: "Pod", max: { cpu: "4" } });
}));

test("new Jobs come back with their selector and conflicting ones are rejected", async () => withServer(async (call) => {
  const jobs = "/apis/batch/v1/namespaces/default/jobs";
  const job = (metadata: Record<string, unknown>, spec: Record<string, unknown> = {}, labels?: Record<string, string>) => ({
    apiVersion: "batch/v1", kind: "Job", metadata,
    spec: { ...spec, template: { metadata: { labels }, spec: { restartPolicy: "Never", containers: [{ name: "work", image: "work" }] } } },
  });
  const created = await call("POST", jobs, job({ generateName: "work-" }, {}, { app: "work" }));
  assert.equal(created.status, 201, JSON.stringify(created.body));
  const { name, uid } = created.body.metadata;
  const template = created.body.spec!.template as { metadata: { labels: unknown } };
  assert.deepEqual(created.body.spec!.selector, { matchLabels: { "batch.kubernetes.io/controller-uid": uid } });
  assert.deepEqual(template.metadata.labels, { app: "work", "batch.kubernetes.io/controller-uid": uid,
    "batch.kubernetes.io/job-name": name, "controller-uid": uid, "job-name": name });

  // A copy of an existing Job still names that Job's Pods.
  const { selector } = created.body.spec!;
  const copied = await call("POST", jobs, job({ name: "copy" }, { selector }, template.metadata.labels as Record<string, string>));
  assert.equal(copied.status, 422);
  assert.match(copied.body.message ?? "", /spec\.template\.metadata\.labels\[job-name\]: must be 'copy'/);
  assert.equal((await call("POST", jobs, job({ name: "chosen" }, { selector: { matchLabels: { app: "x" } } }))).status, 422);
  const manual = await call("POST", jobs, job({ name: "manual" }, { manualSelector: true, selector: { matchLabels: { app: "x" } } }, { app: "x" }));
  assert.equal(manual.status, 201, JSON.stringify(manual.body));
  assert.deepEqual(manual.body.spec!.selector, { matchLabels: { app: "x" } });
}));
