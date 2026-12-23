import assert from "node:assert/strict";
import test from "node:test";
import { parse } from "yaml";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

interface Reply {
  status: number;
  text: string;
  headers: Headers;
  json: () => ReturnType<typeof JSON.parse>;
}

type Call = (method: string, path: string, body?: unknown, headers?: Record<string, string>) => Promise<Reply>;

const configMaps = "/api/v1/namespaces/default/configmaps";
const mergePatch = { "content-type": "application/merge-patch+json" };
const configMap = (name: string, metadata: Record<string, unknown> = {}) =>
  ({ apiVersion: "v1", kind: "ConfigMap", metadata: { name, ...metadata }, data: { on: "yes" } });

async function withServer(run: (call: Call, store: MemoryObjectStore, registry: ResourceRegistry) => Promise<void>): Promise<void> {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "token" });
  await server.listen();
  const call: Call = async (method, path, body, headers = {}) => {
    const response = await fetch(`http://127.0.0.1:${server.address!.port}${path}`, {
      method,
      headers: { authorization: "Bearer token", ...(body === undefined ? {} : { "content-type": "application/json" }), ...headers },
      ...(body === undefined ? {} : { body: typeof body === "string" ? body : JSON.stringify(body) }),
    });
    const text = await response.text();
    return { status: response.status, text, headers: response.headers, json: () => JSON.parse(text) as ReturnType<typeof JSON.parse> };
  };
  try {
    await run(call, store, registry);
  } finally {
    await server.close();
    await store.close();
  }
}

test("a dry-run delete requested in the body keeps the object", async () => withServer(async (call) => {
  await call("POST", configMaps, configMap("kept"));
  const options = { apiVersion: "v1", kind: "DeleteOptions", dryRun: ["All"] };
  assert.equal((await call("DELETE", configMaps + "/kept", options)).status, 200);
  assert.equal((await call("GET", configMaps + "/kept")).status, 200);
  assert.equal((await call("DELETE", configMaps, options)).status, 200);
  assert.equal((await call("GET", configMaps + "/kept")).status, 200);
  // The query still counts when the body does not mention a dry run.
  assert.equal((await call("DELETE", configMaps + "/kept?dryRun=All", { gracePeriodSeconds: 0 })).status, 200);
  assert.equal((await call("GET", configMaps + "/kept")).status, 200);
  assert.equal((await call("DELETE", configMaps + "/kept", {})).status, 200);
  assert.equal((await call("GET", configMaps + "/kept")).status, 404);
}));

test("unknown dry-run values are rejected instead of being carried out", async () => withServer(async (call) => {
  await call("POST", configMaps, configMap("safe"));
  for (const query of ["dryRun=Yes", "dryRun=", "dryRun=All&dryRun=Yes"]) {
    const created = await call("POST", configMaps + "?" + query, configMap("unwanted"));
    assert.equal(created.status, 422, created.text);
    assert.match(created.json().message, /^CreateOptions\.meta\.k8s\.io "" is invalid: dryRun: Unsupported value: .*supported values: "All"$/);
    assert.equal((await call("PUT", configMaps + "/safe?" + query, configMap("safe"))).json().details.kind, "UpdateOptions");
    assert.equal((await call("PATCH", configMaps + "/safe?" + query, {}, mergePatch)).json().details.kind, "PatchOptions");
    assert.equal((await call("DELETE", configMaps + "/safe?" + query)).json().details.kind, "DeleteOptions");
  }
  assert.equal((await call("DELETE", configMaps + "/safe", { dryRun: ["Yes"] })).status, 422);
  assert.equal((await call("DELETE", configMaps + "/safe", { dryRun: "All" })).status, 400);
  assert.equal((await call("GET", configMaps + "/unwanted")).status, 404);
  assert.equal((await call("GET", configMaps + "/safe")).status, 200);
}));

test("system namespaces and the namespace collection cannot be deleted", async () => withServer(async (call) => {
  for (const name of ["default", "kube-system", "kube-public"]) {
    for (const query of ["", "?dryRun=All"]) {
      const response = await call("DELETE", "/api/v1/namespaces/" + name + query);
      assert.equal(response.status, 403, response.text);
      assert.equal(response.json().message, `namespaces "${name}" is forbidden: this namespace may not be deleted`);
    }
    assert.equal((await call("GET", "/api/v1/namespaces/" + name)).json().status.phase, "Active");
  }
  assert.equal((await call("DELETE", "/api/v1/namespaces")).status, 405);
  const discovery = (await call("GET", "/api/v1")).json();
  const verbs = (name: string) => discovery.resources.find((resource: { name: string }) => resource.name === name).verbs as string[];
  assert.ok(!verbs("namespaces").includes("deletecollection"));
  assert.ok(verbs("configmaps").includes("deletecollection"));
}));

test("deletes answer with the deleted object or a Status that identifies it", async () => withServer(async (call) => {
  const uid = (await call("POST", configMaps, configMap("gone"))).json().metadata.uid;
  assert.deepEqual((await call("DELETE", configMaps + "/gone")).json(), {
    kind: "Status", apiVersion: "v1", metadata: {}, status: "Success", details: { name: "gone", kind: "configmaps", uid },
  });
  const accounts = "/api/v1/namespaces/default/serviceaccounts";
  await call("POST", accounts, { apiVersion: "v1", kind: "ServiceAccount", metadata: { name: "robot" } });
  const account = (await call("DELETE", accounts + "/robot")).json();
  assert.equal(account.kind, "ServiceAccount");
  assert.equal(account.metadata.name, "robot");
  const pods = "/api/v1/namespaces/default/pods";
  await call("POST", pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "web" }, spec: { nodeName: "worker", containers: [{ name: "web", image: "web" }] } });
  const preview = (await call("DELETE", pods + "/web", { dryRun: ["All"] })).json();
  assert.equal(preview.kind, "Pod");
  assert.equal(preview.metadata.deletionGracePeriodSeconds, 30);
  assert.equal((await call("GET", pods + "/web")).json().metadata.deletionTimestamp, undefined);
}));

test("Jobs and ReplicationControllers orphan their Pods unless a policy is given", async () => withServer(async (call) => {
  const template = { metadata: { labels: { app: "a" } }, spec: { restartPolicy: "Never", containers: [{ name: "a", image: "a" }] } };
  const jobs = "/apis/batch/v1/namespaces/default/jobs";
  const job = (name: string) => ({ apiVersion: "batch/v1", kind: "Job", metadata: { name }, spec: { template } });
  await call("POST", jobs, job("default-policy"));
  const orphaned = await call("DELETE", jobs + "/default-policy");
  assert.deepEqual(orphaned.json().metadata.finalizers.includes("orphan"), true);
  assert.match(orphaned.headers.get("warning") ?? "", /child pods are preserved by default when jobs are deleted/);
  await call("POST", jobs, job("background"));
  const background = await call("DELETE", jobs + "/background", { propagationPolicy: "Background" });
  assert.equal(background.headers.get("warning"), null);
  assert.ok(!(background.json().metadata.finalizers ?? []).includes("orphan"));

  const controllers = "/api/v1/namespaces/default/replicationcontrollers";
  await call("POST", controllers, { apiVersion: "v1", kind: "ReplicationController", metadata: { name: "rc" },
    spec: { replicas: 0, selector: { app: "a" }, template: { ...template, spec: { ...template.spec, restartPolicy: "Always" } } } });
  assert.deepEqual((await call("DELETE", controllers + "/rc")).json().metadata.finalizers, ["orphan"]);
}));

test("a later delete can change the propagation policy and release the object", async () => withServer(async (call) => {
  await call("POST", configMaps, configMap("owner"));
  const foreground = await call("DELETE", configMaps + "/owner", { propagationPolicy: "Foreground" });
  assert.deepEqual(foreground.json().metadata.finalizers, ["foregroundDeletion"]);
  assert.equal(foreground.json().metadata.deletionGracePeriodSeconds, 0);
  const unchanged = await call("DELETE", configMaps + "/owner");
  assert.deepEqual(unchanged.json().metadata.finalizers, ["foregroundDeletion"]);
  assert.equal(unchanged.json().metadata.deletionTimestamp, foreground.json().metadata.deletionTimestamp);
  assert.equal((await call("DELETE", configMaps + "/owner", { propagationPolicy: "Background" })).json().status, "Success");
  assert.equal((await call("GET", configMaps + "/owner")).status, 404);
}));

test("DeleteOptions are checked before the object is looked up", async () => withServer(async (call) => {
  for (const [body, status] of [
    ["{", 400], [configMap("missing"), 400], [{ propagationPolicy: 1 }, 400], [{ gracePeriodSeconds: "5" }, 400],
    [{ propagationPolicy: "Sideways" }, 422], [{ propagationPolicy: "Orphan", orphanDependents: true }, 422],
    [{ apiVersion: "v1", kind: "DeleteOptions" }, 404],
  ] as const) assert.equal((await call("DELETE", configMaps + "/missing", body)).status, status, JSON.stringify(body));
  assert.equal((await call("DELETE", configMaps + "/missing", "{}", { "content-type": "text/plain" })).status, 415);
  const pods = "/api/v1/namespaces/default/pods";
  await call("POST", pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "web" }, spec: { nodeName: "worker", containers: [{ name: "web", image: "web" }] } });
  assert.equal((await call("DELETE", pods + "/web", { gracePeriodSeconds: -1 })).json().metadata.deletionGracePeriodSeconds, 1);
}));

test("updates cannot replace a different object or change system metadata", async () => withServer(async (call) => {
  const uid = (await call("POST", configMaps, configMap("fixed"))).json().metadata.uid;
  const replaced = await call("PUT", configMaps + "/fixed", configMap("fixed", { uid: "other" }));
  assert.equal(replaced.status, 409);
  assert.equal(replaced.json().message, 'Operation cannot be fulfilled on configmaps "fixed": ' +
    `Precondition failed: UID in precondition: other, UID in object meta: ${uid}`);
  assert.equal((await call("PUT", configMaps + "/fixed", configMap("fixed", { uid }))).status, 200);
  for (const metadata of [{ uid: "other" }, { deletionTimestamp: "2026-01-01T00:00:00Z" }, { deletionGracePeriodSeconds: 5 }]) {
    const patched = await call("PATCH", configMaps + "/fixed", { metadata }, mergePatch);
    assert.equal(patched.status, 422, patched.text);
    assert.match(patched.json().message, /field is immutable/);
  }
  const applied = await call("PATCH", configMaps + "/absent?fieldManager=test", configMap("absent", { uid: "other" }),
    { "content-type": "application/apply-patch+yaml" });
  assert.equal(applied.status, 409);
  assert.match(applied.json().message, /uid mismatch: the provided object specified uid other, and no existing object was found/);
  const created = await call("POST", configMaps, configMap("versioned", { resourceVersion: "5" }));
  assert.equal(created.status, 500);
  assert.equal(created.json().message, "resourceVersion should not be set on objects to be created");
}));

test("a PUT creates a missing object only for kinds that allow it", async () => withServer(async (call) => {
  const leases = "/apis/coordination.k8s.io/v1/namespaces/default/leases";
  const lease = (metadata: Record<string, unknown> = {}) => ({ apiVersion: "coordination.k8s.io/v1", kind: "Lease",
    metadata: { name: "lock", ...metadata }, spec: { holderIdentity: "one" } });
  assert.equal((await call("PUT", leases + "/lock?dryRun=All", lease())).status, 201);
  assert.equal((await call("GET", leases + "/lock")).status, 404);
  assert.equal((await call("PUT", leases + "/lock", lease({ uid: "other" }))).status, 409);
  assert.equal((await call("PUT", leases + "/other", lease())).status, 400);
  const created = await call("PUT", leases + "/lock", lease({ resourceVersion: "7" }));
  assert.equal(created.status, 201, created.text);
  assert.equal(created.json().metadata.managedFields[0].operation, "Update");
  assert.equal((await call("PUT", leases + "/lock", created.json())).status, 200);
  const unversioned = await call("PUT", leases + "/lock", lease());
  assert.equal(unversioned.status, 422);
  assert.equal(unversioned.json().message,
    'Lease.coordination.k8s.io "lock" is invalid: metadata.resourceVersion: Invalid value: 0: must be specified for an update');
  assert.equal((await call("PUT", configMaps + "/absent", configMap("absent"))).status, 404);
  assert.equal((await call("PUT", "/apis/rbac.authorization.k8s.io/v1/clusterroles/reader",
    { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole", metadata: { name: "reader" }, rules: [] })).status, 201);
}));

test("write options reject bad managers, forced ordinary patches and writes to collections", async () => withServer(async (call) => {
  await call("POST", configMaps, configMap("a"));
  for (const [method, path, headers, status, message] of [
    ["POST", configMaps + "?fieldManager=" + "x".repeat(129), {}, 422, /fieldManager: Too long/],
    ["POST", configMaps + "?fieldManager=%07", {}, 422, /fieldManager: Invalid value/],
    ["POST", configMaps + "?fieldValidation=Maybe", {}, 422, /fieldValidation: Unsupported value: "Maybe"/],
    ["PATCH", configMaps + "/a?force=true", mergePatch, 422, /force: Forbidden: may not be specified for non-apply patch/],
    ["PATCH", configMaps + "/a?dryRun=x&force=true", mergePatch, 422, /invalid: \[force: .*, dryRun: .*\]$/],
    ["PATCH", configMaps + "/a", { "content-type": "application/apply-patch+yaml" }, 422, /fieldManager: Required value/],
    ["PUT", configMaps, {}, 405, /collections/],
    ["PATCH", configMaps, mergePatch, 405, /collections/],
  ] as const) {
    const response = await call(method, path, configMap("b"), headers);
    assert.equal(response.status, status, response.text);
    assert.match(response.json().message, message);
  }
  const longAgent = await call("POST", configMaps, configMap("agent"), { "user-agent": "é".repeat(100) + "/v1" });
  assert.equal(longAgent.status, 201, longAgent.text);
  assert.ok(Buffer.byteLength(longAgent.json().metadata.managedFields[0].manager) <= 128);
}));

test("bodies need a Kubernetes media type", async () => withServer(async (call) => {
  for (const type of ["text/plain", "application/x-www-form-urlencoded", "multipart/form-data"]) {
    const response = await call("POST", configMaps, configMap("form"), { "content-type": type });
    assert.equal(response.status, 415, response.text);
    assert.equal(response.json().reason, "UnsupportedMediaType");
  }
  assert.equal((await call("GET", configMaps + "/form")).status, 404);
  assert.equal((await call("POST", configMaps, configMap("json"), { "content-type": "Application/JSON; charset=utf-8" })).status, 201);
  assert.equal((await call("POST", configMaps, "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: yaml}\n", { "content-type": "application/yaml" })).status, 201);
}));

test("responses honor Accept with YAML and reject unavailable types", async () => withServer(async (call) => {
  await call("POST", configMaps, configMap("yaml"));
  const object = await call("GET", configMaps + "/yaml", undefined, { accept: "application/yaml" });
  assert.equal(object.headers.get("content-type"), "application/yaml");
  // Go clients read an unquoted yes or on as a boolean.
  assert.match(object.text, /"on": "yes"/);
  assert.deepEqual((parse(object.text) as KubernetesObject).data, { on: "yes" });
  const list = await call("GET", configMaps, undefined, { accept: "application/yaml" });
  assert.equal((parse(list.text) as { kind: string }).kind, "ConfigMapList");
  const missing = await call("GET", configMaps + "/none", undefined, { accept: "application/yaml" });
  assert.equal(missing.status, 404);
  assert.equal((parse(missing.text) as { reason: string }).reason, "NotFound");
  for (const accept of ["application/xml", "text/html"]) {
    assert.equal((await call("GET", configMaps, undefined, { accept })).status, 406);
    assert.equal((await call("DELETE", configMaps + "/yaml", undefined, { accept })).status, 406);
  }
  assert.equal((await call("GET", configMaps + "?watch=true", undefined, { accept: "application/yaml" })).status, 406);
  assert.equal((await call("GET", configMaps + "/yaml?watch=true")).json().kind, "ConfigMap");
  assert.match((await call("GET", configMaps, undefined, { accept: "text/html, */*;q=0.1" })).headers.get("content-type")!, /application\/json/);
}));

test("errors name the plural resource and group", async () => withServer(async (call) => {
  const deployments = "/apis/apps/v1/namespaces/default/deployments";
  const deployment = { apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "web" }, spec: {
    selector: { matchLabels: { app: "web" } }, template: { metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "web", image: "web" }] } } } };
  const missing = (await call("GET", deployments + "/web")).json();
  assert.equal(missing.message, 'deployments.apps "web" not found');
  assert.deepEqual(missing.details, { name: "web", group: "apps", kind: "deployments" });
  const created = (await call("POST", deployments, deployment)).json();
  assert.equal((await call("POST", deployments, deployment)).json().message, 'deployments.apps "web" already exists');
  const invalid = (await call("POST", deployments, { ...deployment, metadata: { name: "Bad_Name" } })).json();
  assert.match(invalid.message, /^Deployment\.apps "Bad_Name" is invalid: /);
  assert.equal(invalid.details.group, "apps");
  assert.equal(invalid.details.kind, "Deployment");
  const stale = await call("PUT", deployments + "/web", { ...created, metadata: { ...created.metadata, resourceVersion: "1" } });
  assert.equal(stale.json().message, 'Operation cannot be fulfilled on deployments.apps "web": ' +
    "the object has been modified; please apply your changes to the latest version and try again");
  const absent = (await call("POST", "/api/v1/namespaces/absent/configmaps", configMap("a"))).json();
  assert.equal(absent.message, 'namespaces "absent" not found');
  assert.equal(absent.details.kind, "namespaces");
}));

test("apply conflicts name each manager and the fields it owns", async () => withServer(async (call) => {
  const deployments = "/apis/apps/v1/namespaces/default/deployments";
  const manifest = (replicas: number, image: string) => ({ apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "web" }, spec: {
    replicas, selector: { matchLabels: { app: "web" } },
    template: { metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "web", image }] } } } });
  const apply = (manager: string, body: unknown) => call("PATCH", deployments + "/web?fieldManager=" + manager, body,
    { "content-type": "application/apply-patch+yaml" });
  await apply("deployer", manifest(1, "web:1"));
  const single = await apply("other", manifest(2, "web:1"));
  assert.equal(single.status, 409);
  assert.equal(single.json().message, 'Apply failed with 1 conflict: conflict with "deployer": .spec.replicas');
  await call("PATCH", deployments + "/web?fieldManager=scaler", { spec: { replicas: 5 } }, mergePatch);
  const several = (await apply("other", manifest(2, "web:2"))).json();
  assert.match(several.message, new RegExp('^Apply failed with 2 conflicts: conflicts with "deployer":\\n' +
    '- \\.spec\\.template\\.spec\\.containers\\[name="web"\\]\\.image\\n' +
    'conflicts with "scaler" using apps/v1 at \\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\dZ:\\n- \\.spec\\.replicas$'));
  assert.deepEqual(several.details.causes.map((cause: { field: string }) => cause.field),
    ['.spec.template.spec.containers[name="web"].image', ".spec.replicas"]);
}));

test("health endpoints list, select and exclude checks", async () => withServer(async (call) => {
  assert.equal((await call("GET", "/readyz?verbose")).text, "[+]ping ok\n[+]shutdown ok\n[+]etcd ok\nreadyz check passed\n");
  assert.equal((await call("GET", "/readyz?verbose&exclude=etcd&exclude=other")).text,
    '[+]ping ok\n[+]shutdown ok\n[+]etcd excluded: ok\nwarn: some health checks cannot be excluded: no matches for "other"\nreadyz check passed\n');
  assert.equal((await call("GET", "/livez/ping")).text, "ok\n");
  assert.equal((await call("GET", "/livez/etcd")).status, 404);
  const paths = (await call("GET", "/")).json().paths as string[];
  for (const path of ["/api/v1", "/apis/apps/v1", "/readyz/etcd", "/version"]) assert.ok(paths.includes(path), path);
}));

test("a failing readiness check is listed without its reason", async () => withServer(async (call, store) => {
  store.currentRevision = async () => { throw new Error("secret backend address"); };
  const listed = await call("GET", "/readyz?verbose");
  assert.equal(listed.status, 503);
  assert.match(listed.text, /\[-\]etcd failed: reason withheld\nreadyz check failed\n$/);
  assert.equal((await call("GET", "/readyz")).status, 503);
  assert.equal((await call("GET", "/readyz?exclude=etcd")).status, 200);
}));
