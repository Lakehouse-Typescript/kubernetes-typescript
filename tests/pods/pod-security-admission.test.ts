import assert from "node:assert/strict";
import test from "node:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { PodSecurityAdmission, readPodSecurityConfiguration, validatePodSecurityConfiguration } from "../../src/cluster/pod-security-admission.js";
import { evaluatePodSecurity, podSecurityPolicy, significantPodUpdate } from "../../src/cluster/pod-security-policy.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

function pod(spec: Record<string, unknown> = {}, annotations?: Record<string, string>): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "example", namespace: "default", ...(annotations ? { annotations } : {}) },
    spec: { containers: [{ name: "app", image: "example:v1" }], ...spec } };
}

function safePod(): KubernetesObject {
  return pod({ securityContext: { runAsNonRoot: true, seccompProfile: { type: "RuntimeDefault" } },
    containers: [{ name: "app", image: "example:v1", securityContext: {
      allowPrivilegeEscalation: false, capabilities: { drop: ["ALL"] },
    } }] });
}

const reasons = (object: KubernetesObject, level: "baseline" | "restricted", version = "latest"): string[] =>
  evaluatePodSecurity(object, level, version).map((violation) => violation.reason);

test("policy decisions match upstream v1.37 fixtures across versions", () => {
  const fixture = JSON.parse(readFileSync(new URL("../fixtures/pod-security-v1.37.json", import.meta.url), "utf8")) as {
    source: string;
    versions: string[];
    cases: Array<{ pod: KubernetesObject; denied: Record<"baseline" | "restricted", string[]> }>;
  };
  assert.equal(fixture.source, "k8s.io/pod-security-admission v0.37.0");
  for (const [index, item] of fixture.cases.entries()) {
    for (const level of ["baseline", "restricted"] as const) {
      for (const version of fixture.versions) {
        assert.equal(evaluatePodSecurity(item.pod, level, version).length > 0, item.denied[level].includes(version),
          `fixture ${index}, ${level}, ${version}`);
      }
    }
  }
});

test("baseline and restricted policies check all container types and pod settings", () => {
  assert.deepEqual(reasons(pod(), "baseline"), []);
  assert.deepEqual(reasons(safePod(), "restricted"), []);
  const unsafe = pod({ hostNetwork: true, volumes: [{ name: "host", hostPath: { path: "/" } }],
    initContainers: [{ name: "init", securityContext: { privileged: true } }],
    ephemeralContainers: [{ name: "debug", securityContext: { capabilities: { add: ["SYS_ADMIN"] } } }] },
  { "container.apparmor.security.beta.kubernetes.io/app": "unconfined" });
  const baseline = reasons(unsafe, "baseline");
  for (const reason of ["host namespaces", "hostPath volumes", "privileged", "non-default capabilities", "forbidden AppArmor profile"]) {
    assert.ok(baseline.includes(reason), reason);
  }
  const restricted = reasons(unsafe, "restricted");
  for (const reason of ["restricted volume types", "unrestricted capabilities", "allowPrivilegeEscalation != false", "runAsNonRoot != true", "seccompProfile"]) {
    assert.ok(restricted.includes(reason), reason);
  }
  assert.deepEqual(evaluatePodSecurity(unsafe, "privileged"), []);
});

test("policy versions preserve Windows, user namespace and sysctl rules", () => {
  const windows = pod({ os: { name: "windows" } });
  assert.deepEqual(reasons(windows, "restricted", "v1.25"), ["runAsNonRoot != true"]);
  assert.ok(reasons(windows, "restricted", "v1.24").includes("unrestricted capabilities"));
  const userns = pod({ hostUsers: false, containers: [{ name: "app", securityContext: { procMount: "Unmasked", runAsUser: 0 } }] });
  assert.deepEqual(reasons(userns, "baseline", "v1.35"), []);
  assert.ok(reasons(userns, "baseline", "v1.34").includes("procMount"));
  assert.ok(reasons(userns, "restricted", "v1.35").includes("procMount"));
  assert.ok(!reasons(userns, "restricted", "v1.35").includes("runAsUser=0"));
  const sysctl = pod({ securityContext: { sysctls: [{ name: "net.ipv4.tcp_notsent_lowat", value: "1" }] } });
  assert.ok(reasons(sysctl, "baseline", "v1.36").includes("forbidden sysctls"));
  assert.deepEqual(reasons(sysctl, "baseline", "v1.37"), []);
  const legacyAnnotation = pod({}, { "container.seccomp.security.alpha.kubernetes.io/unused": "unconfined" });
  assert.deepEqual(reasons(legacyAnnotation, "baseline", "v1.18"), []);
  const multiple = pod({ securityContext: { runAsNonRoot: false, seccompProfile: { type: "Unconfined" } } });
  assert.equal(reasons(multiple, "restricted", "v1.30").filter((reason) => reason === "runAsNonRoot != true").length, 1);
  assert.equal(reasons(multiple, "restricted", "v1.30").filter((reason) => reason === "seccompProfile").length, 1);
  const probe = pod({ containers: [{ name: "app", livenessProbe: { httpGet: { host: "example.org" } } }] });
  assert.deepEqual(reasons(probe, "baseline", "v1.33"), []);
  assert.ok(reasons(probe, "baseline", "v1.34").includes("probe or lifecycle host"));
});

test("policy labels, defaults and significant updates follow admission semantics", () => {
  const policy = podSecurityPolicy({ "pod-security.kubernetes.io/enforce": "restricted", "pod-security.kubernetes.io/enforce-version": "v1.30" });
  assert.deepEqual(policy.policy.warn, { level: "restricted", version: "v1.30" });
  assert.deepEqual(policy.errors, []);
  assert.equal(podSecurityPolicy({ "pod-security.kubernetes.io/enforce": "invalid" }).policy.enforce.level, "restricted");
  assert.equal(podSecurityPolicy({ "pod-security.kubernetes.io/warn-version": "v1.01" }).errors.length, 1);
  const original = pod();
  assert.equal(significantPodUpdate({ ...original, status: { phase: "Running" } }, original), false);
  assert.equal(significantPodUpdate(pod({ containers: [{ name: "app", image: "example:v2" }] }), original), true);
  assert.equal(significantPodUpdate(pod({ ephemeralContainers: [{ name: "debug", image: "debug" }] }), original), true);
});

test("configuration validates defaults and reads the Kubernetes configuration format", async () => {
  const dir = await mkdtemp(join(tmpdir(), "pod-security-"));
  try {
    const file = join(dir, "config.yaml");
    await writeFile(file, "apiVersion: pod-security.admission.config.k8s.io/v1\nkind: PodSecurityConfiguration\ndefaults:\n  enforce: baseline\n  enforce-version: latest\nexemptions:\n  namespaces: [trusted]\n");
    assert.equal(readPodSecurityConfiguration(file).defaults?.enforce, "baseline");
    assert.throws(() => validatePodSecurityConfiguration({ defaults: { enforce: "invalid" } }));
    assert.throws(() => validatePodSecurityConfiguration({ exemptions: { usernames: [42] } }));
    assert.throws(() => validatePodSecurityConfiguration({ exemptions: { namespaces: ["Invalid"] } }));
    assert.throws(() => validatePodSecurityConfiguration({ exemptions: { runtimeClasses: ["same", "same"] } }));
    assert.deepEqual(validatePodSecurityConfiguration({ defaults: { enforce: "", "enforce-version": "" } }).defaults, {});
  } finally { await rm(dir, { recursive: true, force: true }); }
});

test("admission evaluates templates, exemptions, audit annotations and namespace changes", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const ns = registry.getByPlural("namespaces")!;
  const pods = registry.getByPlural("pods")!;
  const deployments = registry.getByPlural("deployments", "apps")!;
  const namespace: KubernetesObject = { apiVersion: "v1", kind: "Namespace", metadata: { name: "default",
    labels: { "pod-security.kubernetes.io/enforce": "restricted", "pod-security.kubernetes.io/audit": "baseline" } } };
  await store.create(ns, namespace);
  const admission = new PodSecurityAdmission(store, registry, { exemptions: { usernames: ["trusted"], runtimeClasses: ["sandbox"] } });
  await assert.rejects(admission.admit(pods, pod()), (error: unknown) => error instanceof ApiError && error.reason === "Forbidden");
  assert.deepEqual((await admission.admit(pods, pod(), undefined, "trusted")).warnings, []);
  await admission.admit(pods, pod({ runtimeClassName: "sandbox" }));
  const annotations: Record<string, string> = {};
  const template = { apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "d", namespace: "default" },
    spec: { template: { metadata: {}, spec: pod().spec } } };
  const result = await admission.admit(deployments, template, undefined, "user", undefined, (key, value) => { annotations[key] = value; });
  assert.match(result.warnings[0] ?? "", /restricted/);
  assert.deepEqual(annotations, {});
  const auditNamespace = { ...namespace, metadata: { name: "default", labels: { "pod-security.kubernetes.io/audit": "restricted" } } };
  const current = (await store.get(ns, undefined, "default"))!;
  await admission.admit(ns, auditNamespace, current);
  await store.update(ns, auditNamespace, current.metadata.resourceVersion);
  const audited = await admission.admit(pods, pod(), undefined, "user");
  assert.match(audited.annotations["pod-security.kubernetes.io/audit-violations"] ?? "", /restricted/);
  await store.create(pods, pod());
  const tightened = await admission.admit(ns, namespace, (await store.get(ns, undefined, "default"))!);
  assert.match(tightened.warnings.join(" "), /existing pods in namespace/);
  await assert.rejects(admission.admit(ns, { ...namespace, metadata: { name: "bad", labels: { "pod-security.kubernetes.io/enforce": "bad" } } }),
    (error: unknown) => error instanceof ApiError && error.reason === "Invalid");
});

test("API enforces namespace policies and controller writes use the same admission", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token",
    podSecurityConfiguration: { exemptions: { usernames: ["exempt-user"] } } });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  const base = "http://127.0.0.1:" + address.port;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const post = (path: string, body: unknown, extra: Record<string, string> = {}) =>
    fetch(base + path, { method: "POST", headers: { ...headers, ...extra }, body: JSON.stringify(body) });
  try {
    const created = await post("/api/v1/namespaces", { apiVersion: "v1", kind: "Namespace",
      metadata: { name: "secure", labels: { "pod-security.kubernetes.io/enforce": "restricted" } } });
    assert.equal(created.status, 201, await created.text());
    const unsafe = { ...pod(), metadata: { name: "unsafe", namespace: "secure" } };
    const denied = await post("/api/v1/namespaces/secure/pods", unsafe);
    assert.equal(denied.status, 403, await denied.text());
    const allowed = await post("/api/v1/namespaces/secure/pods", { ...safePod(), metadata: { name: "safe", namespace: "secure" } });
    assert.equal(allowed.status, 201, await allowed.text());
    const exempt = await post("/api/v1/namespaces/secure/pods", unsafe, { "impersonate-user": "exempt-user", "impersonate-group": "system:masters" });
    assert.equal(exempt.status, 201, await exempt.text());
    const pods = server.registry.getByPlural("pods")!;
    await assert.rejects(server.controllerStore.create(pods, { ...pod(), metadata: { name: "controller", namespace: "secure" } }),
      (error: unknown) => error instanceof ApiError && error.reason === "Forbidden");
  } finally { await server.close(); }
});

test("API returns Pod Security warnings for updates admitted under warn policy", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  const base = "http://127.0.0.1:" + address.port;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const namespace = await fetch(base + "/api/v1/namespaces", { method: "POST", headers, body: JSON.stringify({
      apiVersion: "v1", kind: "Namespace", metadata: { name: "warning-only",
        labels: { "pod-security.kubernetes.io/warn": "restricted" } },
    }) });
    assert.equal(namespace.status, 201, await namespace.clone().text());
    const created = await fetch(base + "/api/v1/namespaces/warning-only/pods", { method: "POST", headers,
      body: JSON.stringify({ ...pod({ containers: [{ name: "app", image: "example:v1", securityContext: { privileged: true } }] }),
        metadata: { name: "example", namespace: "warning-only" } }) });
    assert.equal(created.status, 201, await created.clone().text());

    const candidate = await created.json() as KubernetesObject;
    const containers = candidate.spec?.containers as Array<Record<string, unknown>>;
    containers[0]!.image = "example:v2";
    const updated = await fetch(base + "/api/v1/namespaces/warning-only/pods/example", { method: "PUT", headers,
      body: JSON.stringify(candidate) });
    assert.equal(updated.status, 200, await updated.clone().text());
    assert.match(updated.headers.get("warning") ?? "", /privileged/);
  } finally { await server.close(); }
});
