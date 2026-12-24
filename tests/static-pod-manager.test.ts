import assert from "node:assert/strict";
import { mkdtemp, mkdir, rm, symlink, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { KubernetesApiError, type KubernetesApiClient } from "../src/node/kubernetes-api-client.js";
import type { PodRuntimeReconciler } from "../src/node/pod-runtime-reconciler.js";
import { StaticPodManager } from "../src/node/static-pod-manager.js";

const hashAnnotation = "kubernetes.io/config.hash";
const mirrorAnnotation = "kubernetes.io/config.mirror";
const sourceAnnotation = "kubernetes.io/config.source";
const signal = new AbortController().signal;

function manifest(name: string, spec: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "system", labels: { app: name } },
    spec: { containers: [{ name: "app", image: "example/app" }], ...spec } };
}

function fixture() {
  const mirrors = new Map<string, KubernetesObject>();
  const reconciled: KubernetesObject[] = [];
  const terminated: string[] = [];
  const deletions: Array<{ path: string; uid?: string }> = [];
  let sequence = 0;
  const api = {
    async list(path: string) {
      const url = new URL(path, "http://localhost");
      const selector = new URLSearchParams((url.searchParams.get("fieldSelector") ?? "").replaceAll(",", "&"));
      assert.equal(selector.get("spec.nodeName"), "worker");
      const key = `${url.pathname.split("/")[4]}/${selector.get("metadata.name")}`;
      const mirror = mirrors.get(key);
      return { items: mirror === undefined ? [] : [structuredClone(mirror)] };
    },
    async get(path: string) {
      assert.equal(path, "/api/v1/nodes/worker");
      return { metadata: { name: "worker", uid: "node-uid" } };
    },
    async create(_path: string, pod: KubernetesObject) {
      const key = `${pod.metadata.namespace}/${pod.metadata.name}`;
      if (mirrors.has(key)) throw new KubernetesApiError(409, "Conflict", "already exists");
      const mirror = structuredClone(pod);
      mirror.metadata.uid = `mirror-${++sequence}`;
      mirror.metadata.resourceVersion = String(sequence);
      mirror.status = { phase: "Running" };
      mirrors.set(key, mirror);
      return structuredClone(mirror);
    },
    async delete(path: string, options: { preconditions?: { uid?: string } }) {
      const parts = path.split("/");
      const key = `${parts[4]}/${parts[6]}`;
      const mirror = mirrors.get(key);
      if (mirror === undefined) throw new KubernetesApiError(404, "NotFound", "missing");
      if (options.preconditions?.uid !== undefined && options.preconditions.uid !== mirror.metadata.uid) {
        throw new KubernetesApiError(409, "Conflict", "UID changed");
      }
      deletions.push({ path, uid: options.preconditions?.uid });
      mirrors.delete(key);
    },
  } as unknown as KubernetesApiClient;
  const runtime = {
    async reconcile(pod: KubernetesObject) { reconciled.push(structuredClone(pod)); },
    async stopPod(uid: string) { terminated.push(uid); },
  } as unknown as PodRuntimeReconciler;
  return { api, runtime, mirrors, reconciled, terminated, deletions };
}

test("static Pod synchronization repeats and stops promptly when cancelled", async () => {
  const directory = await mkdtemp(join(tmpdir(), "static-pod-loop-"));
  const state = fixture(), controller = new AbortController();
  const reconcile = state.runtime.reconcile.bind(state.runtime);
  let calls = 0;
  Object.assign(state.runtime, { async reconcile(pod: KubernetesObject, signal: AbortSignal) {
    await reconcile(pod, signal);
    if (++calls === 3) controller.abort();
  } });
  const manager = new StaticPodManager(state.api, state.runtime, {
    nodeName: "worker", manifestPath: join(directory, "pod.json"), syncIntervalMs: 1,
  });
  try {
    await writeFile(join(directory, "pod.json"), JSON.stringify(manifest("web")));
    await manager.run(controller.signal);
    assert.ok(calls >= 3);
    assert.equal(manager.getPods()[0]?.metadata.name, "web-worker");
    assert.equal(state.mirrors.size, 1);
  } finally {
    controller.abort();
    await rm(directory, { recursive: true, force: true });
  }
});

test("file static Pods retain identity and replace their mirrors when the manifest changes", async () => {
  const directory = await mkdtemp(join(tmpdir(), "static-pods-"));
  const file = join(directory, "app.yaml");
  const state = fixture();
  const manager = new StaticPodManager(state.api, state.runtime, { nodeName: "worker", manifestPath: directory });
  try {
    await mkdir(join(directory, "nested"));
    await writeFile(join(directory, ".ignored"), "invalid: [");
    await writeFile(file, JSON.stringify(manifest("web", { tolerations: [{ operator: "Exists", effect: "NoExecute" }] })));
    await symlink(file, join(directory, ".hidden-link"));
    await manager.sync(signal);
    const initial = manager.getPods()[0];
    assert.ok(initial?.metadata.uid);
    assert.equal(initial.metadata.name, "web-worker");
    assert.equal(initial.metadata.annotations?.[sourceAnnotation], "file");
    assert.equal(initial.metadata.annotations?.[mirrorAnnotation], undefined);
    assert.deepEqual(initial.spec?.tolerations, [{ operator: "Exists", effect: "NoExecute" }]);
    const mirror = state.mirrors.get("system/web-worker");
    assert.equal(mirror?.metadata.annotations?.[mirrorAnnotation], initial.metadata.annotations?.[hashAnnotation]);
    assert.deepEqual(mirror?.metadata.ownerReferences, [{ apiVersion: "v1", kind: "Node", name: "worker", uid: "node-uid", controller: true }]);
    assert.equal(initial.metadata.resourceVersion, "1");
    assert.equal(initial.status?.phase, "Running");
    await manager.sync(signal);
    assert.equal(manager.getPods()[0]?.metadata.uid, initial.metadata.uid);
    assert.equal(state.deletions.length, 0);

    await writeFile(file, JSON.stringify(manifest("web", { containers: [{ name: "app", image: "example/app:v2" }] })));
    await manager.sync(signal);
    const replacement = manager.getPods()[0];
    assert.ok(replacement?.metadata.uid);
    assert.notEqual(replacement.metadata.uid, initial.metadata.uid);
    assert.deepEqual(state.terminated, [initial.metadata.uid]);
    assert.equal(state.deletions[0]?.uid, "mirror-1");
    assert.equal(state.mirrors.get("system/web-worker")?.metadata.uid, "mirror-2");

    await rm(file);
    await manager.sync(signal);
    assert.deepEqual(manager.getPods(), []);
    assert.deepEqual(state.terminated, [initial.metadata.uid, replacement.metadata.uid]);
    assert.equal(state.mirrors.size, 0);
    assert.equal(state.deletions[1]?.uid, "mirror-2");
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("static Pod sources accept lists and preserve HTTP source settings", async () => {
  let authorization: string | undefined;
  let status = 200;
  const server = createServer((request, response) => {
    authorization = request.headers.authorization;
    response.writeHead(status, { "content-type": "application/json" });
    response.end(JSON.stringify({ apiVersion: "v1", kind: "PodList", items: [
      { metadata: { name: "remote" }, spec: { containers: [{ name: "app", image: "example/app" }] } },
    ] }));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  const state = fixture();
  const options = { nodeName: "worker", manifestUrl: `http://127.0.0.1:${address.port}/pods`, manifestUrlHeaders: { authorization: "Bearer source" } };
  const manager = new StaticPodManager(state.api, state.runtime, options);
  try {
    await manager.sync(signal);
    assert.equal(authorization, "Bearer source");
    const pod = manager.getPods()[0];
    assert.equal(pod?.metadata.name, "remote-worker");
    assert.equal(pod?.metadata.namespace, "default");
    assert.equal(pod?.metadata.annotations?.[sourceAnnotation], "http");
    assert.equal(pod?.spec?.tolerations, undefined);
    status = 503;
    const internal = manager as unknown as { syncOnce(signal: AbortSignal): Promise<void> };
    await assert.rejects(internal.syncOnce(signal), /HTTP 503/);
    assert.equal(manager.getPods()[0]?.metadata.uid, pod?.metadata.uid);
    assert.throws(() => new StaticPodManager(state.api, state.runtime, { nodeName: "worker", manifestUrl: "file:///pods" }), /HTTP or HTTPS/);
    assert.throws(() => new StaticPodManager(state.api, state.runtime, { nodeName: "worker", syncIntervalMs: 0 }), /positive integer/);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});

test("invalid static manifests leave the running Pod untouched", async () => {
  const directory = await mkdtemp(join(tmpdir(), "static-pod-validation-"));
  const file = join(directory, "pod.json");
  const state = fixture();
  const manager = new StaticPodManager(state.api, state.runtime, { nodeName: "worker", manifestPath: file });
  const internal = manager as unknown as { syncOnce(signal: AbortSignal): Promise<void> };
  try {
    await writeFile(file, JSON.stringify(manifest("web")));
    await internal.syncOnce(signal);
    const uid = manager.getPods()[0]?.metadata.uid;
    const invalid: Array<[unknown, RegExp]> = [
      [{ apiVersion: "v1", kind: "ConfigMap" }, /Pod or PodList/],
      [{ apiVersion: "v2", kind: "Pod", metadata: { name: "web" } }, /apiVersion v1/],
      [{ apiVersion: "v1", kind: "Pod", metadata: {} }, /metadata.name/],
      [manifest("Invalid_Name"), /DNS subdomain/],
      [manifest("web", { serviceAccountName: "app" }), /serviceAccountName/],
      [manifest("web", { serviceAccount: "legacy" }), /serviceAccount/],
      [manifest("web", { imagePullSecrets: [{ name: "secret" }] }), /imagePullSecrets/],
      [manifest("web", { initContainers: [{ envFrom: [{ configMapRef: { name: "config" } }] }] }), /initContainers\[0\].envFrom/],
      [manifest("web", { ephemeralContainers: [{ env: [{ valueFrom: { secretKeyRef: {} } }] }] }), /ephemeralContainers\[0\].env/],
      [manifest("web", { volumes: [{ persistentVolumeClaim: { claimName: "claim" } }] }), /persistentVolumeClaim/],
      [manifest("web", { volumes: [{ projected: { sources: [{ serviceAccountToken: { path: "token" } }] } }] }), /serviceAccountToken/],
      [{ apiVersion: "v1", kind: "PodList", items: [manifest("web"), manifest("web")] }, /more than once/],
    ];
    for (const [value, error] of invalid) {
      await writeFile(file, JSON.stringify(value));
      await assert.rejects(internal.syncOnce(signal), error);
      assert.equal(manager.getPods()[0]?.metadata.uid, uid);
    }
    await writeFile(file, "kind: Pod\nkind: Pod\n");
    await assert.rejects(internal.syncOnce(signal), /key "kind" already set in map/);
    assert.deepEqual(state.terminated, []);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("static Pod sync retains state while reporting recoverable runtime and mirror failures", async () => {
  const directory = await mkdtemp(join(tmpdir(), "static-pod-recovery-"));
  const file = join(directory, "pod.json"), state = fixture();
  const manager = new StaticPodManager(state.api, state.runtime, { nodeName: "worker", manifestPath: file });
  const errors: unknown[][] = [];
  const reportError = console.error;
  console.error = (...values: unknown[]) => { errors.push(values); };
  try {
    await writeFile(file, JSON.stringify(manifest("web")));
    Object.assign(state.runtime, { async reconcile() { throw new Error("runtime unavailable"); } });
    Object.assign(state.api, { async list() { throw new Error("mirror API unavailable"); } });
    await manager.sync(signal);
    assert.equal(manager.getPods()[0]?.metadata.name, "web-worker");
    assert.deepEqual(errors.map(([message]) => String(message)), [
      "static Pod system/web-worker runtime reconciliation failed",
      "static Pod system/web-worker mirror synchronization failed",
    ]);

    const invalidFile = join(directory, "invalid.json");
    await writeFile(invalidFile, "kind: Pod\nkind: Pod\n");
    await new StaticPodManager(state.api, state.runtime, { nodeName: "worker", manifestPath: invalidFile }).sync(signal);
    assert.equal(errors.length, 3);
    assert.equal(errors[2]?.[0], "static Pod synchronization will retry");
  } finally {
    console.error = reportError;
    await rm(directory, { recursive: true, force: true });
  }
});

test("static Pod manifest paths reject non-file targets and retain unexpected stat errors", async () => {
  const directory = await mkdtemp(join(tmpdir(), "static-pod-paths-"));
  const parentFile = join(directory, "not-a-directory");
  const managerWithInternalSync = (manifestPath: string) => {
    const state = fixture();
    const manager = new StaticPodManager(state.api, state.runtime, { nodeName: "worker", manifestPath });
    return (manager as unknown as { syncOnce(signal: AbortSignal): Promise<void> }).syncOnce(signal);
  };
  try {
    await writeFile(parentFile, "file");
    await assert.rejects(managerWithInternalSync(join(parentFile, "pod.json")), /ENOTDIR/);
    if (process.platform !== "win32") {
      const socketPath = join(directory, "manifest.sock");
      const server = createServer();
      await new Promise<void>((resolve) => server.listen(socketPath, resolve));
      try {
        await assert.rejects(managerWithInternalSync(socketPath), /not a regular file or directory/);
      } finally {
        await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
      }
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("static Pod mirror synchronization tolerates deletion and creation races", async () => {
  const pod = manifest("web-worker");
  pod.metadata.annotations = { [hashAnnotation]: "current-hash" };
  const internal = (manager: StaticPodManager) => manager as unknown as {
    ensureMirrorPod(pod: KubernetesObject, signal: AbortSignal): Promise<KubernetesObject | undefined>;
  };

  for (const statusCode of [404, 409]) {
    const state = fixture();
    state.mirrors.set("system/web-worker", {
      ...manifest("web-worker"),
      metadata: { ...manifest("web-worker").metadata, namespace: "system", uid: "stale-mirror", annotations: { [mirrorAnnotation]: "old-hash" } },
    });
    const api = state.api as unknown as { delete(path: string, body: unknown, signal?: AbortSignal): Promise<unknown> };
    Object.assign(api, {
      async delete() {
        throw new KubernetesApiError(statusCode, statusCode === 404 ? "NotFound" : "Conflict", "mirror changed during deletion");
      },
    });
    const manager = new StaticPodManager(state.api, state.runtime, { nodeName: "worker" });
    assert.equal(await internal(manager).ensureMirrorPod(pod, signal), undefined);
  }

  {
    const state = fixture();
    const api = state.api as unknown as { list(path: string, ...args: unknown[]): Promise<{ items: KubernetesObject[] }> };
    const originalList = api.list.bind(state.api);
    let listCount = 0;
    Object.assign(api, {
      async list(path: string, ...args: unknown[]) {
        const result = await originalList(path, ...args);
        if (++listCount === 1) {
          const racedMirror = structuredClone(pod);
          racedMirror.metadata.uid = "raced-mirror";
          racedMirror.metadata.annotations = { ...pod.metadata.annotations, [mirrorAnnotation]: "current-hash" };
          state.mirrors.set("system/web-worker", racedMirror);
        }
        return result;
      },
    });
    const manager = new StaticPodManager(state.api, state.runtime, { nodeName: "worker" });
    const mirror = await internal(manager).ensureMirrorPod(pod, signal);
    assert.equal(mirror?.metadata.uid, "raced-mirror");
  }

  {
    const state = fixture();
    let listCount = 0;
    const api = state.api as unknown as {
      list(path: string, ...args: unknown[]): Promise<{ items: KubernetesObject[] }>;
      create(path: string, pod: KubernetesObject, signal?: AbortSignal): Promise<KubernetesObject>;
    };
    Object.assign(api, {
      async list() {
        if (++listCount === 1) return { items: [] };
        throw new KubernetesApiError(404, "NotFound", "mirror disappeared during creation");
      },
      async create() {
        throw new KubernetesApiError(409, "Conflict", "mirror appeared during creation");
      },
    });
    const manager = new StaticPodManager(state.api, state.runtime, { nodeName: "worker" });
    assert.equal(await internal(manager).ensureMirrorPod(pod, signal), undefined);
  }
});

test("static Pod mirror creation reports name conflicts and handles raced mirror responses", async () => {
  const pod = manifest("web-worker");
  pod.metadata.annotations = { [hashAnnotation]: "current-hash" };
  const ensure = (manager: StaticPodManager) => (manager as unknown as {
    ensureMirrorPod(pod: KubernetesObject, signal: AbortSignal): Promise<KubernetesObject | undefined>;
  }).ensureMirrorPod(pod, signal);

  {
    const state = fixture();
    state.mirrors.set("system/web-worker", manifest("web-worker"));
    const manager = new StaticPodManager(state.api, state.runtime, { nodeName: "worker" });
    await assert.rejects(ensure(manager), /already exists and is not a mirror Pod/);
  }

  for (const outcome of ["changed-mirror", "read-error"] as const) {
    const state = fixture();
    const api = state.api as unknown as {
      list(path: string, ...args: unknown[]): Promise<{ items: KubernetesObject[] }>;
      create(path: string, object: KubernetesObject, signal?: AbortSignal): Promise<KubernetesObject>;
    };
    let listCount = 0;
    Object.assign(api, {
      async list() {
        listCount++;
        if (listCount === 1) return { items: [] };
        if (outcome === "read-error") throw new KubernetesApiError(503, "ServiceUnavailable", "mirror read unavailable");
        const changed = structuredClone(pod);
        changed.metadata.annotations = { [mirrorAnnotation]: "newer-hash" };
        return { items: [changed] };
      },
      async create() { throw new KubernetesApiError(409, "Conflict", "mirror appeared during creation"); },
    });
    const manager = new StaticPodManager(state.api, state.runtime, { nodeName: "worker" });
    if (outcome === "read-error") await assert.rejects(ensure(manager), /mirror read unavailable/);
    else assert.equal(await ensure(manager), undefined);
  }
});

test("static Pod mirror cleanup drops stale entries and retries failed deletions", async () => {
  const directory = await mkdtemp(join(tmpdir(), "static-pod-mirror-cleanup-"));
  const file = join(directory, "pod.json"), state = fixture();
  const manager = new StaticPodManager(state.api, state.runtime, { nodeName: "worker", manifestPath: file });
  const internal = manager as unknown as { pendingMirrorDeletes: Map<string, unknown> };
  const api = state.api as unknown as {
    delete(path: string, options: { preconditions?: { uid?: string } }): Promise<void>;
  };
  const deleteMirror = api.delete.bind(state.api);
  const capture = console.error;
  const errors: unknown[] = [];
  try {
    await writeFile(file, JSON.stringify(manifest("web")));
    await manager.sync(signal);
    await deleteMirror("/api/v1/namespaces/system/pods/web-worker", {});
    await rm(file);
    await manager.sync(signal);
    assert.equal(internal.pendingMirrorDeletes.size, 0);

    await writeFile(file, JSON.stringify(manifest("web")));
    await manager.sync(signal);
    await rm(file);
    Object.assign(api, { async delete() { throw new KubernetesApiError(404, "NotFound", "mirror already disappeared"); } });
    await manager.sync(signal);
    assert.equal(internal.pendingMirrorDeletes.size, 0);
    Object.assign(api, { delete: deleteMirror });

    await writeFile(file, JSON.stringify(manifest("web")));
    await manager.sync(signal);
    const replaced = state.mirrors.get("system/web-worker");
    assert.ok(replaced);
    replaced.metadata.annotations = { ...replaced.metadata.annotations, [mirrorAnnotation]: "newer-hash" };
    state.mirrors.set("system/web-worker", replaced);
    await rm(file);
    await manager.sync(signal);
    assert.equal(internal.pendingMirrorDeletes.size, 0);

    await writeFile(file, JSON.stringify(manifest("web")));
    await manager.sync(signal);
    await rm(file);
    console.error = (...values: unknown[]) => { errors.push(values); };
    Object.assign(api, { async delete() { throw new KubernetesApiError(500, "InternalError", "temporary delete failure"); } });
    await manager.sync(signal);
    assert.equal(internal.pendingMirrorDeletes.size, 1);
    assert.equal(errors.length, 1);

    Object.assign(api, { async delete() { throw new KubernetesApiError(409, "Conflict", "mirror changed during deletion"); } });
    await manager.sync(signal);
    assert.equal(internal.pendingMirrorDeletes.size, 1);
    assert.equal(errors.length, 1);

    Object.assign(api, { delete: deleteMirror });
    await manager.sync(signal);
    assert.equal(internal.pendingMirrorDeletes.size, 0);
    assert.equal(state.mirrors.size, 0);
  } finally {
    console.error = capture;
    await rm(directory, { recursive: true, force: true });
  }
});
