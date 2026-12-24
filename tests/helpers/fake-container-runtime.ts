import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { KubernetesObject } from "../../src/api/types.js";
import type { CriV1Client } from "../../src/runtime/cri-client.js";
import type { CsiNodePluginManager } from "../../src/node/csi-node-plugins.js";
import type { DRANodePluginManager } from "../../src/node/dra-node-plugins.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import { PodRuntimeReconciler } from "../../src/node/pod-runtime-reconciler.js";

type Labels = Record<string, string>;
interface Filter { id?: string; pod_sandbox_id?: string; state?: { state: string }; label_selector?: Labels }
interface Sandbox { id: string; state: string; metadata: unknown; labels: Labels; annotations: Labels; created_at: string }
export interface FakeContainer {
  id: string; pod_sandbox_id: string; state: string; metadata: { name: string; attempt?: number }; image: { image: string }; image_ref: string;
  labels: Labels; annotations: Labels; created_at: string; started_at: string; finished_at: string; exit_code: number;
}

/** How a container behaves, by its name. */
export interface ContainerBehaviour {
  /** The time it needs to stop. Without it the container stops at once. */
  stopMs?: number;
  /** The container ends with an error after this time. */
  lifeMs?: number;
}

export interface FakeRuntime {
  runtime: PodRuntimeReconciler;
  containers: Map<string, FakeContainer>;
  /** The names of the containers in the order in which they started. */
  started: string[];
  /** Every Pod status that the node agent wrote. */
  statuses: Array<Record<string, unknown>>;
  api: KubernetesApiClient;
  directory: string;
  /** Replaces calls of the container runtime. */
  override(calls: Record<string, (request: never, options?: { signal?: AbortSignal }) => Promise<unknown>>): void;
  running(): string[];
  close(): Promise<void>;
}

/** A node agent whose container runtime exists only in memory. */
export async function fakeRuntime(behaviour: Record<string, ContainerBehaviour> = {}): Promise<FakeRuntime> {
  const directory = await mkdtemp(join(tmpdir(), "fake-runtime-"));
  const sandboxes = new Map<string, Sandbox>(), containers = new Map<string, FakeContainer>();
  const started: string[] = [], statuses: Array<Record<string, unknown>> = [], timers = new Set<NodeJS.Timeout>();
  let sequence = 0;
  const now = (): string => String(BigInt(Date.now()) * 1_000_000n);
  const later = (delay: number, action: () => void): void => { timers.add(setTimeout(action, delay)); };
  const exit = (container: FakeContainer, code: number): void => {
    if (container.state === "CONTAINER_RUNNING") Object.assign(container, { state: "CONTAINER_EXITED", exit_code: code, finished_at: now() });
  };
  const matches = (item: Sandbox | FakeContainer, filter: Filter | undefined): boolean =>
    (!filter?.pod_sandbox_id || "pod_sandbox_id" in item && item.pod_sandbox_id === filter.pod_sandbox_id) &&
    (!filter?.id || item.id === filter.id) && (!filter?.state || item.state === filter.state.state) &&
    Object.entries(filter?.label_selector ?? {}).every(([key, value]) => item.labels[key] === value);
  const found = <Item>(items: Map<string, Item>, id: string): Item => {
    const item = items.get(id);
    if (item === undefined) throw new Error(id + " was not found");
    return item;
  };
  const image = { id: "image", repo_tags: [], repo_digests: [] };
  const cri = {
    async ensureCompatible() { return { runtime_name: "fake", runtime_version: "1" }; },
    async runtimeStatus() { return { status: { conditions: [] }, runtime_handlers: [] }; },
    async listPodSandboxes(request?: { filter?: Filter }) {
      return { items: [...sandboxes.values()].filter((item) => matches(item, request?.filter)).map((item) => ({ ...item })) };
    },
    async podSandboxStatus({ pod_sandbox_id: id }: { pod_sandbox_id: string }) {
      return { status: { ...found(sandboxes, id), network: { ip: "127.0.0.1", additional_ips: [] } } };
    },
    async runPodSandbox({ config }: { config: Pick<Sandbox, "metadata" | "labels" | "annotations"> }) {
      const id = `sandbox-${++sequence}`;
      sandboxes.set(id, { id, metadata: config.metadata, labels: config.labels, annotations: config.annotations, state: "SANDBOX_READY", created_at: now() });
      return { pod_sandbox_id: id };
    },
    async stopPodSandbox({ pod_sandbox_id: id }: { pod_sandbox_id: string }) {
      for (const container of containers.values()) if (container.pod_sandbox_id === id) exit(container, 137);
      const sandbox = sandboxes.get(id);
      if (sandbox !== undefined) sandbox.state = "SANDBOX_NOTREADY";
      return {};
    },
    async removePodSandbox({ pod_sandbox_id: id }: { pod_sandbox_id: string }) {
      for (const container of [...containers.values()]) if (container.pod_sandbox_id === id) containers.delete(container.id);
      sandboxes.delete(id);
      return {};
    },
    async listContainers(request?: { filter?: Filter }) {
      return { containers: [...containers.values()].filter((item) => matches(item, request?.filter)).map((item) => ({ ...item })) };
    },
    async containerStatus({ container_id: id }: { container_id: string }) { return { status: { ...found(containers, id) } }; },
    async createContainer({ pod_sandbox_id: sandbox, config }: {
      pod_sandbox_id: string; config: Pick<FakeContainer, "metadata" | "image" | "labels" | "annotations">;
    }) {
      found(sandboxes, sandbox);
      const id = `${config.metadata.name}-${++sequence}`;
      containers.set(id, { id, pod_sandbox_id: sandbox, metadata: config.metadata, image: config.image, image_ref: "image", labels: config.labels,
        annotations: config.annotations, state: "CONTAINER_CREATED", created_at: now(), started_at: "0", finished_at: "0", exit_code: 0 });
      return { container_id: id };
    },
    async startContainer({ container_id: id }: { container_id: string }) {
      const container = found(containers, id), { name } = container.metadata, lifeMs = behaviour[name]?.lifeMs;
      Object.assign(container, { state: "CONTAINER_RUNNING", started_at: now() });
      started.push(name);
      if (lifeMs !== undefined) later(lifeMs, () => exit(container, 1));
      return {};
    },
    async stopContainer({ container_id: id, timeout }: { container_id: string; timeout: number | string }, options?: { signal?: AbortSignal }) {
      const container = containers.get(id);
      if (container === undefined || container.state !== "CONTAINER_RUNNING") return {};
      const { stopMs = 0 } = behaviour[container.metadata.name] ?? {};
      await new Promise<void>((resolve, reject) => {
        later(Math.min(stopMs, Number(timeout) * 1_000), resolve);
        options?.signal?.addEventListener("abort", () => reject(new Error("canceled")), { once: true });
      });
      exit(container, stopMs > Number(timeout) * 1_000 ? 137 : 0);
      return {};
    },
    async removeContainer({ container_id: id }: { container_id: string }) { containers.delete(id); return {}; },
    async imageStatus() { return { image }; },
    async pullImage() { return { image_ref: "image" }; },
    async updateContainerResources() { return {}; },
    async updatePodSandboxResources() { return {}; },
  };
  const api = {
    async patchStatus(_path: string, _version: unknown, status: Record<string, unknown>) {
      statuses.push(structuredClone(status));
      return { metadata: { resourceVersion: String(++sequence) }, status: structuredClone(status) };
    },
    async get(path: string) {
      if (path.includes("/nodes/")) return { metadata: { name: "node", uid: "node" } };
      throw new KubernetesApiError(404, "NotFound", path);
    },
    async list() { return { items: [], metadata: { resourceVersion: "1" } }; },
    async create(_path: string, object: KubernetesObject) {
      return { ...object, metadata: { ...object.metadata, uid: `created-${++sequence}`, resourceVersion: String(sequence) } };
    },
    async patch(_path: string, object: unknown) { return object; },
    async delete() { return {}; },
  } as unknown as KubernetesApiClient;
  const dra = {
    async preparePod() {}, async unpreparePod() {}, async reconcileActivePods() {}, resourceStatus: () => [], resourceStatuses: () => [],
    cdiDevices: () => [], cdiDevicesForContainer: () => [], containerDevices: () => [],
  } as unknown as DRANodePluginManager;
  const runtime = new PodRuntimeReconciler(api, cri as unknown as CriV1Client, "node", "127.0.0.1",
    { getDriver: () => undefined } as unknown as CsiNodePluginManager, dra, join(directory, "pods"),
    undefined, undefined, false, {}, undefined, undefined, false, true, join(directory, "logs"));
  return {
    runtime, containers, started, statuses, api, directory,
    override: (calls) => { Object.assign(cri, calls); },
    running: () => [...containers.values()].filter(({ state }) => state === "CONTAINER_RUNNING").map((container) => container.metadata.name).sort(),
    async close() {
      for (const timer of timers) clearTimeout(timer);
      await rm(directory, { recursive: true, force: true });
    },
  };
}
