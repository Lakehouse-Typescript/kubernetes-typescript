import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import { records } from "../api/json.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore, StoreListProjection } from "../storage/object-store.js";
import { openStoreListSnapshot } from "../storage/list-snapshot.js";
import { waitForAbort } from "../storage/watch-loop.js";
import { nodeNotReady, nodeUnreachable } from "./default-tolerations.js";
import { parallelBatch } from "./slow-start-batch.js";

const prefix = "node.kubernetes.io/";
const pressureTaints = [
  ["MemoryPressure", prefix + "memory-pressure"],
  ["DiskPressure", prefix + "disk-pressure"],
  ["PIDPressure", prefix + "pid-pressure"],
  ["NetworkUnavailable", prefix + "network-unavailable"],
] as const;
const monitoredConditions = ["Ready", "MemoryPressure", "DiskPressure", "PIDPressure"];
const scheduleKeys = new Set([nodeNotReady, nodeUnreachable, ...pressureTaints.map(([, key]) => key), prefix + "unschedulable"]);
const nodeFields: StoreListProjection = {
  metadataFields: ["name", "uid", "resourceVersion", "creationTimestamp", "labels"],
  specFields: ["taints", "unschedulable"], statusFields: ["conditions"],
};
const podFields: StoreListProjection = {
  metadataFields: ["name", "namespace", "uid", "resourceVersion"], specFields: ["nodeName"], statusFields: ["phase", "conditions"],
};
const leaseFields: StoreListProjection = { metadataFields: [], specFields: ["renewTime"] };

function readyCondition(node: KubernetesObject): Record<string, unknown> | undefined {
  return records(node.status?.conditions).find((condition) => condition.type === "Ready");
}

function zoneKey(node: KubernetesObject): string {
  const labels = node.metadata.labels ?? {};
  const topology = (name: string) => labels["failure-domain.beta.kubernetes.io/" + name] ?? labels["topology.kubernetes.io/" + name] ?? "";
  return topology("region") + "/" + topology("zone");
}

function conflict(error: unknown): boolean {
  return error instanceof ApiError && (error.reason === "Conflict" || error.reason === "NotFound");
}

async function nodeLeaseTimes(store: ObjectStore, resource: ResourceDefinition): Promise<Map<string, number>> {
  const snapshot = await openStoreListSnapshot(store, resource, "kube-node-lease", { limit: 1_000 });
  const times = new Map<string, number>();
  for await (const page of snapshot.pages) {
    for (const lease of page) {
      const name = lease.metadata.name, renew = lease.spec?.renewTime;
      const time = typeof renew === "string" ? Date.parse(renew) : NaN;
      if (name !== undefined && Number.isFinite(time)) times.set(name, time);
    }
  }
  return times;
}

interface Probe { heartbeat: unknown; lease: number | undefined; observedAt: number; hasReady: boolean; uid: string | undefined }
interface Limiter { tokens: number; last: number; rate: number }

export interface NodeLifecycleOptions {
  monitorPeriodMs?: number;
  monitorGraceMs?: number;
  startupGraceMs?: number;
  now?: () => number;
  onError?: (error: unknown) => void;
}

export class NodeLifecycleController {
  private readonly probes = new Map<string, Probe>();
  private readonly limiters = new Map<string, Limiter>();
  private readonly now: () => number;
  private readonly onError: (error: unknown) => void;

  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry,
    private readonly options: NodeLifecycleOptions = {}) {
    this.now = options.now ?? Date.now;
    this.onError = options.onError ?? ((error) => console.error("Node lifecycle reconciliation failed", error));
  }

  async run(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      try { await this.reconcile(); } catch (error) { this.onError(error); }
      await waitForAbort(signal, this.options.monitorPeriodMs ?? 5_000);
    }
  }

  async reconcile(): Promise<void> {
    const nodes = this.registry.getByPlural("nodes"), leases = this.registry.getByPlural("leases", "coordination.k8s.io", "v1");
    const pods = this.registry.getByPlural("pods");
    if (!nodes || !leases || !pods) throw new Error("Node lifecycle requires Nodes, Leases and Pods");
    const now = this.now(), timestamp = new Date(now).toISOString();
    const list = (await this.store.list(nodes, undefined, nodeFields)).items;
    const leaseTimes = list.length === 0 ? new Map<string, number>() : await nodeLeaseTimes(this.store, leases);
    const live = new Set<string>();
    const usable: KubernetesObject[] = [];
    const failures: unknown[] = [];
    // One object that cannot be written must not keep the other Nodes and Pods from being handled.
    const forEach = <T>(items: readonly T[], run: (item: T) => Promise<void>): Promise<boolean> => parallelBatch(items.length, async (index) => {
      try { await run(items[index]!); } catch (error) { if (!conflict(error)) failures.push(error); }
    });
    const silent: Array<{ node: KubernetesObject; name: string; probe: Probe; grace: number }> = [];
    for (const node of list) {
      const name = node.metadata.name;
      if (!name) continue;
      live.add(name);
      const ready = readyCondition(node);
      const leaseTime = leaseTimes.get(name);
      const heartbeat = ready?.lastHeartbeatTime;
      let probe = this.probes.get(name);
      if (!probe || probe.uid !== node.metadata.uid || probe.hasReady !== (ready !== undefined)) {
        probe = { heartbeat, lease: leaseTime, observedAt: now, hasReady: ready !== undefined, uid: node.metadata.uid };
        this.probes.set(name, probe);
      } else {
        if (heartbeat !== probe.heartbeat || (leaseTime !== undefined && (probe.lease === undefined || leaseTime > probe.lease))) {
          probe.observedAt = now;
        }
        probe.heartbeat = heartbeat;
        if (leaseTime !== undefined && (probe.lease === undefined || leaseTime > probe.lease)) probe.lease = leaseTime;
      }
      const grace = ready ? this.options.monitorGraceMs ?? 50_000 : this.options.startupGraceMs ?? 60_000;
      if (now - probe.observedAt > grace && ready?.status !== "Unknown") silent.push({ node, name, probe, grace });
      else usable.push(node);
    }
    await forEach(silent, async ({ node, name, probe, grace }) => {
      // A Lease may renew while earlier Nodes are being updated.
      const lease = await this.store.get(leases, "kube-node-lease", name, { projection: leaseFields });
      const renew = lease?.spec?.renewTime;
      const confirmed = typeof renew === "string" ? Date.parse(renew) : NaN;
      if (Number.isFinite(confirmed) && (probe.lease === undefined || confirmed > probe.lease)) {
        probe.lease = confirmed;
        probe.observedAt = now;
      }
      if (now - probe.observedAt <= grace) {
        usable.push(node);
        return;
      }
      const current = await this.current(nodes, node);
      if (current === undefined) return;
      const updated = structuredClone(current);
      const conditions = records(updated.status?.conditions);
      for (const type of monitoredConditions) {
        const index = conditions.findIndex((condition) => condition.type === type);
        const old = conditions[index];
        if (old?.status === "Unknown") continue;
        const condition = {
          ...old, type, status: "Unknown",
          reason: old ? "NodeStatusUnknown" : "NodeStatusNeverUpdated",
          message: old ? "Kubelet stopped posting node status." : "Kubelet never posted node status.",
          lastHeartbeatTime: old?.lastHeartbeatTime ?? node.metadata.creationTimestamp ?? timestamp,
          lastTransitionTime: timestamp,
        };
        if (index < 0) conditions.push(condition);
        else conditions[index] = condition;
      }
      updated.status = { ...updated.status, conditions };
      usable.push(await this.store.update(nodes, updated, node.metadata.resourceVersion));
    });
    for (const name of this.probes.keys()) if (!live.has(name)) this.probes.delete(name);

    const zones = new Map<string, { total: number; unhealthy: number }>();
    for (const node of usable) {
      if (Object.hasOwn(node.metadata.labels ?? {}, prefix + "exclude-disruption")) continue;
      const key = zoneKey(node), zone = zones.get(key) ?? { total: 0, unhealthy: 0 };
      zone.total++;
      if (readyCondition(node)?.status !== "True") zone.unhealthy++;
      zones.set(key, zone);
    }
    const allDisrupted = [...zones.values()].every((zone) => zone.unhealthy === zone.total);
    for (const node of usable) if (!zones.has(zoneKey(node))) zones.set(zoneKey(node), { total: 0, unhealthy: 0 });
    for (const [key, zone] of zones) {
      const partial = zone.unhealthy > 2 && zone.unhealthy / zone.total >= 0.55 && zone.unhealthy < zone.total;
      const rate = allDisrupted ? 0 : partial ? (zone.total > 50 ? 0.01 : 0) : 0.1;
      const limiter = this.limiters.get(key) ?? { tokens: 1, last: now, rate };
      limiter.tokens = limiter.rate !== rate ? (rate > 0 ? 1 : 0) :
        Math.min(1, limiter.tokens + Math.max(0, now - limiter.last) * limiter.rate / 1000);
      limiter.last = now;
      limiter.rate = rate;
      if (rate === 0) limiter.tokens = 0;
      this.limiters.set(key, limiter);
    }
    for (const key of this.limiters.keys()) if (!zones.has(key)) this.limiters.delete(key);

    const unhealthy = new Set<string>();
    const retainted: Array<{ node: KubernetesObject; taints: Record<string, unknown>[] }> = [];
    for (const node of [...usable].sort((a, b) => (a.metadata.name ?? "").localeCompare(b.metadata.name ?? ""))) {
      const name = node.metadata.name!;
      const conditions = records(node.status?.conditions);
      const ready = readyCondition(node)?.status;
      if (ready !== undefined && ready !== "True") unhealthy.add(name);
      const desired = new Set<string>();
      if (ready === "False") desired.add(nodeNotReady);
      if (ready === "Unknown") desired.add(nodeUnreachable);
      for (const [type, key] of pressureTaints) {
        if (conditions.some((condition) => condition.type === type && condition.status === "True")) desired.add(key);
      }
      if (node.spec?.unschedulable === true) desired.add(prefix + "unschedulable");
      const oldTaints = records(node.spec?.taints);
      const taints = oldTaints.filter((taint) =>
        !(taint.effect === "NoSchedule" && typeof taint.key === "string" && scheduleKeys.has(taint.key) && !desired.has(taint.key)) &&
        !(taint.effect === "NoExecute" && (taint.key === nodeNotReady || taint.key === nodeUnreachable) &&
          (allDisrupted || ready === "True")));
      for (const key of desired) {
        if (!taints.some((taint) => taint.key === key && taint.effect === "NoSchedule")) {
          taints.push({ key, effect: "NoSchedule", timeAdded: timestamp });
        }
      }
      const executeKey = ready === "False" ? nodeNotReady : ready === "Unknown" ? nodeUnreachable : undefined;
      if (executeKey && !allDisrupted) {
        const opposite = executeKey === nodeNotReady ? nodeUnreachable : nodeNotReady;
        const swapped = taints.findIndex((taint) => taint.key === opposite && taint.effect === "NoExecute");
        if (swapped >= 0) taints.splice(swapped, 1);
        if (!taints.some((taint) => taint.key === executeKey && taint.effect === "NoExecute")) {
          // Only Nodes without an eviction taint wait for the zone's rate limit.
          const limiter = this.limiters.get(zoneKey(node));
          const limited = limiter !== undefined && limiter.rate > 0 && limiter.tokens >= 1;
          if (swapped >= 0 || limited) taints.push({ key: executeKey, effect: "NoExecute", timeAdded: timestamp });
          if (swapped < 0 && limited) limiter.tokens--;
        }
      }
      if (!isDeepStrictEqual(oldTaints, taints)) retainted.push({ node, taints });
    }
    await forEach(retainted, async ({ node, taints }) => {
      const current = await this.current(nodes, node);
      if (current === undefined) return;
      await this.store.update(nodes, { ...current, spec: { ...current.spec, taints } }, current.metadata.resourceVersion);
    });
    if (unhealthy.size > 0) await this.markPodsNotReady(pods, unhealthy, timestamp, forEach);
    if (failures.length > 0) throw failures[0];
  }

  private async markPodsNotReady(
    pods: ResourceDefinition, unhealthy: ReadonlySet<string>, timestamp: string,
    forEach: <T>(items: readonly T[], run: (item: T) => Promise<void>) => Promise<boolean>,
  ): Promise<void> {
    const stale: Array<{ pod: KubernetesObject; conditions: Record<string, unknown>[] }> = [];
    for (const pod of (await this.store.list(pods, undefined, podFields)).items) {
      if (typeof pod.spec?.nodeName !== "string" || !unhealthy.has(pod.spec.nodeName) ||
        pod.status?.phase === "Succeeded" || pod.status?.phase === "Failed") continue;
      const conditions = records(pod.status?.conditions);
      const index = conditions.findIndex((condition) => condition.type === "Ready");
      if (index < 0 || conditions[index]?.status === "False") continue;
      conditions[index] = { ...conditions[index], status: "False", reason: "NodeNotReady", lastTransitionTime: timestamp };
      stale.push({ pod, conditions });
    }
    await forEach(stale, async ({ pod, conditions }) => {
      const current = await this.current(pods, pod);
      if (current === undefined) return;
      await this.store.update(pods, { ...current, status: { ...current.status, conditions } }, current.metadata.resourceVersion);
    });
  }

  private async current(resource: ResourceDefinition, snapshot: KubernetesObject): Promise<KubernetesObject | undefined> {
    const name = snapshot.metadata.name;
    if (name === undefined) return undefined;
    const object = await this.store.get(resource, resource.namespaced ? snapshot.metadata.namespace : undefined, name);
    return object !== undefined && object.metadata.uid === snapshot.metadata.uid &&
      object.metadata.resourceVersion === snapshot.metadata.resourceVersion ? object : undefined;
  }
}
