import { createHash, randomUUID } from "node:crypto";
import { oldestEmulationVersion, validLeaseCandidateName } from "../api/coordination.js";
import { KubernetesSemver } from "../api/kubernetes-semver.js";
import { validateDnsSubdomain } from "../api/validation-names.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore, StoreChange } from "../storage/object-store.js";
import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";

const electionWindowMs = 5_000;
const candidateRenewIntervalMs = 5 * 60_000;
const candidateLifetimeMs = 30 * 60_000;
const candidateGcIntervalMs = 30 * 60_000;
const controllerLeaseDurationSeconds = 5;
const zeroVersion = KubernetesSemver.parse("0.0.0")!;

export function coordinationTime(now = Date.now()): string {
  return new Date(now).toISOString().replace(/\.(\d{3})Z$/, (_, milliseconds: string) => "." + milliseconds + "000Z");
}

export function coordinatedCandidateIdentity(identity: string, component: string): string {
  const name = identity + "_" + component;
  return validLeaseCandidateName(name) ? name : "candidate_" + createHash("sha256").update(name).digest("hex");
}

function timestamp(value: unknown): bigint | undefined {
  if (typeof value !== "string") return undefined;
  const match = /^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)$/.exec(value);
  if (match === null) return undefined;
  const base = match[1], offset = match[3];
  if (base === undefined || offset === undefined) return undefined;
  const milliseconds = Date.parse(base + offset);
  if (!Number.isFinite(milliseconds)) return undefined;
  return BigInt(milliseconds) * 1_000_000n + BigInt((match[2] ?? "").padEnd(9, "0"));
}

function nowTimestamp(now: number): bigint {
  return BigInt(now) * 1_000_000n;
}

function durationNs(milliseconds: number): bigint {
  return BigInt(milliseconds) * 1_000_000n;
}

function recent(value: unknown, now: number, duration: number): boolean {
  const time = timestamp(value);
  return time !== undefined && time + durationNs(duration) > nowTimestamp(now);
}

function pendingPing(candidate: KubernetesObject): boolean {
  const ping = timestamp(candidate.spec?.pingTime);
  const renew = timestamp(candidate.spec?.renewTime);
  return ping !== undefined && (renew === undefined || renew < ping);
}

function candidateVersion(candidate: KubernetesObject, field: "binaryVersion" | "emulationVersion"): KubernetesSemver | undefined {
  const value = candidate.spec?.[field];
  return typeof value === "string" ? KubernetesSemver.parse(value) : undefined;
}

function bestStrategy(candidates: KubernetesObject[]): string {
  let best: KubernetesSemver | undefined;
  let strategy = "";
  for (const candidate of candidates) {
    const version = candidateVersion(candidate, "binaryVersion") ?? zeroVersion;
    const next = typeof candidate.spec?.strategy === "string" ? candidate.spec.strategy : "";
    const comparison = best === undefined ? 1n : version.compare(best);
    if (comparison > 0n) {
      best = version;
      strategy = next;
    } else if (comparison === 0n && next !== strategy) {
      throw new Error("LeaseCandidates with the same binary version specify different strategies");
    }
  }
  return strategy;
}

function oldestCandidate(candidates: KubernetesObject[]): KubernetesObject | undefined {
  let best: KubernetesObject | undefined;
  let bestEmulation: KubernetesSemver | undefined;
  let bestBinary: KubernetesSemver | undefined;
  for (const candidate of candidates) {
    const emulation = candidateVersion(candidate, "emulationVersion");
    const binary = candidateVersion(candidate, "binaryVersion");
    if (emulation === undefined || binary === undefined) continue;
    const comparison = bestEmulation === undefined ? -1n : emulation.compare(bestEmulation);
    const binaryComparison = bestBinary === undefined ? -1n : binary.compare(bestBinary);
    const created = timestamp(candidate.metadata.creationTimestamp) ?? 0n;
    const bestCreated = timestamp(best?.metadata.creationTimestamp) ?? 0n;
    if (best === undefined || comparison < 0n || comparison === 0n &&
      (binaryComparison < 0n || binaryComparison === 0n && created < bestCreated)) {
      best = candidate;
      bestEmulation = emulation;
      bestBinary = binary;
    }
  }
  return best;
}

export interface LeaseCandidateOptions {
  namespace: string;
  name: string;
  leaseName: string;
  binaryVersion: string;
  emulationVersion: string;
  onError?: (error: unknown) => void;
}

export class LeaseCandidateController {
  private readonly onError: (error: unknown) => void;

  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry,
    private readonly options: LeaseCandidateOptions) {
    this.onError = options.onError ?? ((error) => console.error("LeaseCandidate reconciliation failed", error));
  }

  async run(signal: AbortSignal): Promise<void> {
    const resource = this.registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1");
    if (resource === undefined) throw new Error("LeaseCandidate API is required for coordinated leader election");
    const queue = new NamespacedReconcileQueue(signal, async () => {
      const current = await this.store.get(resource, this.options.namespace, this.options.name);
      const now = coordinationTime();
      if (current === undefined) {
        await this.store.create(resource, {
          apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
          metadata: { name: this.options.name, namespace: this.options.namespace, uid: randomUUID(), creationTimestamp: now },
          spec: { leaseName: this.options.leaseName, binaryVersion: this.options.binaryVersion,
            emulationVersion: this.options.emulationVersion, strategy: oldestEmulationVersion, renewTime: now },
        });
        return;
      }
      if (current.spec?.leaseName !== this.options.leaseName) {
        throw new Error("LeaseCandidate name is already used for another Lease: " + this.options.name);
      }
      await this.store.update(resource, { ...structuredClone(current), spec: { ...current.spec, renewTime: now } },
        current.metadata.resourceVersion);
    }, this.onError);
    let lastPing: unknown;
    const observe = (change: StoreChange): void => {
      if (change.object.metadata.name !== this.options.name) return;
      if (change.type === "DELETED") {
        lastPing = undefined;
        void queue.request();
        return;
      }
      const ping = change.object.spec?.pingTime;
      if (ping !== lastPing && pendingPing(change.object)) void queue.request();
      lastPing = ping;
    };
    const watch = runWatchLoop(this.store, { resource, namespace: this.options.namespace, includeInitialState: true }, signal, {
      onInitial: (changes) => {
        lastPing = changes.find((change) => change.object.metadata.name === this.options.name)?.object.spec?.pingTime;
        void queue.request();
      },
      onChange: observe,
      onReconnect: () => { void queue.request(); },
      onError: this.onError,
    });
    const renew = (async () => {
      while (!signal.aborted) {
        await waitForAbort(signal, candidateRenewIntervalMs);
        if (!signal.aborted) void queue.request();
      }
    })();
    await Promise.all([watch, renew]);
    await queue.settled();
  }
}

export type DeleteLeaseCandidate = (resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
  candidate: KubernetesObject) => Promise<void>;

export class CoordinatedLeaderElectionController {
  private readonly onError: (error: unknown) => void;
  private readonly candidates = new Map<string, Map<string, string>>();

  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry,
    private readonly deleteCandidate: DeleteLeaseCandidate, onError?: (error: unknown) => void) {
    this.onError = onError ?? ((error) => console.error("coordinated leader election failed", error));
  }

  async run(signal: AbortSignal): Promise<void> {
    const leases = this.registry.getByPlural("leases", "coordination.k8s.io", "v1");
    const candidates = this.registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1");
    if (leases === undefined || candidates === undefined) throw new Error("coordination APIs are required");
    this.candidates.clear();
    const queue = new NamespacedReconcileQueue(signal, async (namespace) => {
      if (namespace === undefined) return;
      const groups = new Map<string, KubernetesObject[]>();
      const now = Date.now();
      for (const candidate of (await this.store.list(candidates, namespace)).items) {
        const name = candidate.spec?.leaseName;
        if (typeof name !== "string" || !validateDnsSubdomain(name) ||
          !recent(candidate.spec?.renewTime, now, candidateLifetimeMs)) continue;
        const group = groups.get(name) ?? [];
        group.push(candidate);
        groups.set(name, group);
      }
      for (const [name, group] of groups) {
        if (signal.aborted) return;
        await this.reconcile(leases, candidates, namespace, name, group);
      }
    }, this.onError);
    const observeCandidate = (change: StoreChange): void => {
      const namespace = change.object.metadata.namespace;
      const name = change.object.metadata.name;
      if (namespace === undefined || name === undefined) return;
      const names = this.candidates.get(namespace) ?? new Map<string, string>();
      if (change.type === "DELETED") {
        names.delete(name);
        if (names.size === 0) this.candidates.delete(namespace);
      } else {
        const leaseName = change.object.spec?.leaseName;
        if (typeof leaseName !== "string" || leaseName === "") return;
        names.set(name, leaseName);
        this.candidates.set(namespace, names);
      }
      if (!pendingPing(change.object) || change.type === "DELETED") void queue.request(namespace);
    };
    const candidateWatch = runWatchLoop(this.store, { resource: candidates, includeInitialState: true }, signal, {
      onInitial: (changes) => {
        this.candidates.clear();
        for (const change of changes) observeCandidate(change);
      },
      onChange: observeCandidate, onError: this.onError,
    });
    const leaseWatch = runWatchLoop(this.store, { resource: leases, includeInitialState: false }, signal, {
      onChange: (change) => {
        const namespace = change.object.metadata.namespace, name = change.object.metadata.name;
        if (namespace !== undefined && name !== undefined &&
          [...(this.candidates.get(namespace)?.values() ?? [])].includes(name)) void queue.request(namespace);
      },
      onError: this.onError,
    });
    const tick = (async () => {
      while (!signal.aborted) {
        for (const namespace of this.candidates.keys()) void queue.request(namespace);
        await waitForAbort(signal, electionWindowMs);
      }
    })();
    const gc = (async () => {
      while (!signal.aborted) {
        try {
          const now = Date.now();
          for (const candidate of (await this.store.list(candidates)).items) {
            if (signal.aborted) break;
            if (recent(candidate.spec?.renewTime, now, candidateLifetimeMs)) continue;
            const name = candidate.metadata.name;
            if (name === undefined) continue;
            const current = await this.store.get(candidates, candidate.metadata.namespace, name);
            if (current !== undefined && !recent(current.spec?.renewTime, Date.now(), candidateLifetimeMs)) {
              await this.deleteCandidate(candidates, current);
            }
          }
        } catch (error) {
          this.onError(error);
        }
        await waitForAbort(signal, candidateGcIntervalMs);
      }
    })();
    await Promise.all([candidateWatch, leaseWatch, tick, gc]);
    await queue.settled();
  }

  private async reconcile(
    leases: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    candidates: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    namespace: string, name: string, group: KubernetesObject[],
  ): Promise<void> {
    const now = Date.now();
    const lease = await this.store.get(leases, namespace, name);
    const holder = typeof lease?.spec?.holderIdentity === "string" ? lease.spec.holderIdentity : "";
    const duration = lease?.spec?.leaseDurationSeconds;
    const expired = typeof duration !== "number" || !Number.isSafeInteger(duration) || duration <= 0 ||
      !recent(lease?.spec?.renewTime, now, duration * 1_000);
    let needed = lease === undefined || holder === "" || expired;
    if (!needed) {
      needed = group.some((candidate) => {
        const renew = timestamp(candidate.spec?.renewTime);
        return renew !== undefined && renew + durationNs(candidateLifetimeMs / 2) < nowTimestamp(now);
      });
      if (!needed && bestStrategy(group) === oldestEmulationVersion) {
        const preferred = oldestCandidate(group);
        needed = preferred !== undefined && preferred.metadata.name !== holder;
      }
    }
    if (!needed) return;

    let waiting = false;
    const pings: Promise<unknown>[] = [];
    for (const candidate of group) {
      const ping = timestamp(candidate.spec?.pingTime);
      const renew = timestamp(candidate.spec?.renewTime);
      if (ping !== undefined && ping + durationNs(electionWindowMs) > nowTimestamp(now) &&
        (renew === undefined || renew < ping)) {
        waiting = true;
        continue;
      }
      if (recent(candidate.spec?.renewTime, now, electionWindowMs)) continue;
      if (ping === undefined || ping + durationNs(electionWindowMs) < nowTimestamp(now) &&
        renew !== undefined && renew >= ping) {
        waiting = true;
        pings.push(this.store.update(candidates, {
          ...structuredClone(candidate), spec: { ...candidate.spec, pingTime: coordinationTime(now) },
        }, candidate.metadata.resourceVersion));
      }
    }
    await Promise.all(pings);
    if (waiting) return;
    const acked = group.filter((candidate) => recent(candidate.spec?.renewTime, now, electionWindowMs));
    if (acked.length === 0) return;
    const strategy = bestStrategy(acked);
    const electee = strategy === oldestEmulationVersion ? oldestCandidate(acked)?.metadata.name : undefined;
    if (strategy === oldestEmulationVersion && electee === undefined) return;
    if (lease === undefined) {
      await this.store.create(leases, {
        apiVersion: "coordination.k8s.io/v1", kind: "Lease",
        metadata: { name, namespace, uid: randomUUID(), creationTimestamp: coordinationTime(now) },
        spec: { strategy, leaseDurationSeconds: controllerLeaseDurationSeconds, renewTime: coordinationTime(now),
          ...(electee === undefined ? {} : { holderIdentity: electee }) },
      });
      return;
    }
    const spec = { ...lease.spec };
    let changed = spec.strategy !== strategy;
    spec.strategy = strategy;
    if (electee !== undefined && (holder === "" || expired && holder !== electee)) {
      delete spec.preferredHolder;
      delete spec.acquireTime;
      spec.holderIdentity = electee;
      spec.renewTime = coordinationTime(now);
      spec.leaseDurationSeconds = controllerLeaseDurationSeconds;
      changed = true;
    } else if (electee !== undefined && holder !== electee && spec.preferredHolder !== electee) {
      spec.preferredHolder = electee;
      changed = true;
    }
    if (changed) await this.store.update(leases, { ...structuredClone(lease), spec }, lease.metadata.resourceVersion);
  }
}
