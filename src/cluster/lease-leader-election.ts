import { record } from "../api/json.js";
import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";
import { ApiError } from "../api/errors.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { waitForAbort } from "../storage/watch-loop.js";
import { ControllerEventRecorder } from "./controller-event-recorder.js";
import { coordinationTime, LeaseCandidateController } from "./coordinated-leader-election.js";
import { LeadershipLostError, type Leadership } from "./leader-fence.js";
import { validLeaseCandidateName } from "../api/coordination.js";

type RecordValue = Record<string, unknown>;


export interface LeaseLeaderElectionOptions {
  namespace: string;
  leaseName: string;
  identity: string;
  componentName?: string;
  leaseDurationSeconds?: number;
  renewDeadlineMs?: number;
  retryPeriodMs?: number;
  coordinated?: { binaryVersion: string; emulationVersion: string };
  onError?: (error: unknown) => void;
}

type RunAsLeader = (signal: AbortSignal, leadership: Leadership) => Promise<void>;

interface LeaderWork {
  controller: AbortController;
  lost: boolean;
  task: Promise<void>;
  settled: boolean;
  removeShutdownHandler: () => void;
}

export class LeaseLeaderElection {
  private readonly leaseDurationSeconds: number;
  private readonly renewDeadlineMs: number;
  private readonly retryPeriodMs: number;
  private readonly onError: (error: unknown) => void;
  private readonly eventRecorder: ControllerEventRecorder;
  private observedLeaseRecord: string | undefined;
  private observedLeaseTime = 0;
  private observedHolder: string | undefined;
  private cachedLease: KubernetesObject | undefined;
  private leading = false;
  private slowPathCount = 0;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly options: LeaseLeaderElectionOptions,
  ) {
    this.leaseDurationSeconds = options.leaseDurationSeconds ?? 15;
    this.renewDeadlineMs = options.renewDeadlineMs ?? 10_000;
    this.retryPeriodMs = options.retryPeriodMs ?? 2_000;
    this.onError = options.onError ?? ((error) => console.error("leader election failed", error));
    this.eventRecorder = new ControllerEventRecorder(
      store, registry.getByPlural("events", "", "v1"), options.componentName ?? options.leaseName,
    );
    if (options.namespace.trim() === "" || options.leaseName.trim() === "" || options.identity.trim() === "") {
      throw new Error("leader election namespace, lease name, and identity are required");
    }
    if (options.coordinated !== undefined && !validLeaseCandidateName(options.identity)) {
      throw new Error("coordinated leader election requires a valid LeaseCandidate name");
    }
    if (!Number.isSafeInteger(this.leaseDurationSeconds) || this.leaseDurationSeconds <= 0 ||
        !Number.isSafeInteger(this.leaseDurationSeconds * 1_000) ||
        !Number.isSafeInteger(this.renewDeadlineMs) || this.renewDeadlineMs <= 0 ||
        !Number.isSafeInteger(this.retryPeriodMs) || this.retryPeriodMs <= 0 ||
        this.leaseDurationSeconds * 1_000 <= this.renewDeadlineMs ||
        this.renewDeadlineMs <= this.retryPeriodMs * 1.2) {
      throw new Error("leader election requires lease duration > renew deadline > retry period * 1.2");
    }
  }

  healthError(toleranceMs = 20_000): string | undefined {
    if (this.observedHolder !== this.options.identity) return undefined;
    if (performance.now() - this.observedLeaseTime <= this.leaseDurationSeconds * 1_000 + toleranceMs) return undefined;
    return `failed election to renew leadership on lease ${this.options.leaseName}`;
  }

  metrics(): string {
    const name = this.options.leaseName.replaceAll("\\", "\\\\").replaceAll("\n", "\\n").replaceAll('"', '\\"');
    return [
      "# HELP leader_election_master_status Whether this instance holds the named lease.",
      "# TYPE leader_election_master_status gauge",
      `leader_election_master_status{name="${name}"} ${Number(this.leading)}`,
      "# HELP leader_election_slowpath_total Number of slow path lease renewals.",
      "# TYPE leader_election_slowpath_total counter",
      `leader_election_slowpath_total{name="${name}"} ${this.slowPathCount}`,
    ].join("\n") + "\n";
  }

  async run(signal: AbortSignal, runAsLeader: RunAsLeader): Promise<void> {
    const coordinated = this.options.coordinated;
    if (coordinated === undefined) return this.runElection(signal, runAsLeader);
    if (signal.aborted) return;
    const controller = new AbortController();
    const abort = (): void => controller.abort();
    signal.addEventListener("abort", abort, { once: true });
    const candidate = new LeaseCandidateController(this.store, this.registry, {
      namespace: this.options.namespace, name: this.options.identity, leaseName: this.options.leaseName,
      ...coordinated, onError: this.onError,
    }).run(controller.signal);
    const election = this.runElection(controller.signal, runAsLeader);
    try {
      await Promise.all([candidate, election]);
    } finally {
      controller.abort();
      signal.removeEventListener("abort", abort);
      await Promise.allSettled([candidate, election]);
    }
  }

  private async runElection(signal: AbortSignal, runAsLeader: RunAsLeader): Promise<void> {
    const leaseResource = this.registry.getByPlural("leases", "coordination.k8s.io", "v1");
    if (leaseResource === undefined) throw new Error("coordination.k8s.io/v1 Lease API is required for leader election");

    let leaderWork: LeaderWork | undefined;
    let draining: Promise<void> | undefined;
    let ownedLease: KubernetesObject | undefined;
    let deadlineTimer: NodeJS.Timeout | undefined;
    let deadline = 0;
    let renewedAt = 0;
    let generation = 0;
    // The monotonic clock can stand still while a machine is suspended, so a jump of the wall clock counts too.
    const deadlinePassed = (): boolean =>
      performance.now() >= deadline || Date.now() - renewedAt >= this.leaseDurationSeconds * 1_000;
    const pendingEvents = new Set<Promise<void>>();
    const emit = (lease: KubernetesObject | undefined, message: string): void => {
      if (lease === undefined) return;
      const event = this.eventRecorder.record(lease, "Normal", "LeaderElection", this.options.identity + " " + message)
        .catch((error: unknown) => this.onError(error));
      pendingEvents.add(event);
      void event.then(() => pendingEvents.delete(event), () => pendingEvents.delete(event));
    };
    const stopLeading = (lost = true): Promise<void> => {
      if (deadlineTimer !== undefined) clearTimeout(deadlineTimer);
      deadlineTimer = undefined;
      if (this.leading) emit(ownedLease, "stopped leading");
      this.leading = false;
      const current = leaderWork;
      if (current === undefined) return draining ?? Promise.resolve();
      leaderWork = undefined;
      current.lost = lost;
      current.controller.abort();
      current.removeShutdownHandler();
      const completion = current.task;
      draining = completion;
      void completion.then(
        () => { if (draining === completion) draining = undefined; },
        () => { if (draining === completion) draining = undefined; },
      );
      return completion;
    };
    const expire = (): void => {
      generation += 1;
      void stopLeading().catch((error: unknown) => this.onError(error));
    };
    const armDeadline = (): void => {
      if (deadlineTimer !== undefined) clearTimeout(deadlineTimer);
      const check = (): void => {
        const remaining = deadline - performance.now();
        if (deadlinePassed()) {
          expire();
          return;
        }
        deadlineTimer = setTimeout(check, Math.min(remaining, 2_147_483_647));
        deadlineTimer.unref();
      };
      check();
    };
    const startLeading = (): void => {
      if (signal.aborted) return;
      if (leaderWork !== undefined) {
        if (!leaderWork.settled) return;
        leaderWork.removeShutdownHandler();
        leaderWork = undefined;
      }
      const controller = new AbortController();
      const stopOnShutdown = (): void => controller.abort();
      signal.addEventListener("abort", stopOnShutdown, { once: true });
      const active: LeaderWork = {
        controller,
        lost: false,
        settled: false,
        removeShutdownHandler: () => signal.removeEventListener("abort", stopOnShutdown),
        task: Promise.resolve(),
      };
      leaderWork = active;
      // Timers and storage responses run in any order after the process was paused, so writes check the
      // deadline themselves. Work that is only shutting down may finish while the lease is still valid.
      const leadership: Leadership = {
        assertLeading: () => {
          if (!active.lost && deadlinePassed()) {
            active.lost = true;
            if (leaderWork === active) expire();
          }
          if (active.lost) throw new LeadershipLostError(this.options.leaseName);
        },
      };
      active.task = Promise.resolve()
        .then(() => runAsLeader(controller.signal, leadership))
        .catch((error: unknown) => {
          if (!controller.signal.aborted) this.onError(error);
        })
        .finally(() => {
          active.settled = true;
          active.removeShutdownHandler();
        });
    };

    try {
      while (!signal.aborted) {
        if (draining !== undefined) await draining;
        if (signal.aborted) break;
        const attemptGeneration = generation;
        // Other instances count the lease duration from this renewal, whenever its response arrives.
        const attemptedAt = performance.now(), attemptedAtTime = Date.now();
        try {
          const result = this.options.coordinated === undefined
            ? await this.tryAcquireOrRenew(leaseResource) : await this.tryCoordinatedRenew(leaseResource);
          if (signal.aborted) break;
          if (this.leading && deadlinePassed()) expire();
          if (attemptGeneration !== generation) {
            await stopLeading();
            continue;
          }
          if (result === "held-by-another-instance") {
            await stopLeading();
          } else if (performance.now() - attemptedAt >= this.renewDeadlineMs) {
            expire();
          } else {
            deadline = attemptedAt + this.renewDeadlineMs;
            renewedAt = attemptedAtTime;
            ownedLease = this.cachedLease;
            if (!this.leading) emit(ownedLease, "became leader");
            this.leading = true;
            armDeadline();
            if (leaderWork === undefined || leaderWork.settled) startLeading();
          }
        } catch (error) {
          if (signal.aborted) break;
          this.onError(error);
          if (this.leading && deadlinePassed()) expire();
        }
        if (!signal.aborted) await waitForAbort(signal, Math.min(this.retryPeriodMs * (1 + Math.random() * 0.2), 2_147_483_647));
      }
    } finally {
      await stopLeading(!signal.aborted);
      if (pendingEvents.size > 0) {
        let timer: NodeJS.Timeout | undefined;
        await Promise.race([
          Promise.allSettled(pendingEvents),
          new Promise<void>((resolve) => { timer = setTimeout(resolve, 2_000); }),
        ]);
        if (timer !== undefined) clearTimeout(timer);
      }
    }
  }

  private async tryAcquireOrRenew(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
  ): Promise<"renewed" | "held-by-another-instance"> {
    const now = coordinationTime();
    const cached = this.cachedLease;
    if (cached !== undefined && this.observedHolder === this.options.identity &&
        performance.now() - this.observedLeaseTime < this.leaseDurationSeconds * 1_000) {
      const spec = { ...record(cached.spec) };
      delete spec.strategy;
      delete spec.preferredHolder;
      try {
        const renewed = await this.store.update(resource, {
          ...structuredClone(cached), spec: { ...spec, renewTime: now },
        }, cached.metadata.resourceVersion);
        this.rememberLease(renewed);
        return "renewed";
      } catch {
        // Read the current record before deciding whether this instance can renew.
      }
    }
    const current = await this.store.get(resource, this.options.namespace, this.options.leaseName);
    if (current === undefined) {
      const lease: KubernetesObject = {
        apiVersion: "coordination.k8s.io/v1",
        kind: "Lease",
        metadata: {
          name: this.options.leaseName,
          namespace: this.options.namespace,
          uid: randomUUID(),
          creationTimestamp: now,
        },
        spec: {
          holderIdentity: this.options.identity,
          leaseDurationSeconds: this.leaseDurationSeconds,
          acquireTime: now,
          renewTime: now,
          leaseTransitions: 0,
        },
      };
      try {
        this.rememberLease(await this.store.create(resource, lease));
        return "renewed";
      } catch (error) {
        if (error instanceof ApiError && (error.reason === "AlreadyExists" || error.reason === "Conflict")) {
          return "held-by-another-instance";
        }
        throw error;
      }
    }

    const oldSpec = record(current.spec);
    this.rememberLease(current);
    const oldHolder = typeof oldSpec?.holderIdentity === "string" ? oldSpec.holderIdentity : "";
    const isExpired = this.leaseHasExpired(oldSpec);
    if (oldHolder !== this.options.identity && !isExpired) return "held-by-another-instance";
    if (oldHolder === this.options.identity) this.slowPathCount += 1;

    const transitions = oldSpec?.leaseTransitions;
    const nextSpec: RecordValue = {
      ...(oldSpec ?? {}),
      holderIdentity: this.options.identity,
      leaseDurationSeconds: this.leaseDurationSeconds,
      acquireTime: oldHolder === this.options.identity && typeof oldSpec?.acquireTime === "string"
        ? oldSpec.acquireTime
        : now,
      renewTime: now,
      leaseTransitions: typeof transitions === "number" && Number.isSafeInteger(transitions)
        ? transitions + (oldHolder !== "" && oldHolder !== this.options.identity ? 1 : 0)
        : oldHolder === "" || oldHolder === this.options.identity ? 0 : 1,
    };
    delete nextSpec.strategy;
    delete nextSpec.preferredHolder;
    this.rememberLease(await this.store.update(resource, { ...structuredClone(current), spec: nextSpec }, current.metadata.resourceVersion));
    return "renewed";
  }

  private async tryCoordinatedRenew(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
  ): Promise<"renewed" | "held-by-another-instance"> {
    const current = await this.store.get(resource, this.options.namespace, this.options.leaseName);
    if (current === undefined) return "held-by-another-instance";
    this.rememberLease(current);
    const spec = record(current.spec);
    if (this.observedHolder !== this.options.identity || this.leaseHasExpired(spec) ||
      typeof spec?.preferredHolder === "string" && spec.preferredHolder !== "") return "held-by-another-instance";
    this.slowPathCount += 1;
    const now = coordinationTime();
    this.rememberLease(await this.store.update(resource, {
      ...structuredClone(current),
      spec: { ...spec, holderIdentity: this.options.identity, leaseDurationSeconds: this.leaseDurationSeconds,
        acquireTime: typeof spec?.acquireTime === "string" ? spec.acquireTime : now, renewTime: now,
        leaseTransitions: typeof spec?.leaseTransitions === "number" ? spec.leaseTransitions : 0 },
    }, current.metadata.resourceVersion));
    return "renewed";
  }

  private rememberLease(lease: KubernetesObject): void {
    this.cachedLease = lease;
    const spec = record(lease.spec);
    const holder = typeof spec?.holderIdentity === "string" ? spec.holderIdentity : undefined;
    const signature = JSON.stringify([holder, spec?.acquireTime, spec?.renewTime, spec?.leaseDurationSeconds,
      spec?.leaseTransitions, spec?.strategy, spec?.preferredHolder]);
    if (signature !== this.observedLeaseRecord) {
      this.observedLeaseRecord = signature;
      this.observedLeaseTime = performance.now();
    }
    this.observedHolder = holder;
  }

  private leaseHasExpired(spec: RecordValue | undefined): boolean {
    if (spec === undefined) return true;
    const holder = spec.holderIdentity;
    if (typeof holder !== "string" || holder === "") return true;
    const duration = spec.leaseDurationSeconds;
    if (typeof duration !== "number" || !Number.isSafeInteger(duration) || duration <= 0) return true;
    const now = performance.now();
    return now - this.observedLeaseTime >= duration * 1_000;
  }
}
