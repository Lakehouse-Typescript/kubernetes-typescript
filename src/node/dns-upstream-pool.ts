import type { ResolverAddress } from "./dns-forward-config.js";

export type DnsForwardPolicy = "random" | "round_robin" | "sequential";

interface UpstreamHealth {
  failures: number;
  lastUsed: number;
  timer?: NodeJS.Timeout;
}

const MAX_HEALTH_STATES = 256;
const MAX_POLICY_GROUPS = 256;
const HEALTH_INTERVAL_MS = 500;
const DOWN_AFTER_FAILURES = 3;
const UNUSED_HEALTH_MS = 60_000;

function resolverKey(resolver: ResolverAddress): string {
  return `${resolver.family}/${resolver.address.toLowerCase()}/${resolver.port ?? 53}`;
}

export class DnsUpstreamPool {
  private readonly health = new Map<string, UpstreamHealth>();
  private readonly rounds = new Map<string, number>();
  private revision = 0;
  private stopped = false;

  constructor(
    private readonly probe: (resolver: ResolverAddress) => Promise<boolean>,
    private readonly policy: DnsForwardPolicy = "random",
  ) {
    if (!["random", "round_robin", "sequential"].includes(policy)) throw new Error("invalid DNS forwarding policy");
  }

  get generation(): number {
    return this.revision;
  }

  order(resolvers: readonly ResolverAddress[]): ResolverAddress[] {
    const unique = [...new Map(resolvers.map((resolver) => [resolverKey(resolver), resolver])).values()];
    if (this.policy === "random") {
      for (let index = unique.length - 1; index > 0; index -= 1) {
        const other = Math.floor(Math.random() * (index + 1));
        [unique[index], unique[other]] = [unique[other]!, unique[index]!];
      }
    } else if (this.policy === "round_robin" && unique.length > 1) {
      const key = unique.map(resolverKey).join(",");
      const start = this.rounds.get(key) ?? 0;
      this.rounds.delete(key);
      this.rounds.set(key, (start + 1) % unique.length);
      if (this.rounds.size > MAX_POLICY_GROUPS) {
        const oldest = this.rounds.keys().next().value as string | undefined;
        if (oldest !== undefined) this.rounds.delete(oldest);
      }
      unique.push(...unique.splice(0, start));
    }
    const healthy: ResolverAddress[] = [];
    const down: ResolverAddress[] = [];
    for (const resolver of unique) {
      const state = this.health.get(resolverKey(resolver));
      if (state !== undefined) state.lastUsed = performance.now();
      ((state?.failures ?? 0) >= DOWN_AFTER_FAILURES ? down : healthy).push(resolver);
    }
    return [...healthy, ...down];
  }

  failed(resolver: ResolverAddress, generation: number): void {
    if (this.stopped || generation !== this.revision) return;
    const key = resolverKey(resolver);
    if (this.health.has(key)) return;
    if (this.health.size >= MAX_HEALTH_STATES) {
      const oldest = this.health.entries().next().value as [string, UpstreamHealth] | undefined;
      if (oldest !== undefined) this.remove(oldest[0], oldest[1]);
    }
    const state: UpstreamHealth = { failures: 0, lastUsed: performance.now() };
    this.health.set(key, state);
    void this.check(key, state, resolver);
  }

  succeeded(resolver: ResolverAddress, generation: number): void {
    if (generation !== this.revision) return;
    const key = resolverKey(resolver);
    const state = this.health.get(key);
    if (state !== undefined) this.remove(key, state);
  }

  clear(): void {
    this.revision += 1;
    for (const [key, state] of this.health) this.remove(key, state);
    this.rounds.clear();
  }

  stop(): void {
    this.stopped = true;
    this.clear();
  }

  start(): void {
    this.stopped = false;
  }

  private remove(key: string, state: UpstreamHealth): void {
    if (state.timer !== undefined) clearTimeout(state.timer);
    this.health.delete(key);
  }

  private async check(key: string, state: UpstreamHealth, resolver: ResolverAddress): Promise<void> {
    if (this.health.get(key) !== state) return;
    if (performance.now() - state.lastUsed >= UNUSED_HEALTH_MS) {
      this.remove(key, state);
      return;
    }
    let healthy = false;
    try { healthy = await this.probe(resolver); } catch { /* A failed exchange leaves the upstream under observation. */ }
    if (this.health.get(key) !== state) return;
    if (healthy) {
      this.remove(key, state);
      return;
    }
    state.failures += 1;
    state.timer = setTimeout(() => { void this.check(key, state, resolver); }, HEALTH_INTERVAL_MS);
    state.timer.unref();
  }
}
