import assert from "node:assert/strict";
import test from "node:test";
import { DnsUpstreamPool, type DnsForwardPolicy } from "../../src/node/dns-upstream-pool.js";
import type { ResolverAddress } from "../../src/node/dns-forward-config.js";

function resolver(address: string, port?: number): ResolverAddress {
  return { address, family: 4, ...(port === undefined ? {} : { port }) };
}

async function flushMicrotasks(): Promise<void> {
  await new Promise<void>((resolve) => setImmediate(resolve));
}

test("DNS upstream policies validate configuration, deduplicate and preserve their ordering rules", (context) => {
  assert.throws(() => new DnsUpstreamPool(async () => true, "weighted" as DnsForwardPolicy), /invalid DNS forwarding policy/);
  context.mock.method(Math, "random", () => 0);

  const first = resolver("192.0.2.1"), duplicate = resolver("192.0.2.1", 53);
  const second = resolver("192.0.2.2"), third = resolver("192.0.2.3");
  const input = [first, second, third, duplicate];
  const random = new DnsUpstreamPool(async () => true);
  assert.deepEqual(random.order(input), [second, third, duplicate]);
  assert.equal(input.length, 4);

  const roundRobin = new DnsUpstreamPool(async () => true, "round_robin");
  assert.deepEqual(roundRobin.order([first, second, third, duplicate]), [duplicate, second, third]);
  assert.deepEqual(roundRobin.order([first, second, third, duplicate]), [second, third, duplicate]);
  assert.deepEqual(roundRobin.order([first, second, third, duplicate]), [third, duplicate, second]);
  assert.deepEqual(roundRobin.order([second]), [second]);
  assert.deepEqual(roundRobin.order([]), []);

  const sequential = new DnsUpstreamPool(async () => true, "sequential");
  assert.deepEqual(sequential.order([third, first, second]), [third, first, second]);
});

test("DNS upstream failures retry, move unhealthy resolvers last and honor generation changes", async (context) => {
  context.mock.timers.enable({ apis: ["setTimeout"] });
  const first = resolver("192.0.2.10"), second = resolver("192.0.2.11");
  let probes = 0;
  const pool = new DnsUpstreamPool(async () => { probes += 1; return false; }, "sequential");
  const generation = pool.generation;
  try {
    pool.failed(first, generation + 1);
    assert.equal(probes, 0);
    pool.failed(first, generation);
    pool.failed(first, generation);
    await flushMicrotasks();
    assert.equal(probes, 1);
    assert.deepEqual(pool.order([first, second]), [first, second]);

    context.mock.timers.tick(500);
    await flushMicrotasks();
    context.mock.timers.tick(500);
    await flushMicrotasks();
    assert.equal(probes, 3);
    assert.deepEqual(pool.order([first, second]), [second, first]);

    pool.succeeded(first, generation - 1);
    assert.deepEqual(pool.order([first, second]), [second, first]);
    pool.succeeded(first, generation);
    assert.deepEqual(pool.order([first, second]), [first, second]);

    pool.failed(second, generation);
    await flushMicrotasks();
    pool.stop();
    const stoppedGeneration = pool.generation;
    pool.failed(first, stoppedGeneration);
    assert.equal(probes, 4);
    pool.start();
    pool.failed(first, stoppedGeneration);
    await flushMicrotasks();
    assert.equal(probes, 5);
    pool.clear();
    assert.equal(pool.generation, stoppedGeneration + 1);
    pool.failed(first, stoppedGeneration);
    assert.equal(probes, 5);
  } finally {
    pool.stop();
  }
});

test("DNS upstream probes that throw remain under observation until cleared", async (context) => {
  context.mock.timers.enable({ apis: ["setTimeout"] });
  let probes = 0;
  const pool = new DnsUpstreamPool(async () => { probes += 1; throw new Error("probe failed"); });
  try {
    pool.failed(resolver("192.0.2.20"), pool.generation);
    await flushMicrotasks();
    assert.equal(probes, 1);
    context.mock.timers.tick(500);
    await flushMicrotasks();
    assert.equal(probes, 2);
    pool.clear();
    context.mock.timers.tick(1_000);
    await flushMicrotasks();
    assert.equal(probes, 2);
  } finally {
    pool.stop();
  }
});

test("DNS upstream health checks remove an upstream after a successful probe", async () => {
  let probes = 0;
  const pool = new DnsUpstreamPool(async () => { probes += 1; return true; });
  const upstream = resolver("192.0.2.25");
  try {
    pool.failed(upstream, pool.generation);
    await flushMicrotasks();
    pool.failed(upstream, pool.generation);
    await flushMicrotasks();
    assert.equal(probes, 2);
  } finally {
    pool.stop();
  }
});

test("DNS upstream cache limits evict the oldest health and policy entries", () => {
  const pendingProbe = new DnsUpstreamPool(() => new Promise<boolean>(() => undefined), "round_robin");
  const internal = pendingProbe as unknown as {
    health: Map<string, unknown>;
    rounds: Map<string, number>;
  };
  const generation = pendingProbe.generation;
  try {
    for (let index = 0; index < 257; index += 1) {
      pendingProbe.failed(resolver(`198.51.100.${index}`), generation);
    }
    assert.equal(internal.health.size, 256);
    pendingProbe.failed(resolver("198.51.100.0"), generation);
    assert.equal(internal.health.size, 256);

    for (let index = 0; index < 257; index += 1) {
      pendingProbe.order([resolver(`203.0.113.${index}`), resolver(`203.0.114.${index}`)]);
    }
    assert.equal(internal.rounds.size, 256);
  } finally {
    pendingProbe.clear();
  }
});

test("DNS upstream health entries expire after extended inactivity", async () => {
  const first = resolver("192.0.2.30");
  let finishProbe: ((healthy: boolean) => void) | undefined;
  const pool = new DnsUpstreamPool(() => new Promise<boolean>((resolve) => { finishProbe = resolve; }));
  const internal = pool as unknown as {
    health: Map<string, { failures: number; lastUsed: number; timer?: NodeJS.Timeout }>;
    check(key: string, state: { failures: number; lastUsed: number; timer?: NodeJS.Timeout }, resolver: ResolverAddress): Promise<void>;
  };
  try {
    pool.failed(first, pool.generation);
    const key = `4/${first.address.toLowerCase()}/53`;
    const state = internal.health.get(key);
    assert.ok(state);
    assert.ok(finishProbe);
    state.lastUsed = -61_000;
    await internal.check(key, state, first);
    assert.equal(internal.health.has(key), false);
    finishProbe(false);
    await flushMicrotasks();
  } finally {
    pool.stop();
  }
});
