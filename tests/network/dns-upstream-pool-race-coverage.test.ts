import assert from "node:assert/strict";
import test from "node:test";
import { DnsUpstreamPool } from "../../src/node/dns-upstream-pool.js";
import type { ResolverAddress } from "../../src/node/dns-forward-config.js";

test("a cleared DNS health check ignores its late probe result", async () => {
  const resolver: ResolverAddress = { address: "192.0.2.99", family: 4 };
  let finishProbe: ((healthy: boolean) => void) | undefined;
  let probes = 0;
  const pool = new DnsUpstreamPool(() => {
    probes += 1;
    return new Promise<boolean>((resolve) => { finishProbe = resolve; });
  });
  const internal = pool as unknown as {
    health: Map<string, { failures: number; lastUsed: number; timer?: NodeJS.Timeout }>;
    check(key: string, state: { failures: number; lastUsed: number; timer?: NodeJS.Timeout }, resolver: ResolverAddress): Promise<void>;
  };
  try {
    pool.failed(resolver, pool.generation);
    assert.ok(finishProbe);
    const key = "4/192.0.2.99/53";
    const staleState = internal.health.get(key);
    assert.ok(staleState);
    pool.clear();
    await internal.check(key, staleState, resolver);
    assert.equal(probes, 1);
    finishProbe(false);
    await new Promise<void>((resolve) => setImmediate(resolve));

    assert.deepEqual(pool.order([resolver]), [resolver]);
  } finally {
    pool.stop();
  }
});
