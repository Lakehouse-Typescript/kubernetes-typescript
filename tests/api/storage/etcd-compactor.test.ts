import assert from "node:assert/strict";
import test from "node:test";
import { compactEtcd, defaultEtcdCompactionIntervalMs, EtcdCompactor, validateEtcdCompactionInterval } from "../../../src/storage/etcd-compactor.js";

function simulatedEtcd() {
  let revision = 10n;
  let version = 0n;
  let value = "0";
  const compacted: string[] = [];
  const request = async (path: string, body: Record<string, unknown>, signal: AbortSignal): Promise<unknown> => {
    signal.throwIfAborted();
    if (path === "/v3/kv/compaction") {
      compacted.push(String(body.revision));
      return {};
    }
    assert.equal(path, "/v3/kv/txn");
    const compare = (body.compare as Array<{ key: string; target: string; version: string; result: string }>)[0]!;
    assert.equal(Buffer.from(compare.key, "base64").toString(), "compact_rev_key");
    assert.equal(compare.target, "VERSION");
    assert.equal(compare.result, "EQUAL");
    if (BigInt(compare.version) !== version) {
      return { header: { revision: revision.toString() }, responses: [{ response_range: { kvs: version === 0n ? [] : [{ version: version.toString() }] } }] };
    }
    const put = (body.success as Array<{ request_put: { value: string } }>)[0]!.request_put;
    value = Buffer.from(put.value, "base64").toString();
    version += 1n;
    revision += 1n;
    return { header: { revision: revision.toString() }, succeeded: true };
  };
  return { request, compacted, value: () => value };
}

test("etcd compaction coordinates replicas and keeps one interval of history", async () => {
  const etcd = simulatedEtcd();
  const first = { version: 0n, revision: 0n };
  const second = { version: 0n, revision: 0n };
  const signal = new AbortController().signal;
  await compactEtcd(etcd.request, first, signal);
  assert.deepEqual(first, { version: 1n, revision: 11n });
  assert.equal(etcd.value(), "0");
  assert.deepEqual(etcd.compacted, []);
  await compactEtcd(etcd.request, second, signal);
  assert.deepEqual(second, { version: 1n, revision: 11n });
  await compactEtcd(etcd.request, first, signal);
  assert.deepEqual(etcd.compacted, ["11"]);
  assert.equal(etcd.value(), "11");
  await compactEtcd(etcd.request, second, signal);
  assert.deepEqual(second, { version: 2n, revision: 12n });
  await compactEtcd(etcd.request, second, signal);
  assert.deepEqual(etcd.compacted, ["11", "12"]);
});

test("a failed compact preserves the successful transaction state", async () => {
  const etcd = simulatedEtcd();
  const state = { version: 0n, revision: 0n };
  const signal = new AbortController().signal;
  await compactEtcd(etcd.request, state, signal);
  await assert.rejects(compactEtcd(async (path, body, requestSignal) => {
    if (path === "/v3/kv/compaction") throw new Error("compaction unavailable");
    return etcd.request(path, body, requestSignal);
  }, state, signal), /compaction unavailable/);
  assert.deepEqual(state, { version: 2n, revision: 12n });
  await compactEtcd(etcd.request, state, signal);
  assert.deepEqual(etcd.compacted, ["12"]);
});

test("the compactor validates intervals and stops in-flight requests", async () => {
  assert.equal(validateEtcdCompactionInterval(), defaultEtcdCompactionIntervalMs);
  assert.equal(validateEtcdCompactionInterval(0), 0);
  for (const invalid of [-1, 0.5, NaN, 2_147_483_648]) assert.throws(() => validateEtcdCompactionInterval(invalid));
  let calls = 0;
  let started!: () => void;
  const entered = new Promise<void>((resolve) => { started = resolve; });
  const compactor = new EtcdCompactor(async (_path, _body, signal) => {
    calls += 1;
    started();
    return new Promise((_resolve, reject) => signal.addEventListener("abort", () => reject(signal.reason), { once: true }));
  }, 5);
  const keepAlive = setTimeout(() => {}, 5_000);
  try {
    compactor.start();
    compactor.start();
    await entered;
    await compactor.close();
    await compactor.close();
    compactor.start();
    assert.equal(calls, 1);
  } finally {
    clearTimeout(keepAlive);
    await compactor.close();
  }
});
