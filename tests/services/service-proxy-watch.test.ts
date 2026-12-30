import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import { KubernetesServiceProxy } from "../../src/node/service-proxy.js";

const servicesPath = "/api/v1/services";
const slicesPath = "/apis/discovery.k8s.io/v1/endpointslices";
const nodesPath = "/api/v1/nodes";

function node(zone: string, ip: string, resourceVersion: string): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Node",
    metadata: { name: "worker", resourceVersion, labels: { "topology.kubernetes.io/zone": zone } },
    status: { addresses: [{ type: "InternalIP", address: ip }] },
  };
}

function untilAborted(signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise(resolve => signal.addEventListener("abort", () => resolve(), { once: true }));
}

test("Node changes replace the initial proxy topology through deletion and recreation", { timeout: 10_000 }, async () => {
  const stop = new AbortController();
  const initial = node("a", "192.0.2.1", "10");
  const moved = node("b", "192.0.2.2", "11");
  const syncs: Array<[string | undefined, string[]]> = [];
  const errors: unknown[] = [];
  let synced: (() => void) | undefined;
  const api = {
    async list() { return { items: [], metadata: { resourceVersion: "10" } }; },
    async get() { return initial; },
    async *watch(path: string, _query: Record<string, string>, signal: AbortSignal) {
      if (path === nodesPath) {
        for (const event of [
          { type: "MODIFIED", object: moved },
          { type: "DELETED", object: moved },
          { type: "ADDED", object: node("c", "2001:db8::3", "13") },
        ]) {
          const flushed = new Promise<void>(resolve => { synced = resolve; });
          yield event;
          await flushed;
        }
        stop.abort();
      }
      await untilAborted(signal);
    },
  } as unknown as KubernetesApiClient;
  const proxy = new KubernetesServiceProxy(api, {
    async sync(_services, _slices, _worker, zone, _signal, addresses) {
      syncs.push([zone, addresses ?? []]);
      synced?.();
    },
  }, { nodeName: "worker", minSyncPeriodMs: 1, onError: error => errors.push(error) });
  await proxy.run(stop.signal);
  assert.deepEqual(errors, []);
  assert.deepEqual(syncs, [
    ["a", ["192.0.2.1"]], ["b", ["192.0.2.2"]], [undefined, []], ["c", ["2001:db8::3"]],
  ]);
});

test("proxy publishes only complete Service and EndpointSlice lists and restarts an expired relist", { timeout: 10_000 }, async () => {
  const stop = new AbortController();
  const syncs: string[][][] = [], versions: string[] = [], errors: unknown[] = [];
  const calls: string[] = [];
  let serviceLists = 0;
  const api = {
    async get() { return node("a", "192.0.2.1", "10"); },
    async list(path: string) {
      const { pathname, searchParams } = new URL(path, "http://localhost");
      const first = !searchParams.has("continue");
      const service = pathname === servicesPath;
      if (service && first) serviceLists++;
      const resourceVersion = service ? String(serviceLists) : "8";
      calls.push([pathname, searchParams.get("limit"), searchParams.get("continue")].join(":"));
      if (service && !first && serviceLists === 2) throw new KubernetesApiError(410, "Expired", "page expired");
      const name = resourceVersion + (first ? "a" : "b");
      return {
        metadata: { resourceVersion, continue: first ? "more +/" : "" },
        items: [{ apiVersion: service ? "v1" : "discovery.k8s.io/v1", kind: service ? "Service" : "EndpointSlice",
          metadata: { namespace: "default", name } }],
      };
    },
    async *watch(path: string, query: Record<string, string>, signal: AbortSignal) {
      if (path === servicesPath) {
        versions.push(query.resourceVersion!);
        if (versions.length === 1) throw new KubernetesApiError(410, "Expired", "watch expired");
      }
      if (path === slicesPath) yield { type: "BOOKMARK", object: { metadata: { resourceVersion: "8" } } };
      await untilAborted(signal);
    },
  } as unknown as KubernetesApiClient;
  const proxy = new KubernetesServiceProxy(api, {
    async sync(services, slices) {
      syncs.push([services, slices].map(items => items.map(item => item.metadata.name!)));
      if (syncs.length === 2) stop.abort();
    },
  }, { nodeName: "worker", minSyncPeriodMs: 1, onError: error => errors.push(error) });
  await proxy.run(stop.signal);
  assert.deepEqual(errors, []);
  assert.deepEqual(syncs, [
    [["1a", "1b"], ["8a", "8b"]],
    [["3a", "3b"], ["8a", "8b"]],
  ]);
  assert.deepEqual(versions, ["1", "3"]);
  assert.deepEqual(calls.sort(), [servicesPath, servicesPath, servicesPath, slicesPath]
    .flatMap(path => [path + ":500:", path + ":500:more +/"]).sort());
});
