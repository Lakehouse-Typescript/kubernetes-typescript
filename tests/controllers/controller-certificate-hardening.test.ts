import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import { CertificateController } from "../../src/cluster/certificate-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const hour = 60 * 60_000;

test("old certificate signing requests are removed like upstream", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const resource = registry.getByPlural("certificatesigningrequests", "certificates.k8s.io", "v1")!;
  const ago = (ms: number) => new Date(Date.now() - ms).toISOString();
  const create = (name: string, ageMs: number, condition?: { type: string; ageMs: number }, certificate?: string) =>
    store.create(resource, {
      apiVersion: "certificates.k8s.io/v1", kind: "CertificateSigningRequest",
      metadata: { name, uid: name, creationTimestamp: ago(ageMs) },
      spec: { request: "", signerName: "example.com/signer", usages: ["client auth"] },
      status: {
        ...(condition === undefined ? {} : { conditions: [{ type: condition.type, status: "True", lastUpdateTime: ago(condition.ageMs) }] }),
        ...(certificate === undefined ? {} : { certificate }),
      },
    });
  const issued = Buffer.from("not parsed").toString("base64");
  await create("pending-old", 25 * hour);
  await create("pending-new", 23 * hour);
  await create("denied-old", 3 * hour, { type: "Denied", ageMs: 2 * hour });
  await create("denied-new", 3 * hour, { type: "Denied", ageMs: hour / 2 });
  await create("failed-old", 3 * hour, { type: "Failed", ageMs: 2 * hour });
  await create("issued-old", 3 * hour, { type: "Approved", ageMs: 2 * hour }, issued);
  await create("issued-new", 3 * hour, { type: "Approved", ageMs: hour / 2 }, issued);
  await create("unissued-old", 30 * hour, { type: "Approved", ageMs: 25 * hour });
  await create("unissued-new", 30 * hour, { type: "Approved", ageMs: 2 * hour });
  const stop = new AbortController();
  const running = new CertificateController(store, registry).run(stop.signal);
  const names = async () => (await store.list(resource)).items.map(({ metadata }) => metadata.name).sort();
  try {
    for (let attempt = 0; attempt < 100 && (await names()).length > 4; attempt++) await new Promise((resolve) => setTimeout(resolve, 10));
    assert.deepEqual(await names(), ["denied-new", "issued-new", "pending-new", "unissued-new"]);
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});
