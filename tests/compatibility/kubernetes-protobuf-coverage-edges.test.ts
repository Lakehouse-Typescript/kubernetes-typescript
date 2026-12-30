import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import protobuf from "protobufjs";
import {
  decodeKubernetesProtobuf,
  encodeKubernetesProtobuf,
  kubernetesProtobufListEncoder,
  normalizeKubernetesJsonTimes,
  supportsKubernetesProtobuf,
  supportsKubernetesProtobufList,
} from "../../src/api/kubernetes-protobuf.js";

interface ProtobufCatalog {
  schema: protobuf.INamespace;
  types: Record<string, string>;
}

const catalog = JSON.parse(readFileSync(new URL("../../upstream/v1.37/kubernetes-protobuf.json", import.meta.url), "utf8")) as ProtobufCatalog;
const root = protobuf.Root.fromJSON(catalog.schema);
root.resolveAll();
const envelopeType = root.lookupType("k8s.io.apimachinery.pkg.runtime.Unknown");
const protobufPrefix = Buffer.from([0x6b, 0x38, 0x73, 0]);

function decodeEnvelope(apiVersion: string | undefined, kind: string | undefined, raw: Uint8Array | undefined,
  contentEncoding?: string): Record<string, unknown> {
  const envelope = envelopeType.encode(envelopeType.fromObject({
    typeMeta: { ...(apiVersion === undefined ? {} : { apiVersion }), ...(kind === undefined ? {} : { kind }) },
    ...(raw === undefined ? {} : { raw: Buffer.from(raw).toString("base64") }),
    ...(contentEncoding === undefined ? {} : { contentEncoding }),
  })).finish();
  return decodeKubernetesProtobuf(Buffer.concat([protobufPrefix, envelope]));
}

function decodeWireMessage(apiVersion: string, kind: string, value: Record<string, unknown>): Record<string, unknown> {
  const name = catalog.types[apiVersion + "/" + kind];
  assert.ok(name, `missing Protobuf fixture type for ${apiVersion}/${kind}`);
  const type = root.lookupType(name);
  return decodeEnvelope(apiVersion, kind, type.encode(type.fromObject(value)).finish());
}

test("Kubernetes Protobuf list support validates headers and frames item batches", () => {
  assert.equal(supportsKubernetesProtobuf("v1", "Namespace"), true);
  assert.equal(supportsKubernetesProtobuf("example.com/v1", "Widget"), false);
  assert.equal(supportsKubernetesProtobufList("v1", "NamespaceList"), true);
  assert.equal(supportsKubernetesProtobufList("v1", "Namespace"), false);
  assert.equal(kubernetesProtobufListEncoder({ kind: "NamespaceList" }), undefined);
  assert.equal(kubernetesProtobufListEncoder({ apiVersion: "v1", kind: "NamespaceList", items: [] }), undefined);
  assert.equal(kubernetesProtobufListEncoder({ apiVersion: "example.com/v1", kind: "WidgetList" }), undefined);

  const encoder = kubernetesProtobufListEncoder({
    apiVersion: "v1",
    kind: "NamespaceList",
    metadata: { resourceVersion: "12" },
  });
  assert.ok(encoder);
  assert.ok(encoder.header.length > 0);
  assert.ok(encoder.encodeItems([{ apiVersion: "v1", kind: "Namespace", metadata: { name: "team" } }]).length > 0);
  for (const invalid of [-1, 0.5, Number.NaN, 0x1_0000_0000]) {
    assert.throws(() => encoder.envelopePrefix(invalid), RangeError);
  }
  assert.ok(encoder.envelopePrefix(0).length > 0);
});

test("timestamp normalization preserves malformed values and Protobuf encoding rejects invalid dates", () => {
  const malformed = {
    apiVersion: "v1",
    kind: "Event",
    eventTime: "2026-99-99T25:61:61Z",
    lastTimestamp: "not-a-timestamp",
  };
  assert.deepEqual(normalizeKubernetesJsonTimes(malformed), malformed);
  assert.throws(() => encodeKubernetesProtobuf({
    apiVersion: "v1", kind: "Event", metadata: { name: "event" },
    eventTime: "2026-99-99T25:61:61Z",
  }), /invalid Kubernetes timestamp/);
  assert.equal(encodeKubernetesProtobuf({ metadata: { name: "missing-type" } }), undefined);
});

test("Protobuf decoding preserves scalar defaults, absent timestamps, and raw embedded objects", () => {
  assert.deepEqual(decodeWireMessage("v1", "Service", { spec: { ports: [
    { port: 80, targetPort: { type: 1 } },
    { port: 81, targetPort: { type: 0 } },
    { port: 82, targetPort: { type: 0, intVal: 4 } },
    { port: 83, targetPort: {} },
  ] } }), {
    spec: { ports: [{ port: 80, targetPort: "" }, { port: 81, targetPort: 0 }, { port: 82, targetPort: 4 }, { port: 83, targetPort: 0 }] },
    apiVersion: "v1", kind: "Service",
  });
  assert.deepEqual(decodeWireMessage("authentication.k8s.io/v1", "TokenReview", { status: { user: {
    username: "alice", groups: ["dev"], extra: { scopes: { items: ["one", "two"] }, empty: {} },
  } } }), {
    status: { user: { username: "alice", groups: ["dev"], extra: { scopes: ["one", "two"], empty: [] } } },
    apiVersion: "authentication.k8s.io/v1", kind: "TokenReview",
  });
  assert.deepEqual(decodeWireMessage("v1", "Pod", { metadata: { creationTimestamp: { nanos: 7 } } }), {
    metadata: { creationTimestamp: "1970-01-01T00:00:00Z" }, apiVersion: "v1", kind: "Pod",
  });
  assert.deepEqual(decodeWireMessage("coordination.k8s.io/v1", "Lease", { spec: { renewTime: { seconds: "1" } } }), {
    spec: { renewTime: "1970-01-01T00:00:01.000000Z" }, apiVersion: "coordination.k8s.io/v1", kind: "Lease",
  });
  assert.deepEqual(decodeWireMessage("metrics.k8s.io/v1beta1", "NodeMetrics", {
    window: { duration: "0" }, usage: { cpu: {} },
  }), {
    window: "0s", usage: { cpu: "" }, apiVersion: "metrics.k8s.io/v1beta1", kind: "NodeMetrics",
  });
  const minimalPod = decodeWireMessage("v1", "Pod", { spec: {} });
  assert.equal((minimalPod.spec as Record<string, unknown>).containers, null);

  const revisionType = catalog.types["apps/v1/ControllerRevision"];
  assert.ok(revisionType);
  const type = root.lookupType(revisionType);
  const jsonPayload = Buffer.from('{"field":"value"}');
  const jsonRevision = decodeEnvelope("apps/v1", "ControllerRevision",
    type.encode(type.fromObject({ data: { raw: jsonPayload.toString("base64") } })).finish());
  assert.deepEqual(jsonRevision.data, { field: "value" });
  const nested = encodeKubernetesProtobuf({ apiVersion: "v1", kind: "Namespace", metadata: { name: "child" } });
  assert.ok(nested);
  const nestedRevision = decodeEnvelope("apps/v1", "ControllerRevision",
    type.encode(type.fromObject({ data: { raw: nested.toString("base64") } })).finish());
  assert.deepEqual(nestedRevision.data, { metadata: { name: "child" }, apiVersion: "v1", kind: "Namespace" });
});

test("Protobuf decoding rejects incomplete, unsupported, and encoded envelopes", () => {
  const namespaceType = catalog.types["v1/Namespace"];
  assert.ok(namespaceType);
  const raw = root.lookupType(namespaceType).encode({}).finish();
  assert.throws(() => decodeEnvelope(undefined, "Namespace", raw), /metadata or payload is invalid/);
  assert.throws(() => decodeEnvelope("v1", "UnknownKind", raw), /type is not supported/);
  assert.throws(() => decodeEnvelope("v1", "Namespace", raw, "identity"), /metadata or payload is invalid/);
});

test("Protobuf encoding covers numeric unions and non-string time and duration values", () => {
  const service = encodeKubernetesProtobuf({ apiVersion: "v1", kind: "Service", spec: { ports: [
    { port: 80, targetPort: 8080 }, { port: 81, targetPort: "http" },
  ] } });
  assert.ok(service);
  assert.deepEqual((decodeKubernetesProtobuf(service).spec as { ports: unknown[] }).ports, [
    { port: 80, targetPort: 8080 }, { port: 81, targetPort: "http" },
  ]);

  const token = encodeKubernetesProtobuf({ apiVersion: "authentication.k8s.io/v1", kind: "TokenReview",
    status: { user: { extra: { scopes: "malformed" } } } });
  assert.ok(token);
  assert.deepEqual(((decodeKubernetesProtobuf(token).status as { user: { extra: Record<string, string[]> } }).user).extra,
    { scopes: [] });

  const largeGeneration = encodeKubernetesProtobuf({ apiVersion: "v1", kind: "Namespace",
    metadata: { name: "large", generation: "9007199254740993" } });
  assert.ok(largeGeneration);
  assert.equal((decodeKubernetesProtobuf(largeGeneration).metadata as { generation: string }).generation, "9007199254740993");
  const safeGeneration = encodeKubernetesProtobuf({ apiVersion: "v1", kind: "Namespace", metadata: { name: "safe", generation: "7" } });
  assert.ok(safeGeneration);
  assert.equal((decodeKubernetesProtobuf(safeGeneration).metadata as { generation: number }).generation, 7);

  const metrics = encodeKubernetesProtobuf({ apiVersion: "metrics.k8s.io/v1beta1", kind: "NodeMetrics",
    metadata: { name: "worker" }, timestamp: "2026-01-01T00:00:00Z", window: 1, usage: { cpu: "1m" } });
  assert.ok(metrics);
  assert.equal(decodeKubernetesProtobuf(metrics).window, "0s");
  const zeroDuration = encodeKubernetesProtobuf({ apiVersion: "metrics.k8s.io/v1beta1", kind: "NodeMetrics",
    metadata: { name: "worker" }, timestamp: "2026-01-01T00:00:00Z", window: "0", usage: { cpu: "1m" } });
  assert.ok(zeroDuration);
  assert.equal(decodeKubernetesProtobuf(zeroDuration).window, "0s");

  const event = encodeKubernetesProtobuf({ apiVersion: "v1", kind: "Event", metadata: { name: "event" }, eventTime: 1 });
  assert.ok(event);
  assert.equal(Object.hasOwn(decodeKubernetesProtobuf(event), "eventTime"), false);
});

test("Protobuf decoding ignores an explicitly empty raw extension", () => {
  const revisionName = catalog.types["apps/v1/ControllerRevision"];
  assert.ok(revisionName);
  const revisionType = root.lookupType(revisionName);
  const dataField = revisionType.fields.data;
  assert.ok(dataField);
  const rawExtension = protobuf.Writer.create().uint32(0x0a).uint32(0).finish();
  const revision = protobuf.Writer.create().uint32((dataField.id << 3) | 2).bytes(rawExtension).finish();
  assert.deepEqual(decodeEnvelope("apps/v1", "ControllerRevision", revision), {
    apiVersion: "apps/v1", kind: "ControllerRevision",
  });
});

test("Protobuf encoding tolerates malformed optional message objects", () => {
  const wire = encodeKubernetesProtobuf({ apiVersion: "v1", kind: "Pod", spec: "malformed" });
  assert.ok(wire);
  assert.equal(decodeKubernetesProtobuf(wire).spec !== undefined, true);
});
