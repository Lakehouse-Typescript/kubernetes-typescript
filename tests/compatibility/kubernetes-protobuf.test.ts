import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import {
  decodeKubernetesProtobuf, encodeKubernetesProtobuf, encodeKubernetesProtobufWatchEvent, normalizeKubernetesJsonTimes, prefersKubernetesProtobuf,
} from "../../src/api/kubernetes-protobuf.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

const fixtures = JSON.parse(readFileSync(new URL("../fixtures/kubernetes-protobuf.json", import.meta.url), "utf8")) as
  Record<string, { wire: string; object: Record<string, unknown> }>;

for (const [name, fixture] of Object.entries(fixtures)) {
  test("decodes the upstream Go " + name + " Protobuf fixture as Kubernetes JSON", () => {
    assert.deepEqual(decodeKubernetesProtobuf(Buffer.from(fixture.wire, "base64")), fixture.object);
    const encoded = encodeKubernetesProtobuf(fixture.object);
    assert.ok(encoded);
    assert.deepEqual(decodeKubernetesProtobuf(encoded), fixture.object);
  });
}

test("rejects invalid Kubernetes Protobuf envelopes", () => {
  assert.throws(() => decodeKubernetesProtobuf(Buffer.from("{}")));
  assert.throws(() => decodeKubernetesProtobuf(Buffer.from([0x6b, 0x38, 0x73, 0, 0xff])));
  assert.throws(() => decodeKubernetesProtobuf(Buffer.from([0x6b, 0x38, 0x73, 0])));
});

test("negotiates Protobuf responses and frames watch events", () => {
  assert.equal(prefersKubernetesProtobuf("application/vnd.kubernetes.protobuf,application/json"), true);
  assert.equal(prefersKubernetesProtobuf("application/json;q=1,application/vnd.kubernetes.protobuf;q=0.5"), false);
  assert.equal(prefersKubernetesProtobuf("application/vnd.kubernetes.protobuf;stream=watch", true), true);
  assert.equal(prefersKubernetesProtobuf("application/vnd.kubernetes.protobuf;as=Table"), false);
  const frame = encodeKubernetesProtobufWatchEvent("ADDED", fixtures.namespace!.object);
  assert.ok(frame);
  assert.equal(frame.readUInt32BE(0), frame.length - 4);
  assert.equal(encodeKubernetesProtobuf({ apiVersion: "example.com/v1", kind: "Widget" }), undefined);
});

test("serializes Kubernetes timestamps consistently across JSON and Protobuf", () => {
  const pod = {
    apiVersion: "v1", kind: "Pod",
    metadata: { name: "p", creationTimestamp: "2026-12-17T03:27:55.467Z", annotations: { recorded: "2026-12-17T03:27:55.467Z" } },
    status: { startTime: "2026-12-17T04:27:56.123456+01:00", conditions: [
      { type: "Ready", status: "True", lastTransitionTime: "2026-12-17T03:27:57.999Z" },
    ] },
  };
  assert.deepEqual(normalizeKubernetesJsonTimes(pod), {
    ...pod,
    metadata: { ...pod.metadata, creationTimestamp: "2026-12-17T03:27:55Z" },
    status: { startTime: "2026-12-17T03:27:56Z", conditions: [
      { type: "Ready", status: "True", lastTransitionTime: "2026-12-17T03:27:57Z" },
    ] },
  });
  const wire = encodeKubernetesProtobuf(pod);
  assert.ok(wire);
  assert.equal((decodeKubernetesProtobuf(wire).metadata as { creationTimestamp: string }).creationTimestamp, "2026-12-17T03:27:55Z");
  const managed = encodeKubernetesProtobuf({
    apiVersion: "v1", kind: "Pod", metadata: { name: "p", managedFields: [
      { manager: "test", fieldsType: "FieldsV1", fieldsV1: { "f:z": {}, "f:a": {} } },
    ] },
  });
  assert.ok(managed?.includes(Buffer.from('{"f:a":{},"f:z":{}}')));
  const event = { apiVersion: "v1", kind: "Event", metadata: { name: "e" }, eventTime: "2026-12-17T03:27:55.123456789Z" };
  assert.equal((normalizeKubernetesJsonTimes(event) as { eventTime: string }).eventTime, "2026-12-17T03:27:55.123456Z");
  const custom = { apiVersion: "example.com/v1", kind: "Widget", metadata: { creationTimestamp: "2026-12-17T03:27:55.467Z" } };
  assert.deepEqual(normalizeKubernetesJsonTimes(custom), { ...custom, metadata: { creationTimestamp: "2026-12-17T03:27:55Z" } });
  const untouched = { ...custom, metadata: { name: "w" }, spec: { creationTimestamp: "2026-12-17T03:27:55.467Z" } };
  assert.equal(normalizeKubernetesJsonTimes(untouched), untouched);
});

test("encodes inline fields and inherited values with stable wire bytes", () => {
  const pod = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "example", labels: { app: "web" } },
    spec: {
      containers: [{ name: "main", image: "nginx", env: [
        { name: "FOO", valueFrom: { configMapKeyRef: { name: "cfg", key: "foo" } } },
      ] }],
      volumes: [{ name: "settings", configMap: { name: "cfg", items: [{ key: "foo", path: "foo" }] } }],
    },
  };
  const expected = Buffer.from(
    "azhzAAoJCgJ2MRIDUG9kEmMKFQoHZXhhbXBsZVoKCgNhcHASA3dlYhJKCiIKCHNldHRpbmdzEhaaARMKBQoDY2ZnEgoKA2ZvbxIDZm9vEiQKBG1haW4SBW5naW54OhUKA0ZPTxoOGgwKBQoDY2ZnEgNmb28=",
    "base64",
  );
  assert.deepEqual(encodeKubernetesProtobuf(pod), expected);
  const inherited = Object.assign(Object.create({ metadata: pod.metadata }) as object, {
    apiVersion: pod.apiVersion, kind: pod.kind, spec: pod.spec,
  });
  assert.deepEqual(encodeKubernetesProtobuf(inherited), expected);
});

test("normalizes nested timestamps while retaining opaque values", () => {
  const timestamp = "2026-01-02T03:04:05.123456789+01:00";
  const pod = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "p", managedFields: [
      { manager: "test", time: timestamp, fieldsV1: { "f:time": timestamp } },
    ] },
    status: { containerStatuses: [{ name: "main", state: { running: { startedAt: timestamp } } }] },
  };
  assert.deepEqual(normalizeKubernetesJsonTimes(pod), {
    ...pod, metadata: { ...pod.metadata, managedFields: [
      { manager: "test", time: "2026-01-02T02:04:05Z", fieldsV1: { "f:time": timestamp } },
    ] },
    status: { containerStatuses: [{ name: "main", state: { running: { startedAt: "2026-01-02T02:04:05Z" } } }] },
  });
  assert.equal(pod.metadata.managedFields[0]?.time, timestamp);
});

test("accepts Kubernetes Protobuf creates through the API", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const url = "http://127.0.0.1:" + native.address().port + "/api/v1/namespaces";
  const headers = { authorization: "Bearer test-token", "content-type": "application/vnd.kubernetes.protobuf" };
  try {
    const response = await fetch(url, { method: "POST", headers, body: Buffer.from(fixtures.namespace!.wire, "base64") });
    const object = await response.json() as { metadata: { name: string; labels: Record<string, string> } };
    assert.equal(response.status, 201);
    assert.equal(object.metadata.name, "example");
    assert.equal(object.metadata.labels.team, "platform");
    const read = await fetch(url + "/example", { headers: { ...headers, accept: "application/vnd.kubernetes.protobuf" } });
    assert.equal(read.headers.get("content-type"), "application/vnd.kubernetes.protobuf");
    assert.equal((decodeKubernetesProtobuf(Buffer.from(await read.arrayBuffer())).metadata as { name: string }).name, "example");
    const invalid = await fetch(url, { method: "POST", headers, body: Buffer.from("invalid") });
    assert.equal(invalid.status, 400);
  } finally {
    await server.close();
  }
});

test("round trips metrics durations in Kubernetes protobuf format", () => {
  const metrics = (window: string) => ({ apiVersion: "metrics.k8s.io/v1beta1", kind: "NodeMetrics",
    metadata: { name: "worker" }, timestamp: "2026-01-01T00:00:00Z", window, usage: { cpu: "1m", memory: "1Mi" } });
  for (const window of ["0s", "1ns", "1.5µs", "1.25ms", "2.5s", "1m2s", "2h3m4s", "-1m2.5s"]) {
    const wire = encodeKubernetesProtobuf(metrics(window));
    assert.ok(wire);
    assert.deepEqual(decodeKubernetesProtobuf(wire), metrics(window));
  }
  for (const window of ["1s garbage", "bad", "2m-1s"]) {
    assert.throws(() => encodeKubernetesProtobuf(metrics(window)), /invalid Kubernetes duration/);
  }
  assert.throws(() => encodeKubernetesProtobuf({ ...metrics("1s"), timestamp: "invalid" }), /invalid Kubernetes timestamp/);
});

test("round trips OpenAPI schema unions and Kubernetes extensions", () => {
  const schema = { type: "object", "$schema": "https://json-schema.org/schema", "$ref": "#/definitions/A",
    additionalProperties: { type: "string" }, additionalItems: false,
    items: [{ type: "integer" }, { type: "string" }], dependencies: { a: ["b"], c: { type: "object" } },
    default: { key: "value" }, "x-kubernetes-preserve-unknown-fields": true, "x-kubernetes-list-type": "atomic" };
  const crd = { apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
    spec: { group: "example.com", names: { plural: "widgets", kind: "Widget" }, scope: "Namespaced",
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: schema } }] } };
  const wire = encodeKubernetesProtobuf(crd);
  assert.ok(wire);
  assert.deepEqual(decodeKubernetesProtobuf(wire), crd);
  const single = structuredClone(crd);
  single.spec.versions[0]!.schema.openAPIV3Schema.items = [{ type: "string" }];
  single.spec.versions[0]!.schema.openAPIV3Schema.additionalProperties = { type: "integer" };
  const second = encodeKubernetesProtobuf(single);
  assert.ok(second);
  assert.deepEqual(decodeKubernetesProtobuf(second), single);
});

test("protobuf negotiation honors quality, streaming and unsupported representations", () => {
  assert.equal(prefersKubernetesProtobuf(undefined), false);
  assert.equal(prefersKubernetesProtobuf("application/vnd.kubernetes.protobuf;q=0,application/json"), false);
  assert.equal(prefersKubernetesProtobuf("application/vnd.kubernetes.protobuf;q=bogus"), false);
  assert.equal(prefersKubernetesProtobuf("application/vnd.kubernetes.protobuf;q=2"), false);
  assert.equal(prefersKubernetesProtobuf("application/vnd.kubernetes.protobuf;stream=watch"), false);
  assert.equal(prefersKubernetesProtobuf("application/vnd.kubernetes.protobuf;stream=other", true), false);
  assert.equal(encodeKubernetesProtobuf(null), undefined);
  assert.equal(encodeKubernetesProtobufWatchEvent("ADDED", { kind: "Widget" }), undefined);
});
