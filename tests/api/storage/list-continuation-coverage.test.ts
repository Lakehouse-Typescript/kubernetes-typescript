import assert from "node:assert/strict";
import test from "node:test";
import { compareListCursor, ExpiredListContinuation, ListContinuationTokens } from "../../../src/server/list-continuation.js";
import type { KubernetesObject } from "../../../src/api/types.js";

const tokens = new ListContinuationTokens();

function token(payload: string): string {
  return Buffer.from(payload, "utf8").toString("base64url");
}

function payload(start: string, namespace: unknown = "ns", rv: number | string = 1): string {
  return JSON.stringify({ v: "meta.k8s.io/v1", rv, start, resource: "pods", namespace, selector: "" });
}

test("list continuation cursor comparison defaults missing object metadata", () => {
  const object: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: {} };
  assert.equal(compareListCursor(object, {
    resource: "pods",
    selector: "",
    resourceVersion: "1",
    lastNamespace: "",
    lastName: "",
  }), 0);
});

test("list continuation tokens reject malformed envelopes and invalid cursor values", () => {
  const invalidTokens = [
    "!",
    "a",
    "a".repeat(16_385),
    token('{"v":"meta.k8s.io/v1","rv":"1","start":"ns/pod\\u0000","resource":"pods","namespace":"ns","selector":""}'),
    token(payload("ns/pod\u0000", "ns", 0)),
    token(payload("ns/pod\u0000", 17)),
    token(payload("ns/pod", "ns")),
    token(payload("ns/\u0000pod\u0000", "ns")),
    token(payload("ns/.\u0000", "ns")),
    token(payload("ns/..\u0000", "ns")),
    token('{"v":"meta.k8s.io/v1","rv":1,'),
  ];

  for (const value of invalidTokens) assert.equal(tokens.decode(value), undefined, value.slice(0, 60));
});

test("list continuation tokens round trip a valid cursor", () => {
  const cursor = {
    resource: "pods",
    namespace: "ns",
    selector: "status.phase=Running",
    resourceVersion: "17",
    lastNamespace: "ns",
    lastName: "pod",
  };
  assert.deepEqual(tokens.decode(tokens.encode(cursor)), cursor);
});

test("list continuation token creation rejects resource version zero", () => {
  assert.throws(() => tokens.encode({
    resource: "pods",
    namespace: "ns",
    selector: "",
    resourceVersion: "0",
    lastNamespace: "ns",
    lastName: "pod",
  }), /resourceVersion 0/);
});

test("expired list continuation status keeps its replacement token", () => {
  assert.equal(new ExpiredListContinuation("replacement").toStatus().metadata.continue, "replacement");
});
