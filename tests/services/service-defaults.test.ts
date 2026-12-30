import assert from "node:assert/strict";
import test from "node:test";
import { normalizeObject, ResourceRegistry } from "../../src/api/resources.js";

test("Service ports default their protocol and target port", () => {
  const service = new ResourceRegistry().getByPlural("services")!;
  const object = normalizeObject({ metadata: { name: "web" }, spec: { ports: [
    { name: "http", port: 80, targetPort: 0 }, { name: "other", port: 81 }, { name: "dns", port: 53, protocol: "UDP", targetPort: "dns" },
    { name: "https", port: 443, targetPort: 8443 }, { name: "last", port: 82, targetPort: "" },
  ] } }, service, "default");
  assert.deepEqual(object.spec?.ports, [
    { name: "http", port: 80, protocol: "TCP", targetPort: 80 }, { name: "other", port: 81, protocol: "TCP", targetPort: 81 },
    { name: "dns", port: 53, protocol: "UDP", targetPort: "dns" }, { name: "https", port: 443, protocol: "TCP", targetPort: 8443 },
    { name: "last", port: 82, protocol: "TCP", targetPort: 82 },
  ]);
  assert.equal(object.spec?.sessionAffinity, "None");
  const sticky = normalizeObject({ metadata: { name: "sticky" }, spec: {
    sessionAffinity: "ClientIP", ports: [{ port: 80 }],
  } }, service, "default");
  assert.deepEqual(sticky.spec?.sessionAffinityConfig, { clientIP: { timeoutSeconds: 10800 } });
  const none = normalizeObject({ metadata: { name: "none" }, spec: {
    ports: [{ port: 80 }], sessionAffinity: "None", sessionAffinityConfig: { clientIP: { timeoutSeconds: 42 } },
  } }, service, "default");
  assert.equal(none.spec?.sessionAffinityConfig, undefined);
});

test("Service status conditions decode omitted fields as Kubernetes zero values", () => {
  const service = new ResourceRegistry().getByPlural("services")!;
  const object = normalizeObject({ metadata: { name: "web" }, spec: { ports: [{ port: 80 }] }, status: { conditions: [
    { type: "StatusUpdate", status: "True", reason: "E2E", message: "Updated" },
    { type: "Ready", status: "False", lastTransitionTime: "2026-12-16T00:00:00Z" },
  ] } }, service, "default", { statusOnly: true });
  assert.deepEqual(object.status?.conditions, [
    { type: "StatusUpdate", status: "True", reason: "E2E", message: "Updated", lastTransitionTime: null },
    { type: "Ready", status: "False", lastTransitionTime: "2026-12-16T00:00:00Z", reason: "", message: "" },
  ]);
  assert.throws(() => normalizeObject({ metadata: { name: "web" }, spec: { ports: [{ port: 80 }] },
    status: { conditions: [{ type: "Ready", status: "True", lastTransitionTime: "invalid" }] },
  }, service, "default", { statusOnly: true }));
});
