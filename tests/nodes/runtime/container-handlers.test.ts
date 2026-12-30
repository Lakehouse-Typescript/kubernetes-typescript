import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { validateContainerHandlers } from "../../../src/api/container-handlers.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { StatusCause } from "../../../src/api/types.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!;

function normalize(container: object, init = false) {
  const app = { name: "app", image: "app", ...container };
  return normalizeObject({ metadata: { name: "app" }, spec: init
    ? { containers: [{ name: "main", image: "app" }], initContainers: [app] }
    : { containers: [app] } }, pods, "ns");
}

function invalid(field: string) {
  return (error: unknown) => error instanceof ApiError && error.details.causes?.some((cause) => cause.field === field) === true;
}

test("Probe and lifecycle handlers accept Kubernetes actions and defaults", () => {
  for (const container of [
    { livenessProbe: { exec: { command: ["true"] } } },
    { readinessProbe: { httpGet: { port: "web", httpHeaders: [{ name: "X-Request", value: "ready" }] }, successThreshold: 2 } },
    { startupProbe: { tcpSocket: { port: 8080 }, terminationGracePeriodSeconds: 2 } },
    { readinessProbe: { grpc: { port: 50051 } } },
    { lifecycle: { postStart: { exec: { command: ["true"] } }, preStop: { sleep: { seconds: 3 } } } },
    { lifecycle: { preStop: { httpGet: { port: 8080, scheme: "HTTPS" } } } },
  ]) {
    assert.doesNotThrow(() => normalize(container));
    assert.doesNotThrow(() => normalize({ ...container, restartPolicy: "Always" }, true));
  }
});

test("Probe handlers validate unions, ports, headers and timing", () => {
  const base = "spec.containers[0]";
  const cases: Array<[object, string]> = [
    [{ livenessProbe: {} }, ".livenessProbe"],
    [{ livenessProbe: { exec: {} } }, ".livenessProbe.exec.command"],
    [{ readinessProbe: { exec: { command: ["true"] }, tcpSocket: { port: 80 } } }, ".readinessProbe.tcpSocket"],
    [{ startupProbe: { tcpSocket: { port: 0 } } }, ".startupProbe.tcpSocket.port"],
    [{ readinessProbe: { httpGet: { port: "1234" } } }, ".readinessProbe.httpGet.port"],
    [{ readinessProbe: { httpGet: { port: 80, scheme: "FTP" } } }, ".readinessProbe.httpGet.scheme"],
    [{ readinessProbe: { httpGet: { port: 80, httpHeaders: [{ name: "bad header", value: "x" }] } } }, ".readinessProbe.httpGet.httpHeaders"],
    [{ readinessProbe: { grpc: { port: "web" } } }, ".readinessProbe.grpc.port"],
    [{ livenessProbe: { exec: { command: ["true"] }, successThreshold: 2 } }, ".livenessProbe.successThreshold"],
    [{ startupProbe: { exec: { command: ["true"] }, periodSeconds: -1 } }, ".startupProbe.periodSeconds"],
    [{ readinessProbe: { exec: { command: ["true"] }, terminationGracePeriodSeconds: 1 } }, ".readinessProbe.terminationGracePeriodSeconds"],
    [{ livenessProbe: { exec: { command: ["true"] }, terminationGracePeriodSeconds: 0 } }, ".livenessProbe.terminationGracePeriodSeconds"],
  ];
  for (const [container, field] of cases) assert.throws(() => normalize(container), invalid(base + field), field);
});

test("handler validation covers malformed probe and lifecycle action records", () => {
  assert.throws(() => normalize({ livenessProbe: "invalid" }), invalid("spec.containers[0].livenessProbe"));
  assert.throws(() => normalize({ readinessProbe: { tcpSocket: "invalid" } }),
    invalid("spec.containers[0].readinessProbe.tcpSocket"));
  assert.throws(() => normalize({ readinessProbe: { httpGet: { path: "", port: 0 } } }),
    invalid("spec.containers[0].readinessProbe.httpGet.port"));
  assert.throws(() => normalize({ lifecycle: "invalid" }), invalid("spec.containers[0].lifecycle"));
  assert.doesNotThrow(() => normalize({ readinessProbe: {
    httpGet: { path: "/ready", port: 8080, scheme: "HTTP" },
  } }));

  const withGrace = (seconds: unknown) => normalizeObject({ metadata: { name: "sleep" }, spec: {
    terminationGracePeriodSeconds: 10,
    containers: [{ name: "app", image: "app", lifecycle: { preStop: { sleep: { seconds } } } }],
  } }, pods, "ns");
  assert.doesNotThrow(() => withGrace(10));
  assert.throws(() => withGrace(11), invalid("spec.containers[0].lifecycle.preStop.sleep"));
});

test("container handler validation accepts valid records and skips malformed containers", () => {
  const causes: StatusCause[] = [];
  validateContainerHandlers({ terminationGracePeriodSeconds: 10,
    containers: [null,
      { livenessProbe: "invalid", lifecycle: "invalid" },
      { readinessProbe: { tcpSocket: "invalid" }, lifecycle: { postStart: "invalid" } },
      { readinessProbe: { httpGet: { path: "/ready", port: 8080, scheme: "HTTP" } },
        lifecycle: { preStop: { sleep: { seconds: 10 } } } },
      { readinessProbe: { httpGet: { path: "", port: 0 } } },
      { lifecycle: { preStop: { sleep: {} } } },
      { lifecycle: { preStop: { sleep: { seconds: 11 } } } },
      { readinessProbe: { grpc: { port: 50051, mode: "Plaintext" } } },
      { readinessProbe: { grpc: { port: 0, mode: "Other" } } },
    ],
    initContainers: [null],
  }, "spec", causes);
  const fields = new Set(causes.map((cause) => cause.field));
  for (const field of [
    "spec.containers[1].livenessProbe", "spec.containers[1].lifecycle",
    "spec.containers[2].readinessProbe.tcpSocket", "spec.containers[2].lifecycle.postStart",
    "spec.containers[4].readinessProbe.httpGet.path", "spec.containers[4].readinessProbe.httpGet.port",
    "spec.containers[6].lifecycle.preStop.sleep", "spec.containers[8].readinessProbe.grpc.port",
    "spec.containers[8].readinessProbe.grpc.mode",
  ]) assert.ok(fields.has(field), field);
  assert.equal(fields.has("spec.containers[3].readinessProbe.httpGet.path"), false);
  assert.equal(fields.has("spec.containers[3].lifecycle.preStop.sleep"), false);
  assert.equal(fields.has("spec.containers[5].lifecycle.preStop.sleep"), false);
});

test("Lifecycle hooks and non-sidecar init containers follow Pod validation", () => {
  assert.throws(() => normalize({ lifecycle: { preStop: { sleep: { seconds: 31 } } } }),
    invalid("spec.containers[0].lifecycle.preStop.sleep"));
  assert.throws(() => normalize({ lifecycle: { postStart: {} } }), invalid("spec.containers[0].lifecycle.postStart"));
  for (const key of ["lifecycle", "livenessProbe", "readinessProbe", "startupProbe"]) {
    assert.throws(() => normalize({ [key]: {} }, true), invalid("spec.initContainers[0]." + key));
  }
});

test("Workload templates validate container handlers at their own field paths", () => {
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  const deployment = { metadata: { name: "app" }, spec: { selector: { matchLabels: { app: "app" } },
    template: { metadata: { labels: { app: "app" } },
      spec: { containers: [{ name: "app", image: "app", readinessProbe: { tcpSocket: { port: "bad--name" } } }] } } } };
  assert.throws(() => normalizeObject(deployment, deployments, "ns"),
    invalid("spec.template.spec.containers[0].readinessProbe.tcpSocket.port"));
});

test("Container handler feature gates drop new fields and preserve fields already in use", () => {
  const enabled = new ResourceRegistry(undefined, { containerStopSignals: true, grpcContainerProbeTLS: true }).getByPlural("pods")!;
  const input = { metadata: { name: "app" }, spec: { os: { name: "linux" }, containers: [{
    name: "app", image: "app", lifecycle: { stopSignal: "SIGUSR1" },
    readinessProbe: { grpc: { port: 50051, mode: "TLS" } },
  }] } };
  const withGates = normalizeObject(input, enabled, "ns");
  const dropped = normalizeObject(input, pods, "ns").spec!.containers as Array<Record<string, unknown>>;
  assert.equal(dropped[0]!.lifecycle, undefined);
  assert.equal(((dropped[0]!.readinessProbe as { grpc: Record<string, unknown> }).grpc).mode, undefined);
  const retained = normalizeObject(input, pods, "ns", { previous: withGates }).spec!.containers as Array<Record<string, unknown>>;
  assert.equal((retained[0]!.lifecycle as Record<string, unknown>).stopSignal, "SIGUSR1");
  assert.equal((retained[0]!.readinessProbe as { grpc: Record<string, unknown> }).grpc.mode, "TLS");
  assert.throws(() => normalizeObject({ ...input, spec: { containers: input.spec.containers } }, enabled, "ns"),
    invalid("spec.containers[0].lifecycle.stopSignal"));
  assert.throws(() => normalizeObject({ ...input, spec: { ...input.spec, os: { name: "windows" } } }, enabled, "ns"),
    invalid("spec.containers[0].lifecycle.stopSignal"));
  assert.doesNotThrow(() => normalizeObject({ ...input, spec: { ...input.spec, os: { name: "windows" },
    containers: [{ ...input.spec.containers[0], lifecycle: { stopSignal: "SIGTERM" } }] } }, enabled, "ns"));
  assert.throws(() => normalizeObject({ ...input, spec: { ...input.spec,
    containers: [{ ...input.spec.containers[0], readinessProbe: { grpc: { port: 50051, mode: "Other" } } }] } }, enabled, "ns"),
    invalid("spec.containers[0].readinessProbe.grpc.mode"));
});

test("Linux stop signals accept real-time signal offsets and reject out-of-range forms", () => {
  const enabled = new ResourceRegistry(undefined, { containerStopSignals: true }).getByPlural("pods")!;
  for (const stopSignal of ["SIGRTMIN+1", "SIGRTMIN+15", "SIGRTMAX-1", "SIGRTMAX-14"]) {
    assert.doesNotThrow(() => normalizeObject({ metadata: { name: "app" }, spec: { os: { name: "linux" }, containers: [{
      name: "app", image: "app", lifecycle: { stopSignal },
    }] } }, enabled, "ns"), stopSignal);
  }
  for (const stopSignal of ["SIGRTMIN+0", "SIGRTMIN+16", "SIGRTMIN+01", "SIGRTMAX-0", "SIGRTMAX-15", "SIGRTMAX+1"]) {
    assert.throws(() => normalizeObject({ metadata: { name: "app" }, spec: { os: { name: "linux" }, containers: [{
      name: "app", image: "app", lifecycle: { stopSignal },
    }] } }, enabled, "ns"), invalid("spec.containers[0].lifecycle.stopSignal"), stopSignal);
  }
});

test("HTTP probe protocols follow feature gates in workload templates", () => {
  const input = { metadata: { name: "app" }, spec: { selector: { matchLabels: { app: "app" } },
    template: { metadata: { labels: { app: "app" } }, spec: { containers: [{ name: "app", image: "app",
      readinessProbe: { httpGet: { port: 80, protocol: "HTTP2" } } }] } } } };
  const deployments = registry.getByPlural("deployments", "apps")!;
  const dropped = normalizeObject(input, deployments, "ns");
  const enabled = new ResourceRegistry(undefined, { h2cContainerProbe: true }).getByPlural("deployments", "apps")!;
  const retained = normalizeObject(input, enabled, "ns");
  const probe = (object: typeof dropped) => {
    const template = object.spec!.template as { spec: { containers: Array<{ readinessProbe: { httpGet: Record<string, unknown> } }> } };
    return template.spec.containers[0]!.readinessProbe.httpGet;
  };
  assert.equal(probe(dropped).protocol, undefined);
  assert.equal(probe(retained).protocol, "HTTP2");
  assert.equal(probe(normalizeObject(input, deployments, "ns", { previous: retained })).protocol, "HTTP2");
});
