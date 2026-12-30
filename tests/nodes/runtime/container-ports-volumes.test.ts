import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!;
const app = { name: "app", image: "app" };
const volumes = [{ name: "files", emptyDir: {} }, { name: "disk", persistentVolumeClaim: { claimName: "claim" } },
  { name: "scratch", ephemeral: { volumeClaimTemplate: { spec: { accessModes: ["ReadWriteOnce"],
    resources: { requests: { storage: "1Gi" } } } } } }];

function normalize(spec: Record<string, unknown>) {
  return normalizeObject({ metadata: { name: "app" }, spec: { containers: [app], ...spec } }, pods, "ns");
}

function invalid(field: string) {
  return (error: unknown) => error instanceof ApiError && error.details.causes?.some((cause) => cause.field === field) === true;
}

test("Container ports validate names, numbers and protocols", () => {
  const prefix = "spec.containers[0].ports[0]";
  for (const [port, field] of [
    [{ name: "123", containerPort: 80 }, ".name"],
    [{ name: "bad--name", containerPort: 80 }, ".name"],
    [{ containerPort: 0 }, ".containerPort"],
    [{ containerPort: 65536 }, ".containerPort"],
    [{ containerPort: 80, hostPort: -1 }, ".hostPort"],
    [{ containerPort: 80, protocol: "ICMP" }, ".protocol"],
  ] as Array<[object, string]>) {
    assert.throws(() => normalize({ containers: [{ ...app, ports: [port] }] }), invalid(prefix + field));
  }
  assert.throws(() => normalize({ containers: [{ ...app, ports: [
    { name: "web", containerPort: 80 }, { name: "web", containerPort: 81 },
  ] }] }), invalid("spec.containers[0].ports[1].name"));
});

test("Host port conflicts follow container concurrency and protocol", () => {
  const port = { containerPort: 80, hostPort: 8080, protocol: "TCP" };
  const second = { name: "second", image: "app", ports: [port] };
  assert.throws(() => normalize({ containers: [{ ...app, ports: [port] }, second] }),
    invalid("spec.containers[1].ports[0].hostPort"));
  assert.doesNotThrow(() => normalize({ containers: [{ ...app, ports: [port] },
    { ...second, ports: [{ ...port, protocol: "UDP" }] }], initContainers: [
    { name: "first-init", image: "app", ports: [port] }, { name: "second-init", image: "app", ports: [port] },
  ] }));
  assert.throws(() => normalize({ hostNetwork: true, containers: [{ ...app, ports: [port] }] }),
    invalid("spec.containers[0].ports[0].hostPort"));
  assert.doesNotThrow(() => normalize({ hostNetwork: true, containers: [{ ...app, ports: [{ containerPort: 80 }] }] }));
});

test("Volume mounts and devices resolve their sources and keep paths distinct", () => {
  const prefix = "spec.containers[0]";
  const withMounts = (volumeMounts: object[], volumeDevices: object[] = []) =>
    normalize({ volumes, containers: [{ ...app, volumeMounts, volumeDevices }] });
  assert.doesNotThrow(() => withMounts([{ name: "files", mountPath: "/a" }, { name: "files", mountPath: "/b" }],
    [{ name: "disk", devicePath: "/dev/data" }, { name: "scratch", devicePath: "/dev/scratch" }]));
  assert.throws(() => withMounts([{ name: "missing", mountPath: "/a" }]), invalid(prefix + ".volumeMounts[0].name"));
  assert.throws(() => withMounts([{ name: "files", mountPath: "/a" }, { name: "disk", mountPath: "/a" }]),
    invalid(prefix + ".volumeMounts[1].mountPath"));
  assert.throws(() => withMounts([], [{ name: "files", devicePath: "/dev/data" }]), invalid(prefix + ".volumeDevices[0].name"));
  assert.throws(() => withMounts([], [{ name: "disk", devicePath: "/dev/../data" }]),
    invalid(prefix + ".volumeDevices[0].devicePath"));
  assert.throws(() => withMounts([{ name: "disk", mountPath: "/dev/data" }], [{ name: "disk", devicePath: "/dev/data" }]),
    invalid(prefix + ".volumeMounts[0].name"));
  assert.throws(() => withMounts([], [{ name: "disk", devicePath: "/dev/data" }, { name: "scratch", devicePath: "/dev/data" }]),
    invalid(prefix + ".volumeDevices[1].devicePath"));
});

test("Template host-network ports may omit the host port", () => {
  const deployments = registry.getByPlural("deployments", "apps")!;
  const template = (hostPort?: number) => ({ metadata: { name: "app" }, spec: { selector: { matchLabels: { app: "app" } },
    template: { metadata: { labels: { app: "app" } }, spec: { hostNetwork: true,
      containers: [{ ...app, ports: [{ containerPort: 80, ...(hostPort === undefined ? {} : { hostPort }) }] }] } } } });
  assert.doesNotThrow(() => normalizeObject(template(), deployments, "ns"));
  assert.throws(() => normalizeObject(template(8080), deployments, "ns"),
    invalid("spec.template.spec.containers[0].ports[0].hostPort"));
});
