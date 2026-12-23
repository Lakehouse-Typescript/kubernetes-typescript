import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { createRequire, syncBuiltinESMExports } from "node:module";
import { networkInterfaces } from "node:os";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { PowerShellHcnTransport, type HcnInventory, type HcnOperation, type HcnTransport } from "../src/node/hcn-bridge.js";
import {
  buildWindowsHcnPlan, WindowsKernelServiceProxyBackend, windowsHcnOperations,
} from "../src/node/winkernel-service-proxy.js";

const os = createRequire(import.meta.url)("node:os") as typeof import("node:os");

const networkId = "11111111-1111-1111-1111-111111111111";
const localId = "22222222-2222-2222-2222-222222222222";
const service: KubernetesObject = {
  apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
  spec: { type: "LoadBalancer", clusterIPs: ["10.0.0.10", "fd00::10"], externalIPs: ["192.0.2.10"],
    sessionAffinity: "ClientIP", ports: [{ name: "http", port: 80, nodePort: 30080 }] },
  status: { loadBalancer: { ingress: [{ ip: "192.0.2.20" }] } },
};
const slices: KubernetesObject[] = [
  { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "web-v4", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
    ports: [{ name: "http", port: 8080, protocol: "TCP" }],
    endpoints: [
      { addresses: ["10.1.0.1"], nodeName: "n1", conditions: { ready: true } },
      { addresses: ["10.2.0.2"], nodeName: "n2", conditions: { ready: true } },
      { addresses: ["10.2.0.3"], nodeName: "n2", conditions: { ready: false } },
    ] },
  { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "web-v6", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
    ports: [{ name: "http", port: 8080 }],
    endpoints: [{ addresses: ["fd01::2"], nodeName: "n2", conditions: { ready: true } }] },
];

function inventory(type = "L2Bridge"): HcnInventory {
  return {
    networks: [{ ID: networkId, Name: "cluster", Type: type, Policies: [
      { Type: "RemoteSubnetRoute", Settings: { DestinationPrefix: "10.2.0.0/16", ProviderAddress: "192.0.2.2" } },
      { Type: "RemoteSubnetRoute", Settings: { DestinationPrefix: "fd01::/64", ProviderAddress: "192.0.2.2" } },
    ] }],
    endpoints: [{ ID: `{${localId}}`, Owner: "cni", HostComputeNetwork: `{${networkId}}`,
      IpConfigurations: [{ IpAddress: "10.1.0.1" }] }],
    loadBalancers: [],
  };
}

function mapping(settings: Record<string, unknown>): Record<string, unknown> {
  return (settings.PortMappings as Record<string, unknown>[])[0]!;
}

test("HCN plans dual-stack frontends, affinity, remote endpoints and NodePorts", () => {
  const plan = buildWindowsHcnPlan(inventory(), [service], slices, "n1", undefined, ["192.0.2.1"], { networkName: "cluster", enableDsr: true });
  assert.equal(plan.endpoints.size, 2);
  assert.equal(plan.loadBalancers.size, 6);
  const balancers = [...plan.loadBalancers.values()];
  const cluster = balancers.find((item) => JSON.stringify(item.FrontendVIPs) === '["10.0.0.10"]')!;
  assert.equal(cluster.Flags, 1);
  assert.deepEqual(mapping(cluster), { Protocol: 6, InternalPort: 8080, ExternalPort: 80, DistributionType: 2, Flags: 0 });
  assert.ok((cluster.HostComputeEndpoints as string[]).includes(localId));
  const nodePorts = balancers.filter((item) => item.FrontendVIPs === undefined);
  assert.equal(nodePorts.length, 2);
  assert.ok(nodePorts.every((item) => mapping(item).ExternalPort === 30080 && mapping(item).Flags === 18));
  assert.ok(nodePorts.some((item) => item.Flags === 2));
  assert.ok(balancers.some((item) => JSON.stringify(item.FrontendVIPs) === '["192.0.2.20"]' && mapping(item).Flags === 16));
});

test("HCN leaves services assigned to another proxy unprogrammed", () => {
  const assigned = structuredClone(service);
  assigned.metadata.labels = { "service.kubernetes.io/service-proxy-name": "other" };
  const plan = buildWindowsHcnPlan(inventory(), [assigned], slices, "n1", undefined, ["192.0.2.1"], { networkName: "cluster" });
  assert.equal(plan.loadBalancers.size, 0);
  assert.equal(plan.endpoints.size, 0);
});

test("HCN plans TCP, UDP and SCTP ports and preserves ingress destinations", () => {
  for (const [protocol, number] of [["TCP", 6], ["UDP", 17], ["SCTP", 132]] as const) {
    const currentService = structuredClone(service);
    Object.assign(currentService.metadata, { annotations: { "preserve-destination": "true" } });
    const currentSpec = currentService.spec as Record<string, unknown>;
    currentSpec.ports = [{ name: "http", port: 80, nodePort: 30080, protocol }];
    const currentSlices = structuredClone(slices);
    for (const slice of currentSlices) {
      for (const port of (slice.ports as Array<Record<string, unknown>>)) port.protocol = protocol;
    }

    const plan = buildWindowsHcnPlan(
      inventory(), [currentService], currentSlices, "n1", undefined, ["192.0.2.1"], { networkName: "cluster" },
    );
    const mappings = [...plan.loadBalancers.values()].map(mapping);
    assert.ok(mappings.length > 0);
    assert.ok(mappings.every((entry) => entry.Protocol === number));
    assert.ok(mappings.some((entry) => entry.Flags === 28));
  }
});

test("HCN skips unsupported protocols and invalid Service ports", () => {
  const invalid = structuredClone(service);
  (invalid.spec as Record<string, unknown>).ports = [
    { port: 0, protocol: "TCP" },
    { port: 65_536, protocol: "UDP" },
    { port: "80", protocol: "TCP" },
    { port: 80, protocol: "ICMP" },
  ];
  const plan = buildWindowsHcnPlan(
    inventory(), [invalid], slices, "n1", undefined, ["192.0.2.1"], { networkName: "cluster" },
  );
  assert.equal(plan.loadBalancers.size, 0);
  assert.equal(plan.endpoints.size, 0);
});

test("HCN warns on mixed backend ports and skips unavailable local endpoints", () => {
  const extra = structuredClone(slices[0]!);
  extra.metadata.name = "web-extra";
  (extra.ports as Array<Record<string, unknown>>)[0]!.port = 9090;
  extra.endpoints = [{ addresses: ["10.3.0.3"], nodeName: "n2", conditions: { ready: true } }];
  const mixedPorts = buildWindowsHcnPlan(
    inventory(), [service], [...slices, extra], "n1", undefined, ["192.0.2.1"], { networkName: "cluster" },
  );
  assert.ok(mixedPorts.warnings.some((warning) => warning.includes("single backend port")));

  const local = structuredClone(service);
  Object.assign(local.spec as object, { internalTrafficPolicy: "Local", externalTrafficPolicy: "Local" });
  const localSlice = structuredClone(slices[0]!);
  localSlice.endpoints = [{ addresses: ["10.1.0.1"], nodeName: "n1", conditions: { ready: true } }];
  const noLocalEndpoint = inventory();
  noLocalEndpoint.endpoints = [];
  const localPlan = buildWindowsHcnPlan(
    noLocalEndpoint, [local], [localSlice], "n1", undefined, ["192.0.2.1"], { networkName: "cluster" },
  );
  assert.equal(localPlan.loadBalancers.size, 0);

  const unnamedService = structuredClone(service);
  (unnamedService.spec as Record<string, unknown>).ports = [{ port: 80, nodePort: 30080 }];
  const unnamedSlices = structuredClone(slices);
  for (const slice of unnamedSlices) {
    for (const port of (slice.ports as Array<Record<string, unknown>>)) delete port.name;
  }
  const unnamedExtra = structuredClone(unnamedSlices[0]!);
  unnamedExtra.metadata.name = "web-unnamed-extra";
  (unnamedExtra.ports as Array<Record<string, unknown>>)[0]!.port = 9090;
  unnamedExtra.endpoints = [{ addresses: ["10.3.0.3"], nodeName: "n2", conditions: { ready: true } }];
  const unnamedPlan = buildWindowsHcnPlan(inventory(), [unnamedService], [...unnamedSlices, unnamedExtra], "n1",
    undefined, ["192.0.2.1"], { networkName: "cluster" });
  assert.ok(unnamedPlan.warnings.some((warning) => warning.includes("single backend port for 80")));
});

test("HCN rejects a named network without an ID and handles unnamed network objects", () => {
  const state = inventory();
  delete state.networks[0]!.ID;
  assert.throws(() => buildWindowsHcnPlan(state, [], [], "n1", undefined, ["192.0.2.1"], {
    networkName: "cluster",
  }), /network cluster was not found/);
  assert.throws(() => buildWindowsHcnPlan({ networks: [{ Name: "other" }], endpoints: [], loadBalancers: [] }, [], [], "n1",
    undefined, ["192.0.2.1"], { networkName: "cluster" }), /network cluster was not found/);
});

test("HCN handles sparse Services, external names, and disabled session affinity", () => {
  const sparse: KubernetesObject = {
    apiVersion: "v1", kind: "Service", metadata: {}, spec: { ports: [{ port: 80 }] },
  };
  const sparsePlan = buildWindowsHcnPlan(
    inventory(), [sparse], [], "n1", undefined, ["192.0.2.1"], { networkName: "cluster" },
  );
  assert.equal(sparsePlan.loadBalancers.size, 0);

  const externalName = structuredClone(service);
  (externalName.spec as Record<string, unknown>).type = "ExternalName";
  assert.equal(buildWindowsHcnPlan(inventory(), [externalName], slices, "n1", undefined, ["192.0.2.1"], {
    networkName: "cluster",
  }).loadBalancers.size, 0);

  const noAffinity = structuredClone(service);
  (noAffinity.spec as Record<string, unknown>).sessionAffinity = "None";
  const plan = buildWindowsHcnPlan(
    inventory(), [noAffinity], slices, "n1", undefined, ["192.0.2.1"], { networkName: "cluster" },
  );
  assert.ok([...plan.loadBalancers.values()].every((item) => mapping(item).DistributionType === 0));

  const overlay = inventory("Overlay");
  delete overlay.networks[0]!.Policies;
  const withoutRoutes = buildWindowsHcnPlan(overlay, [service], slices, "n1", undefined, ["192.0.2.1"], {
    networkName: "cluster", sourceVip: "10.9.0.1", hostMac: "00-11-22-33-44-55",
  });
  assert.ok(withoutRoutes.endpoints.size > 0);

  const withoutSpec: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { name: "empty" } };
  assert.equal(buildWindowsHcnPlan(inventory(), [withoutSpec], [], "n1", undefined, ["192.0.2.1"], {
    networkName: "cluster",
  }).loadBalancers.size, 0);
});

test("local traffic policies and source ranges keep restricted ingress out of the HCN plan", () => {
  const local = structuredClone(service);
  Object.assign(local.spec as object, { internalTrafficPolicy: "Local", externalTrafficPolicy: "Local",
    loadBalancerSourceRanges: ["198.51.100.0/24"] });
  const plan = buildWindowsHcnPlan(inventory(), [local], slices, "n1", undefined, ["192.0.2.1"], { networkName: "cluster" });
  const balancers = [...plan.loadBalancers.values()];
  assert.equal(balancers.length, 3);
  assert.ok(balancers.every((item) => JSON.stringify(item.HostComputeEndpoints) === JSON.stringify([localId])));
  assert.ok(balancers.some((item) => item.Flags === 1 && item.FrontendVIPs === undefined));
  assert.ok(plan.warnings.some((warning) => warning.includes("loadBalancerSourceRanges")));
  assert.equal(plan.endpoints.size, 0);
});

test("overlay creates a source endpoint and uses remote subnet provider addresses", () => {
  const options = { networkName: "cluster", sourceVip: "10.9.0.1", hostMac: "00-11-22-33-44-55" };
  const plan = buildWindowsHcnPlan(inventory("Overlay"), [service], slices, "n1", undefined, ["192.0.2.1"], options);
  const endpoints = [...plan.endpoints.values()];
  const source = endpoints.find((item) => item.IpConfigurations?.[0]?.IpAddress === options.sourceVip)!;
  assert.equal(source.MacAddress, options.hostMac);
  assert.equal(source.Policies?.[0]?.Settings?.ProviderAddress, "192.0.2.1");
  const remote = endpoints.find((item) => item.IpConfigurations?.[0]?.IpAddress === "10.2.0.2")!;
  assert.equal(remote.Flags, 1);
  assert.equal(remote.MacAddress, "02-11-0a-02-00-02");
  assert.equal(remote.Policies?.[0]?.Settings?.ProviderAddress, "192.0.2.2");
  assert.ok([...plan.loadBalancers.values()].every((item) => item.SourceVIP === options.sourceVip));
  assert.throws(() => buildWindowsHcnPlan(inventory("Overlay"), [], [], "n1", undefined, [], options), /node address/);
});

test("overlay uses the node source when remote endpoints lack provider-address routes", () => {
  const state = inventory("Overlay");
  state.networks[0]!.Policies = [];
  const plan = buildWindowsHcnPlan(state, [service], slices, "n1", undefined, ["192.0.2.1"], {
    networkName: "cluster", sourceVip: "10.9.0.1", hostMac: "00-11-22-33-44-55",
  });
  assert.ok([...plan.loadBalancers.values()].some((item) => item.SourceVIP === "192.0.2.1"));
});

test("overlay reports when a network interface entry is unavailable", (context) => {
  context.mock.method(os, "networkInterfaces", () => ({ unavailable: undefined }) as never);
  syncBuiltinESMExports();
  try {
    assert.throws(() => buildWindowsHcnPlan(inventory("Overlay"), [service], slices, "n1", undefined,
      ["192.0.2.1"], { networkName: "cluster", sourceVip: "10.9.0.1" }), /interface MAC address could not be determined/);
  } finally {
    context.mock.restoreAll();
    syncBuiltinESMExports();
  }
});

test("HCN accepts legacy IDs and derives endpoint MACs for IPv4-mapped IPv6 addresses", () => {
  const legacy = inventory();
  const network = legacy.networks[0]!;
  network.Id = network.ID;
  delete network.ID;
  const currentSlice = structuredClone(slices[0]!);
  currentSlice.endpoints = [{ addresses: ["::ffff:192.0.2.3"], nodeName: "n2", conditions: { ready: true } }];
  const plan = buildWindowsHcnPlan(legacy, [service], [currentSlice], "n1", undefined, ["192.0.2.1"], {
    networkName: "cluster",
  });
  const endpoint = [...plan.endpoints.values()].find((item) => item.IpConfigurations?.[0]?.IpAddress === "192.0.2.3");
  assert.equal(endpoint?.MacAddress, "02-11-c0-00-02-03");
});

const hostInterface = Object.values(networkInterfaces()).flatMap((entries) => entries ?? [])
  .find((entry) => entry.family === "IPv4" && entry.mac !== "00:00:00:00:00:00");

test("HCN uses the matched interface MAC and expands full IPv6 addresses", {
  skip: hostInterface === undefined,
}, () => {
  assert.ok(hostInterface);
  const fullIpv6 = structuredClone(slices[1]!);
  fullIpv6.endpoints = [{
    addresses: ["fd01:0000:0000:0000:0000:0000:0000:0002"], nodeName: "n2", conditions: { ready: true },
  }];
  const plan = buildWindowsHcnPlan(inventory("Overlay"), [service], [fullIpv6], "n1", undefined,
    [hostInterface.address], { networkName: "cluster", sourceVip: "10.9.0.1" });
  const source = [...plan.endpoints.values()].find((item) => item.IpConfigurations?.[0]?.IpAddress === "10.9.0.1");
  const endpoint = [...plan.endpoints.values()].find((item) =>
    item.IpConfigurations?.[0]?.IpAddress === "fd01::2");
  assert.equal(source?.MacAddress, hostInterface.mac.replaceAll(":", "-"));
  assert.equal(endpoint?.MacAddress, "02-11-02-00-00-00");
});

test("HCN reports missing networks and invalid overlay host interfaces", () => {
  assert.throws(() => buildWindowsHcnPlan({ networks: [], endpoints: [], loadBalancers: [] }, [], [], "n1", undefined,
    ["192.0.2.1"], { networkName: "missing" }), /network missing was not found/);
  assert.throws(() => buildWindowsHcnPlan(inventory("Overlay"), [], [], "n1", undefined, ["192.0.2.1"], {
    networkName: "cluster", sourceVip: "10.9.0.1",
  }), /interface MAC address could not be determined/);
  assert.throws(() => new WindowsKernelServiceProxyBackend({ networkName: " " }), /network name must be set/);
});

test("HCN ignores malformed provider routes and reports failed inventory reads", async () => {
  const state = inventory("Overlay");
  state.networks[0]!.Policies = [
    { Type: "Other", Settings: {} },
    { Type: "RemoteSubnetRoute", Settings: {} },
    { Type: "RemoteSubnetRoute", Settings: { providerAddress: "192.0.2.2", destinationPrefix: "invalid" } },
  ];
  const plan = buildWindowsHcnPlan(state, [service], slices, "n1", undefined, ["192.0.2.1"], {
    networkName: "cluster", sourceVip: "10.9.0.1", hostMac: "00-11-22-33-44-55",
  });
  assert.ok([...plan.loadBalancers.values()].some((item) => item.SourceVIP === "192.0.2.1"));

  const backend = new WindowsKernelServiceProxyBackend({
    networkName: "cluster",
    transport: { async inventory() { throw new Error("inventory unavailable"); }, async apply() {} },
  });
  await assert.rejects(backend.sync([], [], "n1", undefined, new AbortController().signal), /inventory unavailable/);
  await backend.stop();
});

test("reconciliation is stable, deletes load balancers before endpoints and preserves foreign objects", () => {
  const state = inventory();
  const makePlan = () => buildWindowsHcnPlan(state, [service], slices, "n1", undefined, ["192.0.2.1"], { networkName: "cluster" });
  const plan = makePlan();
  const creates = windowsHcnOperations(state, plan, "n1");
  assert.equal(creates[0]?.kind, "endpoint");
  for (const operation of creates) {
    if (operation.action !== "create") continue;
    (operation.kind === "endpoint" ? state.endpoints : state.loadBalancers).push(operation.settings);
  }
  assert.deepEqual(windowsHcnOperations(state, makePlan(), "n1"), []);
  state.loadBalancers.push({ ID: "33333333-3333-3333-3333-333333333333", Owner: "other" });
  const cleanup = windowsHcnOperations(state, { endpoints: new Map(), loadBalancers: new Map(), warnings: [] }, "n1");
  assert.equal(cleanup[0]?.kind, "loadBalancer");
  assert.equal(cleanup.at(-1)?.kind, "endpoint");
  assert.ok(cleanup.every((operation) => operation.id !== localId && operation.id !== "33333333-3333-3333-3333-333333333333"));
  const first = [...plan.loadBalancers.keys()][0]!;
  state.loadBalancers = [{ ID: first, Owner: "other" }];
  assert.throws(() => windowsHcnOperations(state, plan, "n1"), /collision/);
  state.loadBalancers = [];
  const [endpointId, endpointSettings] = [...plan.endpoints.entries()][0]!;
  state.endpoints.push({ ...endpointSettings, ID: endpointId, Owner: "other" });
  assert.throws(() => windowsHcnOperations(state, plan, "n1"), /endpoint ID collision/);
});

test("HCN backend deduplicates warnings and returns after an aborted apply", async () => {
  const state = inventory();
  const warnings: string[] = [];
  const transport: HcnTransport = {
    async inventory() { return structuredClone(state); },
    async apply() {},
  };
  const backend = new WindowsKernelServiceProxyBackend({ networkName: "cluster", transport, warn: (warning) => warnings.push(warning) });
  const local = structuredClone(service);
  Object.assign(local.spec as object, {
    internalTrafficPolicy: "Local", externalTrafficPolicy: "Local", loadBalancerSourceRanges: ["198.51.100.0/24"],
  });
  const signal = new AbortController().signal;
  try {
    await backend.sync([local], slices, "n1", undefined, signal, ["192.0.2.1"]);
    const firstCount = warnings.length;
    assert.ok(firstCount > 0);
    await backend.sync([local], slices, "n1", undefined, signal, ["192.0.2.1"]);
    assert.equal(warnings.length, firstCount);
    await backend.sync([service], slices, "n1", undefined, signal, ["192.0.2.1"]);
    await backend.sync([local], slices, "n1", undefined, signal, ["192.0.2.1"]);
    assert.equal(warnings.length, firstCount * 2);
  } finally {
    await backend.stop();
  }

  const aborting = new AbortController();
  const abortingBackend = new WindowsKernelServiceProxyBackend({
    networkName: "cluster",
    transport: {
      async inventory() { return structuredClone(state); },
      async apply() { aborting.abort(); },
    },
  });
  await abortingBackend.sync([], [], "n1", undefined, aborting.signal, ["192.0.2.1"]);
  await abortingBackend.stop();
  await new WindowsKernelServiceProxyBackend({ networkName: "cluster", transport }).stop();
  await new WindowsKernelServiceProxyBackend({ networkName: "cluster" }).stop();

  const originalWarn = console.warn;
  const defaultWarnings: string[] = [];
  console.warn = (warning?: unknown) => { defaultWarnings.push(String(warning)); };
  const defaultWarningBackend = new WindowsKernelServiceProxyBackend({ networkName: "cluster", transport });
  try {
    await defaultWarningBackend.sync([local], slices, "n1", undefined, new AbortController().signal, ["192.0.2.1"]);
  } finally {
    console.warn = originalWarn;
    await defaultWarningBackend.stop();
  }
  assert.ok(defaultWarnings.length > 0);
});

test("backend reconciles changes and cleans up only its own resources", async () => {
  const state = inventory();
  const calls: HcnOperation[][] = [];
  const transport: HcnTransport = {
    async inventory() { return structuredClone(state); },
    async apply(operations) {
      calls.push(operations);
      for (const operation of operations) {
        const list = operation.kind === "endpoint" ? state.endpoints : state.loadBalancers;
        if (operation.action === "create") list.push(operation.settings);
        else {
          const index = list.findIndex((item) => item.ID === operation.id);
          if (index >= 0) list.splice(index, 1);
        }
      }
    },
  };
  const backend = new WindowsKernelServiceProxyBackend({ networkName: "cluster", transport });
  const signal = new AbortController().signal;
  await backend.sync([service], slices, "n1", undefined, signal, ["192.0.2.1"]);
  await backend.sync([service], slices, "n1", undefined, signal, ["192.0.2.1"]);
  assert.equal(calls[1]?.length, 0);
  await backend.stop();
  assert.equal(state.loadBalancers.length, 0);
  assert.equal(state.endpoints.length, 1);
  assert.equal(state.endpoints[0]?.Owner, "cni");
});

test("HCN reconciles an isolated Windows test network", {
  skip: process.platform !== "win32" || !process.env.KUBERNETES_TEST_HCN_NETWORK,
}, async () => {
  const networkName = process.env.KUBERNETES_TEST_HCN_NETWORK!;
  const vip = process.env.KUBERNETES_TEST_HCN_VIP;
  const address = process.env.KUBERNETES_TEST_HCN_ENDPOINT;
  assert.ok(vip && address, "set the isolated test network VIP and endpoint address");
  const transport = new PowerShellHcnTransport();
  const state = await transport.inventory();
  assert.equal(state.networks.find((network) => network.Name === networkName)?.Type, "L2Bridge");
  const nodeName = `hcn-test-${randomUUID()}`;
  const owner = `KubernetesTypeScriptServiceProxy/${nodeName}`;
  const backend = new WindowsKernelServiceProxyBackend({ networkName, transport });
  const testService: KubernetesObject = {
    apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { type: "ClusterIP", clusterIP: vip, ports: [{ port: 80 }] },
  };
  const testSlice: KubernetesObject = {
    apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "web", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
    ports: [{ port: 8080 }], endpoints: [{ addresses: [address], nodeName: "remote-test-node" }],
  };
  try {
    await backend.sync([testService], [testSlice], nodeName, undefined, new AbortController().signal);
    const current = await transport.inventory();
    assert.equal(current.endpoints.filter((item) => item.Owner === owner).length, 1);
    assert.equal(current.loadBalancers.filter((item) => item.Owner === owner).length, 1);
  } finally {
    await backend.stop();
  }
  const cleaned = await transport.inventory();
  assert.equal([...cleaned.endpoints, ...cleaned.loadBalancers].filter((item) => item.Owner === owner).length, 0);
});
