import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { buildIpvsPlan, LinuxIpvsServiceProxyBackend } from "../../../src/node/ipvs-service-proxy.js";
import { IpvsNetlink, IpvsNetlinkError, ipvsServiceKey } from "../../../src/node/ipvs-netlink.js";
import { parseIpCidr } from "../../../src/node/service-proxy.js";

test("IPVS leaves services assigned to another proxy unprogrammed", () => {
  const service: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { clusterIP: "10.96.0.10", ports: [{ name: "http", port: 80 }] } };
  const slice = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "web-1", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
    ports: [{ name: "http", port: 8080 }], endpoints: [{ addresses: ["10.244.0.2"] }] };
  const plan = () => buildIpvsPlan([service], [slice], "worker", undefined, [], [], "rr");
  assert.equal(plan().services.size, 1);
  service.metadata = { ...service.metadata, labels: { "service.kubernetes.io/service-proxy-name": "other" } };
  assert.equal(plan().services.size, 0);
});

test("IPVS plans dual-stack load balancers, local endpoints and restricted node ports", () => {
  const service: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { type: "LoadBalancer", clusterIPs: ["10.96.0.10", "fd00::10"],
      externalTrafficPolicy: "Local", sessionAffinity: "ClientIP", sessionAffinityConfig: { clientIP: { timeoutSeconds: 60 } },
      loadBalancerSourceRanges: ["192.0.2.0/24"], ports: [{ name: "http", port: 80, nodePort: 30080 }] },
    status: { loadBalancer: { ingress: [{ ip: "192.0.2.99" }] } } };
  const slice = (family: "IPv4" | "IPv6", addresses: string[]) => ({ apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: family, namespace: "default", labels: { "kubernetes.io/service-name": "web" } }, addressType: family,
    ports: [{ name: "http", port: 8080 }], endpoints: addresses.map((address, index) => ({
      addresses: [address], nodeName: index === 0 ? "worker" : "other", conditions: { ready: true },
    })) });
  const ranges = [parseIpCidr("10.0.0.0/8")!];
  const plan = buildIpvsPlan([service], [slice("IPv4", ["10.244.0.1", "10.244.0.2"]), slice("IPv6", ["fd00::1"])],
    "worker", undefined, [
      { device: "eth0", address: "10.0.0.1", family: 4, scope: "global" },
      { device: "eth1", address: "192.0.2.1", family: 4, scope: "global" },
      { device: "lo", address: "127.0.0.1", family: 4, scope: "host" },
    ], ranges, "mh");
  const lookup = (family: 4 | 6, address: string, port: number) => plan.services.get(ipvsServiceKey({ family, address, port, protocol: "tcp" }));
  assert.equal(plan.services.size, 4);
  assert.equal(lookup(4, "10.96.0.10", 80)?.destinations.size, 2);
  assert.equal(lookup(4, "192.0.2.99", 80)?.destinations.size, 1);
  assert.equal(lookup(6, "fd00::10", 80)?.destinations.size, 1);
  assert.equal(lookup(4, "10.0.0.1", 30080)?.bind, false);
  assert.equal(lookup(4, "192.0.2.1", 30080), undefined);
  assert.deepEqual(lookup(4, "10.96.0.10", 80)?.service, {
    family: 4, address: "10.96.0.10", port: 80, protocol: "tcp", scheduler: "mh", flags: 17, timeout: 60,
  });
  const filter = [...plan.plans[0]!.filter.values()].flat();
  assert.ok(filter.some((rule) => rule.includes("-s 192.0.2.0/24") && rule.endsWith("-j RETURN")));
  assert.ok(filter.some((rule) => rule.includes("-d 192.0.2.99/32") && rule.endsWith("-j DROP")));
  assert.deepEqual(plan.conflicts, []);
});

test("IPVS distinguishes unavailable endpoints from remote-only local traffic", () => {
  const service: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { type: "NodePort", clusterIP: "10.96.0.10", externalTrafficPolicy: "Local",
      internalTrafficPolicy: "Local", ports: [{ name: "http", port: 80, nodePort: 30080 }] } };
  const slice = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "web-1", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
    ports: [{ name: "http", port: 8080 }], endpoints: [{ addresses: ["10.244.0.1"], nodeName: "other" }] };
  const addresses = [{ device: "eth0", address: "10.0.0.1", family: 4 as const, scope: "global" }];
  const remote = buildIpvsPlan([service], [slice], "worker", undefined, addresses, [], "rr");
  const empty = buildIpvsPlan([service], [], "worker", undefined, addresses, [], "rr");
  assert.ok([...remote.plans[0]!.filter.values()].flat().some((rule) => rule.endsWith("-j DROP")));
  assert.ok([...empty.plans[0]!.filter.values()].flat().some((rule) => rule.endsWith("-j REJECT")));
  assert.equal([...remote.services.values()].every((entry) => entry.destinations.size === 0), true);
});

test("IPVS backend loads the kernel module when its first netlink open reports ENOENT", async (context) => {
  if (process.platform !== "linux") {
    context.skip("IPVS backend recovery requires Linux");
    return;
  }

  const directory = await mkdtemp(join(tmpdir(), "ipvs-backend-"));
  const ipBinary = join(directory, "ip"), modprobeBinary = join(directory, "modprobe");
  const modprobeLog = join(directory, "modprobe.log"), stateDirectory = join(directory, "state");
  await writeFile(ipBinary, "#!/bin/sh\nprintf '[]\\n'\n", { mode: 0o700 });
  await writeFile(modprobeBinary, `#!/bin/sh\nprintf '%s\\n' "$*" >> ${JSON.stringify(modprobeLog)}\n`, { mode: 0o700 });

  const backend = new LinuxIpvsServiceProxyBackend({ ipBinary, modprobeBinary, stateDirectory });
  const internal = backend as unknown as {
    initialized: boolean;
    iptables: { syncPlans: (...args: unknown[]) => Promise<void> };
  };
  internal.initialized = true;
  internal.iptables.syncPlans = async () => {};

  const originalOpen = IpvsNetlink.open;
  const mutableNetlink = IpvsNetlink as unknown as { open: typeof originalOpen };
  let attempts = 0, closed = false;
  const fakeNetlink = {
    services: async () => [],
    close: () => { closed = true; },
  } as unknown as IpvsNetlink;
  mutableNetlink.open = async () => {
    attempts++;
    if (attempts === 1) throw new IpvsNetlinkError(2);
    return fakeNetlink;
  };

  try {
    await backend.sync([], [], "worker", undefined, new AbortController().signal);
    assert.equal(attempts, 2);
    assert.equal(closed, true);
    assert.equal(await readFile(modprobeLog, "utf8"), "ip_vs\n");
    assert.deepEqual(JSON.parse(await readFile(join(stateDirectory, "ipvs-state.json"), "utf8")), {
      version: 1,
      services: [],
    });
  } finally {
    mutableNetlink.open = originalOpen;
    await rm(directory, { recursive: true, force: true });
  }
});
