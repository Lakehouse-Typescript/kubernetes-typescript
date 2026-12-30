import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { IpvsNetlink, ipvsDestinationKey, ipvsServiceKey, type IpvsDestination, type IpvsService } from "../../../src/node/ipvs-netlink.js";
import { LinuxIpvsServiceProxyBackend } from "../../../src/node/ipvs-service-proxy.js";

test("IPVS reconciles owned services, drains active TCP destinations and releases bindings", { skip: process.platform !== "linux" }, async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "ipvs-backend-"));
  const binary = join(directory, "ip.cjs"), log = join(directory, "commands"), state = join(directory, "state");
  await writeFile(binary, `#!${process.execPath}\nrequire('node:fs').appendFileSync(${JSON.stringify(log)}, JSON.stringify(process.argv.slice(2)) + '\\n');\n`, { mode: 0o755 });
  const services = new Map<string, IpvsService>(), destinations = new Map<string, Map<string, IpvsDestination>>();
  const operations: string[] = [];
  const socket = {
    async services() { return [...services.values()]; },
    async service(operation: string, service: IpvsService) {
      operations.push("service/" + operation);
      const key = ipvsServiceKey(service);
      if (operation === "delete") { services.delete(key); destinations.delete(key); }
      else services.set(key, service);
    },
    async destinations(service: IpvsService) { return [...(destinations.get(ipvsServiceKey(service))?.values() ?? [])]; },
    async destination(operation: string, service: IpvsService, destination: IpvsDestination) {
      operations.push("destination/" + operation + "/" + destination.weight);
      const key = ipvsServiceKey(service), entries = destinations.get(key) ?? new Map<string, IpvsDestination>();
      const id = ipvsDestinationKey(destination, service.family);
      if (operation === "delete") entries.delete(id); else entries.set(id, destination);
      destinations.set(key, entries);
    },
    close() { operations.push("close"); },
  };
  context.mock.method(IpvsNetlink, "open", async () => socket as unknown as IpvsNetlink);
  const backend = new LinuxIpvsServiceProxyBackend({ ipBinary: binary, stateDirectory: state });
  let bound = false;
  Object.assign(backend, {
    async initialize() {},
    async interfaces() { return [
      { device: "eth0", address: "10.0.0.1", family: 4, scope: "global" },
      ...(bound ? [{ device: "kts-ipvs0", address: "10.96.0.10", family: 4, scope: "global" }] : []),
    ]; },
    iptables: { async syncPlans() { operations.push("iptables"); }, async stop() { operations.push("stop"); } },
  });
  const service = { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { clusterIP: "10.96.0.10", ports: [{ name: "http", port: 80 }] } };
  const slice = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "web-1", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
    ports: [{ name: "http", port: 8080 }], endpoints: [{ addresses: ["10.244.0.1"] }, { addresses: ["10.244.0.2"] }] };
  const signal = new AbortController().signal;
  try {
    await backend.sync([service], [slice], "node", undefined, signal);
    assert.deepEqual(operations, ["service/add", "destination/add/1", "destination/add/1", "iptables", "close"]);
    assert.deepEqual(JSON.parse(await readFile(join(state, "ipvs-state.json"), "utf8")).services.length, 1);
    assert.deepEqual(JSON.parse((await readFile(log, "utf8")).trim()), ["address", "add", "10.96.0.10/32", "dev", "kts-ipvs0"]);
    bound = true;
    const entries = [...destinations.values()][0]!;
    const removed = [...entries.values()].find((entry) => entry.address === "10.244.0.2")!;
    removed.active = 1;
    operations.length = 0;
    await backend.sync([service], [{ ...slice, endpoints: [slice.endpoints[0]!] }], "node", undefined, signal);
    assert.deepEqual(operations, ["destination/update/0", "iptables", "close"]);
    assert.equal(removed.weight, 1);
    operations.length = 0;
    await backend.sync([], [], "node", undefined, signal);
    assert.deepEqual(operations, ["iptables", "service/delete", "close"]);
    assert.deepEqual(JSON.parse(await readFile(join(state, "ipvs-state.json"), "utf8")).services, []);
    const commands = (await readFile(log, "utf8")).trim().split("\n").map((line) => JSON.parse(line) as string[]);
    assert.deepEqual(commands[1], ["address", "delete", "10.96.0.10/32", "dev", "kts-ipvs0"]);
    await backend.stop();
    assert.equal(operations.at(-1), "stop");
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("IPVS backend validates options, parses interface addresses, and rejects foreign dummy links", async () => {
  const directory = await mkdtemp(join(tmpdir(), "ipvs-interface-"));
  try {
    assert.throws(() => new LinuxIpvsServiceProxyBackend({ scheduler: "ROUNDROBIN" }), /Invalid IPVS scheduler/);
    assert.throws(() => new LinuxIpvsServiceProxyBackend({ nodePortAddresses: ["not-a-cidr"] }), /Invalid NodePort CIDR/);

    const addressBinary = join(directory, "address.cjs");
    const addressOutput = [
      { ifname: "eth0", addr_info: [
        { local: "10.0.0.1", scope: "global" }, { scope: "host" }, { local: "invalid", scope: "host" },
      ] },
      { ifname: 4, addr_info: [{ local: "192.0.2.1", scope: "global" }] },
      { ifname: "eth1", ifalias: "external", linkinfo: { info_kind: "veth" },
        addr_info: [{ local: "2001:db8::1", scope: "global" }] },
    ];
    await writeFile(addressBinary,
      `#!${process.execPath}\nconsole.log(${JSON.stringify(JSON.stringify(addressOutput))});\n`, { mode: 0o755 });
    const addressBackend = new LinuxIpvsServiceProxyBackend({ ipBinary: addressBinary });
    const addressReader = addressBackend as unknown as {
      interfaces(signal: AbortSignal): Promise<Array<{
        device: string;
        address: string;
        family: 4 | 6;
        scope: string | undefined;
        kind: string | undefined;
        alias: string | undefined;
      }>>;
    };
    assert.deepEqual(await addressReader.interfaces(new AbortController().signal), [
      { device: "eth0", address: "10.0.0.1", family: 4, scope: "global", kind: undefined, alias: undefined },
      { device: "eth1", address: "2001:db8::1", family: 6, scope: "global", kind: "veth", alias: "external" },
    ]);

    for (const link of [
      { info_kind: "bridge", ifalias: "kubernetes-typescript-ipvs" },
      { info_kind: "dummy", ifalias: "owned-by-someone-else" },
    ]) {
      const linkBinary = join(directory, `link-${link.info_kind}.cjs`);
      const linkOutput = [{ ifname: "kts-ipvs0", linkinfo: { info_kind: link.info_kind }, ifalias: link.ifalias }];
      await writeFile(linkBinary,
        `#!${process.execPath}\nconsole.log(${JSON.stringify(JSON.stringify(linkOutput))});\n`, { mode: 0o755 });
      const linkBackend = new LinuxIpvsServiceProxyBackend({ ipBinary: linkBinary });
      const linkInitializer = linkBackend as unknown as { initialize(signal: AbortSignal): Promise<void> };
      await assert.rejects(linkInitializer.initialize(new AbortController().signal), /dummy interface name is already in use/);
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
});
