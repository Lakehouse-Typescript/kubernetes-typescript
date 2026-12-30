import assert from "node:assert/strict";
import os from "node:os";
import test from "node:test";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("API server skips interface discovery for loopback and explicit addresses", async (context) => {
  let discoveryCalls = 0;
  context.mock.method(os, "networkInterfaces", () => {
    discoveryCalls += 1;
    throw new Error("network interface discovery is unavailable");
  });

  for (const advertiseAddress of [undefined, "127.0.0.2"]) {
    const api = new KubeApiServer({
      host: "127.0.0.1",
      port: 0,
      bearerToken: "admin-token",
      ...(advertiseAddress === undefined ? {} : { advertiseAddress }),
    });
    try {
      await api.listen();
      assert.equal(discoveryCalls, 0);
    } finally {
      await api.close();
    }
  }
});

test("wildcard API listeners publish a usable interface address", async (context) => {
  let discoveryCalls = 0;
  const interfaces = {
    eth0: [
      { address: "fe80::1", family: "IPv6", internal: false, scopeid: 7, netmask: "ffff:ffff:ffff:ffff::", mac: "00:00:00:00:00:00", cidr: "fe80::1/64" },
      { address: "2001:db8::20", family: "IPv6", internal: false, scopeid: 0, netmask: "ffff:ffff:ffff:ffff::", mac: "00:00:00:00:00:00", cidr: "2001:db8::20/64" },
      { address: "192.0.2.20", family: "IPv4", internal: false, netmask: "255.255.255.0", mac: "00:00:00:00:00:00", cidr: "192.0.2.20/24" },
      { address: "127.0.0.1", family: "IPv4", internal: true, netmask: "255.0.0.0", mac: "00:00:00:00:00:00", cidr: "127.0.0.1/8" },
    ],
  } as ReturnType<typeof os.networkInterfaces>;
  context.mock.method(os, "networkInterfaces", () => {
    discoveryCalls += 1;
    return interfaces;
  });

  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  (api as unknown as { host: string }).host = "0.0.0.0";
  try {
    await api.listen();
    assert.equal(discoveryCalls, 1);

    const state = api as unknown as {
      backingStore: { get(resource: unknown, namespace: string, name: string): Promise<{ subsets?: unknown } | undefined> };
      registry: { getByPlural(plural: string): unknown };
    };
    const resource = state.registry.getByPlural("endpoints");
    assert.ok(resource);
    const endpoints = await state.backingStore.get(resource, "default", "kubernetes");
    assert.deepEqual(endpoints?.subsets, [{
      addresses: [{ ip: "192.0.2.20" }],
      ports: [{ name: "https", port: api.address?.port, protocol: "TCP" }],
    }]);
  } finally {
    await api.close();
  }
});

test("wildcard API listeners reject when no usable interface address exists", async (context) => {
  context.mock.method(os, "networkInterfaces", () => ({
    lo: [{ address: "127.0.0.1", family: "IPv4", internal: true, netmask: "255.0.0.0", mac: "00:00:00:00:00:00", cidr: "127.0.0.1/8" }],
    eth0: [{ address: "fe80::1", family: "IPv6", internal: false, scopeid: 3,
      netmask: "ffff:ffff:ffff:ffff::", mac: "00:00:00:00:00:00", cidr: "fe80::1/64" }],
  }) as ReturnType<typeof os.networkInterfaces>);

  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  (api as unknown as { host: string }).host = "0.0.0.0";
  await assert.rejects(api.listen(), /set an API advertise address for a wildcard listener/);
  await api.close();
});
