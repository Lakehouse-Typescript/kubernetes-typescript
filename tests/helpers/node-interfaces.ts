import { syncBuiltinESMExports } from "node:module";
import os from "node:os";
import type { TestContext } from "node:test";

// Keep node tests independent of the host's interfaces and MAC addresses.
export function mockNodeInterfaces(context: TestContext): void {
  const interfaces: ReturnType<typeof os.networkInterfaces> = {
    lo: [
      { address: "127.0.0.1", family: "IPv4", netmask: "255.0.0.0", mac: "00:00:00:00:00:00", internal: true, cidr: "127.0.0.1/8" },
      { address: "::1", family: "IPv6", netmask: "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", scopeid: 0,
        mac: "00:00:00:00:00:00", internal: true, cidr: "::1/128" },
    ],
    eth0: [{ address: "192.0.2.42", family: "IPv4", netmask: "255.255.255.0", mac: "02:00:00:00:00:42",
      internal: false, cidr: "192.0.2.42/24" }],
  };
  const mock = context.mock.method(os, "networkInterfaces", () => interfaces);
  syncBuiltinESMExports();
  context.after(() => {
    mock.mock.restore();
    syncBuiltinESMExports();
  });
}
