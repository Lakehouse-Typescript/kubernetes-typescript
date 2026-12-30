import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ipAddressBytes, type IpFamily } from "../../src/node/ip-address.js";
import { attribute, attributes, u16, u32 } from "../../src/node/linux-netlink.js";
import { conntrackEndpointKey, reconcileUdpConntrack } from "../../src/node/service-conntrack.js";

function message(type: number, payload: Buffer): Buffer {
  const size = 16 + payload.length;
  return Buffer.concat([u32(size), u16(type), u16(0), u32(1), u32(0), payload, Buffer.alloc((-size) & 3)]);
}

function tuple(family: IpFamily, source: string, destination: string, sourcePort: number, destinationPort: number, protocol = 17): Buffer {
  const offset = family === 4 ? 1 : 3;
  const ip = Buffer.concat([attribute(offset, ipAddressBytes(source, family)!), attribute(offset + 1, ipAddressBytes(destination, family)!)]);
  const ports = Buffer.concat([attribute(1, Buffer.from([protocol])), attribute(2, u16(sourcePort, true)), attribute(3, u16(destinationPort, true))]);
  return Buffer.concat([attribute(0x8001, ip), attribute(0x8002, ports)]);
}

function connection(family: IpFamily, original: Buffer, reply: Buffer): Buffer {
  return message(0x100, Buffer.concat([Buffer.from([family === 4 ? 2 : 10, 0, 0, 0]),
    attribute(0x8001, original), attribute(0x8002, reply), attribute(18, u16(7)), attribute(12, u32(99))]));
}

test("UDP conntrack keeps serving endpoints and removes stale flows from a simulated bridge", {
  skip: process.platform !== "linux",
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), "conntrack-"));
  const bridge = join(directory, "bridge");
  const script = `#!${process.execPath}
const fs = require("node:fs");
const path = require("node:path");
const os = require("node:os");
const config = JSON.parse(fs.readFileSync(path.join(__dirname, "config.json"), "utf8"));
require("node:readline").createInterface({ input: process.stdin }).on("line", (line) => {
  const frame = Buffer.from(line, "base64");
  const type = os.endianness() === "LE" ? frame.readUInt16LE(4) : frame.readUInt16BE(4);
  fs.appendFileSync(path.join(__dirname, "requests.log"), frame.toString("base64") + "\\n");
  const response = type === 0x101 ? config.dumps[frame[16]] : config.ack;
  if (response) process.stdout.write(JSON.stringify({ data: response }) + "\\n");
  process.stdout.write('{"done":true}\\n');
});
`;
  const v4 = (backend: string, protocol = 17) => connection(4,
    tuple(4, "10.1.0.1", "10.96.0.1", 30000, 53, protocol), tuple(4, backend, "10.1.0.1", 53, 30000, protocol));
  const v6 = connection(6, tuple(6, "fd00::1", "fd00::10", 30001, 53), tuple(6, "fd00::99", "fd00::1", 53, 30001));
  const dumps = { 2: Buffer.concat([v4("10.2.0.1"), v4("10.2.0.2"), v4("10.2.0.3", 6)]).toString("base64"),
    10: v6.toString("base64") };
  const plan = new Map<IpFamily, Map<string, Set<string>>>([
    [4, new Map([[conntrackEndpointKey(4, "10.96.0.1", 53)!, new Set([conntrackEndpointKey(4, "10.2.0.1", 53)!])]])],
    [6, new Map([[conntrackEndpointKey(6, "fd00::10", 53)!, new Set([conntrackEndpointKey(6, "fd00::2", 53)!])]])],
  ]);
  try {
    await writeFile(bridge, script, { mode: 0o755 });
    await writeFile(join(directory, "config.json"), JSON.stringify({ dumps, ack: message(2, u32(0)).toString("base64") }));
    assert.equal(await reconcileUdpConntrack(plan, bridge, new AbortController().signal), 2);
    const requests = (await readFile(join(directory, "requests.log"), "utf8")).trim().split("\n").map((line) => Buffer.from(line, "base64"));
    assert.equal(requests.length, 4);
    for (const frame of [requests[1]!, requests[3]!]) {
      const fields = attributes(frame.subarray(20));
      assert.ok(fields.has(1));
      assert.ok(fields.has(18));
      assert.ok(fields.has(12));
    }
    await writeFile(join(directory, "config.json"), JSON.stringify({ dumps, ack: message(2, u32(0xffff_fffe)).toString("base64") }));
    assert.equal(await reconcileUdpConntrack(plan, bridge, new AbortController().signal), 0);
    assert.equal(conntrackEndpointKey(4, "not-an-address", 53), undefined);
    assert.equal(await reconcileUdpConntrack(new Map(), bridge, new AbortController().signal), 0);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
