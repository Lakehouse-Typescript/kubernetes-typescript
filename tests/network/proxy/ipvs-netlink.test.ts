import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { IpvsNetlink, ipvsDestinationKey, ipvsServiceKey } from "../../../src/node/ipvs-netlink.js";
import { attribute, attributes, read16, read32 } from "../../../src/node/linux-netlink.js";

test("IPVS netlink encodes service and destination operations and decodes kernel replies", async () => {
  const directory = await mkdtemp(join(tmpdir(), "ipvs-netlink-"));
  const bridge = join(directory, "bridge"), log = join(directory, "requests");
  await writeFile(bridge, `#!/usr/bin/env node
import { appendFileSync } from 'node:fs';
import { endianness } from 'node:os';
import { createInterface } from 'node:readline';
const little = endianness() === 'LE';
function u16(n, network = false) { const b = Buffer.alloc(2); if (network || !little) b.writeUInt16BE(n); else b.writeUInt16LE(n); return b; }
function u32(n) { const b = Buffer.alloc(4); if (little) b.writeUInt32LE(n); else b.writeUInt32BE(n); return b; }
function read32(b, offset) { return little ? b.readUInt32LE(offset) : b.readUInt32BE(offset); }
function attr(t, v) { const size = v.length + 4; return Buffer.concat([u16(size), u16(t), v, Buffer.alloc((-size) & 3)]); }
function frame(kind, seq, data) { return Buffer.concat([u32(16 + data.length), u16(kind), u16(0), u32(seq), u32(0), data]); }
const generic = (data) => Buffer.concat([Buffer.from([1, 1, 0, 0]), data]);
for await (const line of createInterface({ input: process.stdin })) {
  const request = Buffer.from(line, 'base64'), seq = read32(request, 8), cmd = request[16];
  appendFileSync(${JSON.stringify(log)}, line + '\\n');
  let reply;
  if (cmd === 3 && (little ? request.readUInt16LE(4) : request.readUInt16BE(4)) === 16) reply = frame(16, seq, generic(attr(1, u16(42))));
  else if (cmd === 4) {
    const service = (af, protocol, address, port, scheduler) => attr(1, Buffer.concat([
      attr(1, u16(af)), attr(2, u16(protocol)), attr(3, Buffer.from(address, 'hex')), attr(4, u16(port, true)),
      attr(6, Buffer.from(scheduler + '\\0')), attr(7, Buffer.concat([u32(1), u32(0xffffffff)])), attr(8, u32(60)),
    ]));
    const first = frame(42, seq, generic(service(2, 6, '0a600001', 80, 'rr')));
    const second = frame(42, seq, generic(service(10, 17, 'fd000000000000000000000000000001', 53, 'rr')));
    reply = Buffer.concat([first, second]);
  } else if (cmd === 8) reply = frame(42, seq, generic(attr(2, Buffer.concat([
    attr(1, Buffer.from('0a010002', 'hex')), attr(2, u16(8080, true)), attr(4, u32(1)), attr(7, u32(2)), attr(8, u32(3)),
  ]))));
  else reply = frame(2, seq, u32(0));
  console.log(JSON.stringify({ data: reply.toString('base64') }));
  console.log(JSON.stringify({ done: true }));
}
`, { mode: 0o755 });
  let socket: IpvsNetlink | undefined;
  try {
    socket = await IpvsNetlink.open(bridge, new AbortController().signal);
    const services = await socket.services();
    assert.equal(services.length, 2);
    assert.equal(services[0]?.address, "10.96.0.1");
    assert.equal(services[1]?.family, 6);
    assert.equal(ipvsServiceKey(services[1]!), "6/udp/fd000000000000000000000000000001/53");
    const service = services[0]!;
    const destinations = await socket.destinations(service);
    assert.deepEqual(destinations, [{ address: "10.1.0.2", port: 8080, weight: 1, active: 2, inactive: 3 }]);
    assert.equal(ipvsDestinationKey(destinations[0]!, 4), "0a010002/8080");
    for (const operation of ["add", "update", "delete"] as const) {
      await socket.service(operation, service);
      await socket.destination(operation, service, destinations[0]!);
    }
    const requests = (await readFile(log, "utf8")).trim().split("\n").map((line) => Buffer.from(line, "base64"));
    assert.deepEqual(requests.map((request) => request[16]), [3, 4, 8, 1, 5, 2, 6, 3, 7]);
    const serviceAttributes = attributes(attributes(requests[3]!.subarray(20)).get(1)!);
    assert.equal(read16(serviceAttributes.get(1)!), 2);
    assert.equal(read16(serviceAttributes.get(4)!, true), 80);
    assert.equal(read32(serviceAttributes.get(8)!), 60);
    assert.throws(() => attributes(attribute(1, Buffer.from([1])).subarray(0, 4)), /Invalid netlink attribute/);
  } finally {
    socket?.close();
    await rm(directory, { recursive: true, force: true });
  }
});
