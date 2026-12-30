import assert from "node:assert/strict";
import test from "node:test";
import { ipAddressBytes, ipAddressNumber, ipFamily, ipv4Bytes, ipv6Bytes } from "../../src/node/ip-address.js";

test("IP number and byte helpers handle IPv4, scoped IPv6, and IPv4-mapped IPv6", () => {
  assert.equal(ipFamily("192.0.2.128"), 4);
  assert.equal(ipFamily("fe80::1%eth0"), 6);
  assert.equal(ipFamily("not-an-address"), undefined);

  assert.deepEqual(ipAddressNumber("192.0.2.128"), { family: 4, value: 0xc0000280n });
  assert.deepEqual(ipAddressBytes("192.0.2.128", 4), Buffer.from([192, 0, 2, 128]));
  assert.equal(ipAddressBytes("192.0.2.128", 6), undefined);
  assert.deepEqual(ipv4Bytes("not-an-address"), undefined);
  assert.deepEqual(ipv6Bytes("not-an-address"), undefined);

  assert.deepEqual(ipAddressNumber("::ffff:192.0.2.128"), { family: 6, value: 0xffffc0000280n });
  assert.deepEqual(ipv6Bytes("::ffff:192.0.2.128"), Buffer.from([
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 255, 255, 192, 0, 2, 128,
  ]));
  assert.deepEqual(ipv6Bytes("fe80::1%eth0"), Buffer.from([
    0xfe, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
  ]));
});
