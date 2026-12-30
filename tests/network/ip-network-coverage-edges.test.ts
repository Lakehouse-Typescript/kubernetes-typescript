import assert from "node:assert/strict";
import test from "node:test";
import { formatIpNetwork, parseLegacyIpNetwork, strictIpNetworkError } from "../../src/api/ip-network.js";

test("IP network parsing rejects malformed legacy addresses and unsafe prefixes", () => {
  assert.equal(parseLegacyIpNetwork("192.0.2.1.2/24"), undefined);
  assert.equal(parseLegacyIpNetwork("192.0.2.256/24"), undefined);
  assert.equal(parseLegacyIpNetwork("10.0.0.0/999999999999999999999"), undefined);
  assert.equal(strictIpNetworkError("::ffff:192.0.2.1/120"), "must not have an IPv4-mapped IPv6 address");
});

test("IP network formatting rejects out-of-range values and prefixes", () => {
  for (const network of [
    { family: 4 as const, bits: 32, prefix: 24, network: -1n },
    { family: 4 as const, bits: 32, prefix: 24, network: 1n << 32n },
    { family: 4 as const, bits: 32, prefix: 33, network: 0n },
  ]) assert.throws(() => formatIpNetwork(network), /invalid IP network/);
});
