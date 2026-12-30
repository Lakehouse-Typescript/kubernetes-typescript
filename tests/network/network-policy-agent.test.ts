import assert from "node:assert/strict";
import test from "node:test";
import { ipBlockAllowedCidrs } from "../../src/node/network-policy-agent.js";

test("IPBlock exceptions become valid remaining IPv4 CIDRs", () => {
  assert.deepEqual(ipBlockAllowedCidrs("192.0.2.0/30", ["192.0.2.1/32"]), [
    "192.0.2.0/32",
    "192.0.2.2/31",
  ]);
});

test("IPBlock exceptions become valid remaining IPv6 CIDRs", () => {
  assert.deepEqual(ipBlockAllowedCidrs("2001:db8::/126", ["2001:db8::1/128"]), [
    "2001:db8:0:0:0:0:0:0/128",
    "2001:db8:0:0:0:0:0:2/127",
  ]);
});

test("overlapping IPBlock exceptions are merged", () => {
  assert.deepEqual(ipBlockAllowedCidrs("10.0.0.0/29", ["10.0.0.2/31", "10.0.0.3/32"]), [
    "10.0.0.0/31",
    "10.0.0.4/30",
  ]);
});

test("IPBlock exception cannot extend outside its CIDR", () => {
  assert.throws(() => ipBlockAllowedCidrs("192.0.2.0/24", ["198.51.100.0/24"]), /outside its CIDR/);
});
