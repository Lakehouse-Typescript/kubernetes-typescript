import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { parseAdmissionCondition } from "../../src/server/admission-cel.js";
import { KubernetesCIDR, KubernetesIP } from "../../src/server/kubernetes-network-cel.js";

test("IP and CIDR values match Go netip and Kubernetes restrictions", () => {
  const fixture = JSON.parse(readFileSync(new URL("../fixtures/network-v1.37.json", import.meta.url), "utf8")) as {
    cases: Array<[string, { ip?: string; loop?: boolean; unspec?: boolean; llm?: boolean; llu?: boolean; global?: boolean; cidr?: string; masked?: string }]>;
  };
  for (const [input, expected] of fixture.cases) {
    const ip = KubernetesIP.parse(input);
    const cidr = KubernetesCIDR.parse(input);
    const actual = ip === undefined ? {} : {
      ip: ip.toString(), loop: ip.isLoopback(), unspec: ip.isUnspecified(),
      llm: ip.isLinkLocalMulticast(), llu: ip.isLinkLocalUnicast(), global: ip.isGlobalUnicast(),
    };
    assert.deepEqual(cidr === undefined ? actual : { ...actual, cidr: cidr.toString(), masked: cidr.masked().toString() }, expected, input);
  }
});

test("network CEL supports canonical addresses and prefix containment", async () => {
  const expressions = [
    'ip.isCanonical("2001:db8::abcd") && !ip.isCanonical("2001:DB8::ABCD")',
    '!isIP("::ffff:192.0.2.1") && !isIP("fe80::1%eth0") && !isIP("01.2.3.4")',
    'ip("127.0.0.1").isLoopback() && ip("::1").family() == 6',
    'ip("169.254.1.1").isLinkLocalUnicast() && ip("ff02::1").isLinkLocalMulticast()',
    'ip("10.0.0.1").isGlobalUnicast() && ip("::").isUnspecified()',
    'cidr("192.168.0.0/16").containsCIDR("192.168.10.0/24")',
    'cidr("192.168.0.0/24").containsIP(ip("192.168.0.1"))',
    'cidr("192.168.0.1/24").ip() == ip("192.168.0.1")',
    'string(cidr("192.168.0.1/24").masked()) == "192.168.0.0/24"',
    'string(ip("2001:DB8::1")) == "2001:db8::1" && cidr("::/64").prefixLength() == 64',
  ];
  for (const expression of expressions) assert.equal(await parseAdmissionCondition(expression)({}), true, expression);
  await assert.rejects(async () => parseAdmissionCondition('ip.isCanonical("bad")')({}));
  await assert.rejects(async () => parseAdmissionCondition('cidr("10.0.0.0/8").containsIP("bad")')({}));
});
