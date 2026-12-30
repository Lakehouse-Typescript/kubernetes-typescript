import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { podDnsCauses } from "../../../src/api/pod-dns.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import { formPodDnsConfig, parseNodeResolverConfig } from "../../../src/node/pod-dns-config.js";

test("Pod DNS combines cluster searches with the last node search line and overrides options", () => {
  const host = parseNodeResolverConfig("nameserver 192.0.2.1\nnameserver 2001:db8::1\nsearch old.example\nsearch corp.example. svc.cluster.local .\noptions timeout:2 ndots:1\noptions timeout:4 rotate\n");
  assert.deepEqual(host, { servers: ["192.0.2.1", "2001:db8::1"], searches: ["corp.example", "svc.cluster.local"],
    options: ["timeout:4", "ndots:1", "rotate"] });
  const result = formPodDnsConfig({ dnsPolicy: "ClusterFirst", dnsConfig: {
    nameservers: ["192.0.2.2"], searches: ["corp.example", "extra.example"], options: [{ name: "ndots", value: "2" }, { name: "rotate" }],
  } }, "default", "cluster.local", ["10.96.0.10"], host);
  assert.deepEqual(result.config, { servers: ["10.96.0.10", "192.0.2.2"],
    searches: ["default.svc.cluster.local", "svc.cluster.local", "cluster.local", "corp.example", "extra.example"],
    options: ["ndots:2", "rotate"] });
  assert.deepEqual(result.warnings, []);
});

test("Pod DNS policies honor host networking, missing cluster DNS, and explicit settings", () => {
  const host = { servers: ["192.0.2.1"], searches: ["corp.example"], options: ["timeout:2"] };
  const form = (spec: Record<string, unknown>, cluster = ["10.96.0.10"]) => formPodDnsConfig(spec, "ns", "cluster.local", cluster, host);
  assert.deepEqual(form({ dnsPolicy: "Default" }).config, host);
  assert.deepEqual(form({ dnsPolicy: "ClusterFirst", hostNetwork: true }).config, host);
  assert.equal(form({ dnsPolicy: "ClusterFirstWithHostNet", hostNetwork: true }).config.servers[0], "10.96.0.10");
  assert.deepEqual(form({ dnsPolicy: "None", dnsConfig: { nameservers: ["2001:db8::2"] } }).config,
    { servers: ["2001:db8::2"], searches: [], options: [] });
  assert.deepEqual(form({}, []).config, host);
  assert.equal(form({}, []).warnings[0]?.reason, "MissingClusterDNS");
});

test("Pod DNS limits preserve priority and report truncation", () => {
  const host = { servers: ["192.0.2.1"], searches: Array.from({ length: 40 }, (_, i) => "search" + i + ".example"), options: [] };
  const result = formPodDnsConfig({ dnsConfig: { nameservers: ["192.0.2.2", "192.0.2.3", "192.0.2.4"] } },
    "default", "cluster.local", ["10.96.0.10"], host);
  assert.deepEqual(result.config.servers, ["10.96.0.10", "192.0.2.2", "192.0.2.3"]);
  assert.equal(result.config.searches.length, 32);
  assert.equal(result.config.searches[0], "default.svc.cluster.local");
  assert.equal(result.warnings[0]?.reason, "DNSConfigForming");
  const long = formPodDnsConfig({ dnsPolicy: "None", dnsConfig: { searches: Array.from({ length: 12 }, (_, i) => "a".repeat(200) + i) } },
    "default", "cluster.local", [], host);
  assert.ok(Buffer.byteLength(long.config.searches.join(" ")) <= 2048);
  assert.equal(long.warnings[0]?.reason, "DNSConfigForming");
});

test("Pod DNS validation checks policy, nameservers, searches and option names", () => {
  assert.deepEqual(podDnsCauses({ dnsPolicy: "None", dnsConfig: {
    nameservers: ["2001:db8::1", "192.0.2.1"], searches: [".", "_tcp.example."], options: [{ name: "ndots", value: "2" }],
  } }), []);
  assert.equal(podDnsCauses({ dnsPolicy: "None" })[0]?.field, "spec.dnsConfig");
  const causes = podDnsCauses({ dnsPolicy: "invalid", dnsConfig: { nameservers: ["bad", "1.1.1.1", "2.2.2.2", "3.3.3.3"],
    searches: ["bad..example"], options: [{ name: "" }] } }, "spec.template.spec");
  assert.deepEqual(causes.map((cause) => cause.field), ["spec.template.spec.dnsPolicy", "spec.template.spec.dnsConfig.nameservers",
    "spec.template.spec.dnsConfig.nameservers[0]", "spec.template.spec.dnsConfig.searches[0]", "spec.template.spec.dnsConfig.options[0].name"]);
  const emptyNameservers = podDnsCauses({ dnsPolicy: "None", dnsConfig: { nameservers: [] } });
  assert.equal(emptyNameservers[0]?.reason, "FieldValueRequired");
  const longSearch = podDnsCauses({ dnsConfig: { searches: ["a".repeat(2049)] } });
  assert.ok(longSearch.some((cause) => cause.field === "spec.dnsConfig.searches" && /2048/.test(cause.message ?? "")));
});

test("Pod DNS validation covers numeric nameservers and oversized search lists", () => {
  const causes = podDnsCauses({ dnsConfig: {
    nameservers: [5, "01.02.03.04", "999.999.999.999"],
    searches: [5, "a".repeat(254), ...Array.from({ length: 33 }, (_, index) => "search" + index + ".example")],
  } });
  assert.deepEqual(causes.map((cause) => cause.field), [
    "spec.dnsConfig.nameservers[0]",
    "spec.dnsConfig.nameservers[2]",
    "spec.dnsConfig.searches",
    "spec.dnsConfig.searches[0]",
    "spec.dnsConfig.searches[1]",
  ]);
});

test("Pod and workload templates validate DNS settings at their own paths", () => {
  const registry = new ResourceRegistry();
  const spec = { containers: [{ name: "app", image: "app" }], dnsPolicy: "None" };
  const pod = registry.getByPlural("pods")!;
  const deployment = registry.getByPlural("deployments", "apps")!;
  const hasCause = (field: string) => (error: unknown): boolean =>
    error instanceof ApiError && error.details.causes?.some((cause) => cause.field === field) === true;
  assert.throws(() => normalizeObject({ metadata: { name: "app" }, spec }, pod, "default"), hasCause("spec.dnsConfig"));
  assert.throws(() => normalizeObject({ metadata: { name: "app" }, spec: {
    selector: { matchLabels: { app: "app" } }, template: { metadata: { labels: { app: "app" } }, spec },
  } }, deployment, "default"),
    hasCause("spec.template.spec.dnsConfig"));
  const accepted = normalizeObject({ metadata: { name: "app" }, spec: { ...spec, dnsConfig: { nameservers: ["192.0.2.1"] } } }, pod, "default");
  assert.equal(accepted.kind, "Pod");
});
