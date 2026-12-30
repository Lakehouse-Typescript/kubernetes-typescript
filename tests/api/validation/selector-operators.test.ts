import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { exactFieldSelectorValue, matchesFields, matchesLabels, parseFieldSelector, parseLabelSelector } from "../../../src/api/selectors.js";
import type { KubernetesObject } from "../../../src/api/types.js";

const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns",
  labels: { app: "web", tier: "frontend", count: "12", empty: "" } }, spec: { nodeName: "worker", hostNetwork: true },
  status: { podIPs: [{ ip: "192.0.2.1" }], phase: "Running" } };

test("label selectors match existence, sets, equality and numeric comparisons", () => {
  const matches = (selector: string) => matchesLabels(pod, parseLabelSelector(selector));
  for (const selector of ["", "app", "!missing", "app==web", "app!=other", "missing!=web", "app in (web,api)",
    "app notin (api,worker)", "missing notin (web)", "empty=", "empty in ()", "count>11", "count<13",
    "app=web, tier in (frontend,backend), !missing"]) assert.equal(matches(selector), true, selector);
  for (const selector of ["missing", "!app", "app=api", "app!=web", "app in (api,worker)", "missing in (web)",
    "app notin (web,api)", "count>12", "count<12", "app>1", "missing<2"]) assert.equal(matches(selector), false, selector);
  assert.deepEqual(parseLabelSelector("app in (web,,web,) ")[0]?.values, ["web", ""]);
  for (const selector of ["!", "=web", "app===web", "app in web", "app in (web", "app in (web api)",
    "app notin (web),", "bad/key/name=x", "count>abc", "count>9223372036854775808", "app=web tier=front", "!app=web"]) {
    assert.throws(() => parseLabelSelector(selector), /invalid label selector/, selector);
  }
});

test("field selectors decode escapes and use resource-specific values", () => {
  const registry = new ResourceRegistry(), pods = registry.getByPlural("pods")!;
  const match = (object: KubernetesObject, selector: string) => matchesFields(object, parseFieldSelector(selector));
  assert.equal(matchesFields(pod, parseFieldSelector("spec.host=worker,status.podIP=192.0.2.1", pods)), true);
  assert.equal(match(pod, "spec.hostNetwork=true,status.phase!=Pending"), true);
  assert.equal(match(pod, "status.podIPs="), true);
  assert.equal(match({ ...pod, status: {} }, "status.podIP="), true);
  const job: KubernetesObject = { apiVersion: "batch/v1", kind: "Job", metadata: { name: "job" }, status: { succeeded: 3 } };
  assert.equal(match(job, "status.successful=3"), true);
  assert.equal(match({ ...job, status: {} }, "status.successful=0"), true);
  const event: KubernetesObject = { apiVersion: "v1", kind: "Event", metadata: { name: "event" }, reportingComponent: "reporter" };
  assert.equal(match(event, "source=reporter"), true);
  assert.equal(exactFieldSelectorValue("spec.nodeName=worker", "spec.nodeName"), "worker");
  assert.equal(exactFieldSelectorValue("spec.nodeName!=worker", "spec.nodeName"), undefined);
  assert.equal(exactFieldSelectorValue("invalid", "spec.nodeName"), undefined);
  const escaped = parseFieldSelector("metadata.name=a\\,b\\=c\\\\d");
  assert.equal(escaped[0]?.values[0], "a,b=c\\d");
  for (const selector of ["metadata.name", "metadata.name=a\\x", "metadata.name=a\\", "metadata.name=a=b"]) {
    assert.throws(() => parseFieldSelector(selector), /field selector/);
  }
});

test("large label sets preserve empty values, missing keys and membership across objects", () => {
  const values = Array.from({ length: 512 }, (_, i) => "value-" + i);
  const list = [...values, "", values[0]].join(",");
  const inside = parseLabelSelector("team in (" + list + ")");
  const outside = parseLabelSelector("team notin (" + list + ")");
  assert.equal(inside[0]?.values.length, values.length + 1);
  for (const [labels, matches] of [
    [undefined, false], [{ team: "" }, true], [{ team: "value-511" }, true], [{ team: "other" }, false],
    [Object.create({ team: "value-1" }) as Record<string, string>, true],
  ] as const) {
    const object = { ...pod, metadata: { labels } };
    assert.equal(matchesLabels(object, inside), matches);
    assert.equal(matchesLabels(object, outside), !matches);
  }
});
