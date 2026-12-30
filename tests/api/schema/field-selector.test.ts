import assert from "node:assert/strict";
import test from "node:test";
import { matchesFields, parseFieldSelector } from "../../../src/api/selectors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";

test("node and Pod field selectors use Kubernetes zero values", () => {
  const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "worker" }, spec: {} };
  const matches = (object: KubernetesObject, selector: string) => matchesFields(object, parseFieldSelector(selector));
  assert.equal(matches(node, "spec.unschedulable=false"), true);
  assert.equal(matches(node, "spec.unschedulable=true"), false);
  node.spec = { unschedulable: true };
  assert.equal(matches(node, "spec.unschedulable=true"), true);

  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web" }, spec: {}, status: {} };
  assert.equal(matches(pod, "spec.nodeName=,spec.hostNetwork=false,status.nominatedNodeName="), true);
  pod.spec = { nodeName: "worker", schedulerName: "default-scheduler", hostNetwork: true };
  assert.equal(matches(pod, "spec.nodeName=worker,spec.schedulerName=default-scheduler,spec.hostNetwork=true"), true);
  assert.throws(() => parseFieldSelector("spec.unknown=value", new ResourceRegistry().getByPlural("pods")), /field label not supported/);
});

test("event selectors match involved objects and source component", () => {
  const event: KubernetesObject = { apiVersion: "v1", kind: "Event", metadata: { name: "event" },
    involvedObject: { kind: "Pod", namespace: "default", name: "web" },
    source: { component: "kubelet" }, reason: "Started", type: "Normal" };
  assert.equal(matchesFields(event, parseFieldSelector("involvedObject.kind=Pod,involvedObject.namespace=default,source=kubelet")), true);
  assert.equal(matchesFields(event, parseFieldSelector("involvedObject.uid=")), true);
  assert.equal(matchesFields(event, parseFieldSelector("reason=Failed")), false);
});

test("custom resource field selectors allow namespace metadata and reject unknown operators", () => {
  const registry = new ResourceRegistry();
  const [widget] = registry.registerCustomResourceDefinition({ apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" }, spec: { group: "example.com", scope: "Namespaced",
      names: { plural: "widgets", kind: "Widget" }, versions: [{ name: "v1", served: true, storage: true,
        schema: { openAPIV3Schema: { type: "object" } } }] } });
  assert.ok(widget);
  assert.deepEqual(parseFieldSelector("metadata.namespace=team", widget), [
    { key: "metadata.namespace", operator: "equals", values: ["team"] },
  ]);
  const object: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } };
  assert.equal(matchesFields(object, [{ key: "metadata.name", operator: "unsupported", values: ["worker"] } as never]), false);
});

test("field selector defaults handle empty terms, absent status and non-scalar values", () => {
  assert.deepEqual(parseFieldSelector(",,metadata.name=worker,,"), [
    { key: "metadata.name", operator: "equals", values: ["worker"] },
  ]);

  const replicaController: KubernetesObject = { apiVersion: "v1", kind: "ReplicationController", metadata: { name: "rc" } };
  assert.equal(matchesFields(replicaController, parseFieldSelector("status.replicas=0")), true);

  const unusual: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: false as unknown as string },
    spec: { labels: { nested: true } } };
  assert.equal(matchesFields(unusual, parseFieldSelector("metadata.name=false")), true);
  assert.equal(matchesFields(unusual, parseFieldSelector("spec.labels=")), true);
});

test("Event source selectors fall back to the reporting component", () => {
  const event: KubernetesObject = { apiVersion: "v1", kind: "Event", metadata: { name: "event" },
    source: {}, reportingComponent: "controller" };
  assert.equal(matchesFields(event, parseFieldSelector("source=controller")), true);
});
