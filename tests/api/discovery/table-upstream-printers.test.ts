import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { supportsTableResponse, tableResponse } from "../../../src/api/table-response.js";
import type { KubernetesObject } from "../../../src/api/types.js";

// Expected cells were checked against k8s.io/kubernetes v1.37 pkg/printers/internalversion (TableGenerator with
// Wide output, as the API server's TableConvertor uses). Times sit 30 seconds inside their duration bucket.
const registry = new ResourceRegistry();
const representation = { format: "json", version: "v1", kind: "Table" } as const;
const now = Date.now();
const ago = (seconds: number) => new Date(now - seconds * 1000).toISOString().replace(/\.\d{3}Z$/, "Z");
const agoMicro = (seconds: number) => new Date(now - seconds * 1000).toISOString().replace(/\.(\d{3})Z$/, ".$1000Z");
const later = (seconds: number) => new Date(now + seconds * 1000).toISOString().replace(/\.\d{3}Z$/, "Z");
const H = 3600;
const created = ago(5 * H + 20 * 60 + 30);
const meta = (name: string, extra: Record<string, unknown> = {}) => ({ name, creationTimestamp: created, ...extra });
const nsMeta = (name: string, extra: Record<string, unknown> = {}) => meta(name, { namespace: "default", ...extra });

type Row = { cells: unknown[]; conditions?: unknown[]; object: KubernetesObject | null };
type Column = { name: string; type: string; format: string; description: string; priority: number };
type Table = { apiVersion: string; kind: string; metadata: Record<string, unknown>; columnDefinitions: Column[] | null; rows: Row[] };

function resource(plural: string, group: string, version: string) {
  const found = registry.getByPlural(plural, group, version);
  assert.ok(found, group + "/" + version + "/" + plural);
  return found;
}

function render(plural: string, group: string, version: string, object: unknown, includeObject: "Object" | "None" = "None"): Table {
  const definition = resource(plural, group, version);
  assert.equal(supportsTableResponse(definition), true, plural);
  return tableResponse(object, definition, representation, includeObject) as Table;
}

function cells(plural: string, group: string, version: string, object: Record<string, unknown>): unknown[][] {
  const table = render(plural, group, version, object);
  for (const row of table.rows) assert.equal(row.cells.length, table.columnDefinitions!.length, plural);
  return table.rows.map((row) => row.cells);
}

// Column names with "*" marking priority 1 (wide-only) columns.
function columns(plural: string, group: string, version = "v1"): string {
  const table = render(plural, group, version, { metadata: { name: "x" } });
  return table.columnDefinitions!.map((column) => column.name + (column.priority === 1 ? "*" : "")).join(",");
}

test("core and events.k8s.io Event tables fall back to event time and series", () => {
  const coreColumns = render("events", "", "v1", { metadata: { name: "x" } }).columnDefinitions!;
  assert.deepEqual(coreColumns.map(({ name, type, format, priority }) => [name, type, format, priority]), [
    ["Last Seen", "string", "", 0], ["Type", "string", "", 0], ["Reason", "string", "", 0], ["Object", "string", "", 0],
    ["Subobject", "string", "", 1], ["Source", "string", "", 1], ["Message", "string", "", 0], ["First Seen", "string", "", 1],
    ["Count", "string", "", 1], ["Name", "string", "name", 1],
  ]);
  assert.match(coreColumns[0]!.description, /^The time at which the most recent occurrence of this event was recorded/);
  assert.deepEqual(render("events", "events.k8s.io", "v1", { metadata: { name: "x" } }).columnDefinitions, coreColumns);
  const core = (object: Record<string, unknown>) => cells("events", "", "v1", { apiVersion: "v1", kind: "Event", ...object })[0]!;
  assert.deepEqual(core({ metadata: nsMeta("full"), involvedObject: { kind: "Pod", name: "web", fieldPath: "spec.containers{app}" },
    reason: "Started", message: "  started container \n", type: "Normal", source: { component: "kubelet", host: "node-1" },
    firstTimestamp: ago(3 * H + 30), lastTimestamp: ago(2 * H + 30 * 60 + 30), count: 3 }),
  ["150m", "Normal", "Started", "pod/web", "spec.containers{app}", "kubelet, node-1", "started container", "3h", 3, "full"]);
  assert.deepEqual(core({ metadata: nsMeta("scheduler"), involvedObject: { kind: "Pod", name: "web" }, reason: "Scheduled", message: "assigned",
    type: "Normal", eventTime: agoMicro(4 * H + 30), reportingComponent: "default-scheduler", reportingInstance: "default-scheduler-node-1" }),
  ["4h", "Normal", "Scheduled", "pod/web", "", "default-scheduler, default-scheduler-node-1", "assigned", "4h", 1, "scheduler"]);
  assert.deepEqual(core({ metadata: nsMeta("series"), involvedObject: { kind: "Node" }, reason: "Rebooted", message: "x", type: "Warning",
    eventTime: agoMicro(4 * H + 30), series: { count: 7, lastObservedTime: agoMicro(H + 20 * 60 + 30) }, reportingComponent: "kubelet", reportingInstance: "" }),
  ["80m", "Warning", "Rebooted", "node", "", "kubelet", "x", "4h", 7, "series"]);
  assert.deepEqual(core({ metadata: nsMeta("bare"), involvedObject: {} }),
    ["<unknown>", "", "", "", "", "", "", "<unknown>", 1, "bare"]);
  assert.deepEqual(core({ metadata: nsMeta("onlylast"), involvedObject: { kind: "Pod", name: "a" }, lastTimestamp: ago(30 * H + 30),
    count: 0, source: { host: "h" } }), ["30h", "", "", "pod/a", "", ", h", "", "<unknown>", 1, "onlylast"]);
  // strings.TrimSpace removes U+0085 but keeps U+FEFF.
  assert.deepEqual(core({ metadata: nsMeta("unicode"), involvedObject: { kind: "Pod", name: "x" }, message: "\u0085 hi \ufeff",
    firstTimestamp: ago(30 * 86_400 + 30), lastTimestamp: ago(800 * 86_400), count: 2, source: { component: "c" } }),
  ["2y70d", "", "", "pod/x", "", "c", "hi \ufeff", "30d", 2, "unicode"]);

  const events = (object: Record<string, unknown>) => cells("events", "events.k8s.io", "v1", { apiVersion: "events.k8s.io/v1", kind: "Event", ...object })[0]!;
  assert.deepEqual(events({ metadata: nsMeta("ev1"), regarding: { kind: "Deployment", name: "web", fieldPath: "x" }, note: " scaled ",
    reason: "ScalingReplicaSet", type: "Normal", eventTime: agoMicro(4 * H + 30), reportingController: "deployment-controller",
    reportingInstance: "kcm-1", series: { count: 2, lastObservedTime: agoMicro(2 * H + 30) } }),
  ["120m", "Normal", "ScalingReplicaSet", "deployment/web", "x", "deployment-controller, kcm-1", "scaled", "4h", 2, "ev1"]);
  assert.deepEqual(events({ metadata: nsMeta("ev2"), regarding: { kind: "Pod", name: "p" }, note: "legacy", reason: "Pulled", type: "Normal",
    eventTime: agoMicro(9 * H + 30), reportingController: "kubelet", reportingInstance: "node-2", deprecatedSource: { component: "kubelet-legacy" },
    deprecatedFirstTimestamp: ago(50 * H), deprecatedLastTimestamp: ago(49 * H + 30), deprecatedCount: 9 }),
  ["2d1h", "Normal", "Pulled", "pod/p", "", "kubelet-legacy, node-2", "legacy", "2d2h", 9, "ev2"]);
});

test("Endpoints and EndpointSlice tables list addresses with overflow counts", () => {
  assert.equal(columns("endpoints", ""), "Name,Endpoints,Age");
  assert.equal(columns("endpointslices", "discovery.k8s.io"), "Name,AddressType,Ports,Endpoints,Age");
  const endpoints = (name: string, subsets?: unknown[]) => cells("endpoints", "", "v1", { apiVersion: "v1", kind: "Endpoints", metadata: nsMeta(name),
    ...(subsets === undefined ? {} : { subsets }) })[0]!;
  assert.deepEqual(endpoints("none"), ["none", "<none>", "5h20m"]);
  assert.deepEqual(endpoints("many", [
    { addresses: [{ ip: "10.0.0.1" }, { ip: "fd00::1" }], ports: [{ name: "http", port: 80 }, { name: "https", port: 443 }] },
    { addresses: [{ ip: "10.0.0.9" }] }]), ["many", "10.0.0.1:80,[fd00::1]:80,10.0.0.1:443 + 2 more...", "5h20m"]);
  assert.deepEqual(endpoints("headless", [{ addresses: [{ ip: "10.0.0.1" }, { ip: "10.0.0.2" }] }]), ["headless", "10.0.0.1,10.0.0.2", "5h20m"]);
  assert.deepEqual(endpoints("notready", [{ notReadyAddresses: [{ ip: "10.0.0.1" }], ports: [{ port: 80 }] }]), ["notready", "", "5h20m"]);
  assert.deepEqual(endpoints("overflow", [{ addresses: [{ ip: "a" }, { ip: "b" }, { ip: "c" }, { ip: "d" }] }]), ["overflow", "a,b,c + 1 more...", "5h20m"]);

  const slice = (name: string, fields: Record<string, unknown>) => cells("endpointslices", "discovery.k8s.io", "v1", {
    apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: nsMeta(name), ...fields })[0]!;
  assert.deepEqual(slice("slice", { addressType: "IPv4", ports: [{ port: 80, name: "http" }, { name: "named" }, {}, { port: 9 }],
    endpoints: [{ addresses: ["10.0.0.1", "10.0.0.2"] }, { addresses: ["10.0.0.3", "10.0.0.4", "10.0.0.5"] }, {}] }),
  ["slice", "IPv4", "80,named,* + 1 more...", "10.0.0.1,10.0.0.2,10.0.0.3 + 2 more...", "5h20m"]);
  assert.deepEqual(slice("defaulted", { addressType: "IPv4", ports: [{ name: "" }], endpoints: [{ addresses: ["10.0.0.1"] }] }),
    ["defaulted", "IPv4", "<unset>", "10.0.0.1", "5h20m"]);
  assert.deepEqual(slice("empty", { addressType: "FQDN", ports: [], endpoints: [] }), ["empty", "FQDN", "<unset>", "<unset>", "5h20m"]);
});

test("storage tables print capacities, classes and CSI driver settings", () => {
  assert.equal(columns("persistentvolumes", ""),
    "Name,Capacity,Access Modes,Reclaim Policy,Status,Claim,StorageClass,VolumeAttributesClass,Reason,Age,VolumeMode*");
  assert.equal(columns("persistentvolumeclaims", ""), "Name,Status,Volume,Capacity,Access Modes,StorageClass,VolumeAttributesClass,Age,VolumeMode*");
  assert.deepEqual(cells("persistentvolumes", "", "v1", { apiVersion: "v1", kind: "PersistentVolume",
    metadata: meta("pv", { annotations: { "volume.beta.kubernetes.io/storage-class": "beta" } }),
    spec: { capacity: { storage: "1024Mi" }, accessModes: ["ReadWriteMany", "ReadWriteOnce", "ReadOnlyMany", "ReadWriteOncePod"],
      persistentVolumeReclaimPolicy: "Retain", storageClassName: "fast", claimRef: { namespace: "default", name: "claim" }, volumeMode: "Block",
      volumeAttributesClassName: "gold" }, status: { phase: "Released", reason: "Reclaimed" } }),
  [["pv", "1Gi", "RWO,ROX,RWX,RWOP", "Retain", "Released", "default/claim", "beta", "gold", "Reclaimed", "5h20m", "Block"]]);
  assert.deepEqual(cells("persistentvolumes", "", "v1", { apiVersion: "v1", kind: "PersistentVolume", metadata: meta("bare", { deletionTimestamp: ago(60) }),
    spec: { persistentVolumeReclaimPolicy: "Delete", storageClassName: "fast" }, status: { phase: "Available" } }),
  [["bare", "0", "", "Delete", "Terminating", "", "fast", "<unset>", "", "5h20m", "<unset>"]]);
  assert.deepEqual(cells("persistentvolumeclaims", "", "v1", { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: nsMeta("claim", { annotations: { "volume.beta.kubernetes.io/storage-class": "beta" } }),
    spec: { volumeName: "pv", storageClassName: "fast", volumeMode: "Filesystem", volumeAttributesClassName: "gold" },
    status: { phase: "Bound", capacity: { storage: "2048Mi" }, accessModes: ["ReadWriteOnce"] } }),
  [["claim", "Bound", "pv", "2Gi", "RWO", "beta", "gold", "5h20m", "Filesystem"]]);
  assert.deepEqual(cells("persistentvolumeclaims", "", "v1", { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: nsMeta("pending", { deletionTimestamp: ago(60) }), spec: { storageClassName: "fast" },
    status: { phase: "Pending", capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"] } }),
  [["pending", "Terminating", "", "", "", "fast", "<unset>", "5h20m", "<unset>"]]);

  assert.equal(columns("csidrivers", "storage.k8s.io"),
    "Name,AttachRequired,PodInfoOnMount,StorageCapacity,TokenRequests,RequiresRepublish,Modes,Age");
  const driver = (name: string, spec: Record<string, unknown>) => cells("csidrivers", "storage.k8s.io", "v1", {
    apiVersion: "storage.k8s.io/v1", kind: "CSIDriver", metadata: meta(name), spec })[0]!;
  assert.deepEqual(driver("csi.example.com", { attachRequired: false, podInfoOnMount: true, storageCapacity: true, requiresRepublish: true,
    tokenRequests: [{ audience: "a" }, { audience: "b", expirationSeconds: 3600 }], volumeLifecycleModes: ["Persistent", "Ephemeral"] }),
  ["csi.example.com", false, true, true, "a,b", true, "Persistent,Ephemeral", "5h20m"]);
  assert.deepEqual(driver("bare", { tokenRequests: [] }), ["bare", true, false, false, "<unset>", false, "<none>", "5h20m"]);
  assert.deepEqual(cells("csinodes", "storage.k8s.io", "v1", { apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: meta("node-1"),
    spec: { drivers: [{ name: "a" }, { name: "b" }] } }), [["node-1", 2, "5h20m"]]);
  assert.equal(columns("volumeattachments", "storage.k8s.io"), "Name,Attacher,PV,Node,Attached,Age");
  assert.equal(render("volumeattachments", "storage.k8s.io", "v1", { metadata: { name: "x" } }).columnDefinitions![1]!.format, "name");
  assert.deepEqual(cells("volumeattachments", "storage.k8s.io", "v1", { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment", metadata: meta("va"),
    spec: { attacher: "csi.example.com", nodeName: "node-1", source: { persistentVolumeName: "pv" } }, status: { attached: true } }),
  [["va", "csi.example.com", "pv", "node-1", true, "5h20m"]]);
  assert.deepEqual(cells("volumeattachments", "storage.k8s.io", "v1", { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment", metadata: meta("inline"),
    spec: { attacher: "csi.example.com", nodeName: "node-1", source: { inlineVolumeSpec: {} } } }),
  [["inline", "csi.example.com", "", "node-1", false, "5h20m"]]);
  assert.deepEqual(cells("volumeattributesclasses", "storage.k8s.io", "v1", { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttributesClass",
    metadata: meta("gold"), driverName: "csi.example.com" }), [["gold", "csi.example.com", "5h20m"]]);
});

test("StorageClass lists mark only the effective default class", () => {
  const defaultAnnotation = { "storageclass.kubernetes.io/is-default-class": "true" };
  const list = { apiVersion: "storage.k8s.io/v1", kind: "StorageClassList", metadata: { resourceVersion: "5", continue: "next", remainingItemCount: 2 }, items: [
    { metadata: meta("old", { annotations: defaultAnnotation }), provisioner: "p" },
    { metadata: { name: "new", creationTimestamp: ago(H + 30), annotations: { "storageclass.beta.kubernetes.io/is-default-class": "true" } },
      provisioner: "p", reclaimPolicy: "Retain", volumeBindingMode: "WaitForFirstConsumer", allowVolumeExpansion: true },
    { metadata: { name: "aaa", creationTimestamp: ago(H + 30), annotations: defaultAnnotation }, provisioner: "p" },
    { metadata: { name: "zzz", creationTimestamp: ago(H + 30), annotations: defaultAnnotation }, provisioner: "p" },
    { metadata: { name: "plain", creationTimestamp: ago(15 * 60 + 30), annotations: { "storageclass.kubernetes.io/is-default-class": "false" } }, provisioner: "p" },
    { metadata: { name: "untimed", annotations: defaultAnnotation }, provisioner: "p" },
  ] };
  const table = render("storageclasses", "storage.k8s.io", "v1", list);
  assert.deepEqual(table.metadata, { resourceVersion: "5", continue: "next", remainingItemCount: 2 });
  assert.deepEqual(table.rows.map((row) => row.cells), [
    ["old", "p", "Delete", "Immediate", false, "5h20m"], ["new", "p", "Retain", "WaitForFirstConsumer", true, "60m"],
    ["aaa (default)", "p", "Delete", "Immediate", false, "60m"], ["zzz", "p", "Delete", "Immediate", false, "60m"],
    ["plain", "p", "Delete", "Immediate", false, "15m"], ["untimed", "p", "Delete", "Immediate", false, "<unknown>"]]);
  const single = render("storageclasses", "storage.k8s.io", "v1", { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
    metadata: meta("single", { annotations: defaultAnnotation, resourceVersion: "7" }), provisioner: "p" });
  assert.deepEqual(single.metadata, { resourceVersion: "7" });
  assert.deepEqual(single.rows[0]?.cells, ["single", "p", "Delete", "Immediate", false, "5h20m"]);
  const none = render("storageclasses", "storage.k8s.io", "v1", { ...list, items: [{ metadata: meta("only"), provisioner: "p" }] });
  assert.equal(none.rows[0]?.cells[0], "only");
});

test("workload tables print controllers, templates, budgets and revisions", () => {
  assert.equal(columns("replicationcontrollers", ""), "Name,Desired,Current,Ready,Age,Containers*,Images*,Selector*");
  assert.deepEqual(cells("replicationcontrollers", "", "v1", { apiVersion: "v1", kind: "ReplicationController", metadata: nsMeta("rc"),
    spec: { replicas: 3, selector: { b: "2", a: "1" }, template: { spec: { containers: [{ name: "app", image: "app:v1" }, { name: "side", image: "side:v2" }] } } },
    status: { replicas: 2, readyReplicas: 1 } }), [["rc", 3, 2, 1, "5h20m", "app,side", "app:v1,side:v2", "a=1,b=2"]]);
  assert.deepEqual(cells("replicationcontrollers", "", "v1", { apiVersion: "v1", kind: "ReplicationController", metadata: nsMeta("unset"), spec: {} }),
    [["unset", 1, 0, 0, "5h20m", "", "", "<none>"]]);
  assert.equal(columns("podtemplates", ""), "Name,Containers,Images,Pod Labels");
  assert.deepEqual(cells("podtemplates", "", "v1", { apiVersion: "v1", kind: "PodTemplate", metadata: nsMeta("tpl"),
    template: { metadata: { labels: { z: "1", a: "2", B: "3" } }, spec: { containers: [{ name: "app", image: "app:v1" }] } } }),
  [["tpl", "app", "app:v1", "B=3,a=2,z=1"]]);
  assert.equal(columns("poddisruptionbudgets", "policy"), "Name,Min Available,Max Unavailable,Allowed Disruptions,Age");
  assert.deepEqual(cells("poddisruptionbudgets", "policy", "v1", { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: nsMeta("pdb"),
    spec: { minAvailable: 2 }, status: { disruptionsAllowed: 1 } }), [["pdb", "2", "N/A", 1, "5h20m"]]);
  assert.deepEqual(cells("poddisruptionbudgets", "policy", "v1", { apiVersion: "policy/v1", kind: "PodDisruptionBudget", metadata: nsMeta("pct"),
    spec: { maxUnavailable: "25%" } }), [["pct", "N/A", "25%", 0, "5h20m"]]);
  assert.equal(columns("controllerrevisions", "apps"), "Name,Controller,Revision,Age");
  const revision = (name: string, ownerReferences?: unknown[]) => cells("controllerrevisions", "apps", "v1", { apiVersion: "apps/v1",
    kind: "ControllerRevision", metadata: nsMeta(name, ownerReferences === undefined ? {} : { ownerReferences }), revision: 4 })[0]!;
  assert.deepEqual(revision("rev", [{ apiVersion: "v1", kind: "Pod", name: "other" },
    { apiVersion: "apps/v1", kind: "StatefulSet", name: "Web", controller: true }]), ["rev", "statefulset.apps/Web", 4, "5h20m"]);
  assert.deepEqual(revision("core", [{ apiVersion: "v1", kind: "ReplicationController", name: "rc", controller: true }]),
    ["core", "replicationcontroller/rc", 4, "5h20m"]);
  assert.deepEqual(revision("kindless", [{ name: "rc", controller: true }]), ["kindless", "rc", 4, "5h20m"]);
  assert.deepEqual(revision("orphan"), ["orphan", "<none>", 4, "5h20m"]);
});

test("Deployment, ReplicaSet, DaemonSet, Job and CronJob tables format selectors and durations", () => {
  const template = { spec: { containers: [{ name: "app", image: "app" }] } };
  const deployment = (name: string, selector: unknown) => cells("deployments", "apps", "v1", { apiVersion: "apps/v1", kind: "Deployment",
    metadata: nsMeta(name), spec: { replicas: 3, selector, template }, status: { readyReplicas: 1, updatedReplicas: 2, availableReplicas: 1 } })[0]!;
  assert.deepEqual(deployment("valid", { matchLabels: { app: "web" }, matchExpressions: [{ key: "z", operator: "Exists" },
    { key: "b", operator: "DoesNotExist" }, { key: "app", operator: "In", values: ["x", "a"] }] }),
  ["valid", "1/3", 2, 1, "5h20m", "app", "app", "app=web,app in (a,x),!b,z"]);
  assert.deepEqual(deployment("invalid-key", { matchExpressions: [{ key: "!z", operator: "Exists" }] }).at(-1), "<invalid>");
  assert.deepEqual(deployment("invalid-value", { matchLabels: { app: "-bad" } }).at(-1), "<invalid>");
  assert.deepEqual(deployment("empty", {}).at(-1), "");
  assert.deepEqual(deployment("missing", undefined).at(-1), "");
  assert.deepEqual(cells("replicasets", "apps", "v1", { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: nsMeta("rs"), spec: { replicas: 2,
    selector: { matchLabels: { z: "1", a: "2" }, matchExpressions: [{ key: "m", operator: "NotIn", values: ["y", "x"] }] }, template },
  status: { replicas: 2, readyReplicas: 2 } }), [["rs", 2, 2, 2, "5h20m", "app", "app", "a=2,m notin (x,y),z=1"]]);
  assert.deepEqual(cells("replicasets", "apps", "v1", { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: nsMeta("bad"),
    spec: { selector: { matchExpressions: [{ key: "m", operator: "In", values: [] }] }, template } })[0]?.at(-1), "<error>");
  assert.deepEqual(cells("daemonsets", "apps", "v1", { apiVersion: "apps/v1", kind: "DaemonSet", metadata: nsMeta("ds"),
    spec: { selector: { matchLabels: { app: "x" } }, template: { spec: { nodeSelector: { os: "linux" }, containers: [{ name: "app", image: "app" }] } } },
    status: { desiredNumberScheduled: 3, currentNumberScheduled: 2, numberReady: 1, updatedNumberScheduled: 2, numberAvailable: 1 } }),
  [["ds", 3, 2, 1, 2, 1, "os=linux", "5h20m", "app", "app", "app=x"]]);

  const job = (name: string, spec: Record<string, unknown>, status: Record<string, unknown>) => cells("jobs", "batch", "v1", {
    apiVersion: "batch/v1", kind: "Job", metadata: nsMeta(name), spec: { ...spec, template }, status })[0]!;
  assert.deepEqual(job("done", { parallelism: 3, selector: { matchLabels: { "batch.kubernetes.io/controller-uid": "u" } } },
    { succeeded: 1, startTime: ago(4 * H + 30), completionTime: ago(H + 30), conditions: [{ type: "Suspended", status: "True" }] }),
  ["done", "Suspended", "1/1 of 3", "3h", "5h20m", "app", "app", "batch.kubernetes.io/controller-uid=u"]);
  assert.deepEqual(job("running", { parallelism: 1, completions: 5 }, { succeeded: 2, startTime: ago(2 * H + 30 * 60 + 30) }),
    ["running", "Running", "2/5", "150m", "5h20m", "app", "app", "<none>"]);
  assert.deepEqual(job("queued", { completions: null }, {}).slice(0, 4), ["queued", "Running", "0/1", ""]);
  assert.deepEqual(job("zero", {}, { startTime: "0001-01-01T00:00:00Z", completionTime: "0001-01-01T00:00:00Z" })[3], "0s");

  assert.equal(columns("cronjobs", "batch"), "Name,Schedule,Timezone,Suspend,Active,Last Schedule,Age,Containers*,Images*,Selector*");
  assert.deepEqual(cells("cronjobs", "batch", "v1", { apiVersion: "batch/v1", kind: "CronJob", metadata: nsMeta("cron"), spec: { schedule: "*/5 * * * *",
    timeZone: "Etc/UTC", suspend: true, jobTemplate: { spec: { selector: { matchLabels: { a: "b" } }, template } } },
  status: { active: [{ name: "j1" }, { name: "j2" }], lastScheduleTime: ago(3 * H + 30) } }),
  [["cron", "*/5 * * * *", "Etc/UTC", "True", 2, "3h", "5h20m", "app", "app", "a=b"]]);
  assert.deepEqual(cells("cronjobs", "batch", "v1", { apiVersion: "batch/v1", kind: "CronJob", metadata: nsMeta("unset"), spec: { schedule: "@daily",
    suspend: false, jobTemplate: { spec: { template } } } }), [["unset", "@daily", "<none>", "False", 0, "<none>", "5h20m", "app", "app", "<none>"]]);
});

test("HorizontalPodAutoscaler tables format every metric source in v1 and v2", () => {
  assert.equal(columns("horizontalpodautoscalers", "autoscaling", "v2"), "Name,Reference,Targets,MinPods,MaxPods,Replicas,Age");
  const hpa = (name: string, metrics: unknown[], currentMetrics?: unknown[], extra: Record<string, unknown> = {}) =>
    cells("horizontalpodautoscalers", "autoscaling", "v2", { apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler", metadata: nsMeta(name),
      spec: { scaleTargetRef: { kind: "Deployment", name: "web" }, minReplicas: 1, maxReplicas: 4, metrics, ...extra },
      status: { currentReplicas: 1, ...(currentMetrics === undefined ? {} : { currentMetrics }) } })[0]!;
  assert.deepEqual(hpa("resource", [
    { type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: 80 } } },
    { type: "Resource", resource: { name: "memory", target: { type: "AverageValue", averageValue: "1024Mi" } } },
    { type: "Pods", pods: { metric: { name: "qps" }, target: { type: "AverageValue", averageValue: "1k" } } }], [
    { type: "Resource", resource: { name: "cpu", current: { averageUtilization: 55, averageValue: "500m" } } },
    { type: "Resource", resource: { name: "memory", current: { averageValue: "512Mi" } } }], { minReplicas: 2, maxReplicas: 10 }),
  ["resource", "Deployment/web", "cpu: 55%/80%, memory: 512Mi/1Gi + 1 more...", "2", 10, 1, "5h20m"]);
  assert.deepEqual(hpa("external", [
    { type: "External", external: { metric: { name: "q" }, target: { type: "AverageValue", averageValue: "30" } } },
    { type: "Object", object: { metric: { name: "rps" }, target: { type: "Value", value: "2000m" } } }], [
    { type: "External", external: { current: { averageValue: "12" } } }, { type: "Object", object: { current: { value: "1500m" } } }])[2],
  "12/30 (avg), 1500m/2");
  assert.deepEqual(hpa("container", [
    { type: "ContainerResource", containerResource: { name: "cpu", container: "app", target: { type: "Utilization", averageUtilization: 60 } } },
    { type: "ContainerResource", containerResource: { name: "memory", container: "app", target: { type: "AverageValue", averageValue: "100Mi" } } }])[2],
  "cpu: <unknown>/60%, memory: <unknown>/100Mi");
  assert.deepEqual(hpa("unknown-current", [
    { type: "External", external: { target: { type: "AverageValue", averageValue: "30" } } },
    { type: "Object", object: { target: { type: "Value", value: "5" } } }], [{ type: "External", external: { current: {} } }, { type: "Object" }])[2],
  "<unknown>/30 (avg), <unknown>/5");
  assert.deepEqual(hpa("pods", [{ type: "Pods", pods: { target: { type: "AverageValue", averageValue: "1k" } } }],
    [{ type: "Pods", pods: { current: { averageValue: "500" } } }])[2], "500/1k");
  assert.deepEqual(hpa("nil-quantities", [{ type: "Pods", pods: { target: {} } }, { type: "Object", object: { target: {} } }],
    [{ type: "Pods", pods: { current: {} } }, { type: "Object", object: { current: {} } }])[2], "<nil>/<nil>, <nil>/<nil>");
  assert.deepEqual(hpa("auto", [{ type: "Resource", resource: { name: "cpu", target: {} } }],
    [{ type: "Resource", resource: { current: { averageValue: "1" } } }])[2], "cpu: <unknown>/<auto>");
  assert.deepEqual(hpa("average-current", [{ type: "Resource", resource: { name: "memory", target: { averageValue: "1Gi" } } }],
    [{ type: "Resource", resource: {} }])[2], "memory: <nil>/1Gi");
  assert.deepEqual(hpa("mystery", [{ type: "Mystery" }]).slice(2, 4), ["<unknown type>", "1"]);
  assert.deepEqual(hpa("none", [], undefined, { minReplicas: undefined }).slice(2, 4), ["<none>", "<unset>"]);
  assert.deepEqual(cells("horizontalpodautoscalers", "autoscaling", "v1", { apiVersion: "autoscaling/v1", kind: "HorizontalPodAutoscaler",
    metadata: nsMeta("v1"), spec: { scaleTargetRef: { kind: "Deployment", name: "web" }, minReplicas: 1, maxReplicas: 5,
      targetCPUUtilizationPercentage: 70 }, status: { currentReplicas: 2, currentCPUUtilizationPercentage: 40 } }),
  [["v1", "Deployment/web", "cpu: 40%/70%", "1", 5, 2, "5h20m"]]);
});

test("networking tables print ingress hosts, classes, CIDRs, addresses and services", () => {
  assert.equal(columns("ingresses", "networking.k8s.io"), "Name,Class,Hosts,Address,Ports,Age");
  assert.deepEqual(cells("ingresses", "networking.k8s.io", "v1", { apiVersion: "networking.k8s.io/v1", kind: "Ingress", metadata: nsMeta("ing"),
    spec: { ingressClassName: "nginx", tls: [{ hosts: ["a"] }], rules: [{ host: "a.example.com" }, {}, { host: "b.example.com" },
      { host: "c.example.com" }, { host: "d.example.com" }] },
    status: { loadBalancer: { ingress: [{ hostname: "lb.example.com" }, { ip: "203.0.113.9" }, { ip: "203.0.113.9" }, {}] } } }),
  [["ing", "nginx", "a.example.com,b.example.com,c.example.com + 2 more...", "203.0.113.9,lb.example.com", "80, 443", "5h20m"]]);
  assert.deepEqual(cells("ingresses", "networking.k8s.io", "v1", { apiVersion: "networking.k8s.io/v1", kind: "Ingress", metadata: nsMeta("default"),
    spec: { rules: [{}, { host: "a" }] } }), [["default", "<none>", "a", "", "80", "5h20m"]]);
  assert.deepEqual(cells("ingresses", "networking.k8s.io", "v1", { apiVersion: "networking.k8s.io/v1", kind: "Ingress", metadata: nsMeta("star") })[0]?.[2], "*");
  const ingressClass = (metadata: Record<string, unknown>, spec: Record<string, unknown>) => cells("ingressclasses", "networking.k8s.io", "v1", {
    apiVersion: "networking.k8s.io/v1", kind: "IngressClass", metadata, spec })[0]!;
  assert.deepEqual(ingressClass(meta("nginx", { annotations: { "ingressclass.kubernetes.io/is-default-class": "true" } }),
    { controller: "k8s.io/ingress-nginx", parameters: { apiGroup: "k8s.example.com", kind: "IngressParameters", name: "external" } }),
  ["nginx (default)", "k8s.io/ingress-nginx", "IngressParameters.k8s.example.com/external", "5h20m"]);
  assert.deepEqual(ingressClass(meta("core"), { controller: "c", parameters: { kind: "ConfigMap", name: "cfg" } }), ["core", "c", "ConfigMap/cfg", "5h20m"]);
  assert.deepEqual(ingressClass(meta("plain"), { controller: "c" }), ["plain", "c", "<none>", "5h20m"]);
  assert.deepEqual(cells("servicecidrs", "networking.k8s.io", "v1", { apiVersion: "networking.k8s.io/v1", kind: "ServiceCIDR", metadata: meta("kubernetes"),
    spec: { cidrs: ["10.96.0.0/12", "fd00::/108"] } }), [["kubernetes", "10.96.0.0/12,fd00::/108", "5h20m"]]);
  assert.deepEqual(cells("servicecidrs", "networking.k8s.io", "v1", { apiVersion: "networking.k8s.io/v1", kind: "ServiceCIDR", metadata: meta("none") }),
    [["none", "", "5h20m"]]);
  // Upstream prints an Age cell for IPAddresses although it only defines Name and ParentRef columns.
  assert.equal(columns("ipaddresses", "networking.k8s.io"), "Name,ParentRef");
  const address = (name: string, spec: Record<string, unknown>) => render("ipaddresses", "networking.k8s.io", "v1", {
    apiVersion: "networking.k8s.io/v1", kind: "IPAddress", metadata: meta(name), spec }).rows[0]?.cells;
  assert.deepEqual(address("10.96.0.1", { parentRef: { group: "", resource: "Services", namespace: "default", name: "kubernetes" } }),
    ["10.96.0.1", "services/default/kubernetes", "5h20m"]);
  assert.deepEqual(address("10.96.0.2", { parentRef: { group: "Gateway.Networking.k8s.io", resource: "gateways", name: "gw" } }),
    ["10.96.0.2", "gateways.gateway.networking.k8s.io/gw", "5h20m"]);
  assert.deepEqual(address("10.96.0.3", {}), ["10.96.0.3", "<none>", "5h20m"]);

  const service = (name: string, spec: Record<string, unknown>, status?: Record<string, unknown>) => cells("services", "", "v1", {
    apiVersion: "v1", kind: "Service", metadata: nsMeta(name), spec, ...(status === undefined ? {} : { status }) })[0]!;
  assert.deepEqual(service("lb", { type: "LoadBalancer", clusterIPs: ["10.0.0.1"], externalIPs: ["198.51.100.1"],
    ports: [{ port: 80, nodePort: 30080, protocol: "TCP" }], selector: { b: "2", a: "1" } },
  { loadBalancer: { ingress: [{ ip: "203.0.113.2" }, { hostname: "lb" }, { ip: "203.0.113.1" }] } }),
  ["lb", "LoadBalancer", "10.0.0.1", "203.0.113.1,203.0.113.2,lb,198.51.100.1", "80:30080/TCP", "5h20m", "a=1,b=2"]);
  assert.deepEqual(service("lb-external", { type: "LoadBalancer", externalIPs: ["198.51.100.1"] })[3], "198.51.100.1");
  assert.deepEqual(service("pending", { type: "LoadBalancer", clusterIPs: ["10.0.0.2"], ports: [{ port: 53, protocol: "UDP", nodePort: 30053 }] }),
    ["pending", "LoadBalancer", "10.0.0.2", "<pending>", "53:30053/UDP", "5h20m", "<none>"]);
  assert.deepEqual(service("name", { type: "ExternalName", externalName: "example.com" }),
    ["name", "ExternalName", "<none>", "example.com", "<none>", "5h20m", "<none>"]);
  assert.deepEqual(service("odd", { type: "Odd" })[3], "<unknown>");
});

test("certificate and coordination tables print signer, request and holder state", () => {
  assert.equal(columns("certificatesigningrequests", "certificates.k8s.io"), "Name,Age,SignerName,Requestor,RequestedDuration,Condition");
  assert.equal(render("certificatesigningrequests", "certificates.k8s.io", "v1", { metadata: { name: "x" } }).columnDefinitions![3]!.description,
    "Base64-encoded PKCS#10 CSR data");
  const csr = (name: string, spec: Record<string, unknown>, status?: Record<string, unknown>) => cells("certificatesigningrequests",
    "certificates.k8s.io", "v1", { apiVersion: "certificates.k8s.io/v1", kind: "CertificateSigningRequest", metadata: meta(name), spec,
      ...(status === undefined ? {} : { status }) })[0]!;
  assert.deepEqual(csr("csr", { signerName: "kubernetes.io/kube-apiserver-client", username: "alice", expirationSeconds: 86_400 * 3 + 7200 },
    { certificate: "Y2VydA==", conditions: [{ type: "Approved", status: "True" }, { type: "Failed", status: "False" }] }),
  ["csr", "5h20m", "kubernetes.io/kube-apiserver-client", "alice", "3d2h", "Approved,Failed,Issued"]);
  assert.deepEqual(csr("denied", { username: "bob" }, { conditions: [{ type: "Approved", status: "True" }, { type: "Denied", status: "True" }] }),
    ["denied", "5h20m", "<none>", "bob", "<none>", "Denied"]);
  assert.deepEqual(csr("pending", { signerName: "x/y", expirationSeconds: 600 }), ["pending", "5h20m", "x/y", "", "10m", "Pending"]);
  assert.equal(columns("clustertrustbundles", "certificates.k8s.io"), "Name,SignerName");
  assert.deepEqual(cells("clustertrustbundles", "certificates.k8s.io", "v1", { apiVersion: "certificates.k8s.io/v1", kind: "ClusterTrustBundle",
    metadata: meta("ctb"), spec: { signerName: "example.com/s" } }), [["ctb", "example.com/s"]]);
  assert.deepEqual(cells("clustertrustbundles", "certificates.k8s.io", "v1beta1", { apiVersion: "certificates.k8s.io/v1beta1", kind: "ClusterTrustBundle",
    metadata: meta("nosigner"), spec: {} }), [["nosigner", "<none>"]]);
  assert.equal(columns("podcertificaterequests", "certificates.k8s.io"),
    "Name,PodName,ServiceAccountName,NodeName,SignerName,State,UnverifiedUserAnnotations");
  const pcr = (name: string, extra: Record<string, unknown>) => cells("podcertificaterequests", "certificates.k8s.io", "v1", {
    apiVersion: "certificates.k8s.io/v1", kind: "PodCertificateRequest", metadata: nsMeta(name),
    spec: { signerName: "example.com/s", podName: "p", serviceAccountName: "sa", nodeName: "n", ...extra } })[0]!;
  assert.deepEqual(pcr("pending", {}), ["pending", "p", "sa", "n", "example.com/s", "Pending", "<none>"]);
  assert.deepEqual(cells("podcertificaterequests", "certificates.k8s.io", "v1", { apiVersion: "certificates.k8s.io/v1", kind: "PodCertificateRequest",
    metadata: nsMeta("pcr"), spec: { unverifiedUserAnnotations: { z: "1", a: "2" } }, status: { conditions: [
      { type: "Denied", status: "True" }, { type: "Other", status: "True" }, { type: "Issued", status: "True" }] } }),
  [["pcr", "", "", "", "", "Issued", "a=2,z=1"]]);

  assert.deepEqual(cells("leases", "coordination.k8s.io", "v1", { apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: nsMeta("lease"),
    spec: { holderIdentity: "node-1" } }), [["lease", "node-1", "5h20m"]]);
  assert.deepEqual(cells("leases", "coordination.k8s.io", "v1", { apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: nsMeta("free") }),
    [["free", "", "5h20m"]]);
  assert.equal(columns("leasecandidates", "coordination.k8s.io", "v1beta1"), "Name,LeaseName,BinaryVersion,EmulationVersion,Age");
  assert.deepEqual(cells("leasecandidates", "coordination.k8s.io", "v1beta1", { apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
    metadata: nsMeta("cand"), spec: { leaseName: "kcm", binaryVersion: "1.37.0", emulationVersion: "1.36.0" } }),
  [["cand", "kcm", "1.37.0", "1.36.0", "5h20m"]]);
});

test("quota, class and component status tables", () => {
  assert.equal(columns("resourcequotas", ""), "Name,Request,Limit,Age");
  assert.deepEqual(cells("resourcequotas", "", "v1", { apiVersion: "v1", kind: "ResourceQuota", metadata: nsMeta("quota"),
    status: { hard: { "requests.memory": "1024Mi", "limits.cpu": "2", pods: "10", "limits.memory": "4Gi", "count/limits": "3" },
      used: { pods: "3", "limits.cpu": "500m" } } }),
  [["quota", "count/limits: 0/3, pods: 3/10, requests.memory: 0/1Gi", "limits.cpu: 500m/2, limits.memory: 0/4Gi", "5h20m"]]);
  assert.deepEqual(cells("resourcequotas", "", "v1", { apiVersion: "v1", kind: "ResourceQuota", metadata: nsMeta("empty"), spec: {} }),
    [["empty", "", "", "5h20m"]]);
  assert.equal(columns("priorityclasses", "scheduling.k8s.io"), "Name,Value,Global-Default,Age,PreemptionPolicy");
  assert.deepEqual(cells("priorityclasses", "scheduling.k8s.io", "v1", { apiVersion: "scheduling.k8s.io/v1", kind: "PriorityClass", metadata: meta("high"),
    value: 1_000_000, globalDefault: true, preemptionPolicy: "Never" }), [["high", 1_000_000, true, "5h20m", "Never"]]);
  assert.deepEqual(cells("priorityclasses", "scheduling.k8s.io", "v1", { apiVersion: "scheduling.k8s.io/v1", kind: "PriorityClass", metadata: meta("low") }),
    [["low", 0, false, "5h20m", ""]]);
  assert.equal(columns("runtimeclasses", "node.k8s.io"), "Name,Handler,Age");
  assert.deepEqual(cells("runtimeclasses", "node.k8s.io", "v1", { apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: meta("gvisor"),
    handler: "runsc" }), [["gvisor", "runsc", "5h20m"]]);
  assert.equal(columns("componentstatuses", ""), "Name,Status,Message,Error");
  const component = (name: string, conditions?: unknown[]) => cells("componentstatuses", "", "v1", { apiVersion: "v1", kind: "ComponentStatus",
    metadata: meta(name), ...(conditions === undefined ? {} : { conditions }) })[0]!;
  assert.deepEqual(component("etcd-0", [{ type: "Other", status: "True" }, { type: "Healthy", status: "False", message: "down", error: "dial tcp" },
    { type: "Healthy", status: "True" }]), ["etcd-0", "Unhealthy", "down", "dial tcp"]);
  assert.deepEqual(component("scheduler", [{ type: "Healthy", status: "True", message: "ok" }]), ["scheduler", "Healthy", "ok", ""]);
  assert.deepEqual(component("unknown"), ["unknown", "Unknown", "", ""]);
});

test("admission configuration and policy tables count rules and describe parameters", () => {
  assert.equal(columns("mutatingwebhookconfigurations", "admissionregistration.k8s.io"), "Name,Webhooks,Age");
  assert.deepEqual(cells("mutatingwebhookconfigurations", "admissionregistration.k8s.io", "v1", { apiVersion: "admissionregistration.k8s.io/v1",
    kind: "MutatingWebhookConfiguration", metadata: meta("mwc"), webhooks: [{ name: "a" }, { name: "b" }] }), [["mwc", 2, "5h20m"]]);
  assert.deepEqual(cells("validatingwebhookconfigurations", "admissionregistration.k8s.io", "v1", { apiVersion: "admissionregistration.k8s.io/v1",
    kind: "ValidatingWebhookConfiguration", metadata: meta("vwc") }), [["vwc", 0, "5h20m"]]);
  assert.equal(columns("validatingadmissionpolicies", "admissionregistration.k8s.io"), "Name,Validations,ParamKind,Age");
  assert.deepEqual(cells("validatingadmissionpolicies", "admissionregistration.k8s.io", "v1", { apiVersion: "admissionregistration.k8s.io/v1",
    kind: "ValidatingAdmissionPolicy", metadata: meta("vap"), spec: { paramKind: { apiVersion: "v1", kind: "ConfigMap" },
      validations: [{ expression: "true" }, { expression: "false" }] } }), [["vap", 2, "v1/ConfigMap", "5h20m"]]);
  assert.deepEqual(cells("validatingadmissionpolicies", "admissionregistration.k8s.io", "v1", { apiVersion: "admissionregistration.k8s.io/v1",
    kind: "ValidatingAdmissionPolicy", metadata: meta("noparam"), spec: { validations: [{ expression: "true" }] } }), [["noparam", 1, "<unset>", "5h20m"]]);
  assert.equal(columns("mutatingadmissionpolicies", "admissionregistration.k8s.io", "v1beta1"), "Name,Mutations,ParamKind,Age");
  assert.deepEqual(cells("mutatingadmissionpolicies", "admissionregistration.k8s.io", "v1beta1", { apiVersion: "admissionregistration.k8s.io/v1beta1",
    kind: "MutatingAdmissionPolicy", metadata: meta("map"), spec: { paramKind: { apiVersion: "example.com/v1", kind: "Params" },
      mutations: [{ patchType: "ApplyConfiguration" }] } }), [["map", 1, "example.com/v1/Params", "5h20m"]]);
  assert.equal(columns("validatingadmissionpolicybindings", "admissionregistration.k8s.io"), "Name,PolicyName,ParamRef,Age");
  const binding = (name: string, paramRef?: unknown) => cells("validatingadmissionpolicybindings", "admissionregistration.k8s.io", "v1", {
    apiVersion: "admissionregistration.k8s.io/v1", kind: "ValidatingAdmissionPolicyBinding", metadata: meta(name),
    spec: { policyName: "vap", ...(paramRef === undefined ? {} : { paramRef }) } })[0]!;
  assert.deepEqual(binding("named", { name: "cfg", namespace: "ns" }), ["named", "vap", "ns/cfg", "5h20m"]);
  assert.deepEqual(binding("star", { name: "cfg" }), ["star", "vap", "*/cfg", "5h20m"]);
  assert.deepEqual(binding("selector", { selector: { matchLabels: { z: "1", a: "2" }, matchExpressions: [
    { key: "k", operator: "In", values: ["v2", "v1"] }, { key: "e", operator: "Exists" }] } })[2],
  "&LabelSelector{MatchLabels:map[string]string{a: 2,z: 1,},MatchExpressions:[]LabelSelectorRequirement{" +
    "LabelSelectorRequirement{Key:k,Operator:In,Values:[v2 v1],},LabelSelectorRequirement{Key:e,Operator:Exists,Values:[],},},}");
  assert.deepEqual(binding("emptyselector", { selector: {} })[2],
    "&LabelSelector{MatchLabels:map[string]string{},MatchExpressions:[]LabelSelectorRequirement{},}");
  assert.deepEqual(binding("noselector", {})[2], "<unset>");
  assert.deepEqual(binding("noparam"), ["noparam", "vap", "<unset>", "5h20m"]);
  assert.deepEqual(cells("mutatingadmissionpolicybindings", "admissionregistration.k8s.io", "v1alpha1", {
    apiVersion: "admissionregistration.k8s.io/v1alpha1", kind: "MutatingAdmissionPolicyBinding", metadata: meta("mapb"),
    spec: { policyName: "map", paramRef: { name: "p", namespace: "n" } } }), [["mapb", "map", "n/p", "5h20m"]]);
});

test("flow control and storage version tables", () => {
  assert.equal(columns("flowschemas", "flowcontrol.apiserver.k8s.io"), "Name,PriorityLevel,MatchingPrecedence,DistinguisherMethod,Age,MissingPL");
  const items = [
    { metadata: meta("zeta"), spec: { priorityLevelConfiguration: { name: "workload-low" }, matchingPrecedence: 100, distinguisherMethod: { type: "ByUser" } },
      status: { conditions: [{ type: "Dangling", status: "False" }] } },
    { metadata: meta("alpha"), spec: { priorityLevelConfiguration: { name: "global-default" }, matchingPrecedence: 9900 } },
    { metadata: meta("beta"), spec: { priorityLevelConfiguration: { name: "missing" }, matchingPrecedence: 100 },
      status: { conditions: [{ type: "Dangling", status: "True" }] } },
  ];
  // Lists are sorted by matching precedence, then name, and each row keeps its own object.
  const list = render("flowschemas", "flowcontrol.apiserver.k8s.io", "v1", { apiVersion: "flowcontrol.apiserver.k8s.io/v1", kind: "FlowSchemaList",
    metadata: { resourceVersion: "9" }, items }, "Object");
  assert.deepEqual(list.rows.map((row) => row.cells), [["beta", "missing", 100, "<none>", "5h20m", "True"],
    ["zeta", "workload-low", 100, "ByUser", "5h20m", "False"], ["alpha", "global-default", 9900, "<none>", "5h20m", "?"]]);
  assert.deepEqual(list.rows.map((row) => row.object?.metadata?.name), ["beta", "zeta", "alpha"]);
  assert.deepEqual(items.map((item) => item.metadata.name), ["zeta", "alpha", "beta"]);
  assert.equal(columns("prioritylevelconfigurations", "flowcontrol.apiserver.k8s.io"),
    "Name,Type,NominalConcurrencyShares,Queues,HandSize,QueueLengthLimit,Age");
  const level = (name: string, spec: Record<string, unknown>) => cells("prioritylevelconfigurations", "flowcontrol.apiserver.k8s.io", "v1", {
    apiVersion: "flowcontrol.apiserver.k8s.io/v1", kind: "PriorityLevelConfiguration", metadata: meta(name), spec })[0]!;
  assert.deepEqual(level("limited", { type: "Limited", limited: { nominalConcurrencyShares: 30, limitResponse: { type: "Queue",
    queuing: { queues: 64, handSize: 6, queueLengthLimit: 50 } } } }), ["limited", "Limited", 30, 64, 6, 50, "5h20m"]);
  assert.deepEqual(level("reject", { type: "Limited", limited: { nominalConcurrencyShares: 5, limitResponse: { type: "Reject" } } }),
    ["reject", "Limited", 5, "<none>", "<none>", "<none>", "5h20m"]);
  assert.deepEqual(level("exempt", { type: "Exempt", exempt: {} }), ["exempt", "Exempt", "<none>", "<none>", "<none>", "<none>", "5h20m"]);
  assert.equal(columns("storageversions", "internal.apiserver.k8s.io", "v1alpha1"), "Name,CommonEncodingVersion,StorageVersions,Age");
  assert.deepEqual(cells("storageversions", "internal.apiserver.k8s.io", "v1alpha1", { apiVersion: "internal.apiserver.k8s.io/v1alpha1",
    kind: "StorageVersion", metadata: meta("apps.deployments"), status: { commonEncodingVersion: "apps/v1",
      storageVersions: [1, 2, 3, 4, 5].map((index) => ({ apiServerID: "s" + index, encodingVersion: "apps/v1" })) } }),
  [["apps.deployments", "apps/v1", "s1=apps/v1,s2=apps/v1,s3=apps/v1 + 2 more...", "5h20m"]]);
  assert.deepEqual(cells("storageversions", "internal.apiserver.k8s.io", "v1alpha1", { apiVersion: "internal.apiserver.k8s.io/v1alpha1",
    kind: "StorageVersion", metadata: meta("empty"), status: {} }), [["empty", "<unset>", "<unset>", "5h20m"]]);
});

test("dynamic resource allocation tables", () => {
  assert.equal(columns("deviceclasses", "resource.k8s.io"), "Name,Age");
  assert.deepEqual(cells("deviceclasses", "resource.k8s.io", "v1", { apiVersion: "resource.k8s.io/v1", kind: "DeviceClass", metadata: meta("gpu") }),
    [["gpu", "5h20m"]]);
  assert.equal(columns("resourceclaims", "resource.k8s.io"), "Name,State,Age");
  const claim = (name: string, version: string, extra: Record<string, unknown>, status?: Record<string, unknown>) => cells("resourceclaims",
    "resource.k8s.io", version, { apiVersion: "resource.k8s.io/" + version, kind: "ResourceClaim", metadata: nsMeta(name, extra),
      ...(status === undefined ? {} : { status }) })[0]?.[1];
  assert.equal(claim("reserved", "v1", {}, { allocation: {}, reservedFor: [{ resource: "pods", name: "p" }] }), "allocated,reserved");
  assert.equal(claim("allocated", "v1", {}, { allocation: {} }), "allocated");
  assert.equal(claim("deleted", "v1beta1", { deletionTimestamp: ago(60) }), "deleted");
  assert.equal(claim("deleted-allocated", "v1beta2", { deletionTimestamp: ago(60) }, { allocation: {} }), "deleted,allocated");
  assert.equal(claim("pending", "v1", {}), "pending");
  assert.deepEqual(cells("resourceclaimtemplates", "resource.k8s.io", "v1", { apiVersion: "resource.k8s.io/v1", kind: "ResourceClaimTemplate",
    metadata: nsMeta("tpl") }), [["tpl", "5h20m"]]);
  assert.equal(columns("resourceslices", "resource.k8s.io"), "Name,Node,Driver,Pool,Age");
  assert.deepEqual(cells("resourceslices", "resource.k8s.io", "v1", { apiVersion: "resource.k8s.io/v1", kind: "ResourceSlice", metadata: meta("slice"),
    spec: { nodeName: "node-1", driver: "gpu.example.com", pool: { name: "pool" } } }), [["slice", "node-1", "gpu.example.com", "pool", "5h20m"]]);
  assert.deepEqual(cells("resourceslices", "resource.k8s.io", "v1beta1", { apiVersion: "resource.k8s.io/v1beta1", kind: "ResourceSlice",
    metadata: meta("allnodes"), spec: { allNodes: true, driver: "gpu.example.com", pool: { name: "pool" } } }),
  [["allnodes", "", "gpu.example.com", "pool", "5h20m"]]);
  assert.equal(columns("devicetaintrules", "resource.k8s.io"), "Name,Key,Value,Effect,TimeAdded,Age");
  assert.deepEqual(cells("devicetaintrules", "resource.k8s.io", "v1", { apiVersion: "resource.k8s.io/v1", kind: "DeviceTaintRule", metadata: meta("taint"),
    spec: { taint: { key: "example.com/broken", value: "yes", effect: "NoExecute", timeAdded: ago(3 * H + 30) } } }),
  [["taint", "example.com/broken", "yes", "NoExecute", "3h", "5h20m"]]);
  assert.deepEqual(cells("devicetaintrules", "resource.k8s.io", "v1alpha3", { apiVersion: "resource.k8s.io/v1alpha3", kind: "DeviceTaintRule",
    metadata: meta("noadded"), spec: { taint: { key: "k", effect: "NoSchedule" } } }), [["noadded", "k", "", "NoSchedule", "", "5h20m"]]);

  assert.equal(columns("resourcepoolstatusrequests", "resource.k8s.io", "v1alpha3"),
    "Name,Driver,Total,Available,Allocated,Unavailable,Errors,Pools,Status,Completed");
  const pools = (name: string, status?: Record<string, unknown>) => cells("resourcepoolstatusrequests", "resource.k8s.io", "v1alpha3", {
    apiVersion: "resource.k8s.io/v1alpha3", kind: "ResourcePoolStatusRequest", metadata: meta(name), spec: { driver: "d" },
    ...(status === undefined ? {} : { status }) })[0]!;
  assert.deepEqual(pools("complete", { poolCount: 3, conditions: [{ type: "Other", status: "True" },
    { type: "Complete", status: "True", lastTransitionTime: ago(2 * H + 30 * 60 + 30) }], pools: [
    { totalDevices: 4, availableDevices: 2, allocatedDevices: 1, unavailableDevices: 1 }, { totalDevices: 2, validationError: "bad" }] }),
  ["complete", "d", "6", "2", "1", "1", "1", 3, "Complete (2/3 pools)", "150m"]);
  assert.deepEqual(pools("all-pools", { poolCount: 1, conditions: [{ type: "Complete", status: "True", lastTransitionTime: ago(15 * 60 + 30) }],
    pools: [{ totalDevices: 1 }] }), ["all-pools", "d", "1", "0", "0", "0", "0", 1, "Complete", "15m"]);
  assert.deepEqual(pools("failed", { conditions: [{ type: "Failed", status: "True" }] }), ["failed", "d", "-", "-", "-", "-", "-", 0, "Failed", "<none>"]);
  assert.deepEqual(pools("pending"), ["pending", "d", "-", "-", "-", "-", "-", 0, "Pending", "<none>"]);
  assert.deepEqual(pools("progress", { conditions: [{ type: "Complete", status: "False" }] }), ["progress", "d", "0", "0", "0", "0", "0", 0, "Pending", "<none>"]);
});

test("migration, scheduling and lifecycle tables", () => {
  assert.deepEqual(render("storageversionmigrations", "storagemigration.k8s.io", "v1", { metadata: { name: "x" } }).columnDefinitions!
    .map(({ name, format }) => [name, format]), [["Name", ""], ["Resource", ""], ["Status", ""]]);
  const migration = (name: string, resource: Record<string, unknown>, conditions: unknown[] = []) => cells("storageversionmigrations",
    "storagemigration.k8s.io", "v1", { apiVersion: "storagemigration.k8s.io/v1", kind: "StorageVersionMigration", metadata: meta(name),
      spec: { resource }, status: { conditions } })[0]!;
  assert.deepEqual(migration("svm", { group: "apps", resource: "deployments" }, [{ type: "Running", status: "True" },
    { type: "Succeeded", status: "True" }, { type: "Failed", status: "False" }, { type: "Other", status: "True" }]),
  ["svm", "deployments.apps", "Succeeded"]);
  assert.deepEqual(migration("core", { group: "", resource: "secrets" }), ["core", "secrets", "Unknown"]);

  assert.deepEqual(cells("workloads", "scheduling.k8s.io", "v1beta1", { apiVersion: "scheduling.k8s.io/v1beta1", kind: "Workload", metadata: nsMeta("wl") }),
    [["wl", "5h20m"]]);
  assert.equal(columns("podgroups", "scheduling.k8s.io", "v1beta1"), "Name,Policy,Workload,Status,Age");
  const group = (name: string, spec: Record<string, unknown>, conditions?: unknown[]) => cells("podgroups", "scheduling.k8s.io", "v1beta1", {
    apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup", metadata: nsMeta(name), spec,
    ...(conditions === undefined ? {} : { status: { conditions } }) })[0]!;
  assert.deepEqual(group("gang", { workloadRef: { workloadName: "wl" }, schedulingPolicy: { gang: { minCount: 2 } } },
    [{ type: "PodGroupInitiallyScheduled", status: "True" }]), ["gang", "Gang", "wl", "Scheduled", "5h20m"]);
  assert.deepEqual(group("disrupted", { schedulingPolicy: { basic: {} } }, [{ type: "PodGroupInitiallyScheduled", status: "False" },
    { type: "DisruptionTarget", status: "False", reason: "PreemptionByScheduler" }]), ["disrupted", "Basic", "<none>", "PreemptionByScheduler", "5h20m"]);
  assert.deepEqual(group("unsched", {}, [{ type: "PodGroupInitiallyScheduled", status: "False" }]), ["unsched", "Basic", "<none>", "Unschedulable", "5h20m"]);
  assert.deepEqual(group("fresh", {}), ["fresh", "Basic", "<none>", "Pending", "5h20m"]);
  assert.equal(columns("compositepodgroups", "scheduling.k8s.io", "v1alpha3"), "Name,Policy,Workload,Age");
  assert.deepEqual(cells("compositepodgroups", "scheduling.k8s.io", "v1alpha3", { apiVersion: "scheduling.k8s.io/v1alpha3", kind: "CompositePodGroup",
    metadata: nsMeta("cpg"), spec: { workloadRef: { workloadName: "wl" }, schedulingPolicy: { gang: {} } } }), [["cpg", "Gang", "wl", "5h20m"]]);

  assert.equal(columns("evictionrequests", "lifecycle.k8s.io", "v1alpha1"), "Name,Target,Target Type,Status,Requester,Intent,Age");
  const request = (name: string, spec: Record<string, unknown>, status?: Record<string, unknown>) => cells("evictionrequests", "lifecycle.k8s.io",
    "v1alpha1", { apiVersion: "lifecycle.k8s.io/v1alpha1", kind: "EvictionRequest", metadata: nsMeta(name), spec,
      ...(status === undefined ? {} : { status }) })[0]!;
  assert.deepEqual(request("er", { target: { pod: { name: "web-0" } }, requester: "example.com/drainer", intent: "Eviction" },
    { observedGeneration: 1, conditions: [{ type: "Failed", status: "True", reason: "EvictionFailed" }] }),
  ["er", "web-0", "Pod", "Failed (EvictionFailed)", "example.com/drainer", "Eviction", "5h20m"]);
  assert.deepEqual(request("progressing", { target: {}, requester: "r", intent: "Eviction" }, { observedGeneration: 2,
    conditions: [{ type: "Failed", status: "False" }, { type: "TargetEvicted", status: "False" }] }),
  ["progressing", "<unset>", "<unset>", "Progressing", "r", "Eviction", "5h20m"]);
  assert.deepEqual(request("fresh", {}), ["fresh", "<unset>", "<unset>", "Pending", "", "", "5h20m"]);

  assert.equal(columns("evictions", "lifecycle.k8s.io", "v1alpha1"), "Name,Target,Target Type,Status,Active Responder,Responder Status," +
    "Responder Expected Finish,Requesters,Age,Responder Heartbeat*,Responder Status Message*");
  const eviction = (name: string, status: Record<string, unknown>, target: Record<string, unknown> = { pod: { name: "web-0" } }) => cells("evictions",
    "lifecycle.k8s.io", "v1alpha1", { apiVersion: "lifecycle.k8s.io/v1alpha1", kind: "Eviction", metadata: nsMeta(name), spec: { target }, status })[0]!;
  assert.deepEqual(eviction("active", { observedGeneration: 2,
    conditions: [{ type: "TargetEvicted", status: "True", reason: "Succeeded" }, { type: "Failed", status: "True", reason: "EvictionFailed" }],
    targetResponders: [{ name: "done", state: "Completed" }, { name: "now", state: "Active" }, { name: "later", state: "Inactive" }],
    responders: [{ name: "now", startTime: ago(2 * H + 30 * 60 + 30), expectedCompletionTime: later(2 * H + 30 * 60 + 30),
      heartbeatTime: ago(H + 20 * 60 + 30), message: "  draining  " }],
    requesters: [{ name: "z", intent: "Eviction" }, { name: "a", intent: "Eviction" }, { name: "w", intent: "Withdrawn" }] }),
  ["active", "web-0", "Pod", "TargetEvicted (Succeeded)", "now (2/3)", "Started (150m ago)", "in 150m", "a + 1 more...", "5h20m", "80m ago", "draining"]);
  assert.deepEqual(eviction("late", { targetResponders: [{ name: "now", state: "Active" }],
    responders: [{ name: "now", startTime: ago(4 * H + 30), expectedCompletionTime: ago(2 * H + 30 * 60 + 30) }],
    requesters: [{ name: "w", intent: "Withdrawn" }] }),
  ["late", "web-0", "Pod", "Pending", "now (1/1)", "Started (4h ago)", "150m ago", "<withdrawn>", "5h20m", "<unset>", "<unset>"]);
  assert.deepEqual(eviction("started", { targetResponders: [{ name: "now", state: "Active" }], responders: [{ name: "now", startTime: ago(15 * 60 + 30) }],
    requesters: [{ name: "only", intent: "Eviction" }] }).slice(4, 8), ["now (1/1)", "Started (15m ago)", "<unknown>", "only"]);
  assert.deepEqual(eviction("zero-finish", { targetResponders: [{ name: "now", state: "Active" }], responders: [{ name: "now",
    startTime: ago(15 * 60 + 30), expectedCompletionTime: "0001-01-01T00:00:00Z" }] }).slice(5, 7), ["Started (15m ago)", "<unknown> ago"]);
  assert.deepEqual(eviction("completed", { targetResponders: [{ name: "c", state: "Canceled" }, { name: "d", state: "Completed" }],
    responders: [{ name: "d", completionTime: ago(3 * H + 30), message: "   " }, { name: "c" }] }).slice(4, 11),
  ["d (2/2)", "Completed (3h ago)", "-", "<none>", "5h20m", "<unset>", "<unset>"]);
  assert.deepEqual(eviction("completed-untimed", { targetResponders: [{ name: "d", state: "Completed" }], responders: [{ name: "d" }] }).slice(4, 7),
    ["d (1/1)", "Completed", "-"]);
  assert.deepEqual(eviction("canceled", { targetResponders: [{ name: "c", state: "Canceled" }], responders: [{ name: "c" }] }).slice(4, 7),
    ["c (1/1)", "Canceled", "-"]);
  assert.deepEqual(eviction("interrupted", { targetResponders: [{ name: "c", state: "Interrupted" }], responders: [{ name: "c" }] }).slice(4, 7),
    ["c (1/1)", "Interrupted", "-"]);
  assert.deepEqual(eviction("nostart", { targetResponders: [{ name: "a", state: "Active" }], responders: [{ name: "a" }, { name: "b" }] }).slice(4, 7),
    ["a (1/1)", "Active", "<unknown>"]);
  assert.deepEqual(eviction("unmatched", { targetResponders: [{ name: "a", state: "Completed" }] }, {}),
    ["unmatched", "<unset>", "<unset>", "Pending", "a (1/1)", "<unset>", "<unknown>", "<none>", "5h20m", "<unset>", "<unset>"]);
  assert.deepEqual(eviction("idle", {}).slice(4, 7), ["<unset> (0/0)", "<unset>", "<unknown>"]);
});

test("APIService tables show the backing service and availability", () => {
  const definitions = render("apiservices", "apiregistration.k8s.io", "v1", { metadata: { name: "x" } }).columnDefinitions!;
  assert.deepEqual(definitions.map(({ name, type, format }) => [name, type, format]),
    [["Name", "string", "name"], ["Service", "string", ""], ["Available", "string", ""], ["Age", "string", ""]]);
  assert.match(definitions[0]!.description, /^Name must be unique within a namespace/);
  assert.equal(definitions[1]!.description, "The reference to the service that hosts this API endpoint.");
  assert.equal(definitions[2]!.description, "Whether this service is available.");
  assert.match(definitions[3]!.description, /^CreationTimestamp is a timestamp/);
  const apiService = (name: string, spec: Record<string, unknown>, conditions?: unknown[]) => cells("apiservices", "apiregistration.k8s.io", "v1", {
    apiVersion: "apiregistration.k8s.io/v1", kind: "APIService", metadata: meta(name), spec,
    ...(conditions === undefined ? {} : { status: { conditions } }) })[0]!;
  assert.deepEqual(apiService("v1.", {}, [{ type: "Available", status: "True", reason: "Local" }]), ["v1.", "Local", "True", "5h20m"]);
  assert.deepEqual(apiService("v1beta1.metrics.k8s.io", { service: { namespace: "kube-system", name: "metrics-server" } },
    [{ type: "Other", status: "True" }, { type: "Available", status: "False", reason: "MissingEndpoints" }]),
  ["v1beta1.metrics.k8s.io", "kube-system/metrics-server", "False (MissingEndpoints)", "5h20m"]);
  assert.deepEqual(apiService("v1.unknown", {}, [{ type: "Available", status: "Unknown" }])[2], "Unknown");
  assert.deepEqual(apiService("v1.none", {})[2], "Unknown");
});

test("resources served with the default table convertor print Name and Created At", () => {
  for (const [plural, group] of [["limitranges", ""], ["clusterroles", "rbac.authorization.k8s.io"], ["roles", "rbac.authorization.k8s.io"],
    ["csistoragecapacities", "storage.k8s.io"]] as const) {
    const table = render(plural, group, "v1", { metadata: { name: "one", creationTimestamp: "2026-03-04T05:06:07Z" } });
    assert.deepEqual(table.columnDefinitions!.map(({ name, type, format, priority }) => [name, type, format, priority]),
      [["Name", "string", "name", 0], ["Created At", "date", "", 0]], plural);
    assert.match(table.columnDefinitions![1]!.description, /^CreationTimestamp is a timestamp/);
    assert.deepEqual(table.rows[0]?.cells, ["one", "2026-03-04T05:06:07Z"], plural);
    assert.deepEqual(render(plural, group, "v1", { metadata: {} }).rows[0]?.cells, ["", "0001-01-01T00:00:00Z"], plural);
  }
});

test("resources upstream does not convert to tables stay unsupported", () => {
  for (const [plural, group, version] of [["bindings", "", "v1"], ["tokenreviews", "authentication.k8s.io", "v1"],
    ["selfsubjectreviews", "authentication.k8s.io", "v1"], ["subjectaccessreviews", "authorization.k8s.io", "v1"],
    ["localsubjectaccessreviews", "authorization.k8s.io", "v1"], ["selfsubjectaccessreviews", "authorization.k8s.io", "v1"],
    ["selfsubjectrulesreviews", "authorization.k8s.io", "v1"], ["nodes", "metrics.k8s.io", "v1beta1"], ["pods", "metrics.k8s.io", "v1beta1"]] as const) {
    assert.equal(supportsTableResponse(resource(plural, group, version)), false, group + "/" + plural);
  }
});

test("API server serves upstream Event and default-convertor tables", { timeout: 30_000 }, async () => {
  const { KubeApiServer } = await import("../../../src/server/kube-api-server.js");
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port;
  const accept = "application/json;as=Table;g=meta.k8s.io;v=v1";
  const call = (path: string, method = "GET", body?: unknown, representation?: string) => fetch(base + path, {
    method, headers: { authorization: "Bearer test-token", "content-type": "application/json",
      ...(representation === undefined ? {} : { accept: representation }) },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  try {
    const events = "/api/v1/namespaces/default/events";
    const posted = await call(events, "POST", { apiVersion: "v1", kind: "Event", metadata: { name: "web.1", namespace: "default" },
      involvedObject: { kind: "Pod", namespace: "default", name: "web", fieldPath: "spec.containers{app}" }, reason: "Started",
      message: "Started container app ", type: "Normal", source: { component: "kubelet", host: "node-1" },
      firstTimestamp: ago(3 * H + 30), lastTimestamp: ago(2 * H + 30 * 60 + 30), count: 3 });
    assert.equal(posted.status, 201, await posted.text());
    const table = await (await call(events, "GET", undefined, accept)).json() as Table;
    assert.equal(table.kind, "Table");
    assert.deepEqual(table.columnDefinitions?.map((column) => column.name),
      ["Last Seen", "Type", "Reason", "Object", "Subobject", "Source", "Message", "First Seen", "Count", "Name"]);
    const row = table.rows.find((entry) => entry.cells[9] === "web.1");
    assert.deepEqual(row?.cells, ["150m", "Normal", "Started", "pod/web", "spec.containers{app}", "kubelet, node-1", "Started container app", "3h", 3, "web.1"]);
    assert.equal(row?.object?.kind, "PartialObjectMetadata");
    const single = await (await call(events + "/web.1?includeObject=Object", "GET", undefined, accept)).json() as Table;
    assert.deepEqual(single.rows[0]?.cells.slice(0, 4), ["150m", "Normal", "Started", "pod/web"]);
    assert.equal(single.rows[0]?.object?.kind, "Event");
    const eventsV1 = await (await call("/apis/events.k8s.io/v1/namespaces/default/events", "GET", undefined, accept)).json() as Table;
    assert.deepEqual(eventsV1.rows.find((entry) => entry.cells[9] === "web.1")?.cells.slice(0, 7),
      ["150m", "Normal", "Started", "pod/web", "spec.containers{app}", "kubelet, node-1", "Started container app"]);

    const roles = "/apis/rbac.authorization.k8s.io/v1/clusterroles";
    assert.equal((await call(roles, "POST", { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole",
      metadata: { name: "table-reader" }, rules: [] })).status, 201);
    const roleTable = await (await call(roles, "GET", undefined, accept)).json() as Table;
    assert.deepEqual(roleTable.columnDefinitions?.map(({ name, type }) => [name, type]), [["Name", "string"], ["Created At", "date"]]);
    const role = roleTable.rows.find((entry) => entry.cells[0] === "table-reader");
    assert.match(String(role?.cells[1]), /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/);
    const fetched = await (await call(roles + "/table-reader", "GET")).json() as { metadata: { creationTimestamp: string } };
    assert.equal(role?.cells[1], fetched.metadata.creationTimestamp);
    // Requests for Tables of resources without a convertor still return the object itself.
    const review = await call("/apis/authorization.k8s.io/v1/selfsubjectaccessreviews", "POST", { apiVersion: "authorization.k8s.io/v1",
      kind: "SelfSubjectAccessReview", spec: { resourceAttributes: { verb: "get", resource: "pods" } } }, accept + ", application/json");
    assert.equal((await review.json() as { kind: string }).kind, "SelfSubjectAccessReview");
  } finally {
    await server.close();
  }
});
