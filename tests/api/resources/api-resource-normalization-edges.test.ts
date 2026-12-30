import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import {
  normalizeObject,
  ResourceRegistry,
  validateGenerateNameForCreate,
} from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";

function causeFields(action: () => unknown): string[] {
  try {
    action();
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail("expected validation to fail");
}

test("normalization copies metadata independently and preserves field order", () => {
  const configMaps = new ResourceRegistry().getByPlural("configmaps")!;
  const shared = { app: "demo" };
  const input = { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "example", labels: shared }, data: shared };
  const result = normalizeObject(input, configMaps, "default", { validateSchema: false });
  result.metadata.labels!.app = "changed";
  assert.equal((result.data as Record<string, string>).app, "demo");
  assert.equal(shared.app, "demo");
  const withoutMetadata = normalizeObject({ data: { app: "demo" } }, { ...configMaps, validate: undefined }, "default", { validateSchema: false });
  assert.deepEqual(Object.keys(withoutMetadata), ["data", "apiVersion", "kind", "metadata"]);
});

test("resource normalization covers generated names, DNS-label services and Secret string data", () => {
  const registry = new ResourceRegistry();
  const pod = registry.getByPlural("pods")!;
  validateGenerateNameForCreate({ apiVersion: "v1", kind: "Pod", metadata: { generateName: "worker-" } }, pod);
  validateGenerateNameForCreate({ apiVersion: "v1", kind: "Pod", metadata: { generateName: "" } }, pod);
  assert.throws(() => validateGenerateNameForCreate(
    { metadata: { generateName: 42 } } as unknown as KubernetesObject,
    pod,
  ), /metadata.generateName/);

  const service = registry.getByPlural("services")!;
  assert.ok(causeFields(() => normalizeObject({
    metadata: { name: "dns.name" },
    spec: { ports: [{ port: 80 }], selector: { app: "demo" } },
  }, service, "default")).includes("metadata.name"));

  const secret = registry.getByPlural("secrets")!;
  assert.ok(causeFields(() => normalizeObject({ metadata: { name: "credentials" }, stringData: "invalid" }, secret, "default"))
    .includes("stringData"));
});

test("resource normalization fills RoleBinding API groups", () => {
  const registry = new ResourceRegistry();
  const roleBinding = registry.getByPlural("rolebindings", "rbac.authorization.k8s.io", "v1")!;
  const generated = normalizeObject({
    metadata: { generateName: "generated-binding-" },
    roleRef: { kind: "ClusterRole", name: "view" },
  }, roleBinding, "default", { validateSchema: false, deferRbacValidation: true });
  assert.equal(generated.metadata.generateName, "generated-binding-");
  assert.ok(causeFields(() => normalizeObject({ metadata: {} }, roleBinding, "default", {
    validateSchema: false,
    deferRbacValidation: true,
  })).includes("metadata.name"));

  const normalized = normalizeObject({
    metadata: { name: "read" },
    roleRef: { kind: "ClusterRole", name: "view" },
    subjects: [{ kind: "User", name: "alice" }, { kind: "Group", name: "developers" }],
  }, roleBinding, "default");
  assert.equal((normalized.roleRef as { apiGroup?: string } | undefined)?.apiGroup, "rbac.authorization.k8s.io");
  assert.deepEqual((normalized.subjects as Array<Record<string, unknown>>).map((subject) => subject.apiGroup), [
    "rbac.authorization.k8s.io",
    "rbac.authorization.k8s.io",
  ]);

  const explicitGroups = normalizeObject({
    metadata: { name: "custom-groups" },
    roleRef: { apiGroup: "custom.example", kind: "Role", name: "read" },
    subjects: [
      { kind: "ServiceAccount", name: "builder", namespace: "default" },
      { apiGroup: "custom.example", kind: "User", name: "alice" },
    ],
  }, roleBinding, "default", { validateSchema: false, deferRbacValidation: true });
  assert.equal((explicitGroups.roleRef as Record<string, unknown>).apiGroup, "custom.example");
  assert.deepEqual((explicitGroups.subjects as Array<Record<string, unknown>>).map((subject) => subject.apiGroup), [undefined, "custom.example"]);

  assert.doesNotThrow(() => normalizeObject({ metadata: { name: "no-subjects" }, roleRef: "invalid" }, roleBinding, "default", {
    validateSchema: false,
    deferRbacValidation: true,
  }));
});

test("resource normalization handles ingress status, Pod templates and Secret data edges", () => {
  const registry = new ResourceRegistry(undefined, { strictIPCIDRValidation: false });
  const ingress = registry.getByPlural("ingresses", "networking.k8s.io", "v1")!;
  const warnings: string[] = [];
  const ingressValue = {
    metadata: { name: "web", annotations: { "kubernetes.io/ingress.class": "nginx" } },
    spec: { defaultBackend: { service: { name: "web", port: { number: 80 } } } },
  };
  normalizeObject(ingressValue, ingress, "default", { validateSchema: false, warnings });
  assert.match(warnings[0] ?? "", /deprecated/);
  assert.doesNotThrow(() => normalizeObject({ ...ingressValue, status: { loadBalancer: { ingress: [{ ip: "192.0.2.10" }] } } },
    ingress, "default", { validateSchema: false, statusOnly: true }));

  const networkPolicy = registry.getByPlural("networkpolicies", "networking.k8s.io", "v1")!;
  assert.doesNotThrow(() => normalizeObject({ metadata: { name: "allow" }, spec: { podSelector: {}, policyTypes: ["Ingress"] } },
    networkPolicy, "default", { validateSchema: false, warnings: [] }));

  const podTemplate = registry.getByPlural("podtemplates")!;
  assert.ok(causeFields(() => normalizeObject({ metadata: { name: "empty-template" } },
    podTemplate, "default", { validateSchema: false })).includes("template.spec.containers"));
  const replicationController = registry.getByPlural("replicationcontrollers")!;
  assert.ok(causeFields(() => normalizeObject({ metadata: { name: "empty-controller" } },
    replicationController, "default", { validateSchema: false })).includes("spec.template"));

  const secret = registry.getByPlural("secrets")!;
  assert.ok(causeFields(() => normalizeObject({ metadata: { name: "bad-data" }, data: "invalid" }, secret, "default", {
    validateSchema: false,
  })).includes("data"));
  assert.ok(causeFields(() => normalizeObject({ metadata: { name: "bad-string-data" }, stringData: { key: 1 } }, secret, "default", {
    validateSchema: false,
  })).includes("stringData[key]"));
  const normalizedSecret = normalizeObject({
    metadata: { name: "merged" },
    data: { existing: Buffer.from("stored").toString("base64") },
    stringData: { added: "plain text" },
  }, secret, "default", { validateSchema: false, deferSecretValidation: true });
  assert.deepEqual(normalizedSecret.data, {
    existing: Buffer.from("stored").toString("base64"),
    added: Buffer.from("plain text").toString("base64"),
  });
  assert.equal(normalizedSecret.stringData, undefined);

  const stringOnlySecret = normalizeObject({
    metadata: { name: "string-only" },
    type: "",
    data: null,
    stringData: { token: "plain text" },
  }, secret, "default", { validateSchema: false });
  assert.equal(stringOnlySecret.type, "Opaque");
  assert.deepEqual(stringOnlySecret.data, { token: Buffer.from("plain text").toString("base64") });
  assert.equal(stringOnlySecret.stringData, undefined);

  const emptySecret = normalizeObject({
    metadata: { name: "empty-secret" },
    data: null,
    stringData: null,
  }, secret, "default", { validateSchema: false });
  assert.equal(emptySecret.type, "Opaque");
  assert.equal(emptySecret.data, undefined);
  assert.equal(emptySecret.stringData, undefined);
});

test("Service status normalization validates load balancer status independently", () => {
  const registry = new ResourceRegistry();
  const service = registry.getByPlural("services")!;
  const warnings: string[] = [];
  const normalized = normalizeObject({
    metadata: { name: "load-balancer" },
    spec: { type: "LoadBalancer" },
    status: { loadBalancer: { ingress: [{ ip: "2001:0db8::1" }] } },
  }, service, "default", { validateSchema: false, statusOnly: true, warnings });
  assert.ok(normalized.status?.loadBalancer);
  assert.ok(warnings.some((warning) => warning.includes("RFC 5952")));

  const fields = causeFields(() => normalizeObject({
    metadata: { name: "load-balancer" },
    spec: { type: "LoadBalancer" },
    status: { loadBalancer: { ingress: [{ ip: "invalid" }] } },
  }, service, "default", { validateSchema: false, statusOnly: true }));
  assert.ok(fields.includes("status.loadBalancer.ingress[0].ip"));
});

test("StatefulSet normalization removes gated maxUnavailable while preserving stored values", () => {
  const registry = new ResourceRegistry(undefined, { maxUnavailableStatefulSet: false });
  const statefulSet = registry.getByPlural("statefulsets", "apps", "v1")!;
  const input: KubernetesObject = {
    apiVersion: "apps/v1", kind: "StatefulSet", metadata: { name: "database" },
    spec: {
      serviceName: "database",
      selector: { matchLabels: { app: "database" } },
      template: {
        metadata: { labels: { app: "database" } },
        spec: { containers: [{ name: "database", image: "example/database" }] },
      },
      updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxUnavailable: 1 } },
    },
  };

  const fresh = normalizeObject(input, statefulSet, "default");
  assert.equal((fresh.spec?.updateStrategy as { rollingUpdate: Record<string, unknown> }).rollingUpdate.maxUnavailable, undefined);
  const existing = normalizeObject(input, statefulSet, "default", { preserveStatefulSetMaxUnavailable: true });
  assert.equal((existing.spec?.updateStrategy as { rollingUpdate: Record<string, unknown> }).rollingUpdate.maxUnavailable, 1);
});

test("StatefulSet validation covers retention, selector, claim and restart policy edges", () => {
  const registry = new ResourceRegistry();
  const statefulSet = registry.getByPlural("statefulsets", "apps", "v1")!;
  const fields = causeFields(() => normalizeObject({
    metadata: { name: "database" },
    spec: {
      revisionHistoryLimit: -1,
      persistentVolumeClaimRetentionPolicy: { whenDeleted: "Other", whenScaled: "Other" },
      selector: {
        matchLabels: { app: "other" },
        matchExpressions: [
          { key: "", operator: "In", values: ["worker"] },
          { key: "tier", operator: "In", values: [] },
          { key: "role", operator: "Other", values: [] },
        ],
      },
      serviceName: "database",
      template: {
        metadata: { labels: { app: "database" } },
        spec: { restartPolicy: "Never", containers: [{ name: "database", image: "example/database" }] },
      },
      updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxUnavailable: "0%" } },
      volumeClaimTemplates: [
        { metadata: {} },
        { metadata: { name: "data" } },
        { metadata: { name: "data" } },
      ],
    },
  }, statefulSet, "default"));
  for (const field of [
    "spec.revisionHistoryLimit",
    "spec.persistentVolumeClaimRetentionPolicy.whenDeleted",
    "spec.persistentVolumeClaimRetentionPolicy.whenScaled",
    "spec.selector.matchExpressions[0].key",
    "spec.selector.matchExpressions[1].values",
    "spec.selector.matchExpressions[2].operator",
    "spec.template.metadata.labels",
    "spec.template.spec.restartPolicy",
    "spec.updateStrategy.rollingUpdate.maxUnavailable",
    "spec.volumeClaimTemplates[0].metadata.name",
    "spec.volumeClaimTemplates[2].metadata.name",
  ]) assert.ok(fields.includes(field), field);

  const noSelector = {
    metadata: { name: "database" },
    spec: { serviceName: "database", template: {
      metadata: { labels: { app: "database" } }, spec: { containers: [{ name: "database", image: "example/database" }] },
    } },
  };
  assert.ok(causeFields(() => normalizeObject(noSelector, statefulSet, "default")).includes("spec.selector"));
});

test("workload normalization defaults nested PodSpecs and validates CronJob restart policy", () => {
  const registry = new ResourceRegistry();
  const templatePod = registry.getByPlural("podtemplates")!;
  const normalizedTemplate = normalizeObject({
    metadata: { name: "template" },
    template: { metadata: { labels: { app: "demo" } }, spec: { containers: [{ name: "app", image: "example/app" }] } },
  }, templatePod, "default");
  assert.equal(((normalizedTemplate.template as { spec?: unknown } | undefined)?.spec as { restartPolicy: string }).restartPolicy, "Always");

  const replicationController = registry.getByPlural("replicationcontrollers")!;
  const normalizedController = normalizeObject({
    metadata: { name: "controller" },
    spec: { selector: { app: "demo" }, template: {
      metadata: { labels: { app: "demo" } }, spec: { containers: [{ name: "app", image: "example/app" }] },
    } },
  }, replicationController, "default");
  assert.equal((normalizedController.spec?.template as { spec: { restartPolicy: string } }).spec.restartPolicy, "Always");

  const cronJob = registry.getByPlural("cronjobs", "batch", "v1")!;
  const fields = causeFields(() => normalizeObject({
    metadata: { name: "scheduled" },
    spec: { schedule: "* * * * *", jobTemplate: { spec: { template: {
      metadata: { labels: { app: "demo" } },
      spec: { restartPolicy: "Always", containers: [{ name: "app", image: "example/app" }] },
    } } } },
  }, cronJob, "default"));
  assert.ok(fields.includes("spec.jobTemplate.spec.template.spec.restartPolicy"));
});

test("CronJob validation covers scheduling fields and nested template boundaries", () => {
  const registry = new ResourceRegistry();
  const cronJob = registry.getByPlural("cronjobs", "batch", "v1")!;
  const value = () => ({ metadata: { name: "scheduled" }, spec: {
    schedule: "*/5 * * * *", timeZone: "Etc/UTC", concurrencyPolicy: "Allow", startingDeadlineSeconds: 0,
    successfulJobsHistoryLimit: 0, failedJobsHistoryLimit: 0, suspend: false,
    jobTemplate: { spec: { template: { metadata: { labels: { app: "demo" } },
      spec: { restartPolicy: "Never", containers: [{ name: "app", image: "example/app" }] } } } },
  } });
  const normalize = (input: unknown) => normalizeObject(input, cronJob, "default", { validateSchema: false });

  for (const policy of ["Allow", "Forbid", "Replace"]) {
    const candidate = value();
    candidate.spec.concurrencyPolicy = policy;
    assert.equal(normalize(candidate).kind, "CronJob");
  }
  const labeledTemplate = value();
  (labeledTemplate.spec.jobTemplate as Record<string, unknown>).metadata = { labels: { team: "ops" } };
  assert.equal(normalize(labeledTemplate).kind, "CronJob");
  for (const schedule of [undefined, "", "   ", "not a cron schedule"]) {
    const candidate = value();
    (candidate.spec as Record<string, unknown>).schedule = schedule;
    assert.ok(causeFields(() => normalize(candidate)).includes("spec.schedule"));
  }
  for (const template of ["invalid", { spec: "invalid" }]) {
    const candidate = value();
    (candidate.spec as Record<string, unknown>).jobTemplate = template;
    assert.ok(causeFields(() => normalize(candidate)).includes("spec.jobTemplate.spec.template"));
  }

  const invalid = value();
  Object.assign(invalid.spec, {
    timeZone: "Invalid/Zone",
    concurrencyPolicy: "Pause",
    startingDeadlineSeconds: -1,
    successfulJobsHistoryLimit: -1,
    failedJobsHistoryLimit: 1.5,
    suspend: "yes",
    jobTemplate: { spec: {} },
  });
  const fields = causeFields(() => normalize(invalid));
  for (const field of ["spec.timeZone", "spec.concurrencyPolicy", "spec.startingDeadlineSeconds",
    "spec.successfulJobsHistoryLimit", "spec.failedJobsHistoryLimit", "spec.suspend",
    "spec.jobTemplate.spec.template"]) assert.ok(fields.includes(field), field);

  const absentSpec = value();
  (absentSpec as { spec?: unknown }).spec = undefined;
  assert.ok(causeFields(() => normalize(absentSpec)).includes("spec"));
});

test("workload validators report missing specs and templates across resource kinds", () => {
  const registry = new ResourceRegistry();
  const cases = [
    ["deployments", "apps", ["spec", "spec.selector", "spec.template"]],
    ["daemonsets", "apps", ["spec", "spec.selector", "spec.template"]],
    ["statefulsets", "apps", ["spec", "spec.selector", "spec.template"]],
    ["jobs", "batch", ["spec", "spec.template"]],
    ["cronjobs", "batch", ["spec"]],
  ] as const;
  for (const [plural, group, expectedFields] of cases) {
    const resource = registry.getByPlural(plural, group, "v1")!;
    const fields = causeFields(() => normalizeObject({ metadata: { name: plural } }, resource, "default", { validateSchema: false }));
    for (const field of expectedFields) assert.ok(fields.includes(field), `${plural}: ${field}`);
  }
});

test("Lease normalization removes gated fields for creates and retains them on updates", () => {
  const registry = new ResourceRegistry();
  const lease = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
  const input: KubernetesObject = {
    apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { name: "leader" },
    spec: {
      strategy: "OldestEmulationVersion",
      preferredHolder: "node-a",
      holderIdentity: "node-a",
      leaseDurationSeconds: 15,
    },
  };
  const created = normalizeObject(input, lease, "default");
  assert.equal(created.spec?.strategy, undefined);
  assert.equal(created.spec?.preferredHolder, undefined);

  const updated = normalizeObject(input, lease, "default", {
    previous: { apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { name: "leader" }, spec: { strategy: "OldestEmulationVersion", preferredHolder: "node-a" } },
  });
  assert.equal(updated.spec?.strategy, "OldestEmulationVersion");
  assert.equal(updated.spec?.preferredHolder, "node-a");
});

test("image volume mounts reject bind mount options when the feature is enabled", () => {
  const registry = new ResourceRegistry(undefined, { volumeBindMountOptions: true });
  const pod = registry.getByPlural("pods")!;
  const fields = causeFields(() => normalizeObject({
    metadata: { name: "image-volume" },
    spec: {
      containers: [{ name: "app", image: "example/app", volumeMounts: [
        { name: "assets", mountPath: "/assets", bindMountOptions: ["noexec"] },
      ] }],
      volumes: [{ name: "assets", image: { reference: "example/assets" } }],
    },
  }, pod, "default"));
  assert.ok(fields.includes("spec.containers[0].volumeMounts[0].bindMountOptions"));
});

test("image volume validation skips malformed and unrelated mounts", () => {
  const registry = new ResourceRegistry(undefined, { volumeBindMountOptions: true });
  const pod = registry.getByPlural("pods")!;
  const fields = causeFields(() => normalizeObject({
    metadata: { name: "image-volume-mounts" },
    spec: {
      containers: [{
        name: "app",
        image: "example/app",
        volumeMounts: [
          null,
          {},
          { name: "unrelated", mountPath: "/unrelated", bindMountOptions: ["noexec"] },
          { name: "assets", mountPath: "/assets", bindMountOptions: [] },
        ],
      }],
      initContainers: [{ name: "init", image: "example/init", volumeMounts: [{ name: "assets", mountPath: "/assets" }] }],
      ephemeralContainers: [{ name: "debug", image: "example/debug", targetContainerName: "app",
        volumeMounts: [{ name: "assets", mountPath: "/assets" }] }],
      volumes: [{ name: "assets", image: { reference: "example/assets" } }],
    },
  }, pod, "default", { validateSchema: false }));
  assert.ok(fields.includes("spec.containers[0].volumeMounts[1].name"));
  assert.ok(fields.includes("spec.containers[0].volumeMounts[1].mountPath"));
  assert.ok(fields.includes("spec.containers[0].volumeMounts[2].name"));
  assert.ok(!fields.includes("spec.containers[0].volumeMounts[2].bindMountOptions"));
});

test("Pod normalization strips file environment and user namespace fields when disabled", () => {
  const registry = new ResourceRegistry(undefined, {
    envFiles: false,
    userNamespacesSupport: false,
    procMountType: false,
  });
  const pod = registry.getByPlural("pods")!;
  const normalized = normalizeObject({
    metadata: { name: "legacy" },
    spec: {
      hostUsers: false,
      containers: [{
        name: "app",
        image: "example/app",
        env: [{ name: "CONFIG_VALUE", valueFrom: {
          configMapKeyRef: { name: "config", key: "VALUE" },
          fileKeyRef: { volumeName: "config", path: "vars", key: "VALUE" },
        } }],
        securityContext: { procMount: "Unmasked" },
      }],
    },
  }, pod, "default");
  assert.equal(normalized.spec?.hostUsers, undefined);
  const container = (normalized.spec?.containers as Array<Record<string, unknown>>)[0]!;
  assert.equal((container.securityContext as Record<string, unknown>).procMount, "Default");
  const valueFrom = ((container.env as Array<{ valueFrom: Record<string, unknown> }>)[0]!).valueFrom;
  assert.equal(valueFrom.fileKeyRef, undefined);
  assert.deepEqual(valueFrom.configMapKeyRef, { name: "config", key: "VALUE" });
});

test("Job validation rejects restart policies outside the supported pair", () => {
  const registry = new ResourceRegistry();
  const job = registry.getByPlural("jobs", "batch", "v1")!;
  const fields = causeFields(() => normalizeObject({
    metadata: { name: "batch" },
    spec: { template: { metadata: { labels: { app: "batch" } }, spec: {
      restartPolicy: "Always",
      containers: [{ name: "worker", image: "example/worker" }],
    } } },
  }, job, "default"));
  assert.ok(fields.includes("spec.template.spec.restartPolicy"));
});

test("Job validation covers indexed completion, ownership and policy boundaries", () => {
  const registry = new ResourceRegistry();
  const job = registry.getByPlural("jobs", "batch", "v1")!;
  const fields = causeFields(() => normalizeObject({
    metadata: { name: "indexed-job" },
    spec: {
      managedBy: 17,
      completionMode: "Indexed",
      completions: 100_001,
      parallelism: 100_001,
      backoffLimitPerIndex: 1,
      maxFailedIndexes: 10_001,
      activeDeadlineSeconds: -1,
      podReplacementPolicy: "Unknown",
      podFailurePolicy: { rules: [] },
      successPolicy: { rules: [] },
      manualSelector: true,
      selector: { matchLabels: null, matchExpressions: "invalid" },
      template: {
        metadata: {},
        spec: { restartPolicy: "Always", containers: [{ name: "worker", image: "example/worker" }] },
      },
    },
  }, job, "default", { validateSchema: false }));
  for (const field of [
    "spec.managedBy",
    "spec.parallelism",
    "spec.activeDeadlineSeconds",
    "spec.podReplacementPolicy",
    "spec.podFailurePolicy",
    "spec.selector",
    "spec.template.spec.restartPolicy",
  ]) assert.ok(fields.includes(field), field);

  const notIndexed = causeFields(() => normalizeObject({
    metadata: { name: "standard-job" },
    spec: {
      completionMode: "Other",
      backoffLimitPerIndex: 1,
      maxFailedIndexes: 1,
      template: { metadata: { labels: {} }, spec: { restartPolicy: "Never", containers: [{ name: "worker", image: "example/worker" }] } },
    },
  }, job, "default", { validateSchema: false }));
  assert.ok(notIndexed.includes("spec.completionMode"));
  assert.ok(notIndexed.includes("spec.backoffLimitPerIndex"));
  assert.ok(notIndexed.includes("spec.maxFailedIndexes"));
});

test("Job selectors evaluate each label expression and report missing selectors", () => {
  const registry = new ResourceRegistry();
  const job = registry.getByPlural("jobs", "batch", "v1")!;
  const template = {
    metadata: { labels: { app: "worker", tier: "frontend" } },
    spec: { restartPolicy: "Never", containers: [{ name: "worker", image: "example/worker" }] },
  };
  const cases: Array<[Record<string, unknown>, boolean]> = [
    [{ key: "tier", operator: "In", values: ["frontend"] }, true],
    [{ key: "tier", operator: "NotIn", values: ["backend"] }, true],
    [{ key: "app", operator: "Exists" }, true],
    [{ key: "missing", operator: "DoesNotExist" }, true],
    [{ key: "tier", operator: "In", values: ["backend"] }, false],
    [{ key: "tier", operator: "NotIn", values: ["frontend"] }, false],
    [{ key: "missing", operator: "Exists" }, false],
    [{ key: "app", operator: "DoesNotExist" }, false],
    [{ key: "app", operator: "Other" }, false],
  ];
  for (const [expression, matches] of cases) {
    const input = {
      metadata: { name: "worker" },
      spec: { template, selector: { matchExpressions: [expression] } },
    };
    if (matches) assert.doesNotThrow(() => normalizeObject(input, job, "default"), JSON.stringify(expression));
    else assert.ok(causeFields(() => normalizeObject(input, job, "default")).includes("spec.template.metadata.labels"),
      JSON.stringify(expression));
  }

  const invalidExpression = {
    metadata: { name: "worker" },
    spec: { template, selector: { matchExpressions: [null] } },
  };
  assert.ok(causeFields(() => normalizeObject(invalidExpression, job, "default"))
    .includes("spec.selector.matchExpressions[0].operator"));
  const missingSelector = { metadata: { name: "worker" }, spec: { manualSelector: true, template } };
  assert.ok(causeFields(() => normalizeObject(missingSelector, job, "default")).includes("spec.selector"));
  assert.ok(causeFields(() => normalizeObject({ metadata: { name: "worker" } }, job, "default"))
    .includes("spec"));
});

test("PersistentVolume rejects an empty volume attributes class", () => {
  const registry = new ResourceRegistry();
  const persistentVolume = registry.getByPlural("persistentvolumes")!;
  const fields = causeFields(() => normalizeObject({
    metadata: { name: "disk" },
    spec: {
      capacity: { storage: "1Gi" },
      accessModes: ["ReadWriteOnce"],
      hostPath: { path: "/tmp/disk" },
      volumeAttributesClassName: "",
    },
  }, persistentVolume, undefined));
  assert.ok(fields.includes("spec.volumeAttributesClassName"));
});

test("custom resource definition validation reports malformed version entries and printer columns", () => {
  const malformedVersions = new ResourceRegistry();
  const incompleteDefinition: KubernetesObject = {
    apiVersion: "apiextensions.k8s.io/v1",
    kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" },
    spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" }, versions: [null] },
  };
  assert.ok(causeFields(() => malformedVersions.registerCustomResourceDefinition(incompleteDefinition))
    .includes("spec.versions"));

  const malformedColumns = new ResourceRegistry();
  const columnDefinition: KubernetesObject = {
    apiVersion: "apiextensions.k8s.io/v1",
    kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" },
    spec: {
      group: "example.com",
      scope: "Namespaced",
      names: { plural: "widgets", kind: "Widget" },
      versions: [{
        name: "v1",
        served: true,
        storage: true,
        schema: { openAPIV3Schema: { type: "object" } },
        additionalPrinterColumns: [{ name: "", type: "unsupported", format: "unsupported", jsonPath: "spec.name" }],
      }],
    },
  };
  const fields = causeFields(() => malformedColumns.registerCustomResourceDefinition(columnDefinition));
  for (const field of [
    "spec.versions[0].additionalPrinterColumns[0].name",
    "spec.versions[0].additionalPrinterColumns[0].type",
    "spec.versions[0].additionalPrinterColumns[0].format",
    "spec.versions[0].additionalPrinterColumns[0].jsonPath",
  ]) assert.ok(fields.includes(field), field);
});

test("custom resource definitions cannot shadow built-in API resources", () => {
  const registry = new ResourceRegistry();
  const definition: KubernetesObject = {
    apiVersion: "apiextensions.k8s.io/v1",
    kind: "CustomResourceDefinition",
    metadata: { name: "deployments.apps" },
    spec: {
      group: "apps",
      scope: "Namespaced",
      names: { plural: "deployments", kind: "Deployment" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: { type: "object" } } }],
    },
  };

  assert.throws(() => registry.validateCustomResourceDefinition(definition), (error: unknown) => {
    assert.ok(error instanceof ApiError);
    assert.equal(error.reason, "Conflict");
    assert.deepEqual(error.details, { name: "deployments", group: "apps", kind: "Deployment" });
    return true;
  });
});
