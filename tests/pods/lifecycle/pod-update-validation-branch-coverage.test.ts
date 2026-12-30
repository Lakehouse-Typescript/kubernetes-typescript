import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import {
  mergePodResizeFields,
  replacePodEphemeralContainers,
  validateMirrorPodUpdate,
  validatePodEphemeralContainersOnCreate,
  validatePodEphemeralContainersUpdate,
  validatePodResourcesImmutable,
  validatePodResize,
  validatePodSpecUpdate,
} from "../../../src/server/pod-update-validation.js";

function pod(spec: unknown = { containers: [{ name: "app", image: "app:v1" }] }): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "app", resourceVersion: "7" }, spec } as KubernetesObject;
}

function affinity(terms: unknown[]): Record<string, unknown> {
  return { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: terms } } };
}

test("Pod update helpers handle missing and malformed specs without losing metadata", () => {
  const baseline = pod(null);
  const candidate = pod({ ephemeralContainers: [{ name: "debug", image: "debug:v1" }] });
  const replaced = replacePodEphemeralContainers(baseline, candidate, true);
  assert.deepEqual(replaced.spec?.ephemeralContainers, [{ name: "debug", image: "debug:v1" }]);
  assert.equal(replaced.metadata.resourceVersion, "7");

  const cleared = replacePodEphemeralContainers(
    pod({ ephemeralContainers: [{ name: "debug", image: "debug:v1" }] }),
    pod(null),
    false,
  );
  assert.equal(Object.hasOwn(cleared.spec ?? {}, "ephemeralContainers"), false);

  assert.doesNotThrow(() => validateMirrorPodUpdate(candidate, {
    ...baseline,
    metadata: { name: "app", annotations: "invalid" } as unknown as KubernetesObject["metadata"],
  }));
  assert.doesNotThrow(() => validatePodEphemeralContainersUpdate(pod("invalid"), pod(null)));
  const malformedMetadata = { ...pod(), metadata: null } as unknown as KubernetesObject;
  assert.doesNotThrow(() => validatePodEphemeralContainersUpdate(malformedMetadata, malformedMetadata));
  assert.throws(() => validatePodEphemeralContainersUpdate(
    { ...pod(), metadata: { name: 7 } } as unknown as KubernetesObject,
    { ...pod(), metadata: { name: "app", annotations: { "kubernetes.io/config.mirror": "hash" } } },
  ));
  assert.throws(() => validatePodEphemeralContainersUpdate(
    pod({ ephemeralContainers: [] }),
    pod({ ephemeralContainers: [{ name: 7 }] }),
  ));
  assert.doesNotThrow(() => validatePodResourcesImmutable(pod("invalid"), pod(null)));
  assert.doesNotThrow(() => validatePodEphemeralContainersOnCreate(pod("invalid")));
  assert.doesNotThrow(() => validatePodSpecUpdate(pod("invalid"), pod(null)));
  assert.doesNotThrow(() => validatePodResize(pod("invalid"), pod(null)));
  assert.deepEqual(mergePodResizeFields(pod("invalid"), pod(null)).spec, {
    containers: [], initContainers: [],
  });
  assert.doesNotThrow(() => validatePodResize(malformedMetadata, malformedMetadata));
});

test("Pod scheduling updates cover affinity term and deadline boundaries", () => {
  const baseline = pod({
    containers: [{ name: "app", image: "app:v1" }],
    schedulingGates: [{ name: "example.com/hold" }],
    affinity: affinity([{ matchExpressions: [] }]),
  });
  const addedRequirement = pod({
    containers: [{ name: "app", image: "app:v2" }],
    schedulingGates: [],
    affinity: affinity([{ matchExpressions: [{ key: "zone", operator: "In", values: ["east"] }] }]),
  });
  assert.throws(() => validatePodSpecUpdate(addedRequirement, baseline), /only additions to required node affinity are allowed/);

  const malformedTerms = pod({
    containers: [{ name: "app", image: "app:v2" }],
    schedulingGates: [],
    affinity: affinity([null]),
  });
  assert.doesNotThrow(() => validatePodSpecUpdate(malformedTerms, {
    ...baseline,
    spec: {
      ...baseline.spec,
      affinity: affinity([null]),
      schedulingGates: [{ name: "example.com/hold" }],
    },
  }));

  const malformedAffinity = pod({
    containers: [{ name: "app", image: "app:v1" }],
    schedulingGates: [{ name: "example.com/hold" }],
    affinity: { nodeAffinity: "invalid" },
  });
  assert.doesNotThrow(() => validatePodSpecUpdate(pod({
    containers: [{ name: "app", image: "app:v2" }],
    schedulingGates: [],
    affinity: { nodeAffinity: "invalid" },
  }), malformedAffinity));

  assert.throws(() => validatePodSpecUpdate(pod({
    containers: [{ name: "app", image: "app:v2" }],
    schedulingGates: [],
    affinity: affinity([]),
  }), pod({
    containers: [{ name: "app", image: "app:v1" }],
    schedulingGates: [{ name: "example.com/hold" }],
    affinity: affinity([{ matchExpressions: [] }]),
  })), /only additions to required node affinity are allowed/);

  assert.doesNotThrow(() => validatePodSpecUpdate(pod({
    containers: [{ name: "app", image: "app:v2" }],
    schedulingGates: [],
    affinity: affinity([{ matchExpressions: "invalid", matchFields: "invalid" }]),
  }), pod({
    containers: [{ name: "app", image: "app:v1" }],
    schedulingGates: [{ name: "example.com/hold" }],
    affinity: affinity([{ matchExpressions: "invalid", matchFields: "invalid" }]),
  })));

  const fieldsTerm = { matchFields: [{ key: "metadata.name", operator: "In", values: ["app"] }] };
  assert.doesNotThrow(() => validatePodSpecUpdate(pod({
    containers: [{ name: "app", image: "app:v2" }],
    schedulingGates: [], affinity: affinity([fieldsTerm]),
  }), pod({
    containers: [{ name: "app", image: "app:v1" }],
    schedulingGates: [{ name: "example.com/hold" }], affinity: affinity([fieldsTerm]),
  })));

  assert.throws(() => validatePodSpecUpdate(pod({
    containers: [{ name: "app", image: "app:v2" }],
    schedulingGates: [], affinity: "invalid",
  }), pod({
    containers: [{ name: "app", image: "app:v1" }],
    schedulingGates: [{ name: "example.com/hold" }], affinity: "invalid",
  })));

  assert.doesNotThrow(() => validatePodSpecUpdate(
    pod({ containers: [{ name: "app", image: "app:v2" }], terminationGracePeriodSeconds: 1 }),
    pod({ containers: [{ name: "app", image: "app:v1" }], terminationGracePeriodSeconds: -1 }),
  ));
  assert.throws(() => validatePodSpecUpdate(
    pod({ containers: [{ name: "app", image: "app:v2" }], activeDeadlineSeconds: -1 }),
    pod({ containers: [{ name: "app", image: "app:v1" }] }),
  ));

  assert.doesNotThrow(() => validatePodResize(
    pod({ containers: [{ name: "new", image: "app:v1" }] }),
    pod({ containers: [] }),
  ));
  assert.doesNotThrow(() => validatePodResourcesImmutable(
    pod({ containers: [{ name: "new", image: "app:v1" }] }),
    pod({ containers: [] }),
  ));
  assert.throws(() => validatePodResize(
    pod({ containers: [{ name: "app", image: "app:v1", resizePolicy: [null] }] }),
    pod({ containers: [{ name: "app", image: "app:v1" }] }),
  ));
  assert.doesNotThrow(() => validatePodResize(pod({ resources: "invalid" }), pod({ resources: "invalid" })));
  assert.throws(() => validatePodResize(
    pod({ resources: { requests: { cpu: "1" } } }),
    pod({ resources: { requests: { cpu: "1" } } }),
    false,
  ));
  assert.doesNotThrow(() => validatePodResize(
    pod({ resources: { requests: { cpu: "1" } } }),
    pod({ resources: { requests: { cpu: "1" } } }),
  ));
  assert.throws(() => validatePodResize(
    pod({ containers: [{ name: "app", image: "app:v1" }] }),
    pod({ resources: { requests: { cpu: "1" } }, containers: [{ name: "app", image: "app:v1" }] }),
  ));
  assert.throws(() => validatePodResize(
    pod({ resources: { requests: { cpu: "1", "example.com/device": "2" } } }),
    pod({ resources: { requests: { cpu: "1", "example.com/device": "1" } } }),
  ));
  assert.throws(() => validatePodResize(
    pod({ resources: { requests: { cpu: "1" } } }),
    pod({ containers: [] }),
  ));
  assert.throws(() => validatePodResize(
    pod({ resources: { requests: {} } }),
    pod({ resources: { requests: { cpu: "1" } } }),
  ));
  assert.doesNotThrow(() => validatePodResize(
    pod({ containers: [{ name: 7, image: "app:v1" }] }),
    pod({ containers: [{ name: 7, image: "app:v1" }] }),
  ));
});
