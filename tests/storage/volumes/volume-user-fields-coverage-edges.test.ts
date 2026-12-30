import assert from "node:assert/strict";
import test from "node:test";
import { dropDisabledVolumeUserFields, validateVolumeUserFields } from "../../../src/api/volume-user-fields.js";
import type { KubernetesObject, StatusCause } from "../../../src/api/types.js";

test("volume user-field validation skips malformed collections and reports nested invalid IDs", () => {
  const malformedCollectionCauses: StatusCause[] = [];
  validateVolumeUserFields({ volumes: "invalid" }, "spec", malformedCollectionCauses);
  assert.deepEqual(malformedCollectionCauses, []);

  const causes: StatusCause[] = [];
  validateVolumeUserFields({
    volumes: [
      null,
      { secret: { defaultUser: "invalid", items: [null, { user: 1.5 }] } },
      { projected: { sources: [null, {
        secret: { items: "invalid" },
        serviceAccountToken: { user: -1 },
        clusterTrustBundle: { user: 2 },
        podCertificate: { user: 2_147_483_648 },
      }] } },
      { projected: { sources: "invalid" } },
    ],
  }, "spec", causes);

  assert.deepEqual(causes.map((cause) => cause.field), [
    "spec.volumes[1].secret.defaultUser",
    "spec.volumes[1].secret.items[1].user",
    "spec.volumes[2].projected.sources[1].serviceAccountToken.user",
    "spec.volumes[2].projected.sources[1].podCertificate.user",
  ]);
});

test("disabled volume user fields are removed unless existing values must be preserved", () => {
  const pod = (defaultUser: number): KubernetesObject => ({
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: "volume-user" },
    spec: { volumes: [{ secret: { defaultUser, items: [{ key: "token", path: "token", user: defaultUser }] } }] },
  });

  const disabled = pod(1000);
  dropDisabledVolumeUserFields(disabled);
  const disabledSource = (disabled.spec!.volumes as Array<{ secret: Record<string, unknown> }>)[0]!.secret;
  assert.equal("defaultUser" in disabledSource, false);
  assert.equal("user" in (disabledSource.items as Array<Record<string, unknown>>)[0]!, false);

  const retained = pod(1000);
  dropDisabledVolumeUserFields(retained, pod(900));
  const retainedSource = (retained.spec!.volumes as Array<{ secret: Record<string, unknown> }>)[0]!.secret;
  assert.equal(retainedSource.defaultUser, 1000);
  assert.equal((retainedSource.items as Array<Record<string, unknown>>)[0]!.user, 1000);

  const unsupported: KubernetesObject = { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings" } };
  dropDisabledVolumeUserFields(unsupported);
  assert.equal(unsupported.kind, "ConfigMap");
});
