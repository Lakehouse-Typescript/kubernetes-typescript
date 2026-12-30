import assert from "node:assert/strict";
import test from "node:test";
import { podSecurityContextCauses } from "../../src/api/pod-security-context.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

test("security contexts validate IDs and profile fields at their original paths", () => {
  const causes = podSecurityContextCauses({
    securityContext: { runAsUser: -1, runAsGroup: 2147483648, fsGroup: 1000, supplementalGroups: [0, -2],
      seccompProfile: { type: "Localhost", localhostProfile: "../profile.json" },
      appArmorProfile: { type: "RuntimeDefault", localhostProfile: "unused" } },
    containers: [{ securityContext: { runAsUser: 2147483647, allowPrivilegeEscalation: false, privileged: true,
      seccompProfile: { type: "Localhost", localhostProfile: "/absolute" }, appArmorProfile: { type: "Localhost", localhostProfile: " padded " } } }],
    initContainers: [{ securityContext: { seccompProfile: { type: "Unknown" } } }],
    ephemeralContainers: [{ securityContext: { appArmorProfile: { type: "Localhost" } } }],
  }, "spec.template.spec");
  assert.deepEqual(causes.map((cause) => cause.field), [
    "spec.template.spec.securityContext.runAsUser", "spec.template.spec.securityContext.runAsGroup",
    "spec.template.spec.securityContext.supplementalGroups[1]", "spec.template.spec.securityContext.seccompProfile.localhostProfile",
    "spec.template.spec.securityContext.appArmorProfile.localhostProfile", "spec.template.spec.containers[0].securityContext.seccompProfile.localhostProfile",
    "spec.template.spec.containers[0].securityContext.appArmorProfile.localhostProfile", "spec.template.spec.containers[0].securityContext",
    "spec.template.spec.initContainers[0].securityContext.seccompProfile.type", "spec.template.spec.ephemeralContainers[0].securityContext.appArmorProfile.localhostProfile",
  ]);
  assert.deepEqual(podSecurityContextCauses({ securityContext: { runAsUser: 0, supplementalGroups: [0, 2147483647],
    seccompProfile: { type: "Localhost", localhostProfile: "profiles/default.json" },
    appArmorProfile: { type: "Localhost", localhostProfile: "profile-name" } } }, "spec"), []);
  assert.deepEqual(podSecurityContextCauses({ securityContext: { seccompProfile: {}, appArmorProfile: { type: "" } } }, "spec")
    .map((cause) => cause.field), ["spec.securityContext.seccompProfile.type", "spec.securityContext.appArmorProfile.type"]);
});

test("security context policies and Windows options follow the declared OS", () => {
  const valid = { os: { name: "windows" }, securityContext: { windowsOptions: {
    runAsUserName: "DOMAIN\\user", gmsaCredentialSpecName: "example.test", gmsaCredentialSpec: "{}",
  } }, containers: [{ securityContext: { windowsOptions: { runAsUserName: "ContainerUser" } } }] };
  assert.deepEqual(podSecurityContextCauses(valid, "spec"), []);
  const causes = podSecurityContextCauses({ os: { name: "windows" }, securityContext: {
    fsGroupChangePolicy: "Invalid", supplementalGroupsPolicy: "Strict", seLinuxChangePolicy: "Invalid",
    runAsUser: 0, sysctls: [{ name: "kernel.shmmax" }], windowsOptions: {
      runAsUserName: "DOMAIN\\bad@user", gmsaCredentialSpecName: "Bad", gmsaCredentialSpec: "",
    },
  }, containers: [{ securityContext: { privileged: false, seccompProfile: { type: "RuntimeDefault" } } }] }, "spec");
  for (const field of ["securityContext.fsGroupChangePolicy", "securityContext.seLinuxChangePolicy", "securityContext.runAsUser",
    "securityContext.sysctls", "securityContext.windowsOptions.runAsUserName", "securityContext.windowsOptions.gmsaCredentialSpecName",
    "securityContext.windowsOptions.gmsaCredentialSpec", "containers[0].securityContext.privileged", "containers[0].securityContext.seccompProfile"]) {
    assert.ok(causes.some((cause) => cause.field === `spec.${field}`), field);
  }
  assert.equal(podSecurityContextCauses({ os: { name: "linux" }, securityContext: { windowsOptions: {} } }, "spec")[0]?.reason, "FieldValueForbidden");
  for (const runAsUserName of ["", "bad\u0000name", "a\\b\\c", "...", "bad@user"]) {
    assert.ok(podSecurityContextCauses({ securityContext: { windowsOptions: { runAsUserName } } }, "spec")
      .some((cause) => cause.field === "spec.securityContext.windowsOptions.runAsUserName"));
  }
  const emptyAppArmor = podSecurityContextCauses({ securityContext: {
    appArmorProfile: { type: "Localhost", localhostProfile: "" },
  } }, "spec");
  assert.equal(emptyAppArmor[0]?.field, "spec.securityContext.appArmorProfile.localhostProfile");
  const oversizedAppArmor = podSecurityContextCauses({ securityContext: {
    appArmorProfile: { type: "Localhost", localhostProfile: "a".repeat(4096) },
  } }, "spec");
  assert.equal(oversizedAppArmor[0]?.field, "spec.securityContext.appArmorProfile.localhostProfile");
  const invalidDomain = podSecurityContextCauses({ securityContext: {
    windowsOptions: { runAsUserName: "bad/domain\\user" },
  } }, "spec");
  assert.equal(invalidDomain[0]?.field, "spec.securityContext.windowsOptions.runAsUserName");
});

test("existing privileged capability combinations remain updatable", () => {
  const spec = { containers: [{ securityContext: { allowPrivilegeEscalation: false, capabilities: { add: ["CAP_SYS_ADMIN"] } } }] };
  assert.equal(podSecurityContextCauses(spec, "spec")[0]?.field, "spec.containers[0].securityContext");
  assert.deepEqual(podSecurityContextCauses(spec, "spec", spec), []);
});

test("Pod and Deployment admission report invalid security contexts", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const template = { metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "web", image: "example/app",
    securityContext: { runAsUser: -1, seccompProfile: { type: "Localhost", localhostProfile: "../bad" } } }] } };
  try {
    for (const [url, body, field] of [
      ["/api/v1/namespaces/default/pods", { apiVersion: "v1", kind: "Pod", metadata: { name: "web" }, spec: template.spec }, "spec.containers[0].securityContext"],
      ["/apis/apps/v1/namespaces/default/deployments", { apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "web" },
        spec: { selector: { matchLabels: { app: "web" } }, template } }, "spec.template.spec.containers[0].securityContext"],
    ] as const) {
      const response = await fetch(`http://127.0.0.1:${port}${url}`, { method: "POST", headers: {
        authorization: "Bearer test-token", "content-type": "application/json",
      }, body: JSON.stringify(body) });
      assert.equal(response.status, 422);
      const status = await response.json() as { details: { causes: Array<{ field: string }> } };
      assert.ok(status.details.causes.some((cause) => cause.field === `${field}.runAsUser`));
      assert.ok(status.details.causes.some((cause) => cause.field === `${field}.seccompProfile.localhostProfile`));
    }
  } finally { await server.close(); await server.store.close?.(); }
});
