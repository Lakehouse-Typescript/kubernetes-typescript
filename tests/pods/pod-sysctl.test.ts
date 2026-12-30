import assert from "node:assert/strict";
import test from "node:test";
import { normalizeSysctlName, podSysctlCauses, sysctlNamespace } from "../../src/api/pod-sysctl.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { SysctlAllowlist } from "../../src/node/sysctl-allowlist.js";
import { parseNodeKubeletConfiguration } from "../../src/node/node-allocatable.js";

test("sysctl validation follows name, duplicate and host namespace rules", () => {
  assert.equal(normalizeSysctlName("net/ipv4/conf/eth0.100/rp_filter"), "net.ipv4.conf.eth0/100.rp_filter");
  assert.equal(sysctlNamespace("kernel/shm_rmid_forced"), "IPC");
  assert.equal(sysctlNamespace("net/ipv4/ip_forward"), "Net");
  assert.equal(sysctlNamespace("kernel.domainname"), "UTS");
  assert.equal(sysctlNamespace("user.max_user_namespaces"), "User");
  assert.equal(sysctlNamespace("kernel.random"), undefined);
  assert.deepEqual(podSysctlCauses({}, "spec"), []);
  assert.deepEqual(podSysctlCauses({ securityContext: {} }, "spec"), []);
  assert.deepEqual(podSysctlCauses({ securityContext: { sysctls: [null, { name: 5 }] } }, "spec")
    .map((cause) => cause.reason), ["FieldValueRequired", "FieldValueRequired"]);
  assert.deepEqual(podSysctlCauses({ securityContext: { sysctls: [] } }, "spec",
    { securityContext: { sysctls: [null, { name: 5 }] } }), []);
  const spec = { hostNetwork: true, hostIPC: true, securityContext: { sysctls: [
    { name: "foo-" }, { name: "bar.." }, { name: "safe-and-unsafe" }, { name: "kernel.shmmax" },
    { name: "net.ipv4.ip_forward" }, { name: "safe-and-unsafe" }, { name: "" },
  ] } };
  const causes = podSysctlCauses(spec, "spec");
  assert.deepEqual(causes.map((cause) => cause.reason), [
    "FieldValueInvalid", "FieldValueInvalid", "FieldValueInvalid", "FieldValueInvalid", "FieldValueDuplicate", "FieldValueRequired",
  ]);
  assert.match(causes[2]!.message!, /hostIPC/);
  assert.match(causes[3]!.message!, /hostNetwork/);
  assert.deepEqual(podSysctlCauses(spec, "spec", spec).map((cause) => cause.reason),
    ["FieldValueInvalid", "FieldValueInvalid", "FieldValueDuplicate", "FieldValueRequired"]);
});

test("Pod creation reports invalid sysctl names in the API response", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  try {
    const response = await fetch(`http://127.0.0.1:${port}/api/v1/namespaces/default/pods`, {
      method: "POST", headers: { authorization: "Bearer test-token", "content-type": "application/json" },
      body: JSON.stringify({ apiVersion: "v1", kind: "Pod", metadata: { name: "sysctls" }, spec: {
        containers: [{ name: "app", image: "example/app" }],
        securityContext: { sysctls: ["foo-", "kernel.shmmax", "safe-and-unsafe", "bar.."].map((name) => ({ name, value: "1" })) },
      } }),
    });
    assert.equal(response.status, 422);
    const status = await response.json() as { message: string };
    assert.match(status.message, /Invalid value: "foo-"/);
    assert.match(status.message, /Invalid value: "bar\.\."/);
    assert.doesNotMatch(status.message, /safe-and-unsafe|kernel\.shmmax/);
  } finally {
    await server.close();
    await server.store.close?.();
  }
});

test("node sysctl admission follows kernel versions, namespaces and configured patterns", () => {
  const spec = (name: string, fields: Record<string, unknown> = {}) => ({
    ...fields, securityContext: { sysctls: [{ name, value: "1" }] },
  });
  const oldKernel = new SysctlAllowlist([], "4.4.0", "linux");
  const current = new SysctlAllowlist(["kernel.msg*", "net.ipv4.conf.*", "user.max_user_namespaces"], "6.8.0", "linux");
  assert.equal(oldKernel.forbidden(spec("kernel.shm_rmid_forced")), undefined);
  assert.match(oldKernel.forbidden(spec("net.ipv4.tcp_keepalive_time"))!, /not allowlisted/);
  assert.equal(current.forbidden(spec("net/ipv4/tcp_keepalive_time")), undefined);
  assert.equal(current.forbidden(spec("kernel.msgmax")), undefined);
  assert.match(current.forbidden(spec("kernel.msgmax", { hostIPC: true }))!, /host IPC/);
  assert.match(current.forbidden(spec("net.ipv4.conf.eth0.rp_filter", { hostNetwork: true }))!, /host Net/);
  assert.match(current.forbidden(spec("user.max_user_namespaces"))!, /host User/);
  assert.equal(current.forbidden(spec("user.max_user_namespaces", { hostUsers: false })), undefined);
  assert.match(current.forbidden(spec("kernel.random"))!, /not allowlisted/);
  assert.throws(() => new SysctlAllowlist(["kernel.random"]));
  assert.throws(() => new SysctlAllowlist(["net.*.foo"]));
  const config = "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n";
  assert.deepEqual(parseNodeKubeletConfiguration(config + "allowedUnsafeSysctls: [kernel.msg*]\n").allowedUnsafeSysctls, ["kernel.msg*"]);
  assert.throws(() => parseNodeKubeletConfiguration(config + "allowedUnsafeSysctls: [kernel.random]\n"));
});
