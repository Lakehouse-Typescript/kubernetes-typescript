import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

type Value = Record<string, unknown>;
type Profile = { profile_type: string; localhost_ref?: string };
type Sandbox = { hostname?: string; port_mappings: Array<{ container_port: number; host_port: number; host_ip: string; protocol: string }>;
  linux: { security_context: Value; sysctls: Record<string, string>; resources: Value; overhead?: Value } };
const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
  seccompDefault: true, seccompProfileDirectory: "/profiles", clusterDomain: "cluster.local", nodeName: "worker", podLogsDirectory: "/logs",
}) as unknown as {
  seccompProfile(pod: Value, container: Value): Profile;
  appArmorSecurityProfile(annotations: Record<string, string>, name: string, pod: Value, container: Value): { apparmor: Profile; apparmor_profile: string } | undefined;
  supplementalGroupsPolicy(context: Value): string | undefined;
  buildSandboxConfig(pod: KubernetesObject, spec: Value, uid: string, namespace: string, name: string, attempt: number): Sandbox;
};

test("runtime resolves seccomp profiles and rejects invalid local paths", () => {
  assert.deepEqual(runtime.seccompProfile({}, {}), { profile_type: "RuntimeDefault" });
  assert.deepEqual(runtime.seccompProfile({ seccompProfile: { type: "Unconfined" } }, {}), { profile_type: "Unconfined" });
  assert.deepEqual(runtime.seccompProfile({ seccompProfile: { type: "Unconfined" } },
    { seccompProfile: { type: "Localhost", localhostProfile: "team/profile.json" } }),
  { profile_type: "Localhost", localhost_ref: "/profiles/team/profile.json" });
  for (const path of [undefined, "", "/etc/profile", "../outside", "."]) {
    assert.throws(() => runtime.seccompProfile({}, { seccompProfile: { type: "Localhost", localhostProfile: path } }), /localhostProfile/);
  }
  assert.throws(() => runtime.seccompProfile({}, { seccompProfile: { type: "Other" } }), /Unsupported seccomp/);
});

test("runtime honors AppArmor profile precedence and legacy annotations", () => {
  const key = "container.apparmor.security.beta.kubernetes.io/app";
  const pod = { appArmorProfile: { type: "RuntimeDefault" } };
  assert.equal(runtime.appArmorSecurityProfile({}, "app", {}, {}), undefined);
  assert.equal(runtime.appArmorSecurityProfile({}, "app", pod, {})?.apparmor_profile, "runtime/default");
  assert.equal(runtime.appArmorSecurityProfile({ [key]: "unconfined" }, "app", pod, {})?.apparmor_profile, "unconfined");
  assert.equal(runtime.appArmorSecurityProfile({ [key]: "localhost/custom" }, "app", pod, {})?.apparmor_profile, "localhost/custom");
  assert.equal(runtime.appArmorSecurityProfile({ [key]: "unconfined" }, "app", pod,
    { appArmorProfile: { type: "Localhost", localhostProfile: "container" } })?.apparmor_profile, "localhost/container");
  assert.throws(() => runtime.appArmorSecurityProfile({}, "app", {}, { appArmorProfile: { type: "Localhost" } }), /localhostProfile/);
  assert.throws(() => runtime.appArmorSecurityProfile({}, "app", {}, { appArmorProfile: { type: "Other" } }), /Unsupported AppArmor/);
  assert.equal(runtime.supplementalGroupsPolicy({ supplementalGroupsPolicy: "Strict" }), "Strict");
  assert.equal(runtime.supplementalGroupsPolicy({}), undefined);
  assert.throws(() => runtime.supplementalGroupsPolicy({ supplementalGroupsPolicy: "Other" }), /Unsupported supplementalGroupsPolicy/);
});

test("sandbox carries host namespaces, port protocols, groups and SELinux settings", () => {
  const spec = { hostPID: true, hostIPC: true, shareProcessNamespace: true,
    securityContext: { runAsUser: 1000, runAsGroup: 2000, fsGroup: 3000, supplementalGroups: [4000],
      supplementalGroupsPolicy: "Strict", seLinuxOptions: { user: "u", role: "r", type: "t", level: "s0" },
      sysctls: [{ name: "net.ipv4.ip_local_port_range", value: "1000 2000" }] },
    overhead: { cpu: "100m", memory: "10Mi" },
    containers: [{ name: "app", ports: [{ containerPort: 80, hostPort: 8080 }, { containerPort: 53, hostPort: 5353, protocol: "UDP" },
      { containerPort: 90, hostPort: 9090, protocol: "SCTP", hostIP: "127.0.0.1" }, { containerPort: 443, hostPort: 0 }] }] };
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "uid" }, spec };
  const config = runtime.buildSandboxConfig(pod, spec, "uid", "ns", "web", 2);
  assert.deepEqual(config.port_mappings.map((port) => port.protocol), ["TCP", "UDP", "SCTP"]);
  assert.deepEqual(config.linux.security_context.namespace_options, { network: "POD", pid: "NODE", ipc: "NODE" });
  assert.deepEqual(config.linux.security_context.supplemental_groups, [3000, 4000]);
  assert.deepEqual(config.linux.security_context.selinux_options, { user: "u", role: "r", type: "t", level: "s0" });
  assert.deepEqual(config.linux.sysctls, { "net.ipv4.ip_local_port_range": "1000 2000" });
  assert.ok(config.linux.overhead);
  const host = runtime.buildSandboxConfig(pod, { ...spec, hostNetwork: true }, "uid", "ns", "web", 2);
  assert.deepEqual(host.port_mappings, []);
  assert.equal((host.linux.security_context.namespace_options as Value).network, "NODE");
  const shared = runtime.buildSandboxConfig(pod, { shareProcessNamespace: true, containers: [{ name: "app" }] }, "uid", "ns", "web", 2);
  assert.equal((shared.linux.security_context.namespace_options as Value).pid, "POD");
});
