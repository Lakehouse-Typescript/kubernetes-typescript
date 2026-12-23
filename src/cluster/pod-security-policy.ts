import { isDeepStrictEqual } from "node:util";
import { isRecord, type KubernetesObject } from "../api/types.js";

export type PodSecurityLevel = "privileged" | "baseline" | "restricted";
type Mode = "enforce" | "audit" | "warn";
interface LevelVersion { level: PodSecurityLevel; version: string }
export type PodSecurityPolicy = Record<Mode, LevelVersion>;
export interface PodSecurityConfiguration {
  defaults?: Partial<Record<Mode | `${Mode}-version`, string>>;
  exemptions?: { usernames?: string[]; runtimeClasses?: string[]; namespaces?: string[] };
}

const modes: Mode[] = ["enforce", "audit", "warn"];
const levels: PodSecurityLevel[] = ["privileged", "baseline", "restricted"];
const prefix = "pod-security.kubernetes.io/";
const baselineCapabilities = new Set(["AUDIT_WRITE", "CHOWN", "DAC_OVERRIDE", "FOWNER", "FSETID", "KILL", "MKNOD", "NET_BIND_SERVICE", "SETFCAP", "SETGID", "SETPCAP", "SETUID", "SYS_CHROOT"]);
const restrictedVolumes = new Set(["configMap", "csi", "downwardAPI", "emptyDir", "ephemeral", "image", "persistentVolumeClaim", "projected", "secret"]);
const sysctls: Array<[number, string[]]> = [
  [0, ["kernel.shm_rmid_forced", "net.ipv4.ip_local_port_range", "net.ipv4.tcp_syncookies", "net.ipv4.ping_group_range", "net.ipv4.ip_unprivileged_port_start"]],
  [27, ["net.ipv4.ip_local_reserved_ports"]],
  [29, ["net.ipv4.tcp_keepalive_time", "net.ipv4.tcp_fin_timeout", "net.ipv4.tcp_keepalive_intvl", "net.ipv4.tcp_keepalive_probes"]],
  [32, ["net.ipv4.tcp_rmem", "net.ipv4.tcp_wmem"]],
  [37, ["net.ipv4.tcp_slow_start_after_idle", "net.ipv4.tcp_notsent_lowat"]],
];

function object(value: unknown): Record<string, unknown> { return isRecord(value) ? value : {}; }
function entries(value: unknown): Record<string, unknown>[] { return Array.isArray(value) ? value.filter(isRecord) : []; }
function versionNumber(version: string, newest: number): number { return version === "latest" ? newest : Math.min(newest, Number(version.slice(3))); }
function validVersion(version: string): boolean { return version === "latest" || /^v1\.(0|[1-9][0-9]*)$/.test(version); }
function validLevel(level: string): level is PodSecurityLevel { return levels.includes(level as PodSecurityLevel); }

export function podSecurityPolicy(labels: Record<string, string> = {}, config: PodSecurityConfiguration = {}): { policy: PodSecurityPolicy; errors: string[] } {
  const policy = {} as PodSecurityPolicy;
  const errors: string[] = [];
  for (const mode of modes) {
    const level = labels[prefix + mode] ?? config.defaults?.[mode] ?? "privileged";
    const version = labels[prefix + mode + "-version"] ?? config.defaults?.[`${mode}-version`] ?? "latest";
    if (!validLevel(level)) errors.push(`${prefix}${mode} must be privileged, baseline or restricted`);
    if (!validVersion(version)) errors.push(`${prefix}${mode}-version must be latest or v1.x`);
    policy[mode] = { level: validLevel(level) ? level : mode === "enforce" ? "restricted" : "privileged", version: validVersion(version) ? version : "latest" };
  }
  if (labels[prefix + "enforce"] !== undefined && validLevel(labels[prefix + "enforce"] ?? "") && labels[prefix + "warn"] === undefined &&
      levels.indexOf(policy.enforce.level) > levels.indexOf(policy.warn.level)) {
    policy.warn.level = policy.enforce.level;
    if (labels[prefix + "warn-version"] === undefined) policy.warn.version = policy.enforce.version;
  }
  return { policy, errors };
}

// Warns that the policy labels of an exempt namespace have no effect. Only modes set by a label are listed.
export function exemptNamespaceWarning(name: string, labels: Record<string, string> = {}, config: PodSecurityConfiguration = {}): string | undefined {
  const { policy } = podSecurityPolicy(labels, config);
  const defaults = podSecurityPolicy({}, config).policy;
  const same = (mode: Mode): boolean => policy[mode].level === defaults[mode].level &&
    (policy[mode].level === "privileged" || policy[mode].version === defaults[mode].version);
  if (modes.every((mode) => policy[mode].level === "privileged") || modes.every(same)) return undefined;
  const ignored = modes.filter((mode) => policy[mode].level !== "privileged" &&
    (labels[prefix + mode] !== undefined || labels[prefix + mode + "-version"] !== undefined))
    .map((mode) => mode + "=" + policy[mode].level + ":" + policy[mode].version);
  return `namespace ${JSON.stringify(name)} is exempt from Pod Security, and the policy (${ignored.join(", ")}) will be ignored`;
}

export interface PodSecurityViolation { reason: string; detail: string }

export function evaluatePodSecurity(pod: KubernetesObject, level: PodSecurityLevel, version = "latest", newestMinor = 37): PodSecurityViolation[] {
  if (level === "privileged") return [];
  const minor = versionNumber(version, newestMinor);
  const spec = object(pod.spec);
  const security = object(spec.securityContext);
  const containers = [...entries(spec.initContainers), ...entries(spec.containers), ...entries(spec.ephemeralContainers)];
  const contexts = containers.map((container) => ({ name: String(container.name ?? ""), security: object(container.securityContext), container }));
  const violations: PodSecurityViolation[] = [];
  const add = (reason: string, detail: string): void => { violations.push({ reason, detail }); };
  const checkContainers = (reason: string, predicate: (context: typeof contexts[number]) => boolean, message: string): void => {
    const bad = contexts.filter(predicate).map((context) => JSON.stringify(context.name));
    if (bad.length > 0) add(reason, `containers ${bad.join(", ")} ${message}`);
  };
  const allContexts = [security, ...contexts.map((context) => context.security)];
  const windows = minor >= 25 && object(spec.os).name === "windows";
  const userNamespace = minor >= 35 && spec.hostUsers === false;
  const hostNamespaces = ["hostNetwork", "hostPID", "hostIPC"].filter((key) => spec[key] === true);
  if (hostNamespaces.length > 0) add("host namespaces", hostNamespaces.map((key) => key + "=true").join(", "));
  if (allContexts.some((context) => object(context.windowsOptions).hostProcess === true)) add("hostProcess", "securityContext.windowsOptions.hostProcess must not be true");
  checkContainers("privileged", (c) => c.security.privileged === true, "must not set securityContext.privileged=true");
  checkContainers("hostPort", (c) => entries(c.container.ports).some((port) => typeof port.hostPort === "number" && port.hostPort !== 0), "must not set hostPort");
  if (level === "baseline" && entries(spec.volumes).some((volume) => volume.hostPath != null)) add("hostPath volumes", "hostPath volumes are forbidden");
  if (level === "restricted" && entries(spec.volumes).some((volume) => !Object.entries(volume).some(([key, value]) => restrictedVolumes.has(key) && value != null))) {
    add("restricted volume types", "volumes must use a restricted policy volume type");
  }
  const restrictedCapabilities = level === "restricted" && minor >= 22;
  if (restrictedCapabilities && !windows) {
    checkContainers("unrestricted capabilities", (c) => {
      const caps = object(c.security.capabilities);
      return !Array.isArray(caps.drop) || !caps.drop.includes("ALL") || (Array.isArray(caps.add) && caps.add.some((cap) => cap !== "NET_BIND_SERVICE"));
    }, "must drop ALL capabilities and may only add NET_BIND_SERVICE");
  } else if (!restrictedCapabilities) {
    checkContainers("non-default capabilities", (c) => {
      const caps = object(c.security.capabilities).add;
      return Array.isArray(caps) && caps.some((cap) => typeof cap !== "string" || !baselineCapabilities.has(cap));
    }, "must only add baseline capabilities");
  }
  if (level === "restricted" && minor >= 8 && !windows) {
    checkContainers("allowPrivilegeEscalation != false", (c) => c.security.allowPrivilegeEscalation !== false, "must set allowPrivilegeEscalation=false");
  }
  if (!userNamespace || level === "restricted") {
    checkContainers("procMount", (c) => c.security.procMount != null && c.security.procMount !== "Default", "must use the default proc mount");
  }
  if (level === "restricted" && !userNamespace) {
    const podNonRoot = security.runAsNonRoot === true;
    if (security.runAsNonRoot === false || contexts.some((c) => c.security.runAsNonRoot === false ||
      (c.security.runAsNonRoot == null && !podNonRoot))) {
      add("runAsNonRoot != true", "pod and containers must set runAsNonRoot=true");
    }
    if (minor >= 23 && allContexts.some((context) => context.runAsUser === 0)) add("runAsUser=0", "securityContext.runAsUser must not be 0");
  }
  const allowedTypes = new Set(["", "container_t", "container_init_t", "container_kvm_t", ...(minor >= 31 ? ["container_engine_t"] : [])]);
  if (allContexts.some((context) => {
    if (context.seLinuxOptions == null) return false;
    const opts = object(context.seLinuxOptions);
    return !allowedTypes.has(String(opts.type ?? "")) || Boolean(opts.user) || Boolean(opts.role);
  })) add("seLinuxOptions", "SELinux type, user or role is forbidden");
  const badAppArmor = new Set(allContexts.filter((context) => context.appArmorProfile != null &&
    !["RuntimeDefault", "Localhost"].includes(String(object(context.appArmorProfile).type)))
    .map((context) => String(object(context.appArmorProfile).type)));
  for (const [key, value] of Object.entries(object(pod.metadata.annotations))) {
    if (key.startsWith("container.apparmor.security.beta.kubernetes.io/") && value !== "" && value !== "runtime/default" &&
      !(typeof value === "string" && value.startsWith("localhost/"))) badAppArmor.add(key + "=" + String(value));
  }
  if (badAppArmor.size > 0) {
    add("forbidden AppArmor profile" + (badAppArmor.size === 1 ? "" : "s"), "AppArmor must use RuntimeDefault or Localhost");
  }
  const validSeccomp = (profile: unknown): boolean => ["RuntimeDefault", "Localhost"].includes(String(object(profile).type));
  if (minor < 19) {
    const annotations = object(pod.metadata.annotations);
    const keys = ["seccomp.security.alpha.kubernetes.io/pod",
      ...contexts.map((context) => "container.seccomp.security.alpha.kubernetes.io/" + context.name)];
    if (keys.some((key) => {
      const value = annotations[key];
      return value !== undefined && value !== "runtime/default" && value !== "docker/default" &&
        !(typeof value === "string" && value.startsWith("localhost/"));
    })) {
      add("seccompProfile", "seccomp annotations must use runtime/default or localhost profiles");
    }
  } else if (!(level === "restricted" && windows)) {
    const invalidProfile = allContexts.some((context) => context.seccompProfile != null && !validSeccomp(context.seccompProfile));
    if (invalidProfile) add("seccompProfile", "seccomp must use RuntimeDefault or Localhost");
    else if (level === "restricted" && !windows && security.seccompProfile == null && contexts.some((c) => c.security.seccompProfile == null)) {
      add("seccompProfile", "pod or containers must set seccompProfile to RuntimeDefault or Localhost");
    }
  }
  const allowedSysctls = new Set(sysctls.filter(([minimum]) => minimum <= minor).flatMap(([, names]) => names));
  if (entries(security.sysctls).some((sysctl) => !allowedSysctls.has(String(sysctl.name)))) add("forbidden sysctls", "sysctls must be in the safe list");
  if (minor >= 34) {
    const usesHost = (handler: unknown): boolean => ["httpGet", "tcpSocket"].some((key) => Boolean(object(object(handler)[key]).host));
    checkContainers("probe or lifecycle host", (c) => [c.container.livenessProbe, c.container.readinessProbe, c.container.startupProbe,
      object(c.container.lifecycle).postStart, object(c.container.lifecycle).preStop].some(usesHost), "must not set a probe or lifecycle host");
  }
  return violations;
}

export function significantPodUpdate(pod: KubernetesObject, previous: KubernetesObject): boolean {
  const next = object(pod.spec);
  const old = object(previous.spec);
  for (const key of ["containers", "initContainers", "ephemeralContainers"]) {
    const current = entries(next[key]);
    const before = entries(old[key]);
    if (current.length !== before.length) return true;
    if (current.some((container, index) => {
      const prior = key === "ephemeralContainers" ? before.find((item) => item.name === container.name) : before[index];
      return prior === undefined || !isDeepStrictEqual(container.image, prior.image);
    })) return true;
  }
  return false;
}
