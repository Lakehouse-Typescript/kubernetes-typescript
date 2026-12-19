import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { workloadPodSpec } from "./pod-defaults.js";
import { validPortName } from "./validation-names.js";

const linuxStopSignals = new Set([
  "SIGABRT", "SIGALRM", "SIGBUS", "SIGCHLD", "SIGCLD", "SIGCONT", "SIGFPE", "SIGHUP", "SIGILL", "SIGINT",
  "SIGIO", "SIGIOT", "SIGKILL", "SIGPIPE", "SIGPOLL", "SIGPROF", "SIGPWR", "SIGQUIT", "SIGSEGV", "SIGSTKFLT",
  "SIGSTOP", "SIGSYS", "SIGTERM", "SIGTRAP", "SIGTSTP", "SIGTTIN", "SIGTTOU", "SIGURG", "SIGUSR1", "SIGUSR2",
  "SIGVTALRM", "SIGWINCH", "SIGXCPU", "SIGXFSZ", "SIGRTMIN", "SIGRTMAX",
]);

function validLinuxStopSignal(value: unknown): boolean {
  return typeof value === "string" && (linuxStopSignals.has(value) ||
    /^SIGRTMIN\+(?:[1-9]|1[0-5])$/.test(value) || /^SIGRTMAX-(?:[1-9]|1[0-4])$/.test(value));
}

function containersIn(object: KubernetesObject | undefined): Record<string, unknown>[] {
  const spec = object === undefined ? undefined : workloadPodSpec(object)?.spec;
  if (spec === undefined) return [];
  return ["containers", "initContainers", "ephemeralContainers"].flatMap((group) =>
    Array.isArray(spec[group]) ? spec[group].filter(isRecord) : []);
}

export function dropDisabledContainerHandlerFields(
  object: KubernetesObject, previous: KubernetesObject | undefined, enabled: { stopSignals: boolean; grpcTLS: boolean },
): void {
  const old = containersIn(previous), containers = containersIn(object);
  if (!enabled.stopSignals && !old.some((container) => isRecord(container.lifecycle) && container.lifecycle.stopSignal != null)) {
    for (const container of containers) {
      if (!isRecord(container.lifecycle) || container.lifecycle.stopSignal == null) continue;
      delete container.lifecycle.stopSignal;
      if (Object.keys(container.lifecycle).length === 0) delete container.lifecycle;
    }
  }
  const probes = ["livenessProbe", "readinessProbe", "startupProbe"];
  if (!enabled.grpcTLS && !old.some((container) => probes.some((key) => {
    const probe = container[key];
    return isRecord(probe) && isRecord(probe.grpc) && probe.grpc.mode != null;
  }))) {
    for (const container of containers) for (const key of probes) {
      const probe = container[key];
      if (isRecord(probe) && isRecord(probe.grpc)) delete probe.grpc.mode;
    }
  }
}

function validPort(value: unknown): boolean {
  return typeof value === "number" ? Number.isInteger(value) && value >= 1 && value <= 65535
    : typeof value === "string" && validPortName(value);
}

export function validateContainerHandlers(spec: Record<string, unknown>, path: string, causes: StatusCause[]): void {
  const add = (field: string, message: string, reason = "FieldValueInvalid"): void => {
    causes.push({ reason, field, message });
  };
  const handler = (value: unknown, field: string, lifecycle: boolean): void => {
    if (!isRecord(value)) { add(field, "must be an object"); return; }
    const supported = lifecycle ? ["exec", "httpGet", "tcpSocket", "sleep"] : ["exec", "httpGet", "tcpSocket", "grpc"];
    const selected = supported.filter((key) => value[key] != null);
    if (selected.length === 0) { add(field, "must specify a handler type", "FieldValueRequired"); return; }
    for (const key of selected.slice(1)) add(field + "." + key, "may not specify more than 1 handler type", "FieldValueForbidden");
    const key = selected[0]!;
    const action = value[key], actionPath = field + "." + key;
    if (!isRecord(action)) { add(actionPath, "must be an object"); return; }
    if (key === "exec") {
      if (!Array.isArray(action.command) || action.command.length === 0) add(actionPath + ".command", "Required value", "FieldValueRequired");
    } else if (key === "httpGet") {
      if (typeof action.path !== "string" || action.path === "") add(actionPath + ".path", "Required value", "FieldValueRequired");
      if (!validPort(action.port)) add(actionPath + ".port", "must be a valid port number or name");
      if (action.scheme !== "HTTP" && action.scheme !== "HTTPS") add(actionPath + ".scheme", "must be HTTP or HTTPS", "FieldValueNotSupported");
      if (Array.isArray(action.httpHeaders)) for (const header of action.httpHeaders) {
        if (!isRecord(header) || typeof header.name !== "string" || !/^[-A-Za-z0-9]+$/.test(header.name)) {
          add(actionPath + ".httpHeaders", "must contain a valid HTTP header name");
        }
      }
    } else if (key === "tcpSocket") {
      if (!validPort(action.port)) add(actionPath + ".port", "must be a valid port number or name");
    } else if (key === "grpc") {
      if (typeof action.port !== "number" || !validPort(action.port)) add(actionPath + ".port", "must be a valid port number");
      if (action.mode != null && action.mode !== "Plaintext" && action.mode !== "TLS") {
        add(actionPath + ".mode", "must be Plaintext or TLS", "FieldValueNotSupported");
      }
    } else if (key === "sleep") {
      const seconds = action.seconds ?? 0, grace = spec.terminationGracePeriodSeconds;
      if (typeof grace === "number" && (typeof seconds !== "number" || !Number.isSafeInteger(seconds) || seconds < 0 || seconds > grace)) {
        add(actionPath, "must be non-negative and no greater than terminationGracePeriodSeconds");
      }
    }
  };

  for (const group of ["containers", "initContainers"]) {
    const containers = spec[group];
    if (!Array.isArray(containers)) continue;
    containers.forEach((container: unknown, index: number) => {
      if (!isRecord(container)) return;
      const base = `${path}.${group}[${index}]`;
      const sidecar = group === "containers" || container.restartPolicy === "Always";
      for (const key of ["livenessProbe", "readinessProbe", "startupProbe"]) {
        const probe = container[key];
        if (probe == null) continue;
        const field = base + "." + key;
        if (!sidecar) { add(field, "may not be set for init containers without restartPolicy=Always", "FieldValueForbidden"); continue; }
        if (!isRecord(probe)) { add(field, "must be an object"); continue; }
        handler(probe, field, false);
        for (const timing of ["initialDelaySeconds", "timeoutSeconds", "periodSeconds", "successThreshold", "failureThreshold"]) {
          const value = probe[timing];
          if (value != null && (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0)) {
            add(field + "." + timing, "must be a non-negative integer");
          }
        }
        if (key !== "readinessProbe" && probe.successThreshold != null && probe.successThreshold !== 1) {
          add(field + ".successThreshold", "must be 1");
        }
        if (probe.terminationGracePeriodSeconds != null) {
          if (key === "readinessProbe") add(field + ".terminationGracePeriodSeconds", "must not be set for readiness probes");
          else if (typeof probe.terminationGracePeriodSeconds !== "number" || !Number.isSafeInteger(probe.terminationGracePeriodSeconds) ||
            probe.terminationGracePeriodSeconds <= 0) add(field + ".terminationGracePeriodSeconds", "must be greater than 0");
        }
      }
      const lifecycle = container.lifecycle;
      if (lifecycle == null) return;
      const field = base + ".lifecycle";
      if (!sidecar) { add(field, "may not be set for init containers without restartPolicy=Always", "FieldValueForbidden"); return; }
      if (!isRecord(lifecycle)) { add(field, "must be an object"); return; }
      for (const hook of ["postStart", "preStop"]) if (lifecycle[hook] != null) handler(lifecycle[hook], field + "." + hook, true);
      if (lifecycle.stopSignal != null) {
        const os = isRecord(spec.os) ? spec.os.name : undefined;
        if (os == null || os === "") add(field + ".stopSignal", "requires a non-empty spec.os.name", "FieldValueForbidden");
        else if (os === "windows" ? !["SIGKILL", "SIGTERM"].includes(String(lifecycle.stopSignal))
          : os === "linux" && !validLinuxStopSignal(lifecycle.stopSignal)) {
          add(field + ".stopSignal", "is not supported for the specified OS", "FieldValueNotSupported");
        }
      }
    });
  }
}
