import { containsNetwork, formatIpNetwork, parseLegacyIpNetwork, strictIpNetworkError } from "./ip-network.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { validateLabelSelector } from "./label-selector-validation.js";

function add(causes: StatusCause[], field: string, message: string, reason = "FieldValueInvalid"): void {
  causes.push({ reason, field, message });
}

function portName(value: unknown): boolean {
  return typeof value === "string" && value.length <= 15 &&
    /^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(value) && /[a-z]/.test(value);
}

function port(value: unknown, field: string, causes: StatusCause[]): void {
  const entry = isRecord(value) ? value : {};
  if (entry.protocol != null && !["TCP", "UDP", "SCTP"].includes(String(entry.protocol))) {
    add(causes, field + ".protocol", "must be TCP, UDP or SCTP", "FieldValueNotSupported");
  }
  const configured = entry.port;
  const end = entry.endPort;
  if (configured == null) {
    if (end != null) add(causes, field + ".endPort", "requires a numeric port");
  } else if (typeof configured === "number") {
    if (!Number.isInteger(configured) || configured < 1 || configured > 65535) {
      add(causes, field + ".port", "must be between 1 and 65535");
    }
    if (end != null && (typeof end !== "number" || !Number.isInteger(end) || end < 1 || end > 65535)) {
      add(causes, field + ".endPort", "must be between 1 and 65535");
    }
    if (typeof end === "number" && end < configured) add(causes, field + ".endPort", "must be greater than or equal to port");
  } else {
    if (end != null) add(causes, field + ".endPort", "requires a numeric port");
    if (!portName(configured)) add(causes, field + ".port", "must be a valid port name");
  }
}

function ipBlock(
  value: Record<string, unknown>, field: string, causes: StatusCause[], strict: boolean, oldCIDRs: Set<string>,
): void {
  if (typeof value.cidr !== "string" || value.cidr === "") {
    add(causes, field + ".cidr", "is required", "FieldValueRequired");
    return;
  }
  const validate = (cidr: string, path: string): void => {
    if (oldCIDRs.has(cidr)) return;
    const error = strict ? strictIpNetworkError(cidr) : parseLegacyIpNetwork(cidr) === undefined ? "must be a valid CIDR" : undefined;
    if (error !== undefined) add(causes, path, error);
  };
  validate(value.cidr, field + ".cidr");
  const parent = parseLegacyIpNetwork(value.cidr);
  if (parent === undefined) return;
  for (const [index, exception] of (Array.isArray(value.except) ? value.except : []).entries()) {
    const path = field + ".except[" + index + "]";
    if (typeof exception !== "string") {
      add(causes, path, "must be a valid CIDR");
      continue;
    }
    validate(exception, path);
    const child = parseLegacyIpNetwork(exception);
    if (child !== undefined && (child.prefix <= parent.prefix || !containsNetwork(parent, child))) {
      add(causes, path, "must be a strict subset of cidr");
    }
  }
}

function peer(
  value: unknown, field: string, causes: StatusCause[], strict: boolean, oldCIDRs: Set<string>, allowInvalidValues: boolean,
): void {
  const entry = isRecord(value) ? value : {};
  const pod = entry.podSelector != null, namespace = entry.namespaceSelector != null, block = entry.ipBlock != null;
  if (pod) validateLabelSelector(entry.podSelector, field + ".podSelector", causes, allowInvalidValues);
  if (namespace) validateLabelSelector(entry.namespaceSelector, field + ".namespaceSelector", causes, allowInvalidValues);
  if (block) {
    if (isRecord(entry.ipBlock)) ipBlock(entry.ipBlock, field + ".ipBlock", causes, strict, oldCIDRs);
    else add(causes, field + ".ipBlock", "must be an object");
  }
  if (!pod && !namespace && !block) add(causes, field, "must specify a peer", "FieldValueRequired");
  else if (block && (pod || namespace)) add(causes, field, "may not specify both ipBlock and another peer", "FieldValueForbidden");
}

export function defaultNetworkPolicy(object: KubernetesObject): void {
  if (object.spec != null && !isRecord(object.spec)) return;
  object.spec ??= {};
  const spec = object.spec;
  spec.podSelector ??= {};
  if (spec.policyTypes == null || Array.isArray(spec.policyTypes) && spec.policyTypes.length === 0) {
    spec.policyTypes = Array.isArray(spec.egress) && spec.egress.length > 0 ? ["Ingress", "Egress"] : ["Ingress"];
  }
  for (const direction of ["ingress", "egress"]) {
    for (const rule of Array.isArray(spec[direction]) ? spec[direction] : []) {
      if (!isRecord(rule)) continue;
      for (const entry of Array.isArray(rule.ports) ? rule.ports : []) {
        if (isRecord(entry)) entry.protocol ??= "TCP";
      }
    }
  }
}

export function networkPolicyCauses(object: KubernetesObject, previous?: KubernetesObject, strict = true): StatusCause[] {
  const causes: StatusCause[] = [];
  const spec = object.spec ?? {};
  const oldSelectorCauses: StatusCause[] = [];
  if (previous !== undefined) validateLabelSelector(previous.spec?.podSelector ?? {}, "spec.podSelector", oldSelectorCauses, false);
  const allowInvalidValues = oldSelectorCauses.length > 0;
  const oldCIDRs = new Set<string>();
  for (const [direction, peerField] of [["ingress", "from"], ["egress", "to"]] as const) {
    for (const rule of Array.isArray(previous?.spec?.[direction]) ? previous.spec[direction] : []) {
      if (!isRecord(rule)) continue;
      for (const entry of Array.isArray(rule[peerField]) ? rule[peerField] : []) {
        const block = isRecord(entry) && isRecord(entry.ipBlock) ? entry.ipBlock : undefined;
        if (block === undefined) continue;
        if (typeof block.cidr === "string") oldCIDRs.add(block.cidr);
        for (const cidr of Array.isArray(block.except) ? block.except : []) if (typeof cidr === "string") oldCIDRs.add(cidr);
      }
    }
  }
  validateLabelSelector(spec.podSelector ?? {}, "spec.podSelector", causes, allowInvalidValues);
  for (const [direction, peerField] of [["ingress", "from"], ["egress", "to"]] as const) {
    for (const [index, rule] of (Array.isArray(spec[direction]) ? spec[direction] : []).entries()) {
      if (!isRecord(rule)) continue;
      const path = "spec." + direction + "[" + index + "]";
      for (const [portIndex, entry] of (Array.isArray(rule.ports) ? rule.ports : []).entries()) {
        port(entry, path + ".ports[" + portIndex + "]", causes);
      }
      for (const [peerIndex, entry] of (Array.isArray(rule[peerField]) ? rule[peerField] : []).entries()) {
        peer(entry, path + "." + peerField + "[" + peerIndex + "]", causes, strict, oldCIDRs, allowInvalidValues);
      }
    }
  }
  const types = Array.isArray(spec.policyTypes) ? spec.policyTypes : [];
  if (types.length > 2) add(causes, "spec.policyTypes", "may not specify more than two policyTypes");
  else types.forEach((type, index) => {
    if (type !== "Ingress" && type !== "Egress") add(causes, "spec.policyTypes[" + index + "]", "must be Ingress or Egress", "FieldValueNotSupported");
  });
  return causes;
}

export function networkPolicyWarnings(object: KubernetesObject): string[] {
  const warnings: string[] = [];
  for (const [direction, peerField] of [["ingress", "from"], ["egress", "to"]] as const) {
    for (const [index, rule] of (Array.isArray(object.spec?.[direction]) ? object.spec[direction] : []).entries()) {
      if (!isRecord(rule)) continue;
      for (const [peerIndex, entry] of (Array.isArray(rule[peerField]) ? rule[peerField] : []).entries()) {
        const block = isRecord(entry) && isRecord(entry.ipBlock) ? entry.ipBlock : undefined;
        if (block === undefined) continue;
        const field = "spec." + direction + "[" + index + "]." + peerField + "[" + peerIndex + "].ipBlock";
        const values = [{ value: block.cidr, field: field + ".cidr" },
          ...(Array.isArray(block.except) ? block.except.map((value, i) => ({ value, field: field + ".except[" + i + "]" })) : [])];
        for (const item of values) {
          if (typeof item.value !== "string") continue;
          const network = parseLegacyIpNetwork(item.value);
          if (network === undefined) continue;
          const canonical = formatIpNetwork(network);
          if (strictIpNetworkError(item.value) !== undefined || item.value.includes(":") && item.value !== canonical) {
            warnings.push(item.field + ": CIDR value " + JSON.stringify(item.value) + " should use " + JSON.stringify(canonical));
          }
        }
      }
    }
  }
  return warnings;
}
