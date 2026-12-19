import { invalid } from "./errors.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

function qualifiedName(value: unknown): boolean {
  if (typeof value !== "string" || value.length === 0 || value.length > 317) return false;
  const parts = value.split("/");
  const name = parts.at(-1) ?? "";
  if (parts.length > 2 || name.length > 63 || !/^[A-Za-z0-9](?:[-A-Za-z0-9_.]*[A-Za-z0-9])?$/.test(name)) return false;
  if (parts.length === 1) return true;
  const prefix = parts[0] ?? "";
  return prefix.length <= 253 && prefix.split(".").every((part) =>
    part.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(part));
}

export function validateWorkloadConfiguration(object: KubernetesObject): void {
  if (!["PodGroup", "CompositePodGroup", "Workload"].includes(object.kind)) return;
  const causes: StatusCause[] = [];
  const add = (field: string, message: string): void => { causes.push({ reason: "FieldValueInvalid", field, message }); };
  const validatePolicy = (spec: Record<string, unknown>, path: string, composite: boolean): void => {
    if (spec.preemptionPolicy != null && spec.preemptionPolicy !== "Never" && spec.preemptionPolicy !== "PreemptLowerPriority") {
      add(path + ".preemptionPolicy", "must be Never or PreemptLowerPriority");
    }
    const policy = isRecord(spec.schedulingPolicy) ? spec.schedulingPolicy : {};
    const basic = isRecord(policy.basic), gang = isRecord(policy.gang);
    if (basic === gang) add(path + ".schedulingPolicy", "must specify exactly one of basic or gang");
    if (gang) {
      const field = composite ? "minGroupCount" : "minCount";
      const count = (policy.gang as Record<string, unknown>)[field];
      if (typeof count !== "number" || !Number.isSafeInteger(count) || count < 1) {
        add(path + ".schedulingPolicy.gang." + field, "must be a positive integer");
      }
    }
    if (!gang && isRecord(spec.disruptionMode) && spec.disruptionMode.all !== undefined) {
      add(path + ".disruptionMode", "all requires a gang scheduling policy");
    }
    const constraints = isRecord(spec.schedulingConstraints) ? spec.schedulingConstraints : undefined;
    if (Array.isArray(constraints?.topology)) {
      if (constraints.topology.length > 1) add(path + ".schedulingConstraints.topology", "may contain at most one constraint");
      for (const [index, topology] of constraints.topology.entries()) {
        if (!isRecord(topology) || !qualifiedName(topology.key)) {
          add(path + ".schedulingConstraints.topology[" + index + "].key", "must be a valid qualified name");
        }
      }
    }
  };
  const spec = isRecord(object.spec) ? object.spec : {};
  if (object.kind !== "Workload") {
    validatePolicy(spec, "spec", object.kind === "CompositePodGroup");
    if ((object.kind === "CompositePodGroup" || spec.parentCompositePodGroupName !== undefined) && !isRecord(spec.workloadRef)) {
      add("spec.workloadRef", "is required for composite groups and their children");
    }
  } else {
    const names = new Set<string>();
    let firstPriority: unknown[] | undefined;
    if (!(Array.isArray(spec.podGroupTemplates) && spec.podGroupTemplates.length > 0) &&
      !(Array.isArray(spec.compositePodGroupTemplates) && spec.compositePodGroupTemplates.length > 0)) {
      add("spec", "must include at least one group template");
    }
    const visit = (parent: Record<string, unknown>, path: string, depth: number, parentTemplate?: Record<string, unknown>): void => {
      for (const field of ["podGroupTemplates", "compositePodGroupTemplates"]) {
        const templates = parent[field];
        if (!Array.isArray(templates)) continue;
        if (templates.length > 8) add(path + "." + field, "may contain at most 8 templates");
        for (const [index, template] of templates.entries()) {
          if (!isRecord(template)) continue;
          const childPath = path + "." + field + "[" + index + "]";
          const composite = field === "compositePodGroupTemplates";
          const priority = [template.priorityClassName ?? "", template.priority, template.preemptionPolicy];
          if (firstPriority === undefined) firstPriority = priority;
          else if (priority.some((value, index) => value !== firstPriority?.[index])) {
            add(childPath, "priorityClassName, priority and preemptionPolicy must match across templates");
          }
          if (typeof template.name === "string") {
            if (names.has(template.name)) add(childPath + ".name", "must be unique within the Workload");
            names.add(template.name);
          }
          validatePolicy(template, childPath, composite);
          if (parentTemplate !== undefined) {
            const parentPolicy = isRecord(parentTemplate.schedulingPolicy) ? parentTemplate.schedulingPolicy : {};
            const childPolicy = isRecord(template.schedulingPolicy) ? template.schedulingPolicy : {};
            if (parentPolicy.gang !== undefined && childPolicy.gang === undefined) {
              add(childPath + ".schedulingPolicy", "must use gang when the parent uses gang");
            }
            if (isRecord(parentTemplate.disruptionMode) && parentTemplate.disruptionMode.all !== undefined &&
              (!isRecord(template.disruptionMode) || template.disruptionMode.all === undefined)) {
              add(childPath + ".disruptionMode", "must use all when the parent uses all");
            }
          }
          if (composite) {
            if (depth >= 5) add(childPath, "maximum composite template depth is 5");
            if (!(Array.isArray(template.podGroupTemplates) && template.podGroupTemplates.length > 0) &&
              !(Array.isArray(template.compositePodGroupTemplates) && template.compositePodGroupTemplates.length > 0)) {
              add(childPath, "must have at least one child template");
            }
            visit(template, childPath, depth + 1, template);
          }
        }
      }
    };
    visit(spec, "spec", 1);
  }
  if (causes.length > 0) throw invalid(object.kind, object.metadata.name, causes);
}
