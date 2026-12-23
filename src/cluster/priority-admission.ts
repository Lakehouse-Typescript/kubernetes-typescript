import { AdmissionReadBatch } from "./admission-read-batch.js";
import { record } from "../api/json.js";
import { ApiError, invalid } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";

const defaultPreemptionPolicy = "PreemptLowerPriority";

function objectName(object: KubernetesObject | undefined): string | undefined {
  if (object === undefined) return undefined;
  return typeof object.metadata.name === "string" ? object.metadata.name : undefined;
}

function priorityClassName(resource: ResourceDefinition): boolean {
  return resource.group === "scheduling.k8s.io" && resource.version === "v1" && resource.plural === "priorityclasses";
}

function podResource(resource: ResourceDefinition): boolean {
  return resource.group === "" && resource.version === "v1" && resource.plural === "pods";
}

function podGroupResource(resource: ResourceDefinition): boolean {
  return resource.group === "scheduling.k8s.io" &&
    (resource.plural === "podgroups" && ["v1beta1", "v1alpha3"].includes(resource.version) ||
      resource.plural === "compositepodgroups" && resource.version === "v1alpha3");
}

function priorityValue(priorityClass: KubernetesObject | undefined): number {
  const value = priorityClass?.value;
  return typeof value === "number" && Number.isSafeInteger(value) ? value : 0;
}

function priorityClassPolicy(priorityClass: KubernetesObject | undefined): string | undefined {
  return typeof priorityClass?.preemptionPolicy === "string" ? priorityClass.preemptionPolicy : undefined;
}

function requestedPriorityClassName(spec: Record<string, unknown>): string {
  return typeof spec.priorityClassName === "string" ? spec.priorityClassName : "";
}

function requestedPreemptionPolicy(spec: Record<string, unknown>): string | undefined {
  return typeof spec.preemptionPolicy === "string" ? spec.preemptionPolicy : undefined;
}

function hasPriority(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value);
}

function forbiddenPodPriority(pod: KubernetesObject, message: string): ApiError {
  return new ApiError("Forbidden", message, {
    name: objectName(pod),
    kind: pod.kind,
  });
}

function immutablePodField(pod: KubernetesObject, field: string): ApiError {
  return invalid(pod.kind, objectName(pod), [{
    reason: "FieldValueForbidden",
    message: "field is immutable",
    field: `spec.${field}`,
  }]);
}

export class PriorityAdmission {
  private readonly reads = new AdmissionReadBatch<KubernetesObject[]>();

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly groupPreemptionPolicy = false,
  ) {}

  async mutateForCreate(resource: ResourceDefinition, object: KubernetesObject): Promise<void> {
    if (!podResource(resource) && !podGroupResource(resource)) return;
    const spec = record(object.spec);
    if (spec === undefined) return;

    const classes = await this.priorityClasses();
    const requestedClass = requestedPriorityClassName(spec);
    const selectedClass = requestedClass === ""
      ? this.defaultPriorityClass(classes)
      : classes.find((priorityClass) => objectName(priorityClass) === requestedClass);
    if (requestedClass !== "" && selectedClass === undefined) {
      throw forbiddenPodPriority(object, `no PriorityClass with name ${requestedClass} was found`);
    }

    const selectedName = objectName(selectedClass);
    const priority = priorityValue(selectedClass);
    if (spec.priority !== undefined && spec.priority !== null && spec.priority !== priority) {
      throw forbiddenPodPriority(
        object,
        `the integer value of priority (${String(spec.priority)}) does not match the value ${priority} computed from the PriorityClass`,
      );
    }

    const classPolicy = priorityClassPolicy(selectedClass);
    const submittedPolicy = requestedPreemptionPolicy(spec);
    if (podGroupResource(resource) && !this.groupPreemptionPolicy) {
      if (selectedName !== undefined) spec.priorityClassName = selectedName;
      spec.priority = priority;
      return;
    }
    if (classPolicy !== undefined && submittedPolicy !== undefined && submittedPolicy !== classPolicy) {
      throw forbiddenPodPriority(
        object,
        `the preemptionPolicy ${submittedPolicy} does not match the value ${classPolicy} from the PriorityClass`,
      );
    }
    if (selectedClass === undefined && submittedPolicy !== undefined && submittedPolicy !== defaultPreemptionPolicy) {
      throw forbiddenPodPriority(
        object,
        `the preemptionPolicy ${submittedPolicy} does not match the default ${defaultPreemptionPolicy}`,
      );
    }

    if (selectedName !== undefined) spec.priorityClassName = selectedName;
    spec.priority = priority;
    spec.preemptionPolicy = classPolicy ?? submittedPolicy ?? defaultPreemptionPolicy;
  }

  mutateForUpdate(resource: ResourceDefinition, object: KubernetesObject, previous: KubernetesObject): void {
    if (!podResource(resource)) return;
    const spec = record(object.spec);
    const previousSpec = record(previous.spec);
    if (spec === undefined || previousSpec === undefined) return;
    if ((spec.priority === undefined || spec.priority === null) && previousSpec.priority !== undefined) {
      spec.priority = previousSpec.priority;
    }
    if ((spec.preemptionPolicy === undefined || spec.preemptionPolicy === null) &&
      previousSpec.preemptionPolicy !== undefined) {
      spec.preemptionPolicy = previousSpec.preemptionPolicy;
    }
  }

  async validateWrite(
    resource: ResourceDefinition,
    object: KubernetesObject,
    previous: KubernetesObject | undefined,
    operation: "create" | "update",
  ): Promise<void> {
    if (priorityClassName(resource)) {
      resource.validate?.(object);
      if (operation === "update" && previous !== undefined) this.validatePriorityClassUpdate(object, previous);
      await this.validateGlobalDefault(object);
      return;
    }
    if (!podResource(resource) && !podGroupResource(resource)) return;

    const spec = record(object.spec);
    if (spec === undefined) return;
    if (operation === "update" && previous !== undefined) {
      const previousSpec = record(previous.spec) ?? {};
      for (const field of ["priorityClassName", "priority", "preemptionPolicy"] as const) {
        if (spec[field] !== previousSpec[field]) throw immutablePodField(object, field);
      }
      return;
    }

    const classes = await this.priorityClasses();
    const requestedClass = requestedPriorityClassName(spec);
    const selectedClass = requestedClass === ""
      ? this.defaultPriorityClass(classes)
      : classes.find((priorityClass) => objectName(priorityClass) === requestedClass);
    if (requestedClass !== "" && selectedClass === undefined) {
      throw forbiddenPodPriority(object, `no PriorityClass with name ${requestedClass} was found`);
    }
    const expectedName = objectName(selectedClass) ?? "";
    const actualName = requestedClass;
    if (actualName !== expectedName) {
      throw forbiddenPodPriority(object, "priorityClassName must match the resolved default PriorityClass");
    }
    const expectedPriority = priorityValue(selectedClass);
    if (!hasPriority(spec.priority) || spec.priority !== expectedPriority) {
      throw forbiddenPodPriority(object, `priority must match the value ${expectedPriority} from the PriorityClass`);
    }
    if (podGroupResource(resource) && !this.groupPreemptionPolicy) return;
    const expectedPolicy = priorityClassPolicy(selectedClass);
    const actualPolicy = requestedPreemptionPolicy(spec);
    if (expectedPolicy !== undefined && actualPolicy !== expectedPolicy) {
      throw forbiddenPodPriority(object, `preemptionPolicy must match ${expectedPolicy} from the PriorityClass`);
    }
    if (selectedClass === undefined && actualPolicy !== defaultPreemptionPolicy) {
      throw forbiddenPodPriority(object, `preemptionPolicy must be ${defaultPreemptionPolicy} when no PriorityClass is set`);
    }
    if (actualPolicy !== "Never" && actualPolicy !== defaultPreemptionPolicy) {
      throw forbiddenPodPriority(object, "preemptionPolicy must be Never or PreemptLowerPriority");
    }
  }

  private async priorityClasses(): Promise<KubernetesObject[]> {
    const resource = this.registry.getByPlural("priorityclasses", "scheduling.k8s.io", "v1");
    if (resource === undefined) return [];
    return this.reads.read("", async () => (await this.store.list(resource)).items);
  }

  private defaultPriorityClass(classes: KubernetesObject[]): KubernetesObject | undefined {
    return classes
      .filter((priorityClass) => priorityClass.globalDefault === true)
      .sort((left, right) =>
        priorityValue(left) - priorityValue(right) ||
        (objectName(left) ?? "").localeCompare(objectName(right) ?? ""),
      )[0];
  }

  private async validateGlobalDefault(object: KubernetesObject): Promise<void> {
    if (object.globalDefault !== true) return;
    const name = objectName(object);
    const otherDefault = (await this.priorityClasses()).find((priorityClass) =>
      priorityClass.globalDefault === true && objectName(priorityClass) !== name,
    );
    if (otherDefault === undefined) return;
    throw new ApiError(
      "Forbidden",
      `PriorityClass ${objectName(otherDefault) ?? ""} is already marked as default. Only one default can exist`,
      { name, kind: "PriorityClass" },
    );
  }

  private validatePriorityClassUpdate(object: KubernetesObject, previous: KubernetesObject): void {
    if (object.value !== previous.value) {
      throw invalid("PriorityClass", objectName(object), [{
        reason: "FieldValueForbidden",
        message: "may not be changed in an update",
        field: "value",
      }]);
    }
    if (object.preemptionPolicy !== previous.preemptionPolicy) {
      throw invalid("PriorityClass", objectName(object), [{
        reason: "FieldValueForbidden",
        message: "field is immutable",
        field: "preemptionPolicy",
      }]);
    }
  }
}
