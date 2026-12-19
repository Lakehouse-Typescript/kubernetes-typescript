import { builtinDeprecation, introducedAfter } from "./api-deprecation.js";
import type { ResourceDefinition } from "./resources.js";
import type { EmulationVersion } from "../config/effective-version.js";

// Kubernetes v1.37.0, pkg/controlplane/instance.go.
const disabledByDefault = new Set([
  "admissionregistration.k8s.io/v1beta1", "certificates.k8s.io/v1beta1", "coordination.k8s.io/v1beta1",
  "storagemigration.k8s.io/v1beta1", "resource.k8s.io/v1beta1", "resource.k8s.io/v1beta2",
  "scheduling.k8s.io/v1beta1", "admissionregistration.k8s.io/v1alpha1",
  "internal.apiserver.k8s.io/v1alpha1", "coordination.k8s.io/v1alpha2", "lifecycle.k8s.io/v1alpha1",
  "resource.k8s.io/v1alpha3", "scheduling.k8s.io/v1alpha3",
]);

function versionKey(group: string, version: string): string {
  return group ? `${group}/${version}` : `api/${version}`;
}

export class RuntimeApiConfig {
  private readonly levels = new Map<string, boolean>();
  private readonly versions = new Map<string, boolean>();
  private readonly resources = new Map<string, boolean>();

  get emulationVersion(): EmulationVersion { return this.options.emulationVersion ?? "1.37"; }

  constructor(value: string | undefined, catalog: readonly ResourceDefinition[], private readonly options: {
    emulationVersion?: EmulationVersion; runtimeConfigEmulationForwardCompatible?: boolean;
  } = {}) {
    const version = options.emulationVersion ?? "1.37";
    if (version === "1.37" && options.runtimeConfigEmulationForwardCompatible) {
      throw new Error("runtime config forward compatibility requires an earlier emulation version");
    }
    if (!value?.trim()) return;
    const knownVersions = new Set(catalog.map((resource) => versionKey(resource.group, resource.version)));
    const knownResources = new Set(catalog.map((resource) => `${versionKey(resource.group, resource.version)}/${resource.plural}`));
    const entries = value.split(",");
    for (const entry of entries) {
      const match = /^\s*([^=\s]+)(?:\s*=\s*(true|false)\s*)?\s*$/.exec(entry);
      if (!match) throw new Error(`invalid runtime config entry: ${entry}`);
      let key = match[1]!;
      const enabled = match[2] !== "false";
      if (["api/all", "api/ga", "api/beta", "api/alpha", "api/legacy"].includes(key)) {
        this.levels.set(key, enabled);
        continue;
      }
      // Core versions can be written as v1, v1/pods, or api/v1/pods.
      if (/^v\d+(?:alpha\d+|beta\d+)?(?:\/[^/]+)?$/.test(key)) key = `api/${key}`;
      if (knownVersions.has(key)) this.versions.set(key, enabled);
      else if (knownResources.has(key)) this.resources.set(key, enabled);
      else throw new Error(`unknown runtime config API: ${key}`);
    }
    if (this.levels.size === 1 && this.levels.get("api/all") === false && !this.versions.size && !this.resources.size) {
      throw new Error("api/all=false requires at least one API override");
    }
    if (!options.runtimeConfigEmulationForwardCompatible) {
      for (const resource of catalog) {
        const key = `${versionKey(resource.group, resource.version)}/${resource.plural}`;
        if (this.resources.get(key) === true && introducedAfter(resource, version)) {
          throw new Error(`${key} was introduced after emulation version ${version}`);
        }
      }
      for (const [key, enabled] of this.versions) {
        const members = catalog.filter((resource) => versionKey(resource.group, resource.version) === key);
        if (enabled && members.length && members.every((resource) => introducedAfter(resource, version))) {
          throw new Error(`${key} was introduced after emulation version ${version}`);
        }
      }
    }
  }

  enabled(resource: ResourceDefinition): boolean {
    if (resource.customResourceDefinition !== undefined) return true;
    const version = versionKey(resource.group, resource.version);
    const explicit = this.resources.get(`${version}/${resource.plural}`) ?? this.versions.get(version);
    const emulationVersion = this.options.emulationVersion ?? "1.37";
    if (introducedAfter(resource, emulationVersion)) {
      return explicit === true && this.options.runtimeConfigEmulationForwardCompatible === true;
    }
    if (explicit !== undefined) return explicit;
    const stage = /alpha\d+$/.test(resource.version) ? "api/alpha" : /beta\d+$/.test(resource.version) ? "api/beta" : "api/ga";
    if (this.levels.has("api/legacy") && builtinDeprecation(resource, emulationVersion)) return this.levels.get("api/legacy")!;
    return this.levels.get(stage) ?? this.levels.get("api/all") ?? !disabledByDefault.has(version);
  }
}
