import { hasBuiltinOpenApiSchema, ResourceRegistry, type ResourceDefinition } from "./resources.js";
import { introducedAfter } from "./api-deprecation.js";
import { RuntimeApiConfig } from "./runtime-config.js";
import { isRecord } from "./types.js";

// The control plane keeps its storage catalog while clients see the configured API surface.
export class ServedResourceRegistry extends ResourceRegistry {
  private readonly versioned = new WeakMap<ResourceDefinition, ResourceDefinition>();

  constructor(private readonly catalog: ResourceRegistry, private readonly config: RuntimeApiConfig) {
    super([]);
  }

  override get openApiV3Revision(): number { return this.catalog.openApiV3Revision; }

  private withSchemaVersion(resource: ResourceDefinition): ResourceDefinition {
    if (this.config.emulationVersion === "1.37" || resource.customResourceDefinition !== undefined || resource.openApiSchema !== undefined) return resource;
    const cached = this.versioned.get(resource);
    if (cached !== undefined) return cached;
    const schemaVersion = introducedAfter(resource, "1.36") || !hasBuiltinOpenApiSchema(resource, "1.36") ? "1.37" : "1.36";
    const versioned = { ...resource, schemaVersion } satisfies ResourceDefinition;
    this.versioned.set(resource, versioned);
    return versioned;
  }

  private forwardResources(group?: string, version?: string): ResourceDefinition[] {
    return this.list(group, version).filter((resource) => resource.schemaVersion === "1.37" && resource.customResourceDefinition === undefined);
  }

  override getByPlural(plural: string, group = "", version = "v1"): ResourceDefinition | undefined {
    const resource = this.catalog.getByPlural(plural, group, version);
    return resource && this.config.enabled(resource) ? this.withSchemaVersion(resource) : undefined;
  }

  override list(group?: string, version?: string): ResourceDefinition[] {
    return this.catalog.list(group, version).filter((resource) => this.config.enabled(resource)).map((resource) => this.withSchemaVersion(resource));
  }

  private filterDocument(document: unknown): unknown {
    if (!isRecord(document) || !isRecord(document.paths)) return document;
    const versions = new Set(this.list().map((resource) => `${resource.group}/${resource.version}`));
    for (const path of Object.keys(document.paths)) {
      const parts = path.split("/").filter(Boolean);
      let group: string, version: string, offset: number;
      if (parts[0] === "api" && parts[1]) { group = ""; version = parts[1]; offset = 2; }
      else if (parts[0] === "apis" && parts[1] && parts[2]) { group = parts[1]; version = parts[2]; offset = 3; }
      else continue;
      if (!versions.has(`${group}/${version}`)) { delete document.paths[path]; continue; }
      if (parts[offset] === "watch") offset++;
      if (parts[offset] === "namespaces" && parts[offset + 1] === "{namespace}" && parts[offset + 2]) offset += 2;
      const resource = this.catalog.getByPlural(parts[offset] ?? "", group, version);
      if (resource && !this.config.enabled(resource)) delete document.paths[path];
    }
    return document;
  }

  override openApiV3(group: string, version: string): Record<string, unknown> | undefined {
    if (!this.list(group, version).length) return undefined;
    return this.filterDocument(this.catalog.openApiV3(group, version, this.config.emulationVersion, this.forwardResources(group, version))) as Record<string, unknown> | undefined;
  }

  override openApiV2(): unknown { return this.filterDocument(this.catalog.openApiV2(this.config.emulationVersion, this.forwardResources())); }
}
