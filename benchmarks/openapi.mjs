import { performance } from "node:perf_hooks";
import { resolve } from "node:path";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  scenario: { type: "string", default: "discovery" },
  iterations: { type: "string", default: "10" },
  objects: { type: "string", default: "5000" },
  version: { type: "string", default: "1.37" },
  resource: { type: "string", default: "pods" },
  build: { type: "string" },
} });
const scenarios = ["registry", "schema", "v3-schema", "v3-cycle", "crd", "validation", "discovery", "core", "cycle"];
const iterations = Number(values.iterations);
const objects = Number(values.objects);
if (!scenarios.includes(values.scenario)) throw new Error("Unknown scenario");
if (!["1.36", "1.37"].includes(values.version)) throw new Error("Choose version 1.36 or 1.37");
if (!["pods", "deployments"].includes(values.resource)) throw new Error("Choose pods or deployments");
if (!Number.isSafeInteger(iterations) || iterations < 1) throw new Error("Iterations must be positive");
if (!Number.isSafeInteger(objects) || objects < 1) throw new Error("Objects must be positive");
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");

const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const extension = values.build ? ".js" : ".ts";
const heap = () => {
  global.gc();
  global.gc();
  const memory = process.memoryUsage();
  return { heapMiB: +(memory.heapUsed / 1048576).toFixed(2), rssMiB: +(memory.rss / 1048576).toFixed(2) };
};
const measure = (operation) => {
  const cpu = process.cpuUsage(), start = performance.now();
  const value = operation();
  const elapsedMs = performance.now() - start, used = process.cpuUsage(cpu);
  return { value, elapsedMs: +elapsedMs.toFixed(2), cpuMs: +((used.user + used.system) / 1000).toFixed(2) };
};

const before = heap();
const { ResourceRegistry, openApiSchemaAtPath, validateOpenApiObject } = await import(new URL("api/resources" + extension, root));
const { OpenApiV3Service, openApiV3SchemaAtPath } = await import(new URL("api/openapi-v3" + extension, root));
const afterImport = heap();
const initialization = measure(() => new ResourceRegistry());
const registry = initialization.value, service = new OpenApiV3Service(registry);
if (values.scenario === "crd") registry.registerCustomResourceDefinition({
  apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
  spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
    versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: { type: "object",
      properties: { spec: { type: "object", properties: { value: { type: "string" } } } } } } }] },
});
const v3Resource = { ...(values.resource === "pods" ? registry.getByPlural("pods") : registry.getByPlural("deployments", "apps", "v1")),
  schemaVersion: values.version };
const v3Path = [...(values.resource === "pods" ? ["spec"] : ["spec", "template", "spec"]), "containers", "@item", "resources"];
const v3Resources = values.scenario === "v3-cycle"
  ? registry.list().map((resource) => ({ ...resource, schemaVersion: values.version })) : [];
const pod = { apiVersion: "v1", kind: "Pod", metadata: { name: "example", namespace: "default", labels: { app: "example" } },
  spec: { containers: [{ name: "app", image: "example:latest", resources: { requests: { cpu: "100m", memory: "128Mi" } } }] } };
const afterRegistry = heap();
const operation = () => {
  if (values.scenario === "registry") return new ResourceRegistry().list().length;
  if (values.scenario === "schema") return openApiSchemaAtPath(registry.getByPlural("pods"), ["spec", "containers", "@item", "resources"]);
  if (values.scenario === "v3-schema") return openApiV3SchemaAtPath(v3Resource, v3Path);
  if (values.scenario === "v3-cycle") {
    let result;
    for (const resource of v3Resources) result = openApiV3SchemaAtPath(resource, ["spec"]);
    return result;
  }
  if (values.scenario === "crd") return registry.openApiV3("example.com", "v1", values.version);
  if (values.scenario === "validation") {
    let result;
    for (let index = 0; index < objects; index++) result = validateOpenApiObject(pod, "io.k8s.api.core.v1.Pod", "Pod", "example");
    return result;
  }
  if (values.scenario === "discovery") return service.discovery();
  if (values.scenario === "core") return service.document("api/v1");
  for (const path of ["api/v1", "apis/apps/v1", "apis/batch/v1", "apis/storage.k8s.io/v1"]) service.document(path);
};
const first = measure(operation), afterFirst = heap();
const repeated = measure(() => { for (let index = 0; index < iterations; index++) operation(); });
const afterRepeated = heap();
console.log(JSON.stringify({
  scenario: values.scenario, version: values.version, resource: values.resource, iterations, objects,
  registryMs: initialization.elapsedMs, registryCpuMs: initialization.cpuMs,
  firstMs: first.elapsedMs, firstCpuMs: first.cpuMs,
  repeatedMs: repeated.elapsedMs, repeatedCpuMs: repeated.cpuMs,
  bodyBytes: typeof first.value?.body === "string" ? Buffer.byteLength(first.value.body) : undefined,
  before, afterImport, afterRegistry, afterFirst, afterRepeated,
  peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(2),
}));
