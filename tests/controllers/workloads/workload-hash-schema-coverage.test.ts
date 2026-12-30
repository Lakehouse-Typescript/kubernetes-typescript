import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import {
  controllerPodTemplateHash,
  controllerRevisionHash,
  podTemplateHash,
  podTemplateHashDump,
  podTemplateJson,
  safeEncodeHash,
  workloadRevisionData,
} from "../../../src/cluster/workload-hash.js";

interface FieldSchema {
  name: string;
  json: string;
  type: number;
  inline?: boolean;
  ignored?: boolean;
}

interface TypeSchema {
  name: string;
  kind: string;
  special?: string;
  elem?: number;
  key?: number;
  fields?: FieldSchema[];
}

const schema = JSON.parse(readFileSync(new URL("../../../upstream/v1.37/workload-hash-schema.json", import.meta.url), "utf8")) as {
  root: number;
  types: TypeSchema[];
};

interface SampleOptions {
  quantity: unknown;
  time: unknown;
  intOrString: unknown;
  fields: unknown;
  nullCollections: boolean;
}

function sampleValue(typeId: number, options: SampleOptions): unknown {
  const type = schema.types[typeId];
  assert.ok(type, `schema type ${typeId} exists`);
  if (type.special === "quantity") return options.quantity;
  if (type.special === "time") return options.time;
  if (type.special === "intOrString") return options.intOrString;
  if (type.special === "fields") return options.fields;
  switch (type.kind) {
    case "ptr": return options.nullCollections ? null : sampleValue(type.elem!, options);
    case "slice": return options.nullCollections ? null : [sampleValue(type.elem!, options)];
    case "map": return {
      ...(options.nullCollections ? {} : {
        z: sampleValue(type.elem!, options),
        a: sampleValue(type.elem!, options),
      }),
    };
    case "struct": {
      const result: Record<string, unknown> = {};
      for (const field of type.fields ?? []) {
        if (field.ignored) continue;
        const child = sampleValue(field.type, options);
        if (field.inline) Object.assign(result, child);
        else result[field.json] = child;
      }
      return result;
    }
    case "string": return "value";
    case "bool": return true;
    default: return 1;
  }
}

function fullTemplate(options: {
  quantity?: unknown;
  time?: unknown;
  intOrString?: unknown;
  fields?: unknown;
  nullCollections?: boolean;
} = {}): unknown {
  return sampleValue(schema.root, {
    quantity: options.quantity === undefined ? "128Mi" : options.quantity,
    time: options.time === undefined ? "2020-01-02T03:04:05.123456789Z" : options.time,
    intOrString: options.intOrString === undefined ? "443" : options.intOrString,
    fields: options.fields === undefined ? { fields: { value: true } } : options.fields,
    nullCollections: options.nullCollections ?? false,
  });
}

test("workload hash walks every schema field and handles both scalar variants", () => {
  const stringTemplate = fullTemplate();
  const numericTemplate = fullTemplate({ intOrString: 443 });
  const json = podTemplateJson(stringTemplate);
  assert.ok(json.metadata && json.spec);
  assert.notEqual(podTemplateHash(stringTemplate), podTemplateHash(numericTemplate));
  assert.notEqual(podTemplateHashDump(stringTemplate), podTemplateHashDump(numericTemplate));
  assert.equal(controllerPodTemplateHash(stringTemplate), controllerPodTemplateHash(stringTemplate));
  const revision = workloadRevisionData(stringTemplate);
  assert.equal(controllerRevisionHash(revision), controllerRevisionHash(revision));
  assert.notEqual(podTemplateHash(stringTemplate, 1), podTemplateHash(stringTemplate));
  assert.deepEqual(podTemplateJson(null), { metadata: {}, spec: { containers: null } });
  assert.equal(podTemplateHashDump(null).startsWith("(v1.PodTemplateSpec)"), true);
  assert.equal(safeEncodeHash(-1), safeEncodeHash(0xffff_ffff));
  const sparse = fullTemplate({ nullCollections: true, fields: null, intOrString: null, time: 5 });
  assert.doesNotThrow(() => podTemplateJson(sparse));
  assert.doesNotThrow(() => podTemplateHashDump(sparse));

  const malformedLeaves = podTemplateJson({
    spec: { containers: [{ name: 7, ports: [{ containerPort: undefined }], livenessProbe: {
      httpGet: { port: null }, grpc: { port: 1, service: null },
    } }] },
  });
  const container = (malformedLeaves.spec as { containers: Array<Record<string, unknown>> }).containers[0]!;
  assert.equal(container.name, "");
  assert.equal((container.ports as Array<Record<string, unknown>>)[0]?.containerPort, 0);
  assert.doesNotThrow(() => podTemplateHashDump({
    spec: { containers: [{ livenessProbe: { httpGet: { port: null }, grpc: { port: 1, service: null } } }] },
  }));
});

test("workload quantity and time encoders accept zero, binary, decimal and malformed values", () => {
  for (const quantity of [
    "0",
    "0.000000000000000000000000000000000000000000000000000000",
    "1.5m",
    "1e3",
    "1e0",
    "1foo",
    "128Mi",
    "1000Ki",
    "-1000Ki",
    "0.0001Ki",
    "0.000000000000000000000000000000000000000000000000000000Ki",
    "-0.0000000000000000000001",
    "9223372036854775808Ei",
    "1e10001",
    "123456789012345678901234567890e10000",
    "not-a-quantity",
    null,
  ]) {
    const template = fullTemplate({ quantity });
    assert.doesNotThrow(() => podTemplateJson(template), String(quantity));
    assert.doesNotThrow(() => podTemplateHashDump(template), String(quantity));
    assert.doesNotThrow(() => controllerPodTemplateHash(template), String(quantity));
  }
  for (const time of ["2020-01-02T03:04:05.123456789Z", "not-a-time", "0001-01-01T00:00:00Z", null]) {
    const template = fullTemplate({ time });
    assert.doesNotThrow(() => podTemplateJson(template), String(time));
    assert.doesNotThrow(() => podTemplateHashDump(template), String(time));
  }
});
