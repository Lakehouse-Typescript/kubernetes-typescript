import { createHash } from "node:crypto";

function skipWhitespace(source, offset) {
  while ([9, 10, 13, 32].includes(source[offset])) offset++;
  return offset;
}

function stringEnd(source, offset) {
  if (source[offset] !== 34) throw new Error("Expected a JSON string at " + offset);
  for (offset++; offset < source.length; offset++) {
    if (source[offset] === 92) offset++;
    else if (source[offset] === 34) return offset + 1;
  }
  throw new Error("Unterminated JSON string");
}

function valueEnd(source, offset) {
  if (source[offset] === 34) return stringEnd(source, offset);
  if (source[offset] !== 123 && source[offset] !== 91) {
    while (offset < source.length && ![9, 10, 13, 32, 44, 93, 125].includes(source[offset])) offset++;
    return offset;
  }
  let depth = 1;
  for (offset++; offset < source.length; offset++) {
    if (source[offset] === 34) offset = stringEnd(source, offset) - 1;
    else if (source[offset] === 123 || source[offset] === 91) depth++;
    else if (source[offset] === 125 || source[offset] === 93) {
      if (--depth === 0) return offset + 1;
    }
  }
  throw new Error("Unterminated JSON value");
}

function* objectEntries(source, offset) {
  if (source[offset] !== 123) throw new Error("Expected a JSON object at " + offset);
  offset = skipWhitespace(source, offset + 1);
  while (source[offset] !== 125) {
    const end = stringEnd(source, offset);
    const name = JSON.parse(source.toString("utf8", offset, end));
    offset = skipWhitespace(source, end);
    if (source[offset++] !== 58) throw new Error("Expected a JSON colon");
    const start = skipWhitespace(source, offset);
    offset = valueEnd(source, start);
    yield [name, start, offset];
    offset = skipWhitespace(source, offset);
    if (source[offset] === 44) offset = skipWhitespace(source, offset + 1);
    else if (source[offset] !== 125) throw new Error("Expected a JSON separator");
  }
}

export function createSchemaIndex(source, path = ["definitions"]) {
  const specification = JSON.parse(source.toString("utf8"));
  let offset = skipWhitespace(source, 0), definitions = specification;
  for (const segment of path) {
    const entry = [...objectEntries(source, offset)].find(([name]) => name === segment);
    if (entry === undefined) throw new Error("OpenAPI schemas are missing: " + path.join("."));
    offset = entry[1];
    definitions = definitions[segment];
  }
  const offsets = Object.create(null);
  for (const [name, start, end] of objectEntries(source, offset)) {
    const value = JSON.parse(source.toString("utf8", start, end));
    if (JSON.stringify(value) !== JSON.stringify(definitions[name])) throw new Error("Invalid schema offset for " + name);
    offsets[name] = [start, end - start];
  }
  if (Object.keys(offsets).length !== Object.keys(definitions).length) throw new Error("Incomplete schema index");
  const entries = Object.entries(offsets).map(([name, location]) => "    " + JSON.stringify(name) + ": " + JSON.stringify(location));
  return "{\n  \"sourceBytes\": " + source.length + ",\n  \"sourceSha256\": " + JSON.stringify(createHash("sha256").update(source).digest("hex")) +
    ",\n  \"definitions\": {\n" + entries.join(",\n") + "\n  }\n}\n";
}

export function createOpenApiV3Indexes(files) {
  const locations = Object.create(null), chunks = [];
  let offset = 0;
  for (const [filename, source] of files) {
    const document = JSON.parse(source.toString("utf8"));
    if (document.components?.schemas === undefined) continue;
    const path = filename.slice(0, -"_openapi.json".length).replaceAll("__", "/");
    const index = Buffer.from(JSON.stringify(JSON.parse(createSchemaIndex(source, ["components", "schemas"]))));
    locations[path] = [offset, index.length];
    chunks.push(index, Buffer.from("\n"));
    offset += index.length + 1;
  }
  return { locations: JSON.stringify(locations, null, 2) + "\n", indexes: Buffer.concat(chunks).toString("utf8") };
}
