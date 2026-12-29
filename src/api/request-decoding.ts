import { parseGoYaml } from "../util/go-yaml.js";

export type DuplicateMode = "Ignore" | "Record";

const maximumDepth = 256;
const duplicates = new WeakMap<object, string[]>();
const yamlDuplicate = /^line \d+: key .* already set in map$/s;

/** The repeated fields of a decoded body: paths from JSON, and lines in the words of the Go library from YAML. */
export function duplicateFields(value: unknown): string[] {
  return typeof value === "object" && value !== null ? duplicates.get(value) ?? [] : [];
}

/** Lets an object made from a request body report the repeated fields of that body. */
export function copyDuplicateFields<T extends object>(source: unknown, target: T): T {
  const fields = duplicateFields(source);
  if (fields.length > 0) duplicates.set(target, fields);
  return target;
}

export function duplicateFieldWarning(field: string): string {
  return yamlDuplicate.test(field) ? field : "duplicate field " + JSON.stringify(field);
}

/** The repeated fields for the message of a strict decoding error, YAML first like upstream. */
export function duplicateFieldProblems(fields: string[]): { yaml: string[]; json: string[] } {
  const lines = fields.filter((field) => yamlDuplicate.test(field));
  return {
    yaml: lines.length === 0 ? [] : ["yaml: unmarshal errors:\n  " + lines.join("\n  ")],
    json: fields.filter((field) => !yamlDuplicate.test(field)).map(duplicateFieldWarning),
  };
}

/** Counts the fields of a value, and refuses values that are nested too deeply for the code that walks them later. */
function countFields(value: unknown, depth = 0): number {
  if (depth > maximumDepth) throw new Error("request body nesting exceeds the limit");
  if (typeof value !== "object" || value === null) return 0;
  let count = 0;
  if (Array.isArray(value)) {
    for (let index = 0; index < value.length; index++) count += countFields(value[index], depth + 1);
    return count;
  }
  const keys = Object.keys(value);
  for (let index = 0; index < keys.length; index++) count += countFields((value as Record<string, unknown>)[keys[index]!], depth + 1);
  return count + keys.length;
}

/** An equal count proves that no field was repeated. Check escapes only when the fast count finds extra separators. */
function hasRepeatedFields(source: string, fields: number): boolean {
  const separator = /"\s*:/g;
  let count = 0;
  while (separator.test(source)) if (++count > fields) return hasExtraSeparators(source, fields);
  return false;
}

/** Ignore escaped quotes in embedded JSON, such as ConfigMap data. */
function hasExtraSeparators(source: string, fields: number): boolean {
  const separator = /"(?=\s*:)/g;
  let count = 0;
  while (separator.test(source)) {
    const quote = separator.lastIndex - 1;
    let start = quote;
    while (source.charCodeAt(start - 1) === 92) start--;
    // A field name ending in a literal backslash still has a closing quote.
    if ((quote - start) % 2 === 0 && ++count > fields) return true;
  }
  return false;
}

function isSpace(code: number): boolean {
  return code === 32 || code === 10 || code === 13 || code === 9;
}

export function recordJsonDuplicates(source: string, value: unknown): void {
  if (typeof value !== "object" || value === null || !hasRepeatedFields(source, countFields(value))) return;
  let position = 0;
  const found: string[] = [];
  const space = (): void => { while (isSpace(source.charCodeAt(position))) position++; };
  const string = (): string => {
    const start = position++;
    while (position < source.length) {
      const character = source.charCodeAt(position++);
      if (character === 92) position++;
      else if (character === 34) break;
    }
    return source.slice(start, position);
  };
  const scan = (path: string, depth: number): void => {
    if (depth > maximumDepth) throw new Error("request body nesting exceeds the limit");
    space();
    const character = source[position];
    if (character === "{") {
      position++; space();
      const keys = new Set<string>();
      while (source[position] !== "}") {
        const text = string(), key = text.includes("\\") ? JSON.parse(text) as string : text.slice(1, -1);
        const field = path === "" ? key : path + "." + key;
        if (keys.has(key) && found.length < 100) found.push(field);
        keys.add(key);
        space(); position++; scan(field, depth + 1); space();
        if (source[position] !== ",") break;
        position++; space();
      }
      position++;
    } else if (character === "[") {
      position++; space();
      let index = 0;
      while (source[position] !== "]") {
        scan(path + "[" + index++ + "]", depth + 1); space();
        if (source[position] !== ",") break;
        position++; space();
      }
      position++;
    } else if (character === '"') string();
    else while (position < source.length && !/[\s,}\]]/.test(source[position]!)) position++;
  };
  scan("", 0);
  if (found.length > 0) duplicates.set(value, found);
}

/** Large bodies are checked before they are parsed, as the parser can take seconds for millions of nested lists. */
function parseJson(source: string): unknown {
  if (source.length > 64 * 1024) {
    let depth = 0;
    for (let position = 0; position < source.length; position++) {
      const character = source.charCodeAt(position);
      if (character === 91 || character === 123) {
        if (++depth > maximumDepth + 1) throw new Error("request body nesting exceeds the limit");
      } else if (character === 93 || character === 125) depth--;
      else if (character === 34) {
        while (++position < source.length && source.charCodeAt(position) !== 34) if (source.charCodeAt(position) === 92) position++;
      }
    }
  }
  return JSON.parse(source) as unknown;
}

export function decodeJson(source: string, mode: DuplicateMode): unknown {
  const value = parseJson(source);
  if (mode === "Record") recordJsonDuplicates(source, value);
  else countFields(value);
  return value;
}

/** Decodes YAML. Clients mostly send JSON here, which is also YAML and much faster to read as what it is. */
export function decodeYaml(source: string, mode: DuplicateMode): unknown {
  if (/^\s*[{[]/.test(source)) {
    let value: unknown;
    try { value = parseJson(source); } catch { /* The text is YAML in flow style. */ }
    if (value !== undefined && (mode === "Ignore" || !hasRepeatedFields(source, countFields(value)))) {
      if (mode === "Ignore") countFields(value);
      return value;
    }
  }
  const { value, duplicateKeys } = parseGoYaml(source);
  countFields(value);
  if (mode === "Record" && duplicateKeys.length > 0 && typeof value === "object" && value !== null) duplicates.set(value, duplicateKeys.slice(0, 100));
  return value;
}
