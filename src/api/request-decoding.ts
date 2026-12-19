import { isRecord } from "./types.js";

const duplicates = new WeakMap<object, string[]>();

export function duplicateFields(value: unknown): string[] {
  return typeof value === "object" && value !== null ? duplicates.get(value) ?? [] : [];
}

export function recordJsonDuplicates(source: string, value: unknown): void {
  if (!isRecord(value) && !Array.isArray(value)) return;
  let position = 0;
  const found: string[] = [];
  const space = (): void => { while (/\s/.test(source[position] ?? "") && position < source.length) position++; };
  const string = (): string => {
    const start = position++;
    while (position < source.length) {
      const character = source[position++];
      if (character === "\\") position++;
      else if (character === '"') break;
    }
    return source.slice(start, position);
  };
  const scan = (path: string, depth: number): void => {
    if (depth > 256) throw new Error("request body nesting exceeds the limit");
    space();
    const character = source[position];
    if (character === "{") {
      position++; space();
      const keys = new Set<string>();
      while (source[position] !== "}") {
        const key = JSON.parse(string()) as string;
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
  if (found.length) duplicates.set(value, found);
}
