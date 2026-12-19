import { isDeepStrictEqual } from "node:util";
import { record } from "../api/json.js";

function matchesMergePatch(previous: unknown, patch: unknown): boolean {
  const changes = record(patch);
  if (changes === undefined) return isDeepStrictEqual(previous, patch);
  const current = record(previous);
  if (current === undefined) return false;
  return Object.entries(changes).every(([key, value]) => {
    if (value === undefined) return true;
    if (value === null) return !Object.hasOwn(current, key);
    return matchesMergePatch(Object.hasOwn(current, key) ? current[key] : undefined, value);
  });
}

function conditionsForComparison(value: unknown): unknown {
  if (!Array.isArray(value)) return value;
  return value.map((condition: unknown) => {
    const item = record(condition);
    if (item === undefined) return condition;
    const copy = { ...item };
    delete copy.lastHeartbeatTime;
    return copy;
  }).sort((left: unknown, right: unknown) =>
    String(record(left)?.type ?? "").localeCompare(String(record(right)?.type ?? "")));
}

export function nodeStatusHasChanged(previous: Record<string, unknown>, patch: Record<string, unknown>): boolean {
  if (Object.hasOwn(patch, "conditions") &&
      !isDeepStrictEqual(conditionsForComparison(previous.conditions), conditionsForComparison(patch.conditions))) return true;
  const { conditions: _conditions, ...remaining } = patch;
  return !matchesMergePatch(previous, remaining);
}
