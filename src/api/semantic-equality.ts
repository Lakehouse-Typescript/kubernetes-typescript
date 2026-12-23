import { record } from "./json.js";

function isEmptyList(value: unknown): boolean {
  return value === undefined || value === null || (Array.isArray(value) && value.length === 0);
}

// Kubernetes treats an unset list as equal to an empty one. An empty object can stand for a set
// pointer, so it does not equal an unset field.
export function semanticallyEqual(left: unknown, right: unknown): boolean {
  if (isEmptyList(left) && isEmptyList(right)) return true;
  if (Array.isArray(left) && Array.isArray(right)) {
    return left.length === right.length && left.every((value, index) => semanticallyEqual(value, right[index]));
  }
  const leftObject = record(left), rightObject = record(right);
  if (leftObject !== undefined && rightObject !== undefined) {
    return [...new Set([...Object.keys(leftObject), ...Object.keys(rightObject)])]
      .every((key) => semanticallyEqual(leftObject[key], rightObject[key]));
  }
  return left === right;
}
