import { isDeepStrictEqual } from "node:util";
import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import { portsKey } from "./endpoint-subsets.js";

type Value = Record<string, unknown>;

export interface EndpointGroup { ports: Value[]; endpoints: Value[] }

export interface EndpointSlicePlan {
  create: KubernetesObject[];
  update: KubernetesObject[];
  remove: KubernetesObject[];
  unchanged: KubernetesObject[];
}

interface EndpointSlicePlanInput {
  // Managed slices of one Service and address type.
  existing: readonly KubernetesObject[];
  // Desired endpoints, one group per distinct set of ports.
  groups: readonly EndpointGroup[];
  // A slice without ports or endpoints that carries the desired metadata.
  placeholder: KubernetesObject;
  maximum: number;
  // Hints are assigned to the finished plan, so they do not mark an endpoint as changed.
  ignoreHints: boolean;
}

interface Packed { slice: KubernetesObject; endpoints: Value[] }

export function endpointKey(endpoint: Value): string {
  const target = record(endpoint.targetRef);
  const addresses = Array.isArray(endpoint.addresses) ? [...endpoint.addresses].sort() : [];
  return JSON.stringify([addresses, endpoint.hostname ?? "", target?.namespace ?? "", target?.name ?? ""]);
}

function sameEndpoint(current: Value, wanted: Value, ignoreHints: boolean): boolean {
  return isDeepStrictEqual(current, ignoreHints && current.hints !== undefined ? { ...wanted, hints: current.hints } : wanted);
}

// Slices of a deleted Service with the same name belong to the garbage collector.
function sharesOwners(slice: KubernetesObject, placeholder: KubernetesObject): boolean {
  const owners = slice.metadata.ownerReferences;
  return Array.isArray(owners) && (placeholder.metadata.ownerReferences ?? []).every((wanted) => owners.some((owner) =>
    owner.uid === wanted.uid && owner.kind === wanted.kind && owner.apiVersion === wanted.apiVersion));
}

function isPlaceholder(slice: KubernetesObject, placeholder: KubernetesObject): boolean {
  return records(slice.endpoints).length === 0 && records(slice.ports).length === 0 &&
    isDeepStrictEqual(slice.metadata.labels, placeholder.metadata.labels) && sharesOwners(slice, placeholder);
}

// Find the slice that is closest to full once the endpoints are added.
function closestFit(slices: readonly Packed[], count: number, maximum: number): number {
  let closest = -1, closestRoom = maximum;
  for (const [index, { endpoints }] of slices.entries()) {
    const room = maximum - count - endpoints.length;
    if (room >= 0 && room < closestRoom) { closest = index; closestRoom = room; }
  }
  return closest;
}

function planPortGroup(plan: EndpointSlicePlan, slices: readonly KubernetesObject[], group: EndpointGroup,
  { placeholder, maximum, ignoreHints }: EndpointSlicePlanInput): void {
  const wanted = new Map(group.endpoints.map((endpoint) => [endpointKey(endpoint), endpoint]));
  const changed: Packed[] = [], unchanged: Packed[] = [];
  for (const slice of slices) {
    const endpoints: Value[] = [];
    let modified = false;
    for (const endpoint of records(slice.endpoints)) {
      const key = endpointKey(endpoint), match = wanted.get(key);
      if (match === undefined) { modified = true; continue; }
      wanted.delete(key);
      endpoints.push(match);
      if (!sameEndpoint(endpoint, match, ignoreHints)) modified = true;
    }
    if (modified && endpoints.length === 0) plan.remove.push(slice);
    else if (modified || !isDeepStrictEqual(slice.metadata.labels, placeholder.metadata.labels)) changed.push({ slice, endpoints });
    else unchanged.push({ slice, endpoints });
  }

  const remaining = [...wanted.values()];
  const fill = (endpoints: Value[]): void => {
    endpoints.push(...remaining.splice(0, Math.max(0, maximum - endpoints.length)));
  };
  changed.sort((a, b) => b.endpoints.length - a.endpoints.length);
  for (const { endpoints } of changed) fill(endpoints);
  while (remaining.length > 0) {
    const index = remaining.length < maximum ? closestFit(unchanged, remaining.length, maximum) : -1;
    const packed = index < 0 ? undefined : unchanged.splice(index, 1)[0];
    if (packed !== undefined) {
      fill(packed.endpoints);
      changed.push(packed);
    } else {
      const endpoints: Value[] = [];
      fill(endpoints);
      plan.create.push({ ...structuredClone(placeholder), ports: group.ports, endpoints });
    }
  }
  for (const { slice, endpoints } of changed) {
    plan.update.push({ ...slice, metadata: { ...slice.metadata, labels: { ...placeholder.metadata.labels } }, endpoints });
  }
  plan.unchanged.push(...unchanged.map(({ slice }) => slice));
}

// Keep endpoints in the slice that already holds them, so a change to one Pod
// touches as few slices as possible and never moves the other endpoints.
export function planEndpointSlices(input: EndpointSlicePlanInput): EndpointSlicePlan {
  const { existing, groups, placeholder } = input;
  const plan: EndpointSlicePlan = { create: [], update: [], remove: [], unchanged: [] };
  const slicesByPorts = new Map<string, KubernetesObject[]>();
  for (const slice of existing) {
    if (!sharesOwners(slice, placeholder)) { plan.remove.push(slice); continue; }
    const key = portsKey(records(slice.ports));
    const slices = slicesByPorts.get(key);
    if (slices === undefined) slicesByPorts.set(key, [slice]);
    else slices.push(slice);
  }
  for (const group of groups) {
    const key = portsKey(group.ports);
    planPortGroup(plan, slicesByPorts.get(key) ?? [], group, input);
    slicesByPorts.delete(key);
  }
  for (const slices of slicesByPorts.values()) plan.remove.push(...slices);
  if (plan.create.length + plan.update.length + plan.unchanged.length === 0) {
    const [current, ...others] = plan.remove;
    if (current !== undefined && others.length === 0 && isPlaceholder(current, placeholder)) {
      plan.remove = [];
      plan.unchanged.push(current);
    } else plan.create.push(structuredClone(placeholder));
  }
  return plan;
}

// Update slices that would be deleted instead of creating new ones next to them.
export function recycleEndpointSlices(plan: EndpointSlicePlan, placeholder: KubernetesObject): void {
  plan.remove = plan.remove.filter((slice) => {
    const created = sharesOwners(slice, placeholder) ? plan.create.pop() : undefined;
    if (created === undefined) return true;
    plan.update.push({ ...created, metadata: { ...slice.metadata, ...created.metadata } });
    return false;
  });
}
