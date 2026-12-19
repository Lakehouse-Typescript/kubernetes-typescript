import { isRecord, type KubernetesObject } from "./types.js";

const flowControlGroup = "flowcontrol.apiserver.k8s.io";

function defaultPointerInteger(object: Record<string, unknown>, field: string, value: number): void {
  if (object[field] === undefined || object[field] === null) object[field] = value;
}

function defaultZeroInteger(object: Record<string, unknown>, field: string, value: number): void {
  if (object[field] === undefined || object[field] === null || object[field] === 0) object[field] = value;
}

export function defaultFlowControlObject(object: KubernetesObject, group: string, kind: string): void {
  if (group !== flowControlGroup || !isRecord(object.spec)) return;
  const spec = object.spec;

  if (kind === "FlowSchema") {
    defaultZeroInteger(spec, "matchingPrecedence", 1000);
    return;
  }
  if (kind !== "PriorityLevelConfiguration") return;

  const exempt = isRecord(spec.exempt) ? spec.exempt : undefined;
  if (exempt !== undefined) {
    defaultPointerInteger(exempt, "nominalConcurrencyShares", 0);
    defaultPointerInteger(exempt, "lendablePercent", 0);
  }

  const limited = isRecord(spec.limited) ? spec.limited : undefined;
  if (limited === undefined) return;
  defaultPointerInteger(limited, "nominalConcurrencyShares", 30);
  defaultPointerInteger(limited, "lendablePercent", 0);

  const limitResponse = isRecord(limited.limitResponse) ? limited.limitResponse : undefined;
  const queuing = limitResponse !== undefined && isRecord(limitResponse.queuing) ? limitResponse.queuing : undefined;
  if (queuing === undefined) return;
  defaultZeroInteger(queuing, "handSize", 8);
  defaultZeroInteger(queuing, "queues", 64);
  defaultZeroInteger(queuing, "queueLengthLimit", 50);
}
