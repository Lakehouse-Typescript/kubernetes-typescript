import { records } from "../api/json.js";

interface ReadinessCondition {
  ready: boolean;
  reason: string;
  message: string;
}

export interface PodReadiness {
  containers: ReadinessCondition;
  pod: ReadinessCondition;
}

export function podReadiness(
  spec: Record<string, unknown>,
  initStatuses: Record<string, unknown>[],
  containerStatuses: Record<string, unknown>[],
  phase: string,
  conditions: Record<string, unknown>[],
): PodReadiness {
  const notReady = (reason: string, message = ""): ReadinessCondition => ({ ready: false, reason, message });
  const ready: ReadinessCondition = { ready: true, reason: "", message: "" };
  const statuses = new Map([...initStatuses, ...containerStatuses].map((status) => [status.name, status]));
  const unknown: string[] = [], unready: string[] = [];
  const containers = [
    ...records(spec.initContainers).filter((container) => container.restartPolicy === "Always"),
    ...records(spec.containers),
  ];
  for (const container of containers) {
    if (typeof container.name !== "string") continue;
    const status = statuses.get(container.name);
    if (status === undefined) unknown.push(container.name);
    else if (status.ready !== true) unready.push(container.name);
  }
  let containerCondition: ReadinessCondition;
  if (phase === "Failed") containerCondition = notReady("PodFailed");
  else if (phase === "Succeeded" && unknown.length === 0) containerCondition = notReady("PodCompleted");
  else {
    const messages = [
      ...(unknown.length === 0 ? [] : ["containers with unknown status: [" + unknown.join(" ") + "]"]),
      ...(unready.length === 0 ? [] : ["containers with unready status: [" + unready.join(" ") + "]"]),
    ];
    containerCondition = messages.length === 0 ? ready : notReady("ContainersNotReady", messages.join(", "));
  }
  if (!containerCondition.ready) return { containers: containerCondition, pod: containerCondition };
  const gates: string[] = [];
  for (const gate of records(spec.readinessGates)) {
    if (typeof gate.conditionType !== "string") continue;
    const condition = conditions.find((entry) => entry.type === gate.conditionType);
    if (condition === undefined) gates.push(`corresponding condition of pod readiness gate ${JSON.stringify(gate.conditionType)} does not exist.`);
    else if (condition.status !== "True") gates.push(`the status of pod readiness gate ${JSON.stringify(gate.conditionType)} is not "True", but ${String(condition.status ?? "Unknown")}`);
  }
  return {
    containers: containerCondition,
    pod: gates.length === 0 ? ready : notReady("ReadinessGatesNotReady", gates.join(", ")),
  };
}
