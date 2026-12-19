import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceRegistry } from "../api/resources.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";

function matchesExpression(
  labels: Record<string, unknown>,
  expression: Record<string, unknown>,
): boolean {
  const key = expression.key;
  const operator = expression.operator;
  const values = expression.values;
  if (typeof key !== "string" || key === "" || typeof operator !== "string") {
    throw new Error("ClusterRole aggregation selector requirements need a key and operator");
  }
  if (values !== undefined && (!Array.isArray(values) || values.some((value) => typeof value !== "string"))) {
    throw new Error("ClusterRole aggregation selector values must be strings");
  }
  const expectedValues = (values ?? []) as string[];
  if ((operator === "In" || operator === "NotIn") && expectedValues.length === 0) {
    throw new Error("ClusterRole aggregation In and NotIn selectors require values");
  }
  if ((operator === "Exists" || operator === "DoesNotExist") && expectedValues.length !== 0) {
    throw new Error("ClusterRole aggregation Exists and DoesNotExist selectors have no values");
  }

  const actual = labels[key];
  switch (operator) {
    case "In":
      return typeof actual === "string" && expectedValues.includes(actual);
    case "NotIn":
      return typeof actual !== "string" || !expectedValues.includes(actual);
    case "Exists":
      return typeof actual === "string";
    case "DoesNotExist":
      return typeof actual !== "string";
    default:
      throw new Error("unsupported ClusterRole aggregation selector operator " + operator);
  }
}

function matchesSelector(role: KubernetesObject, selector: unknown): boolean {
  if (!isRecord(selector)) throw new Error("ClusterRole aggregation selector must be an object");
  const labels = isRecord(role.metadata.labels) ? role.metadata.labels : {};
  const matchLabels = selector.matchLabels;
  if (matchLabels !== undefined) {
    if (!isRecord(matchLabels)) throw new Error("ClusterRole aggregation matchLabels must be an object");
    for (const [key, expected] of Object.entries(matchLabels)) {
      if (typeof expected !== "string") throw new Error("ClusterRole aggregation matchLabels values must be strings");
      if (labels[key] !== expected) return false;
    }
  }
  const expressions = selector.matchExpressions;
  if (expressions !== undefined) {
    if (!Array.isArray(expressions)) throw new Error("ClusterRole aggregation matchExpressions must be an array");
    for (const expression of expressions) {
      if (!isRecord(expression)) throw new Error("ClusterRole aggregation matchExpressions entries must be objects");
      if (!matchesExpression(labels, expression)) return false;
    }
  }
  return true;
}

export class ClusterRoleAggregationController {
  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
  ) {}

  async run(signal: AbortSignal): Promise<void> {
    const clusterRoles = this.registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1");
    if (clusterRoles === undefined) return;
    await runWatchLoop(this.store, { resource: clusterRoles, includeInitialState: true }, signal, {
      onInitial: () => this.reconcileUntilCurrent(clusterRoles, signal),
      onChange: () => this.reconcileUntilCurrent(clusterRoles, signal),
      onError: (error) => this.logError("watch", error),
    });
  }

  private async reconcileUntilCurrent(
    clusterRoles: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    signal: AbortSignal,
  ): Promise<void> {
    let retryDelayMs = 250;
    while (!signal.aborted) {
      try {
        await this.reconcile(clusterRoles);
        return;
      } catch (error) {
        this.logError("reconciliation", error);
        await waitForAbort(signal, retryDelayMs);
        retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
      }
    }
  }

  private async reconcile(clusterRoles: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>): Promise<void> {
    const snapshot = await this.store.list(clusterRoles);
    const roles = snapshot.items.sort((left, right) =>
      (left.metadata.name ?? "").localeCompare(right.metadata.name ?? ""),
    );
    let hasError = false;
    let firstError: unknown;

    for (const role of roles) {
      if (!isRecord(role.aggregationRule)) continue;
      try {
        const configuredSelectors = role.aggregationRule.clusterRoleSelectors;
        if (configuredSelectors !== undefined && !Array.isArray(configuredSelectors)) {
          throw new Error("ClusterRole aggregation clusterRoleSelectors must be an array");
        }
        const selectors = Array.isArray(configuredSelectors) ? configuredSelectors : [];
        const aggregateRules: unknown[] = [];
        for (const selector of selectors) {
          for (const candidate of roles) {
            if (candidate.metadata.name === role.metadata.name || !matchesSelector(candidate, selector)) continue;
            const rules = Array.isArray(candidate.rules) ? candidate.rules : [];
            for (const rule of rules) {
              if (!aggregateRules.some((existing) => isDeepStrictEqual(existing, rule))) aggregateRules.push(rule);
            }
          }
        }

        if (Array.isArray(role.rules) && isDeepStrictEqual(role.rules, aggregateRules)) continue;
        const updated = structuredClone(role);
        updated.rules = aggregateRules;
        const name = updated.metadata.name;
        if (typeof name !== "string" || name === "") throw new Error("aggregated ClusterRole requires metadata.name");
        await this.store.update(clusterRoles, updated, updated.metadata.resourceVersion);
      } catch (error) {
        if (error instanceof ApiError && error.reason === "Conflict") {
          hasError = true;
          firstError ??= error;
          continue;
        }
        hasError = true;
        firstError ??= error;
      }
    }
    if (hasError) throw firstError;
  }

  private logError(stage: string, error: unknown): void {
    const message = error instanceof Error ? error.message : "unexpected reconciliation error";
    console.error("ClusterRole aggregation " + stage + " failed", message);
  }
}
