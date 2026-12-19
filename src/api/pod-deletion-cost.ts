export const podDeletionCostAnnotation = "controller.kubernetes.io/pod-deletion-cost";

export function parsePodDeletionCost(value: unknown): number | undefined {
  if (typeof value !== "string" || !/^(?:0|[1-9]\d*|-\d+)$/.test(value)) return undefined;
  const parsed = Number(value);
  return Number.isInteger(parsed) && parsed >= -2_147_483_648 && parsed <= 2_147_483_647 ? parsed : undefined;
}
