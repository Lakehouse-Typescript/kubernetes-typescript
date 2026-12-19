import { record, records } from "../api/json.js";

const descriptors = {
  node_cpu_usage_seconds_total: ["counter", "Cumulative cpu time consumed by the node in core-seconds"],
  node_memory_working_set_bytes: ["gauge", "Current working set of the node in bytes"],
  node_swap_usage_bytes: ["gauge", "Current swap usage of the node in bytes. Reported only on non-windows systems"],
  container_start_time_seconds: ["gauge", "Start time of the container since unix epoch in seconds"],
  container_cpu_usage_seconds_total: ["counter", "Cumulative cpu time consumed by the container in core-seconds"],
  container_memory_working_set_bytes: ["gauge", "Current working set of the container in bytes"],
  container_swap_usage_bytes: ["gauge", "Current amount of the container swap usage in bytes. Reported only on non-windows systems"],
  container_swap_limit_bytes: ["gauge", "Current amount of the container swap limit in bytes. Reported only on non-windows systems"],
  pod_cpu_usage_seconds_total: ["counter", "Cumulative cpu time consumed by the pod in core-seconds"],
  pod_memory_working_set_bytes: ["gauge", "Current working set of the pod in bytes"],
  pod_swap_usage_bytes: ["gauge", "Current amount of the pod swap usage in bytes. Reported only on non-windows systems"],
  scrape_error: ["gauge", "1 if there was an error while getting container metrics, 0 otherwise"],
  resource_scrape_error: ["gauge", "1 if there was an error while getting container metrics, 0 otherwise"],
} as const;

type MetricName = keyof typeof descriptors;
type Labels = Record<string, string>;

export function prometheusLabel(value: string): string {
  return value.replaceAll("\\", "\\\\").replaceAll("\n", "\\n").replaceAll('"', '\\"');
}

function unsigned(value: unknown): bigint | undefined {
  if (typeof value === "bigint") return value >= 0n ? value : undefined;
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) return BigInt(value);
  if (typeof value === "string" && /^\d+$/.test(value)) return BigInt(value);
  return undefined;
}

function milliseconds(value: unknown): number | undefined {
  if (typeof value !== "string") return undefined;
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : undefined;
}

export function resourceMetrics(summary: Record<string, unknown> | undefined, scrapeError: boolean): string {
  const samples = new Map<MetricName, string[]>();
  const emit = (name: MetricName, value: number, labels?: Labels, time?: number): void => {
    if (!Number.isFinite(value)) return;
    const labelText = labels === undefined ? "" : "{" + Object.entries(labels)
      .map(([key, entry]) => `${key}="${prometheusLabel(entry)}"`).join(",") + "}";
    const lines = samples.get(name) ?? [];
    lines.push(`${name}${labelText} ${value}${time === undefined ? "" : " " + time}`);
    samples.set(name, lines);
  };
  const collect = (name: MetricName, stats: unknown, field: string, labels?: Labels, divisor = 1): void => {
    const source = record(stats);
    const value = unsigned(source?.[field]);
    if (value !== undefined) emit(name, Number(value) / divisor, labels, milliseconds(source?.time));
  };

  if (!scrapeError && summary !== undefined) {
    const node = record(summary.node);
    collect("node_cpu_usage_seconds_total", node?.cpu, "usageCoreNanoSeconds", undefined, 1e9);
    collect("node_memory_working_set_bytes", node?.memory, "workingSetBytes");
    collect("node_swap_usage_bytes", node?.swap, "swapUsageBytes");
    for (const pod of records(summary.pods)) {
      const ref = record(pod.podRef);
      if (typeof ref?.name !== "string" || typeof ref.namespace !== "string") continue;
      const labels = { namespace: ref.namespace, pod: ref.name };
      collect("pod_cpu_usage_seconds_total", pod.cpu, "usageCoreNanoSeconds", labels, 1e9);
      collect("pod_memory_working_set_bytes", pod.memory, "workingSetBytes", labels);
      collect("pod_swap_usage_bytes", pod.swap, "swapUsageBytes", labels);
      for (const container of records(pod.containers)) {
        if (typeof container.name !== "string") continue;
        const containerLabels = { container: container.name, ...labels };
        const start = milliseconds(container.startTime);
        if (start !== undefined && start >= 1000) emit("container_start_time_seconds", start / 1000, containerLabels);
        collect("container_cpu_usage_seconds_total", container.cpu, "usageCoreNanoSeconds", containerLabels, 1e9);
        collect("container_memory_working_set_bytes", container.memory, "workingSetBytes", containerLabels);
        collect("container_swap_usage_bytes", container.swap, "swapUsageBytes", containerLabels);
        const swap = record(container.swap);
        const available = unsigned(swap?.swapAvailableBytes);
        if (available !== undefined) {
          const limit = available + (unsigned(swap?.swapUsageBytes) ?? 0n);
          emit("container_swap_limit_bytes", Number(limit), containerLabels, milliseconds(swap?.time));
        }
      }
    }
  }
  const error = scrapeError || summary === undefined ? 1 : 0;
  emit("scrape_error", error);
  emit("resource_scrape_error", error);
  return (Object.entries(descriptors) as Array<[MetricName, (typeof descriptors)[MetricName]]>)
    .flatMap(([name, [type, help]]) => {
      const lines = samples.get(name);
      return lines === undefined ? [] : [`# HELP ${name} ${help}`, `# TYPE ${name} ${type}`, ...lines];
    }).join("\n") + "\n";
}
