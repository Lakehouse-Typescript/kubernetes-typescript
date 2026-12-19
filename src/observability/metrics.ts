interface RequestCount {
  method: string;
  status: number;
  count: number;
}

interface RequestDuration {
  count: number;
  seconds: number;
}

function escapeLabel(value: string): string {
  return value.replaceAll("\\", "\\\\").replaceAll("\n", "\\n").replaceAll('"', '\\"');
}

export class ControlPlaneMetrics {
  private readonly requestCounts = new Map<string, RequestCount>();
  private readonly requestDurations = new Map<string, RequestDuration>();
  private readonly deprecatedApis = new Map<string, string>();

  observeDeprecatedApi(group: string, version: string, resource: string, subresource = "", removedRelease = ""): void {
    const labels = { group, version, resource, subresource, removed_release: removedRelease };
    const encoded = Object.entries(labels).map(([key, value]) => `${key}="${escapeLabel(value)}"`).join(",");
    this.deprecatedApis.set(encoded, `apiserver_requested_deprecated_apis{${encoded}} 1`);
  }

  observeRequest(method: string, status: number, durationMs: number): void {
    const normalizedMethod = /^[A-Z]+$/.test(method) ? method : "OTHER";
    const normalizedStatus = Number.isInteger(status) && status >= 100 && status <= 599 ? status : 500;
    const key = `${normalizedMethod}\0${normalizedStatus}`;
    const request = this.requestCounts.get(key) ?? { method: normalizedMethod, status: normalizedStatus, count: 0 };
    request.count += 1;
    this.requestCounts.set(key, request);

    const duration = this.requestDurations.get(normalizedMethod) ?? { count: 0, seconds: 0 };
    duration.count += 1;
    duration.seconds += Math.max(0, durationMs) / 1_000;
    this.requestDurations.set(normalizedMethod, duration);
  }

  render(activeRequests: number): string {
    const lines = [
      "# HELP api_server_active_requests Number of HTTP requests currently being handled.",
      "# TYPE api_server_active_requests gauge",
      `api_server_active_requests ${Math.max(0, activeRequests)}`,
      "# HELP api_server_http_requests_total Completed HTTP requests by method and status code.",
      "# TYPE api_server_http_requests_total counter",
    ];
    for (const request of [...this.requestCounts.values()].sort((left, right) =>
      left.method.localeCompare(right.method) || left.status - right.status)) {
      lines.push(`api_server_http_requests_total{method="${escapeLabel(request.method)}",code="${request.status}"} ${request.count}`);
    }
    lines.push(
      "# HELP api_server_http_request_duration_seconds Request duration totals by method.",
      "# TYPE api_server_http_request_duration_seconds summary",
    );
    for (const [method, duration] of [...this.requestDurations].sort(([left], [right]) => left.localeCompare(right))) {
      const labels = `{method="${escapeLabel(method)}"}`;
      lines.push(`api_server_http_request_duration_seconds_count${labels} ${duration.count}`);
      lines.push(`api_server_http_request_duration_seconds_sum${labels} ${duration.seconds}`);
    }
    if (this.deprecatedApis.size > 0) {
      lines.push(
        "# HELP apiserver_requested_deprecated_apis Gauge of deprecated APIs that have been requested.",
        "# TYPE apiserver_requested_deprecated_apis gauge",
        ...[...this.deprecatedApis.values()].sort(),
      );
    }
    return lines.join("\n") + "\n";
  }
}
