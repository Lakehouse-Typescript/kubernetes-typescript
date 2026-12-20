import assert from "node:assert/strict";
import test from "node:test";
import { ControlPlaneMetrics } from "../src/observability/metrics.js";

test("HTTP metrics include active requests, counters, and duration totals", () => {
  const metrics = new ControlPlaneMetrics();
  metrics.observeRequest("GET", 200, 125);
  metrics.observeRequest("GET", 404, 25);

  assert.equal(metrics.render(3), [
    "# HELP api_server_active_requests Number of HTTP requests currently being handled.",
    "# TYPE api_server_active_requests gauge",
    "api_server_active_requests 3",
    "# HELP api_server_http_requests_total Completed HTTP requests by method and status code.",
    "# TYPE api_server_http_requests_total counter",
    'api_server_http_requests_total{method="GET",code="200"} 1',
    'api_server_http_requests_total{method="GET",code="404"} 1',
    "# HELP api_server_http_request_duration_seconds Request duration totals by method.",
    "# TYPE api_server_http_request_duration_seconds summary",
    'api_server_http_request_duration_seconds_count{method="GET"} 2',
    'api_server_http_request_duration_seconds_sum{method="GET"} 0.15',
    "",
  ].join("\n"));
});

test("HTTP metric labels cannot inject Prometheus lines", () => {
  const metrics = new ControlPlaneMetrics();
  metrics.observeRequest("GET\nmalicious", 200, 0);
  metrics.observeRequest("GET", 99, 0);
  assert.match(metrics.render(0), /method="OTHER"/);
  assert.match(metrics.render(0), /method="GET",code="500"/);
});
