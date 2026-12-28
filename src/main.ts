import { readCommandLineSettings } from "./config/cluster-startup.js";
import { installStructuredLogging } from "./observability/structured-logger.js";

// Validate listener and driver settings before loading the control plane.
const settings = readCommandLineSettings(process.env);
const { startCommandLineCluster } = await import("./cluster-runtime.js");
installStructuredLogging();
const cluster = await startCommandLineCluster(process.env, settings);
let stopping = false;
const shutdown = (): void => {
  if (stopping) return;
  stopping = true;
  const deadline = setTimeout(() => {
    console.error("Cluster shutdown exceeded its grace period.");
    process.exit(1);
  }, cluster.shutdownTimeoutMs);
  void cluster.close().catch((error: unknown) => {
    console.error("Cluster shutdown failed", error);
    process.exitCode = 1;
  }).finally(() => clearTimeout(deadline));
};
process.once("SIGINT", shutdown);
process.once("SIGTERM", shutdown);
console.log("Kubernetes TypeScript API server listening on " + cluster.server.host + ":" + cluster.server.address?.port);
if (cluster.server.serviceAccountTokens === undefined) {
  console.warn("ServiceAccount token issuance is disabled. Set KUBERNETES_SERVICE_ACCOUNT_SIGNING_KEY_FILE and " +
    "KUBERNETES_SERVICE_ACCOUNT_ISSUER to run Pods with default token mounts.");
}
