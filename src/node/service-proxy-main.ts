import { hostname, platform } from "node:os";
import { KubernetesApiClient } from "./kubernetes-api-client.js";
import { KubernetesServiceProxy, LinuxIptablesServiceProxyBackend } from "./service-proxy.js";
import { LinuxNftablesServiceProxyBackend } from "./nftables-service-proxy.js";
import { LinuxIpvsServiceProxyBackend } from "./ipvs-service-proxy.js";
import { WindowsKernelServiceProxyBackend } from "./winkernel-service-proxy.js";
import { installStructuredLogging } from "../observability/structured-logger.js";

installStructuredLogging();

function readPositiveInteger(value: string | undefined, name: string): number | undefined {
  if (value === undefined || value === "") return undefined;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed <= 0) throw new Error(`${name} must be a positive integer`);
  return parsed;
}

function readCommaSeparated(value: string | undefined): string[] | undefined {
  if (value === undefined || value.trim() === "") return undefined;
  const items = value.split(",").map((item) => item.trim());
  if (items.some((item) => item === "")) {
    throw new Error("KUBERNETES_SERVICE_PROXY_NODE_PORT_ADDRESSES must contain comma-separated CIDRs");
  }
  return items;
}

const hostPlatform = platform();
if (hostPlatform !== "linux" && hostPlatform !== "win32") throw new Error("the service proxy requires a Linux or Windows node");
const mode = process.env.KUBERNETES_SERVICE_PROXY_MODE ?? (hostPlatform === "win32" ? "kernelspace" : "iptables");
if (hostPlatform === "linux" ? mode !== "iptables" && mode !== "nftables" && mode !== "ipvs" : mode !== "kernelspace") {
  throw new Error(`service proxy mode ${JSON.stringify(mode)} is not available on ${hostPlatform}`);
}

const apiToken = process.env.KUBERNETES_SERVICE_PROXY_API_TOKEN ?? process.env.KUBERNETES_API_TOKEN;
if (apiToken === undefined || apiToken.trim() === "") {
  throw new Error("KUBERNETES_SERVICE_PROXY_API_TOKEN must provide a bearer token for the API server");
}

const nodeName = process.env.KUBERNETES_NODE_NAME ?? hostname();
const nodePortAddresses = readCommaSeparated(process.env.KUBERNETES_SERVICE_PROXY_NODE_PORT_ADDRESSES);
if (mode === "kernelspace" && nodePortAddresses !== undefined) {
  throw new Error("Windows HCN NodePorts listen on all node addresses; node port address filtering is unavailable");
}
const iptablesOptions = {
  iptablesBinary: process.env.KUBERNETES_SERVICE_PROXY_IPTABLES,
  iptablesSaveBinary: process.env.KUBERNETES_SERVICE_PROXY_IPTABLES_SAVE,
  iptablesRestoreBinary: process.env.KUBERNETES_SERVICE_PROXY_IPTABLES_RESTORE,
  ip6tablesBinary: process.env.KUBERNETES_SERVICE_PROXY_IP6TABLES,
  ip6tablesSaveBinary: process.env.KUBERNETES_SERVICE_PROXY_IP6TABLES_SAVE,
  ip6tablesRestoreBinary: process.env.KUBERNETES_SERVICE_PROXY_IP6TABLES_RESTORE,
  nodePortAddresses,
};
if (mode === "ipvs") console.warn("IPVS mode is deprecated in Kubernetes v1.37; nftables is available for Linux nodes");

const backend = mode === "kernelspace"
  ? new WindowsKernelServiceProxyBackend({
    networkName: process.env.KUBERNETES_SERVICE_PROXY_WINDOWS_NETWORK ?? process.env.KUBE_NETWORK ?? "",
    sourceVip: process.env.KUBERNETES_SERVICE_PROXY_WINDOWS_SOURCE_VIP,
    enableDsr: process.env.KUBERNETES_SERVICE_PROXY_WINDOWS_DSR === "true",
  })
  : mode === "nftables"
  ? new LinuxNftablesServiceProxyBackend({ nftBinary: process.env.KUBERNETES_SERVICE_PROXY_NFT, nodePortAddresses })
  : mode === "ipvs"
  ? new LinuxIpvsServiceProxyBackend({
    ...iptablesOptions,
    ipBinary: process.env.KUBERNETES_SERVICE_PROXY_IPVS_IP,
    pythonBinary: process.env.KUBERNETES_SERVICE_PROXY_IPVS_PYTHON,
    modprobeBinary: process.env.KUBERNETES_SERVICE_PROXY_IPVS_MODPROBE,
    stateDirectory: process.env.KUBERNETES_SERVICE_PROXY_IPVS_STATE_DIRECTORY,
    scheduler: process.env.KUBERNETES_SERVICE_PROXY_IPVS_SCHEDULER,
    strictArp: process.env.KUBERNETES_SERVICE_PROXY_IPVS_STRICT_ARP === "true",
  })
  : new LinuxIptablesServiceProxyBackend({
    ...iptablesOptions,
  });
const proxy = new KubernetesServiceProxy(
  new KubernetesApiClient(
    process.env.KUBERNETES_API_SERVER ?? "http://127.0.0.1:6443",
    apiToken,
    readPositiveInteger(process.env.KUBERNETES_SERVICE_PROXY_REQUEST_TIMEOUT_MS, "KUBERNETES_SERVICE_PROXY_REQUEST_TIMEOUT_MS"),
  ),
  backend,
  {
    nodeName,
    udpConntrack: mode === "iptables" || mode === "nftables" || mode === "ipvs" ? {
      mode,
      pythonBinary: process.env.KUBERNETES_SERVICE_PROXY_CONNTRACK_PYTHON,
      nodePortAddresses,
    } : undefined,
    syncIntervalMs: readPositiveInteger(
      process.env.KUBERNETES_SERVICE_PROXY_SYNC_INTERVAL_MS,
      "KUBERNETES_SERVICE_PROXY_SYNC_INTERVAL_MS",
    ),
    minSyncPeriodMs: readPositiveInteger(
      process.env.KUBERNETES_SERVICE_PROXY_MIN_SYNC_PERIOD_MS,
      "KUBERNETES_SERVICE_PROXY_MIN_SYNC_PERIOD_MS",
    ),
  },
);

const abortController = new AbortController();
const stop = (): void => abortController.abort();
process.once("SIGINT", stop);
process.once("SIGTERM", stop);

console.log(`Kubernetes service proxy starting for ${nodeName}`);
try {
  await proxy.run(abortController.signal);
} catch (error) {
  if (!abortController.signal.aborted) {
    console.error("Kubernetes service proxy stopped unexpectedly", error);
    process.exitCode = 1;
  }
} finally {
  try {
    await proxy.stop();
  } catch (error) {
    console.error("Kubernetes service proxy cleanup failed", error);
  }
  process.removeListener("SIGINT", stop);
  process.removeListener("SIGTERM", stop);
}
