import { ApiError } from "./api/errors.js";

try {
  await import("./main.js");
} catch (error) {
  if (error instanceof ApiError && error.reason === "ServiceUnavailable" &&
      error.message.startsWith("etcd is unavailable:")) {
    process.stderr.write("Kubernetes API server could not start because etcd is unavailable. " +
      "Configure ETCD_ENDPOINTS or set KUBERNETES_STORAGE_BACKEND=memory for temporary storage.\n");
  } else {
    const message = error instanceof Error ? error.message : String(error);
    process.stderr.write("Kubernetes API server could not start: " + message + "\n");
  }
  process.exitCode = 1;
}
