export interface CommandLineSettings {
  port: number;
  csiControllerEndpoints?: Record<string, string>;
}

export function readCommandLineSettings(environment: NodeJS.ProcessEnv): CommandLineSettings {
  const port = Number(environment.KUBERNETES_API_PORT || "6443");
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error("KUBERNETES_API_PORT must be an integer from 1 to 65535");
  }
  return { port, csiControllerEndpoints: readCsiControllerEndpoints(environment.KUBERNETES_CSI_CONTROLLER_ENDPOINTS) };
}

export function readCsiControllerEndpoints(value: string | undefined): Record<string, string> | undefined {
  if (value === undefined || value.trim() === "") return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch (error) {
    const detail = error instanceof Error ? error.message : "invalid JSON";
    throw new Error("KUBERNETES_CSI_CONTROLLER_ENDPOINTS must be a JSON object: " + detail, { cause: error });
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new Error("KUBERNETES_CSI_CONTROLLER_ENDPOINTS must be a JSON object of driver names to Unix socket endpoints");
  }
  const endpoints: Record<string, string> = {};
  for (const [driver, endpoint] of Object.entries(parsed)) {
    if (driver.trim() === "" || typeof endpoint !== "string" || endpoint.trim() === "") {
      throw new Error("KUBERNETES_CSI_CONTROLLER_ENDPOINTS values must be non-empty Unix socket endpoints keyed by driver name");
    }
    endpoints[driver] = endpoint;
  }
  return endpoints;
}
