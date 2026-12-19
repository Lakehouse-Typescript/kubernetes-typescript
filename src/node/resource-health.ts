export interface ResourceHealth {
  resourceID: string;
  health: "Healthy" | "Unhealthy" | "Unknown";
  message?: string;
}

export interface ResourceStatus {
  name: string;
  resources: ResourceHealth[];
}
