import { status as grpcStatus } from "@grpc/grpc-js";
import { setTimeout as delay } from "node:timers/promises";
import type { PodQosClass } from "../api/pod-qos.js";
import type { CriV1Client } from "../runtime/cri-client.js";

export type CgroupDriver = "systemd" | "cgroupfs";

export function parseCgroupDriver(value: unknown, path: string): CgroupDriver | undefined {
  if (value === undefined || value === null || value === "") return undefined;
  if (value === "systemd" || value === "cgroupfs") return value;
  throw new Error(`${path} must be systemd or cgroupfs`);
}

export async function resolveCgroupDriver(cri: CriV1Client, fallback: CgroupDriver, signal: AbortSignal): Promise<CgroupDriver> {
  for (let attempt = 0; ; attempt++) {
    signal.throwIfAborted();
    try {
      const config = await cri.runtimeConfig({}, { signal });
      if (config.linux === null || config.linux === undefined) return fallback;
      const driver = config.linux.cgroup_driver;
      if (driver === "SYSTEMD") return "systemd";
      if (driver === "CGROUPFS") return "cgroupfs";
      throw new Error(`CRI returned an unknown cgroup driver ${String(driver)}`);
    } catch (error) {
      if (error instanceof Error && "code" in error && error.code === grpcStatus.UNIMPLEMENTED) return fallback;
      if (signal.aborted || attempt >= 2) throw error;
      await delay(2_000, undefined, { signal });
    }
  }
}

export function podCgroupParent(driver: CgroupDriver, qos: PodQosClass, uid: string): string {
  if (!/^[A-Za-z0-9-]+$/.test(uid)) throw new Error("Pod UID is invalid for a cgroup name");
  const tier = qos === "Guaranteed" ? undefined : qos.toLowerCase();
  if (driver === "cgroupfs") return `/kubepods${tier === undefined ? "" : `/${tier}`}/pod${uid}`;
  const prefix = tier === undefined ? "kubepods" : `kubepods-${tier}`;
  return `/kubepods.slice${tier === undefined ? "" : `/kubepods-${tier}.slice`}/${prefix}-pod${uid.replaceAll("-", "_")}.slice`;
}
