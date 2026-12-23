import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";

type JsonRecord = Record<string, unknown>;

/** The kubelet's HashContainer: FNV-1a over the way Go prints the bytes of the container's image and name. */
export function containerHash(name: string, image: string): string {
  const text = `([]uint8)[${[...Buffer.from(JSON.stringify({ image, name }))].join(" ")}]`;
  let hash = 2_166_136_261;
  for (const byte of Buffer.from(text)) hash = Math.imul(hash ^ byte, 16_777_619) >>> 0;
  return hash.toString(16);
}

/**
 * The annotations the kubelet gives a CRI container. Those of the Pod must stay out: runtimes act on container
 * annotations, and containerd injects the host devices that a `cdi.k8s.io/` annotation names.
 */
export function containerAnnotations(
  pod: KubernetesObject,
  container: JsonRecord,
  restartCount: number,
  deviceAnnotations: Readonly<Record<string, string>> = {},
): Record<string, string> {
  const text = (value: unknown): string => typeof value === "string" ? value : "";
  const deletionGracePeriod = pod.metadata.deletionGracePeriodSeconds;
  const terminationGracePeriod = record(pod.spec)?.terminationGracePeriodSeconds;
  const preStop = record(container.lifecycle)?.preStop;
  const ports = Array.isArray(container.ports) ? container.ports : [];
  return {
    ...deviceAnnotations,
    "io.kubernetes.container.hash": containerHash(text(container.name), text(container.image)),
    "io.kubernetes.container.restartCount": String(restartCount),
    "io.kubernetes.container.terminationMessagePath": text(container.terminationMessagePath),
    "io.kubernetes.container.terminationMessagePolicy": text(container.terminationMessagePolicy),
    ...(deletionGracePeriod == null ? {} : { "io.kubernetes.pod.deletionGracePeriod": String(deletionGracePeriod) }),
    ...(terminationGracePeriod == null ? {} : { "io.kubernetes.pod.terminationGracePeriod": String(terminationGracePeriod) }),
    ...(preStop == null ? {} : { "io.kubernetes.container.preStopHandler": JSON.stringify(preStop) }),
    ...(ports.length === 0 ? {} : { "io.kubernetes.container.ports": JSON.stringify(ports) }),
  };
}
