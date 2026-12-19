import { isDeepStrictEqual } from "node:util";
import { record, records } from "../api/json.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore, StoreChange } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { reconcileFlexVolumeResize } from "./flex-volume-resize.js";
import { podVolumeClaimName, ephemeralClaimIsForPod } from "../storage/ephemeral-volume.js";
import {
  flexDriverDirectory, FlexVolumeDrivers, flexUniqueName, flexVolumeOptions, type FlexVolumeSpec,
} from "../storage/flex-volume.js";

interface DesiredFlexVolume {
  spec: FlexVolumeSpec;
  node: string;
  multiAttach: boolean;
}

interface AttachedFlexVolume {
  name: string;
  devicePath: string;
}

interface PendingDetach {
  node: string;
  attachment: AttachedFlexVolume;
  driver: string;
  volume: string;
}

function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function attachments(node: KubernetesObject): AttachedFlexVolume[] {
  return records(node.status?.volumesAttached).flatMap((entry) =>
    typeof entry.name === "string" ? [{ name: entry.name, devicePath: stringValue(entry.devicePath) ?? "" }] : []);
}

function splitName(name: string): { driver: string; volume: string } | undefined {
  const separator = name.lastIndexOf("/");
  if (separator < 1) return undefined;
  const driver = name.slice(0, separator), volume = name.slice(separator + 1);
  if (!/^[a-z0-9][a-z0-9.-]*$/.test(volume)) return undefined;
  try { flexDriverDirectory(driver); } catch { return undefined; }
  return { driver, volume };
}

function terminated(pod: KubernetesObject): boolean {
  const status = record(pod.status) ?? {};
  if (status.phase === "Succeeded" || status.phase === "Failed") return true;
  if (pod.metadata.deletionTimestamp === undefined) return false;
  return ["initContainerStatuses", "containerStatuses", "ephemeralContainerStatuses"].every((key) =>
    records(status[key]).every((container) => {
      const state = record(container.state);
      return record(state?.terminated) !== undefined || record(state?.waiting) !== undefined;
    }));
}

function nodeHealthy(node: KubernetesObject): boolean {
  return records(node.status?.conditions).some((condition) => condition.type === "Ready" && condition.status === "True");
}

function outOfService(node: KubernetesObject): boolean {
  return records(node.spec?.taints).some((taint) =>
    taint.key === "node.kubernetes.io/out-of-service" && taint.effect === "NoExecute");
}

export class FlexVolumeController {
  private readonly drivers: FlexVolumeDrivers;
  private readonly onError: (error: unknown) => void;
  private readonly detachSince = new Map<string, number>();
  private readonly lastAttachmentCheck = new Map<string, number>();
  private readonly pendingDetach = new Map<string, PendingDetach>();
  private readonly managedDrivers = new Set<string>();
  private active = false;
  private dirty = false;
  private processing?: Promise<void>;

  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry, options: {
    drivers?: FlexVolumeDrivers; onError?: (error: unknown) => void; now?: () => number;
  } = {}) {
    this.drivers = options.drivers ?? new FlexVolumeDrivers();
    this.onError = options.onError ?? ((error) => console.error("FlexVolume controller", error));
    this.now = options.now ?? Date.now;
  }

  private readonly now: () => number;

  async run(signal: AbortSignal): Promise<void> {
    const resources = [
      this.registry.getByPlural("pods"), this.registry.getByPlural("persistentvolumeclaims"),
      this.registry.getByPlural("persistentvolumes"), this.registry.getByPlural("nodes"),
      this.registry.getByPlural("storageclasses", "storage.k8s.io", "v1"),
    ];
    if (resources.some((resource) => resource === undefined)) return;
    const resync = setInterval(() => { if (this.active || this.pendingDetach.size > 0) this.request(signal); }, 30_000);
    resync.unref();
    try {
      this.request(signal);
      await Promise.all(resources.map(async (resource) => {
        if (resource === undefined) return;
        await runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
          onInitial: (changes) => { for (const change of changes) this.changed(resource.plural, change, signal); },
          onChange: (change) => this.changed(resource.plural, change, signal),
          onReconnect: () => this.request(signal), onError: this.onError,
        });
      }));
    } finally {
      clearInterval(resync);
      await this.processing;
    }
  }

  private changed(resource: string, change: StoreChange, signal: AbortSignal): void {
    const object = change.object, previous = change.previous;
    const isFlex = (value: KubernetesObject | undefined): boolean =>
      record(value?.spec?.flexVolume) !== undefined || records(value?.spec?.volumes).some((volume) => record(volume.flexVolume) !== undefined);
    if (!this.active && !isFlex(object) && !isFlex(previous) && this.pendingDetach.size === 0) return;
    if (resource === "nodes") {
      if (change.type === "DELETED") {
        for (const attachment of attachments(object)) {
          const split = splitName(attachment.name);
          if (split !== undefined && this.managedDrivers.has(split.driver) && object.metadata.name !== undefined) {
            const key = object.metadata.name + "\0" + attachment.name;
            this.pendingDetach.set(key, { node: object.metadata.name, attachment, ...split });
          }
        }
      } else if (change.type === "MODIFIED" &&
        isDeepStrictEqual(object.status?.volumesAttached, previous?.status?.volumesAttached) &&
        isDeepStrictEqual(object.status?.volumesInUse, previous?.status?.volumesInUse) &&
        nodeHealthy(object) === (previous === undefined ? false : nodeHealthy(previous)) &&
        outOfService(object) === (previous === undefined ? false : outOfService(previous))) return;
    }
    if (resource === "pods" && change.type === "MODIFIED" && previous !== undefined &&
      isDeepStrictEqual(object.spec?.volumes, previous.spec?.volumes) && object.spec?.nodeName === previous.spec?.nodeName &&
      terminated(object) === terminated(previous)) return;
    if (resource === "persistentvolumeclaims" && change.type === "MODIFIED" &&
      object.spec?.volumeName === previous?.spec?.volumeName &&
      isDeepStrictEqual(object.spec?.resources, previous?.spec?.resources)) return;
    this.request(signal);
  }

  private request(signal: AbortSignal): void {
    if (signal.aborted) return;
    this.dirty = true;
    if (this.processing !== undefined) return;
    this.processing = (async () => {
      while (this.dirty && !signal.aborted) {
        this.dirty = false;
        try { await this.reconcile(signal); } catch (error) { if (!signal.aborted) this.onError(error); }
      }
    })().finally(() => {
      this.processing = undefined;
      if (this.dirty && !signal.aborted) this.request(signal);
    });
  }

  async reconcile(signal: AbortSignal): Promise<void> {
    const pods = this.registry.getByPlural("pods"), claims = this.registry.getByPlural("persistentvolumeclaims");
    const volumes = this.registry.getByPlural("persistentvolumes"), nodes = this.registry.getByPlural("nodes");
    const classes = this.registry.getByPlural("storageclasses", "storage.k8s.io", "v1");
    if (pods === undefined || claims === undefined || volumes === undefined || nodes === undefined) return;
    const [podList, claimList, volumeList, nodeList] = await Promise.all([
      this.store.list(pods), this.store.list(claims), this.store.list(volumes), this.store.list(nodes),
    ]);
    const byVolume = new Map(volumeList.items.map((volume) => [volume.metadata.name, volume]));
    const byClaim = new Map(claimList.items.map((claim) => [claim.metadata.namespace + "/" + claim.metadata.name, claim]));
    const byNode = new Map(nodeList.items.map((node) => [node.metadata.name, node]));
    this.active = volumeList.items.some((volume) => record(volume.spec?.flexVolume) !== undefined) ||
      podList.items.some((pod) => records(pod.spec?.volumes).some((volume) => record(volume.flexVolume) !== undefined));
    for (const node of nodeList.items) {
      for (const attachment of attachments(node)) {
        const split = splitName(attachment.name);
        if (split === undefined || this.managedDrivers.has(split.driver)) continue;
        try {
          const driver = await this.drivers.get(split.driver);
          if ((await driver.initialize(signal)).attach) this.managedDrivers.add(split.driver);
        } catch { /* Other volume plugins can also report attachments. */ }
      }
    }
    this.active ||= this.managedDrivers.size > 0;
    if (classes !== undefined) {
      for (const claim of claimList.items) {
        if (signal.aborted) return;
        const volumeName = stringValue(claim.spec?.volumeName);
        const volume = volumeName === undefined ? undefined : byVolume.get(volumeName);
        if (volume === undefined || record(volume.spec?.flexVolume) === undefined) continue;
        try { await reconcileFlexVolumeResize({ store: this.store, claims, volumes, classes, claim, volume, drivers: this.drivers, signal }); }
        catch (error) { if (!signal.aborted) this.onError(error); }
      }
    }
    const desired = new Map<string, DesiredFlexVolume>();
    for (const pod of podList.items) {
      const node = stringValue(pod.spec?.nodeName), namespace = pod.metadata.namespace;
      if (node === undefined || namespace === undefined || !byNode.has(node) || terminated(pod)) continue;
      for (const volume of records(pod.spec?.volumes)) {
        let source = record(volume.flexVolume);
        let name = stringValue(volume.name);
        let multiAttach = true;
        const claimName = podVolumeClaimName(pod, volume);
        if (claimName !== undefined) {
          const claim = byClaim.get(namespace + "/" + claimName);
          if (claim === undefined || (record(volume.ephemeral) !== undefined && !ephemeralClaimIsForPod(claim, pod))) continue;
          const pvName = stringValue(claim.spec?.volumeName);
          const pv = pvName === undefined ? undefined : byVolume.get(pvName);
          if (pv === undefined) continue;
          source = record(pv.spec?.flexVolume);
          name = pvName;
          const modes = Array.isArray(pv.spec?.accessModes) ? pv.spec.accessModes : [];
          multiAttach = modes.length === 0 || modes.includes("ReadWriteMany") || modes.includes("ReadOnlyMany");
        }
        const driver = stringValue(source?.driver);
        if (source === undefined || driver === undefined || name === undefined) continue;
        try {
          const plugin = await this.drivers.get(driver);
          if (!(await plugin.initialize(signal)).attach) continue;
          this.managedDrivers.add(driver);
          const spec = { driver, name, source, readOnly: source.readOnly === true || record(volume.persistentVolumeClaim)?.readOnly === true };
          const unique = flexUniqueName(driver, name);
          desired.set(node + "\0" + unique, { spec, node, multiAttach });
        } catch (error) {
          if (!signal.aborted && !(error instanceof Error && error.message.endsWith("is not installed"))) this.onError(error);
        }
      }
    }

    for (const [key, pending] of this.pendingDetach) {
      if (signal.aborted) return;
      try {
        const plugin = await this.drivers.get(pending.driver);
        await plugin.initialize(signal);
        await plugin.call("detach", [pending.volume, pending.node], signal);
        this.pendingDetach.delete(key);
      } catch (error) { if (!signal.aborted) this.onError(error); }
    }

    for (const [key, wanted] of [...desired].sort(([a], [b]) => a.localeCompare(b))) {
      if (signal.aborted) return;
      if (this.pendingDetach.has(key)) continue;
      let node = byNode.get(wanted.node);
      if (node === undefined) continue;
      const unique = flexUniqueName(wanted.spec.driver, wanted.spec.name);
      this.detachSince.delete(key);
      if (attachments(node).some((entry) => entry.name === unique)) {
        if (this.now() - (this.lastAttachmentCheck.get(key) ?? -Infinity) < 60_000) continue;
        try {
          const plugin = await this.drivers.get(wanted.spec.driver);
          const status = await plugin.call("isattached", [JSON.stringify(flexVolumeOptions(wanted.spec)), wanted.node], signal);
          this.lastAttachmentCheck.set(key, this.now());
          if (status === undefined || status.attached === true) continue;
          const next = attachments(node).filter((entry) => entry.name !== unique);
          node = await this.store.update(nodes, { ...node, status: { ...node.status, volumesAttached: next } }, node.metadata.resourceVersion);
          byNode.set(wanted.node, node);
        } catch (error) { if (!signal.aborted) this.onError(error); continue; }
      }
      if (!wanted.multiAttach && [...byNode.values()].some((other) =>
        other.metadata.name !== wanted.node && attachments(other).some((entry) => entry.name === unique))) continue;
      try {
        const plugin = await this.drivers.get(wanted.spec.driver);
        await plugin.volumeName(wanted.spec, signal);
        const status = await plugin.call("attach", [JSON.stringify(flexVolumeOptions(wanted.spec)), wanted.node], signal);
        const next = [...attachments(node), { name: unique, devicePath: status?.device ?? "" }];
        node = await this.store.update(nodes, { ...node, status: { ...node.status, volumesAttached: next } }, node.metadata.resourceVersion);
        byNode.set(wanted.node, node);
        this.lastAttachmentCheck.delete(key);
      } catch (error) { if (!signal.aborted) this.onError(error); }
    }

    for (const [nodeName, original] of byNode) {
      if (nodeName === undefined) continue;
      let node = original;
      for (const attachment of attachments(original)) {
        if (signal.aborted) return;
        const key = nodeName + "\0" + attachment.name;
        if (desired.has(key)) { this.detachSince.delete(key); continue; }
        const split = splitName(attachment.name);
        if (split === undefined || !this.managedDrivers.has(split.driver)) continue;
        let plugin;
        try {
          plugin = await this.drivers.get(split.driver);
          if (!(await plugin.initialize(signal)).attach) continue;
        } catch { continue; }
        const inUse = Array.isArray(node.status?.volumesInUse) && node.status.volumesInUse.includes(attachment.name);
        const since = this.detachSince.get(key) ?? this.now();
        this.detachSince.set(key, since);
        if (inUse && !outOfService(node) && (nodeHealthy(node) || this.now() - since < 360_000)) continue;
        try {
          const next = attachments(node).filter((entry) => entry.name !== attachment.name);
          node = await this.store.update(nodes, { ...node, status: { ...node.status, volumesAttached: next } }, node.metadata.resourceVersion);
          byNode.set(nodeName, node);
          this.pendingDetach.set(key, { node: nodeName, attachment, ...split });
          this.detachSince.delete(key);
          await plugin.call("detach", [split.volume, nodeName], signal);
          this.pendingDetach.delete(key);
        } catch (error) { if (!signal.aborted) this.onError(error); }
      }
    }
  }
}
