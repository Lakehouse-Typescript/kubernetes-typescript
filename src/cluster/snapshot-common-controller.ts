import { getLabel } from "../api/label-selector-validation.js";
import { isDeepStrictEqual } from "node:util";
import { createHash } from "node:crypto";
import { ApiError } from "../api/errors.js";
import { volumeGroupSnapshotContentFinalizer as groupSnapshotContentFinalizer } from "../api/finalizers.js";
import { record, records } from "../api/json.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { allowsClaimReference } from "../storage/reference-grant.js";
import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";

const group = "snapshot.storage.k8s.io";
const groupSnapshotApiGroup = "groupsnapshot.storage.k8s.io";
const prefix = "snapshot.storage.kubernetes.io";
const sourceFinalizer = prefix + "/volumesnapshot-as-source-protection";
const boundFinalizer = prefix + "/volumesnapshot-bound-protection";
const contentFinalizer = prefix + "/volumesnapshotcontent-bound-protection";
const claimFinalizer = prefix + "/pvc-as-source-protection";
const beingDeleted = prefix + "/volumesnapshot-being-deleted";
const defaultClass = prefix + "/is-default-class";
const secretName = prefix + "/deletion-secret-name";
const secretNamespace = prefix + "/deletion-secret-namespace";
const groupSnapshotPrefix = "groupsnapshot.storage.kubernetes.io";
const groupSnapshotBoundFinalizer = groupSnapshotPrefix + "/volumegroupsnapshot-bound-protection";
const groupSnapshotBeingDeleted = groupSnapshotPrefix + "/volumegroupsnapshot-being-deleted";
const groupSnapshotDefaultClass = groupSnapshotPrefix + "/is-default-class";
const groupSnapshotSecretName = groupSnapshotPrefix + "/deletion-secret-name";
const groupSnapshotSecretNamespace = groupSnapshotPrefix + "/deletion-secret-namespace";
const groupSnapshotHandleAnnotation = "groupsnapshot.storage.k8s.io/volumeGroupSnapshotHandle";
const snapshotInGroupFinalizer = prefix + "/volumesnapshot-in-group-protection";
const groupSnapshotterSecretNameParameter = "csi.storage.k8s.io/group-snapshotter-secret-name";
const groupSnapshotterSecretNamespaceParameter = "csi.storage.k8s.io/group-snapshotter-secret-namespace";

function string(value: unknown): string | undefined {
  return typeof value === "string" && value !== "" ? value : undefined;
}

function strings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

function addFinalizer(object: KubernetesObject, finalizer: string): boolean {
  const existing = object.metadata.finalizers ?? [];
  if (existing.includes(finalizer) || object.metadata.deletionTimestamp !== undefined) return false;
  object.metadata.finalizers = [...existing, finalizer];
  return true;
}

function matchesRef(snapshot: KubernetesObject, content: KubernetesObject, allowUnbound = false): boolean {
  const ref = record(content.spec?.volumeSnapshotRef);
  return ref?.name === snapshot.metadata.name && ref?.namespace === snapshot.metadata.namespace &&
    string(snapshot.metadata.uid) !== undefined &&
    (ref?.uid === snapshot.metadata.uid || (allowUnbound && string(ref?.uid) === undefined));
}

function restoresSnapshot(claim: KubernetesObject, snapshot: KubernetesObject): boolean {
  if (claim.metadata.deletionTimestamp !== undefined || claim.status?.phase === "Bound" ||
    string(claim.spec?.volumeName) !== undefined) return false;
  const source = record(claim.spec?.dataSourceRef) ?? record(claim.spec?.dataSource);
  return source?.kind === "VolumeSnapshot" && source.apiGroup === group && source.name === snapshot.metadata.name &&
    (string(source.namespace) ?? claim.metadata.namespace) === snapshot.metadata.namespace;
}

function contentSecretAnnotations(snapshot: KubernetesObject, contentName: string, snapshotClass: KubernetesObject): Record<string, string> {
  const parameters = record(snapshotClass.parameters) ?? {};
  const name = string(parameters["csi.storage.k8s.io/snapshotter-secret-name"]);
  const namespace = string(parameters["csi.storage.k8s.io/snapshotter-secret-namespace"]);
  if (name === undefined && namespace === undefined) return {};
  if (name === undefined || namespace === undefined) throw new Error("VolumeSnapshotClass has an incomplete snapshotter Secret reference");
  const tokens: Record<string, string> = {
    "volumesnapshotcontent.name": contentName,
    "volumesnapshot.name": snapshot.metadata.name ?? "",
    "volumesnapshot.namespace": snapshot.metadata.namespace ?? "",
  };
  const resolve = (template: string): string => {
    const result = template.replace(/\$\{([^}]+)\}/g, (_match, token: string) => {
      if (!tokens[token]) throw new Error("VolumeSnapshotClass Secret reference contains an unknown token");
      return tokens[token];
    });
    if (!/^[a-z0-9](?:[-a-z0-9.]*[a-z0-9])?$/.test(result) || result.length > 253) {
      throw new Error("VolumeSnapshotClass Secret reference is invalid");
    }
    return result;
  };
  const resolvedNamespace = resolve(namespace);
  if (resolvedNamespace.length > 63 || resolvedNamespace.includes(".")) throw new Error("VolumeSnapshotClass Secret namespace is invalid");
  return { [secretName]: resolve(name), [secretNamespace]: resolvedNamespace };
}

function snapshotStatus(content: KubernetesObject, previous: Record<string, unknown>): Record<string, unknown> {
  const status = content.status ?? {};
  const next: Record<string, unknown> = { ...previous, boundVolumeSnapshotContentName: content.metadata.name, readyToUse: status.readyToUse === true };
  if (next.creationTime === undefined && status.creationTime !== undefined) {
    try {
      const nanos = BigInt(String(status.creationTime));
      const millis = Number(nanos / 1_000_000n);
      if (nanos > 0n && Number.isFinite(millis)) next.creationTime = new Date(millis).toISOString();
    } catch { /* Ignore an invalid timestamp reported by a driver. */ }
  }
  if (next.restoreSize === undefined && status.restoreSize !== undefined) {
    const size = String(status.restoreSize);
    if (/^\d+$/.test(size)) next.restoreSize = size;
  }
  if (record(status.error) !== undefined) next.error = status.error;
  else delete next.error;
  return next;
}

function labelsMatchSelector(labels: Record<string, string>, selector: unknown): boolean {
  const configured = record(selector);
  if (configured === undefined) return false;
  const matchLabels = record(configured.matchLabels) ?? {};
  if (Object.entries(matchLabels).some(([key, value]) => typeof value !== "string" || labels[key] !== value)) return false;
  const expressions = configured.matchExpressions;
  if (expressions !== undefined && !Array.isArray(expressions)) return false;
  return (Array.isArray(expressions) ? expressions : []).every((value) => {
    const expression = record(value);
    if (expression === undefined || typeof expression.key !== "string") return false;
    const actual = getLabel(labels, expression.key);
    const values = Array.isArray(expression.values)
      ? expression.values.filter((entry): entry is string => typeof entry === "string")
      : [];
    switch (expression.operator) {
      case "In": return actual !== undefined && values.includes(actual);
      case "NotIn": return actual === undefined || !values.includes(actual);
      case "Exists": return actual !== undefined;
      case "DoesNotExist": return actual === undefined;
      default: return false;
    }
  });
}

function stringLabels(object: KubernetesObject): Record<string, string> {
  return stringRecord(object.metadata.labels);
}

function stringRecord(value: unknown): Record<string, string> {
  const source = record(value) ?? {};
  return Object.fromEntries(Object.entries(source).flatMap(([key, entry]) =>
    typeof entry === "string" ? [[key, entry]] : []));
}

function groupSnapshotMemberName(prefix: "snapshot" | "snapcontent", uid: string, volumeHandle: string): string {
  const digest = createHash("sha256").update(uid + volumeHandle).digest("hex");
  return prefix + "-" + digest;
}

function groupSnapshotOwnerUid(snapshot: KubernetesObject, groupName: string): string | undefined {
  const owner = records(snapshot.metadata.ownerReferences).find((reference) =>
    reference.kind === "VolumeGroupSnapshot" && reference.name === groupName);
  return string(owner?.uid);
}

function nanosecondsToIso(value: unknown): string | undefined {
  try {
    const nanos = BigInt(String(value));
    if (nanos <= 0n) return undefined;
    const millis = Number(nanos / 1_000_000n);
    if (!Number.isFinite(millis)) return undefined;
    const date = new Date(millis);
    return Number.isNaN(date.getTime()) ? undefined : date.toISOString();
  } catch {
    return undefined;
  }
}

function isRace(error: unknown): boolean {
  return error instanceof ApiError && ["Conflict", "NotFound", "AlreadyExists"].includes(error.reason);
}

export class SnapshotCommonController {
  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly updateFinalizing: (resource: ResourceDefinition, object: KubernetesObject) => Promise<void>,
    private readonly groupSnapshotsEnabled = false,
  ) {}

  private resources(): ResourceDefinition[] | undefined {
    const resources = [
      this.registry.getByPlural("volumesnapshots", group),
      this.registry.getByPlural("volumesnapshotcontents", group),
      this.registry.getByPlural("volumesnapshotclasses", group),
      this.registry.getByPlural("persistentvolumeclaims"),
      this.registry.getByPlural("persistentvolumes"),
    ];
    const coreResources = resources.filter((resource): resource is ResourceDefinition => resource !== undefined);
    if (coreResources.length !== resources.length) return undefined;
    if (!this.groupSnapshotsEnabled) return coreResources;
    const groupResources = [
      this.registry.getByPlural("volumegroupsnapshots", groupSnapshotApiGroup, "v1beta2"),
      this.registry.getByPlural("volumegroupsnapshotcontents", groupSnapshotApiGroup, "v1beta2"),
      this.registry.getByPlural("volumegroupsnapshotclasses", groupSnapshotApiGroup, "v1beta2"),
    ];
    const availableGroupResources = groupResources.filter((resource): resource is ResourceDefinition => resource !== undefined);
    return availableGroupResources.length === groupResources.length
      ? [...coreResources, ...availableGroupResources]
      : coreResources;
  }

  async run(signal: AbortSignal): Promise<void> {
    const onError = (error: unknown): void => {
      if (!isRace(error)) console.error("snapshot reconciliation failed", error);
    };
    while (!signal.aborted) {
      const resources = this.resources();
      if (resources === undefined) {
        await waitForAbort(signal, 1_000);
        continue;
      }
      const watchAbort = new AbortController();
      const abortWatches = (): void => watchAbort.abort();
      signal.addEventListener("abort", abortWatches, { once: true });
      if (signal.aborted) watchAbort.abort();
      let dirty = false;
      let processing: Promise<void> | undefined;
      const request = (): void => {
        dirty = true;
        if (processing !== undefined || watchAbort.signal.aborted) return;
        processing = (async () => {
          while (dirty && !watchAbort.signal.aborted) {
            dirty = false;
            try { await this.reconcile(); } catch (error) { onError(error); }
          }
        })().finally(() => { processing = undefined; if (dirty && !watchAbort.signal.aborted) request(); });
      };
      const watches = resources.map((resource) => runWatchLoop(this.store, { resource, includeInitialState: true }, watchAbort.signal, {
        onInitial: request, onChange: request, onReconnect: request, onError,
      }));
      try {
        request();
        while (!signal.aborted) {
          await waitForAbort(signal, 5_000);
          const current = this.resources();
          if (current === undefined || current.some((resource, index) => resource !== resources[index])) break;
          request();
        }
      } finally {
        watchAbort.abort();
        signal.removeEventListener("abort", abortWatches);
        await Promise.all(watches);
        await processing;
      }
    }
  }

  async reconcile(): Promise<void> {
    const resources = this.resources();
    if (resources === undefined) return;
    const [snapshots, contents, , claims, volumes] = resources as [
      ResourceDefinition, ResourceDefinition, ResourceDefinition, ResourceDefinition, ResourceDefinition,
      ...ResourceDefinition[],
    ];
    const [snapshotList, contentList, classList, claimList, volumeList] = await Promise.all(
      resources.map((resource) => this.store.list(resource)),
    );
    if (!snapshotList || !contentList || !classList || !claimList || !volumeList) return;
    const [groupSnapshots, groupContents, groupClasses] = resources.length === 8
      ? resources.slice(5) as [ResourceDefinition, ResourceDefinition, ResourceDefinition]
      : [undefined, undefined, undefined];
    const groupSnapshotList = groupSnapshots === undefined ? undefined : await this.store.list(groupSnapshots);
    const groupContentList = groupContents === undefined ? undefined : await this.store.list(groupContents);
    const groupClassList = groupClasses === undefined ? undefined : await this.store.list(groupClasses);
    // An object that cannot be written is reported after the pass, so it does not hold up the others.
    let failure: { error: unknown } | undefined;
    const attempt = async (operation: () => Promise<void>): Promise<void> => {
      try { await operation(); } catch (error) { if (!isRace(error)) failure ??= { error }; }
    };
    const deletingGroupSnapshots = new Map<string, string>();
    const activeGroupSnapshots = new Map<string, string>();
    if (groupSnapshots !== undefined && groupContents !== undefined && groupClasses !== undefined &&
      groupSnapshotList !== undefined && groupContentList !== undefined && groupClassList !== undefined) {
      for (const groupSnapshot of groupSnapshotList.items) {
        const key = (groupSnapshot.metadata.namespace ?? "") + "/" + (groupSnapshot.metadata.name ?? "");
        const uid = string(groupSnapshot.metadata.uid) ?? "";
        activeGroupSnapshots.set(key, uid);
        await attempt(async () => {
          try {
            if (await this.reconcileVolumeGroupSnapshot(groupSnapshot, groupSnapshots, groupContents,
              snapshots, contents, claims, groupClassList.items, groupContentList.items,
              claimList.items, volumeList.items)) {
              deletingGroupSnapshots.set(key, uid);
            }
          } catch (error) {
            if (error instanceof ApiError) throw error;
            await this.setGroupSnapshotError(groupSnapshots, groupSnapshot,
              error instanceof Error ? error.message : String(error));
          }
        });
      }
      for (const content of groupContentList.items) {
        if (content.metadata.deletionTimestamp === undefined) continue;
        let currentContent = content;
        const ref = record(content.spec?.volumeGroupSnapshotRef);
        const parentExists = groupSnapshotList.items.some((groupSnapshot) =>
          groupSnapshot.metadata.namespace === ref?.namespace && groupSnapshot.metadata.name === ref?.name &&
          (string(ref?.uid) === undefined || groupSnapshot.metadata.uid === ref?.uid));
        if (parentExists) continue;
        const annotations = stringRecord(content.metadata.annotations);
        await attempt(async () => {
          if (annotations[groupSnapshotBeingDeleted] !== "yes") {
            const marked = structuredClone(currentContent);
            marked.metadata.annotations = { ...annotations, [groupSnapshotBeingDeleted]: "yes" };
            currentContent = await this.store.update(groupContents, marked, currentContent.metadata.resourceVersion);
          }
          if (currentContent.spec?.deletionPolicy === "Retain") {
            await this.removeFinalizers(groupContents, currentContent, [groupSnapshotContentFinalizer]);
          }
        });
      }
    }
    for (const content of contentList.items) {
      const source = record(content.spec?.source);
      if (string(record(content.spec?.volumeSnapshotRef)?.uid) === undefined ||
        (string(source?.volumeHandle) === undefined) === (string(source?.snapshotHandle) === undefined)) continue;
      const updated = structuredClone(content);
      if (addFinalizer(updated, contentFinalizer)) await attempt(async () => {
        await this.store.update(contents, updated, content.metadata.resourceVersion);
      });
    }
    for (const snapshot of snapshotList.items) await attempt(async () => {
      try {
        await this.reconcileSnapshot(snapshot, snapshots, contents, claims,
          classList.items, claimList.items, volumeList.items, activeGroupSnapshots, deletingGroupSnapshots);
      } catch (error) {
        if (error instanceof ApiError) throw error;
        await this.setError(snapshots, snapshot, error instanceof Error ? error.message : String(error));
      }
    });
    // Recheck live snapshots before releasing a source claim shared by several snapshots.
    const currentSnapshots = (await this.store.list(snapshots)).items;
    const currentGroupSnapshots = groupSnapshots === undefined ? [] : (await this.store.list(groupSnapshots)).items;
    const currentGroupContents = groupContents === undefined ? [] : (await this.store.list(groupContents)).items;
    const currentVolumes = (await this.store.list(volumes)).items;
    for (const claim of (await this.store.list(claims)).items) {
      if (!(claim.metadata.finalizers ?? []).includes(claimFinalizer)) continue;
      const claimVolumeName = string(claim.spec?.volumeName);
      const claimVolumeHandle = string(record(currentVolumes.find((volume) => volume.metadata.name === claimVolumeName)?.spec?.csi)?.volumeHandle);
      const inUse = currentSnapshots.some((snapshot) => snapshot.metadata.namespace === claim.metadata.namespace &&
        record(snapshot.spec?.source)?.persistentVolumeClaimName === claim.metadata.name &&
        snapshot.status?.readyToUse !== true) || currentGroupSnapshots.some((snapshot) =>
        snapshot.metadata.namespace === claim.metadata.namespace && snapshot.status?.readyToUse !== true &&
        (labelsMatchSelector(stringLabels(claim), record(snapshot.spec?.source)?.selector) ||
          (claimVolumeHandle !== undefined && currentGroupContents.some((content) =>
            content.metadata.name === snapshot.status?.boundVolumeGroupSnapshotContentName &&
            strings(record(content.spec?.source)?.volumeHandles).includes(claimVolumeHandle)))));
      if (!inUse) await attempt(() => this.removeFinalizers(claims, claim, [claimFinalizer]));
    }
    if (failure !== undefined) throw (failure as { error: unknown }).error;
  }

  private async reconcileVolumeGroupSnapshot(
    groupSnapshot: KubernetesObject,
    groupSnapshots: ResourceDefinition,
    groupContents: ResourceDefinition,
    snapshots: ResourceDefinition,
    contents: ResourceDefinition,
    claims: ResourceDefinition,
    classList: KubernetesObject[],
    contentList: KubernetesObject[],
    claimList: KubernetesObject[],
    volumeList: KubernetesObject[],
  ): Promise<boolean> {
    const name = string(groupSnapshot.metadata.name);
    const namespace = string(groupSnapshot.metadata.namespace);
    const uid = string(groupSnapshot.metadata.uid);
    if (name === undefined || namespace === undefined || uid === undefined) return false;
    if (groupSnapshot.metadata.deletionTimestamp !== undefined) {
      return this.deleteVolumeGroupSnapshot(groupSnapshot, groupSnapshots, groupContents, snapshots,
        contents, contentList, claimList);
    }

    const source = record(groupSnapshot.spec?.source) ?? {};
    const selector = record(source.selector);
    const staticContentName = string(source.volumeGroupSnapshotContentName);
    if ((selector === undefined) === (staticContentName === undefined)) {
      throw new Error("VolumeGroupSnapshot must specify exactly one of source.selector and source.volumeGroupSnapshotContentName");
    }

    const updatedSnapshot = structuredClone(groupSnapshot);
    if (addFinalizer(updatedSnapshot, groupSnapshotBoundFinalizer)) {
      groupSnapshot = await this.store.update(groupSnapshots, updatedSnapshot, groupSnapshot.metadata.resourceVersion);
    }

    const contentName = staticContentName ?? "groupsnapcontent-" + uid;
    let content = await this.store.get(groupContents, undefined, contentName);
    let driver: string | undefined;
    let selectedClass: KubernetesObject | undefined;
    let expectedVolumeHandles: string[] | undefined;
    if (staticContentName === undefined) {
      const existingSource = record(content?.spec?.source) ?? {};
      const contentVolumeHandles = Array.isArray(existingSource.volumeHandles)
        ? strings(existingSource.volumeHandles)
        : undefined;
      const selectedVolumes: KubernetesObject[] = [];
      if (content !== undefined) {
        if (contentVolumeHandles === undefined || record(existingSource.groupSnapshotHandles) !== undefined || contentVolumeHandles.length === 0) {
          throw new Error("VolumeGroupSnapshotContent does not match dynamic provisioning");
        }
        expectedVolumeHandles = contentVolumeHandles;
        driver = string(content.spec?.driver);
        for (const handle of contentVolumeHandles) {
          const matchingVolumes = volumeList.filter((volume) => record(volume.spec?.csi)?.driver === driver &&
            record(volume.spec?.csi)?.volumeHandle === handle);
          if (matchingVolumes.length > 1) throw new Error("Multiple PVs use a source volume handle in VolumeGroupSnapshotContent");
          const volume = matchingVolumes[0];
          if (volume === undefined) continue;
          selectedVolumes.push(volume);
          const claimRef = record(volume.spec?.claimRef);
          const claim = claimList.find((candidate) => candidate.metadata.namespace === namespace &&
            candidate.metadata.name === claimRef?.name &&
            (string(claimRef?.uid) === undefined || candidate.metadata.uid === claimRef?.uid));
          if (claim !== undefined) await this.protectGroupSnapshotSourceClaim(claims, claim);
        }
      } else {
        const selectedClaims = claimList.filter((claim) => claim.metadata.namespace === namespace &&
          labelsMatchSelector(stringLabels(claim), selector));
        if (selectedClaims.length === 0) throw new Error("VolumeGroupSnapshot selector does not match any PVCs");
        for (const claim of selectedClaims) {
          if (claim.status?.phase !== "Bound") throw new Error("VolumeGroupSnapshot source PVC " +
            (claim.metadata.name ?? "") + " is not bound to a PV");
          const volumeName = string(record(claim.spec)?.volumeName);
          const volume = volumeList.find((candidate) => candidate.metadata.name === volumeName);
          const claimRef = record(volume?.spec?.claimRef);
          if (volume === undefined || claimRef === undefined || claimRef.name !== claim.metadata.name || claimRef.namespace !== namespace ||
            (string(claimRef.uid) !== undefined && claimRef.uid !== claim.metadata.uid)) {
            throw new Error("VolumeGroupSnapshot source PVC is not bound to its PV");
          }
          const csi = record(volume.spec?.csi);
          const volumeDriver = string(csi?.driver);
          const volumeHandle = string(csi?.volumeHandle);
          if (volumeDriver === undefined || volumeHandle === undefined) {
            throw new Error("VolumeGroupSnapshot source PVs must use CSI");
          }
          if (driver !== undefined && driver !== volumeDriver) {
            throw new Error("VolumeGroupSnapshot source PVCs must use the same CSI driver");
          }
          driver = volumeDriver;
          selectedVolumes.push(volume);
          await this.protectGroupSnapshotSourceClaim(claims, claim);
        }
        if (driver === undefined) throw new Error("VolumeGroupSnapshot has no CSI source volumes");
        expectedVolumeHandles = selectedVolumes.map((volume) => string(record(volume.spec?.csi)?.volumeHandle) ?? "");
      }
      if (driver === undefined || driver === "") throw new Error("VolumeGroupSnapshot has no CSI source volumes");
      if (expectedVolumeHandles !== undefined && new Set(expectedVolumeHandles).size !== expectedVolumeHandles.length) {
        throw new Error("VolumeGroupSnapshot source contains duplicate CSI volume handles");
      }
      const contentClassName = string(content?.spec?.volumeGroupSnapshotClassName);
      const requestedClass = string(groupSnapshot.spec?.volumeGroupSnapshotClassName) ?? contentClassName;
      const matchingClasses = requestedClass === undefined
        ? classList.filter((entry) => entry.driver === driver && entry.metadata.annotations?.[groupSnapshotDefaultClass] === "true")
        : classList.filter((entry) => entry.metadata.name === requestedClass);
      selectedClass = matchingClasses[0];
      if (content === undefined && (matchingClasses.length !== 1 || selectedClass === undefined)) {
        throw new Error("A unique VolumeGroupSnapshotClass is required for CSI driver " + driver);
      }
      if (selectedClass !== undefined && (selectedClass.driver !== driver ||
        (selectedClass.deletionPolicy !== "Delete" && selectedClass.deletionPolicy !== "Retain"))) {
        throw new Error("VolumeGroupSnapshotClass driver or deletion policy is invalid");
      }
      const className = string(selectedClass?.metadata.name) ?? contentClassName;
      if (className === undefined || className === "") throw new Error("VolumeGroupSnapshotClass name is required");
      if (requestedClass === undefined && content === undefined) {
        const withClass = structuredClone(groupSnapshot);
        withClass.spec = { ...withClass.spec, volumeGroupSnapshotClassName: className };
        groupSnapshot = await this.store.update(groupSnapshots, withClass, groupSnapshot.metadata.resourceVersion);
      }
      if (content === undefined) {
        if (selectedClass === undefined) throw new Error("VolumeGroupSnapshotClass is required");
        const secretAnnotations = this.groupSnapshotSecretAnnotations(groupSnapshot, contentName, selectedClass);
        content = await this.store.create(groupContents, {
          apiVersion: groupSnapshotApiGroup + "/v1beta2",
          kind: "VolumeGroupSnapshotContent",
          metadata: {
            name: contentName,
            finalizers: [groupSnapshotContentFinalizer],
            ...(Object.keys(secretAnnotations.group).length > 0 ? { annotations: secretAnnotations.group } : {}),
          },
          spec: {
            volumeGroupSnapshotRef: { apiVersion: groupSnapshotApiGroup + "/v1beta2", kind: "VolumeGroupSnapshot",
              name, namespace, uid },
            source: { volumeHandles: expectedVolumeHandles },
            driver,
            deletionPolicy: selectedClass.deletionPolicy,
            volumeGroupSnapshotClassName: className,
          },
        });
      }
    } else if (content === undefined) {
      throw new Error("VolumeGroupSnapshotContent " + contentName + " was not found");
    }

    if (content === undefined) return false;
    if (content.metadata.deletionTimestamp !== undefined) throw new Error("VolumeGroupSnapshotContent is being deleted");
    const contentSpec = record(content.spec) ?? {};
    const contentRef = record(contentSpec.volumeGroupSnapshotRef) ?? {};
    if (contentRef.name !== name || contentRef.namespace !== namespace ||
      (string(contentRef.uid) !== undefined && contentRef.uid !== uid)) {
      throw new Error("VolumeGroupSnapshotContent is bound to a different VolumeGroupSnapshot");
    }
    const contentSource = record(contentSpec.source) ?? {};
    const volumeHandles = contentSource.volumeHandles;
    const groupHandles = record(contentSource.groupSnapshotHandles);
    if ((Array.isArray(volumeHandles) && groupHandles !== undefined) ||
      (!Array.isArray(volumeHandles) && groupHandles === undefined)) {
      throw new Error("VolumeGroupSnapshotContent must specify exactly one source");
    }
    if ((staticContentName === undefined && groupHandles !== undefined) ||
      (staticContentName !== undefined && groupHandles === undefined)) {
      throw new Error("VolumeGroupSnapshotContent source does not match dynamic or pre-provisioned binding");
    }
    if (expectedVolumeHandles !== undefined) {
      const actualVolumeHandles = strings(volumeHandles);
      const actualVolumeHandleSet = new Set(actualVolumeHandles);
      const actualClassName = string(content.spec?.volumeGroupSnapshotClassName);
      const requestedClassName = string(groupSnapshot.spec?.volumeGroupSnapshotClassName);
      const classMismatch = selectedClass === undefined
        ? actualClassName === undefined || actualClassName === "" ||
          requestedClassName !== undefined && requestedClassName !== actualClassName
        : actualClassName !== string(selectedClass.metadata.name) ||
          content.spec?.deletionPolicy !== selectedClass.deletionPolicy;
      if (content.spec?.driver !== driver || classMismatch ||
        actualVolumeHandles.length !== expectedVolumeHandles.length ||
        actualVolumeHandleSet.size !== expectedVolumeHandles.length ||
        expectedVolumeHandles.some((handle) => !actualVolumeHandles.includes(handle))) {
        throw new Error("VolumeGroupSnapshotContent does not match its VolumeGroupSnapshot source");
      }
    }
    const boundContent = structuredClone(content);
    boundContent.spec = {
      ...boundContent.spec,
      volumeGroupSnapshotRef: { ...contentRef, apiVersion: groupSnapshotApiGroup + "/v1beta2",
        kind: "VolumeGroupSnapshot", name, namespace, uid },
    };
    addFinalizer(boundContent, groupSnapshotContentFinalizer);
    if (!isDeepStrictEqual(boundContent, content)) {
      content = await this.store.update(groupContents, boundContent, content.metadata.resourceVersion);
    }
    driver = string(content.spec?.driver);
    if (driver === undefined || driver === "") throw new Error("VolumeGroupSnapshotContent driver is required");
    const info = records(content.status?.volumeSnapshotInfoList);
    const groupHandle = string(content.status?.volumeGroupSnapshotHandle);
    let membersReady = false;
    if (groupHandle !== undefined && info.length > 0) {
      membersReady = await this.materializeVolumeGroupSnapshotMembers(groupSnapshot, content, snapshots,
        contents, groupHandle, info, claimList, volumeList);
    }
    const statusReady = content.status?.readyToUse === true && membersReady;
    await this.updateVolumeGroupSnapshotStatus(groupSnapshots, groupSnapshot, content, statusReady);
    return false;
  }

  private async protectGroupSnapshotSourceClaim(
    resource: ResourceDefinition,
    claim: KubernetesObject,
  ): Promise<void> {
    const hasProtection = (claim.metadata.finalizers ?? []).includes(claimFinalizer);
    if (claim.metadata.deletionTimestamp !== undefined && !hasProtection) {
      throw new Error("VolumeGroupSnapshot source PVC " + (claim.metadata.name ?? "") + " is being deleted");
    }
    const protectedClaim = structuredClone(claim);
    if (addFinalizer(protectedClaim, claimFinalizer)) {
      await this.store.update(resource, protectedClaim, claim.metadata.resourceVersion);
    }
  }

  private groupSnapshotSecretAnnotations(
    groupSnapshot: KubernetesObject,
    contentName: string,
    snapshotClass: KubernetesObject,
  ): { group: Record<string, string>; member: Record<string, string> } {
    const parameters = record(snapshotClass.parameters) ?? {};
    const nameTemplate = string(parameters[groupSnapshotterSecretNameParameter]);
    const namespaceTemplate = string(parameters[groupSnapshotterSecretNamespaceParameter]);
    if (nameTemplate === undefined && namespaceTemplate === undefined) return { group: {}, member: {} };
    if (nameTemplate === undefined || namespaceTemplate === undefined) {
      throw new Error("VolumeGroupSnapshotClass has an incomplete group snapshotter Secret reference");
    }
    const tokens: Record<string, string> = {
      "volumegroupsnapshotcontent.name": contentName,
      "volumegroupsnapshot.name": groupSnapshot.metadata.name ?? "",
      "volumegroupsnapshot.namespace": groupSnapshot.metadata.namespace ?? "",
    };
    const resolve = (template: string): string => template.replace(/\$\{([^}]+)\}/g, (_match, token: string) => {
      const value = tokens[token];
      if (value === undefined || value === "") throw new Error("VolumeGroupSnapshotClass Secret template contains an unresolved token ${" + token + "}");
      return value;
    });
    const name = resolve(nameTemplate);
    const namespace = resolve(namespaceTemplate);
    if (!/^[a-z0-9](?:[-a-z0-9.]*[a-z0-9])?$/.test(name) || name.length > 253 ||
      !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(namespace) || namespace.length > 63) {
      throw new Error("VolumeGroupSnapshotClass Secret reference is invalid");
    }
    return {
      group: { [groupSnapshotSecretName]: name, [groupSnapshotSecretNamespace]: namespace },
      member: { [secretName]: name, [secretNamespace]: namespace },
    };
  }

  private async materializeVolumeGroupSnapshotMembers(
    groupSnapshot: KubernetesObject,
    groupContent: KubernetesObject,
    snapshots: ResourceDefinition,
    contents: ResourceDefinition,
    groupHandle: string,
    info: Record<string, unknown>[],
    claimList: KubernetesObject[],
    volumeList: KubernetesObject[],
  ): Promise<boolean> {
    const namespace = string(groupSnapshot.metadata.namespace) ?? "";
    const groupName = string(groupSnapshot.metadata.name) ?? "";
    const groupUid = string(groupSnapshot.metadata.uid) ?? "";
    const driver = string(groupContent.spec?.driver) ?? "";
    const deletionPolicy = string(groupContent.spec?.deletionPolicy) ?? "Retain";
    const isPreProvisionedGroupSnapshot = record(groupContent.spec?.source)?.groupSnapshotHandles !== undefined;
    const creationTimeNs = info.map((entry) => typeof entry.creationTime === "number" || typeof entry.creationTime === "string"
      ? String(entry.creationTime) : undefined);
    const groupAnnotations = record(groupContent.metadata.annotations) ?? {};
    const secretNameValue = string(groupAnnotations[groupSnapshotSecretName]);
    const secretNamespaceValue = string(groupAnnotations[groupSnapshotSecretNamespace]);
    const memberSecretAnnotations = secretNameValue !== undefined && secretNamespaceValue !== undefined
      ? { [secretName]: secretNameValue, [secretNamespace]: secretNamespaceValue }
      : {};
    const allReady = info.every((entry) => entry.readyToUse === true);
    const seenVolumeHandles = new Set<string>();
    for (const [index, member] of info.entries()) {
      const volumeHandle = string(member.volumeHandle);
      const snapshotHandle = string(member.snapshotHandle);
      if (volumeHandle === undefined || snapshotHandle === undefined) {
        throw new Error("VolumeGroupSnapshotContent contains a member without volume and snapshot handles");
      }
      if (seenVolumeHandles.has(volumeHandle)) {
        throw new Error("VolumeGroupSnapshotContent contains duplicate source volume handles");
      }
      seenVolumeHandles.add(volumeHandle);
      const memberVolume = volumeList.find((volume) => record(volume.spec?.csi)?.driver === driver &&
        record(volume.spec?.csi)?.volumeHandle === volumeHandle);
      const claimRef = record(memberVolume?.spec?.claimRef);
      const sourceClaim = claimList.find((claim) => claim.metadata.namespace === namespace &&
        claim.metadata.name === claimRef?.name &&
        (string(claimRef?.uid) === undefined || claim.metadata.uid === claimRef?.uid));
      const sourceClaimName = string(sourceClaim?.metadata.name);
      const sourceVolumeMode = string(memberVolume?.spec?.volumeMode);
      const snapshotName = groupSnapshotMemberName("snapshot", groupUid, volumeHandle);
      const contentName = groupSnapshotMemberName("snapcontent", groupUid, volumeHandle);
      const memberSnapshotSource: Record<string, string> = {};
      if (isPreProvisionedGroupSnapshot) {
        memberSnapshotSource.volumeSnapshotContentName = contentName;
      } else if (sourceClaimName !== undefined) {
        memberSnapshotSource.persistentVolumeClaimName = sourceClaimName;
      } else {
        throw new Error("VolumeGroupSnapshot source PVC was not found for volume handle " + volumeHandle);
      }
      const snapshotCreationTime = nanosecondsToIso(creationTimeNs[index]);
      const volumeSnapshotContent = {
        apiVersion: group + "/v1", kind: "VolumeSnapshotContent",
        metadata: { name: contentName, annotations: {
          [groupSnapshotHandleAnnotation]: groupHandle,
          ...memberSecretAnnotations,
        } },
        spec: {
          volumeSnapshotRef: { apiVersion: group + "/v1", kind: "VolumeSnapshot", name: snapshotName, namespace },
          driver,
          deletionPolicy,
          source: isPreProvisionedGroupSnapshot ? { snapshotHandle } : { volumeHandle },
          ...(sourceVolumeMode === undefined ? {} : { sourceVolumeMode }),
        },
        status: {
          snapshotHandle,
          volumeGroupSnapshotHandle: groupHandle,
          readyToUse: member.readyToUse === true,
          ...(creationTimeNs[index] === undefined ? {} : { creationTime: creationTimeNs[index] }),
          ...(member.restoreSize === undefined ? {} : { restoreSize: member.restoreSize }),
        },
      } satisfies KubernetesObject;
      let currentContent = await this.store.get(contents, undefined, contentName);
      if (currentContent === undefined) {
        try { currentContent = await this.store.create(contents, volumeSnapshotContent); }
        catch (error) {
          if (!(error instanceof ApiError && error.reason === "AlreadyExists")) throw error;
          currentContent = await this.store.get(contents, undefined, contentName);
        }
      }
      const currentSource = record(currentContent?.spec?.source);
      const sourceMismatch = isPreProvisionedGroupSnapshot
        ? currentSource?.snapshotHandle !== snapshotHandle
        : currentSource?.volumeHandle !== volumeHandle;
      if (currentContent === undefined || sourceMismatch ||
        record(currentContent.spec?.volumeSnapshotRef)?.name !== snapshotName ||
        string(record(currentContent.metadata.annotations)?.[groupSnapshotHandleAnnotation]) !== groupHandle) {
        throw new Error("Group snapshot member VolumeSnapshotContent name is already in use");
      }
      const desiredContent = structuredClone(currentContent);
      desiredContent.metadata.annotations = { ...stringRecord(desiredContent.metadata.annotations), ...memberSecretAnnotations,
        [groupSnapshotHandleAnnotation]: groupHandle };
      desiredContent.spec = { ...desiredContent.spec, ...volumeSnapshotContent.spec,
        volumeSnapshotRef: { ...record(desiredContent.spec?.volumeSnapshotRef),
          ...volumeSnapshotContent.spec.volumeSnapshotRef } };
      desiredContent.status = volumeSnapshotContent.status;
      addFinalizer(desiredContent, contentFinalizer);
      if (!isDeepStrictEqual(desiredContent, currentContent)) {
        currentContent = await this.store.update(contents, desiredContent, currentContent.metadata.resourceVersion);
      }

      const volumeSnapshot = {
        apiVersion: group + "/v1", kind: "VolumeSnapshot",
        metadata: {
          name: snapshotName,
          namespace,
          finalizers: [snapshotInGroupFinalizer],
          ownerReferences: [{ apiVersion: groupSnapshotApiGroup + "/v1beta2", kind: "VolumeGroupSnapshot",
            name: groupName, uid: groupUid, controller: true, blockOwnerDeletion: true }],
        },
        spec: { source: memberSnapshotSource },
        status: {
          boundVolumeSnapshotContentName: contentName,
          volumeGroupSnapshotName: groupName,
          readyToUse: member.readyToUse === true,
          ...(snapshotCreationTime === undefined ? {} : { creationTime: snapshotCreationTime }),
          ...(member.restoreSize === undefined ? {} : { restoreSize: String(member.restoreSize) }),
        },
      } satisfies KubernetesObject;
      let currentSnapshot = await this.store.get(snapshots, namespace, snapshotName);
      if (currentSnapshot === undefined) {
        try { currentSnapshot = await this.store.create(snapshots, volumeSnapshot); }
        catch (error) {
          if (!(error instanceof ApiError && error.reason === "AlreadyExists")) throw error;
          currentSnapshot = await this.store.get(snapshots, namespace, snapshotName);
        }
      }
      const existingOwnerReferences = records(currentSnapshot?.metadata.ownerReferences);
      const isOwnedByGroup = existingOwnerReferences.some((owner) => owner.kind === "VolumeGroupSnapshot" &&
        owner.name === groupName && owner.uid === groupUid);
      if (currentSnapshot === undefined || !isOwnedByGroup) {
        throw new Error("Group snapshot member VolumeSnapshot name is already in use");
      }
      const currentSnapshotUid = string(currentSnapshot.metadata.uid);
      if (currentSnapshotUid === undefined) throw new Error("Group snapshot member VolumeSnapshot has no UID");
      const boundContent = structuredClone(currentContent);
      boundContent.spec = { ...boundContent.spec, volumeSnapshotRef: {
        ...record(boundContent.spec?.volumeSnapshotRef), uid: currentSnapshotUid,
      } };
      if (!isDeepStrictEqual(boundContent, currentContent)) {
        await this.store.update(contents, boundContent, currentContent.metadata.resourceVersion);
      }
      const desiredSnapshot = structuredClone(currentSnapshot);
      desiredSnapshot.metadata.finalizers = [...new Set([...(desiredSnapshot.metadata.finalizers ?? []), snapshotInGroupFinalizer])];
      desiredSnapshot.metadata.ownerReferences = volumeSnapshot.metadata.ownerReferences;
      desiredSnapshot.spec = volumeSnapshot.spec;
      desiredSnapshot.status = { ...record(desiredSnapshot.status), ...volumeSnapshot.status };
      if (!isDeepStrictEqual(desiredSnapshot, currentSnapshot)) {
        await this.store.update(snapshots, desiredSnapshot, currentSnapshot.metadata.resourceVersion);
      }
    }
    return allReady;
  }

  private async updateVolumeGroupSnapshotStatus(
    resource: ResourceDefinition,
    groupSnapshot: KubernetesObject,
    content: KubernetesObject,
    readyToUse: boolean,
  ): Promise<void> {
    const name = string(groupSnapshot.metadata.name);
    const namespace = string(groupSnapshot.metadata.namespace);
    if (name === undefined || namespace === undefined) return;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== groupSnapshot.metadata.uid || current.metadata.deletionTimestamp !== undefined) return;
    const previous = record(current.status) ?? {};
    const contentStatus = record(content.status) ?? {};
    const nextStatus: Record<string, unknown> = {
      ...previous,
      boundVolumeGroupSnapshotContentName: content.metadata.name,
      readyToUse,
    };
    const creationTime = string(contentStatus.creationTime);
    if (creationTime !== undefined) nextStatus.creationTime = creationTime;
    const error = record(contentStatus.error);
    if (error !== undefined) nextStatus.error = error;
    else delete nextStatus.error;
    const next = structuredClone(current);
    next.status = nextStatus;
    if (!isDeepStrictEqual(next, current)) await this.store.update(resource, next, current.metadata.resourceVersion);
  }

  private async setGroupSnapshotError(resource: ResourceDefinition, groupSnapshot: KubernetesObject, message: string): Promise<void> {
    const name = string(groupSnapshot.metadata.name);
    const namespace = string(groupSnapshot.metadata.namespace);
    if (name === undefined || namespace === undefined) return;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== groupSnapshot.metadata.uid || current.metadata.deletionTimestamp !== undefined) return;
    const error = record(current.status?.error);
    if (error?.message === message && current.status?.readyToUse === false) return;
    const next = structuredClone(current);
    next.status = { ...record(next.status), readyToUse: false,
      error: { time: new Date().toISOString(), message } };
    await this.store.update(resource, next, current.metadata.resourceVersion);
  }

  private async deleteVolumeGroupSnapshot(
    groupSnapshot: KubernetesObject,
    groupSnapshots: ResourceDefinition,
    groupContents: ResourceDefinition,
    snapshots: ResourceDefinition,
    contents: ResourceDefinition,
    contentList: KubernetesObject[],
    claimList: KubernetesObject[],
  ): Promise<boolean> {
    const name = string(groupSnapshot.metadata.name);
    const namespace = string(groupSnapshot.metadata.namespace);
    const uid = string(groupSnapshot.metadata.uid);
    if (name === undefined || namespace === undefined || uid === undefined) return true;
    const members = (await this.store.list(snapshots)).items.filter((snapshot) =>
      snapshot.metadata.namespace === namespace && snapshot.status?.volumeGroupSnapshotName === name &&
      groupSnapshotOwnerUid(snapshot, name) === uid);
    for (const member of members) {
      for (const claim of claimList) {
        const claimNamespace = string(claim.metadata.namespace);
        if (claimNamespace === undefined || !restoresSnapshot(claim, member)) continue;
        if (await allowsClaimReference(this.store, this.registry, claimNamespace, namespace,
          string(member.metadata.name) ?? "", group, "VolumeSnapshot")) return false;
      }
    }
    const staticContentName = string(record(groupSnapshot.spec?.source)?.volumeGroupSnapshotContentName);
    const contentName = string(groupSnapshot.status?.boundVolumeGroupSnapshotContentName) ??
      staticContentName ?? "groupsnapcontent-" + (string(groupSnapshot.metadata.uid) ?? "");
    let content = await this.store.get(groupContents, undefined, contentName) ??
      contentList.find((entry) => entry.metadata.name === contentName);
    if (content !== undefined) {
      const ref = record(content.spec?.volumeGroupSnapshotRef);
      if (ref?.name === name && ref.namespace === namespace &&
        (string(ref.uid) === undefined || ref.uid === groupSnapshot.metadata.uid)) {
        const marked = structuredClone(content);
        marked.metadata.annotations = { ...stringRecord(marked.metadata.annotations), [groupSnapshotBeingDeleted]: "yes" };
        addFinalizer(marked, groupSnapshotContentFinalizer);
        if (!isDeepStrictEqual(marked, content)) content = await this.store.update(groupContents, marked, content.metadata.resourceVersion);
        if (content.spec?.deletionPolicy === "Delete") {
          if (content.metadata.deletionTimestamp === undefined) {
            const deleting = structuredClone(content);
            deleting.metadata.deletionTimestamp = new Date().toISOString();
            deleting.metadata.deletionGracePeriodSeconds = 0;
            await this.store.update(groupContents, deleting, content.metadata.resourceVersion);
          }
        }
      }
    }
    for (const member of members) {
      if (member.metadata.deletionTimestamp !== undefined) continue;
      const deleting = structuredClone(member);
      deleting.metadata.deletionTimestamp = new Date().toISOString();
      deleting.metadata.deletionGracePeriodSeconds = 0;
      await this.store.update(snapshots, deleting, member.metadata.resourceVersion);
    }
    const remainingMembers = (await this.store.list(snapshots)).items.some((snapshot) =>
      snapshot.metadata.namespace === namespace && snapshot.status?.volumeGroupSnapshotName === name &&
      groupSnapshotOwnerUid(snapshot, name) === uid);
    const retainedContent = await this.store.get(groupContents, undefined, contentName);
    const deletingContent = retainedContent?.spec?.deletionPolicy === "Delete" &&
      retainedContent.metadata.deletionTimestamp !== undefined;
    if (remainingMembers || deletingContent) return true;
    await this.removeFinalizers(groupSnapshots, groupSnapshot, [groupSnapshotBoundFinalizer]);
    return true;
  }

  private async reconcileSnapshot(
    snapshot: KubernetesObject, snapshots: ResourceDefinition, contents: ResourceDefinition,
    claims: ResourceDefinition,
    classList: KubernetesObject[], claimList: KubernetesObject[], volumeList: KubernetesObject[],
    activeGroupSnapshots: Map<string, string>,
    deletingGroupSnapshots: Map<string, string>,
  ): Promise<void> {
    const name = string(snapshot.metadata.name), namespace = string(snapshot.metadata.namespace), uid = string(snapshot.metadata.uid);
    if (name === undefined || namespace === undefined || uid === undefined) return;
    const source = record(snapshot.spec?.source);
    const claimName = string(source?.persistentVolumeClaimName);
    const staticName = string(source?.volumeSnapshotContentName);
    const boundContentName = snapshot.metadata.deletionTimestamp === undefined
      ? undefined : string(snapshot.status?.boundVolumeSnapshotContentName);
    const contentName = staticName ?? boundContentName ?? "snapcontent-" + uid;
    let content = await this.store.get(contents, undefined, contentName);
    if (snapshot.metadata.deletionTimestamp !== undefined) {
      const memberGroupName = string(snapshot.status?.volumeGroupSnapshotName);
      if (memberGroupName !== undefined) {
        const key = namespace + "/" + memberGroupName;
        const activeUid = activeGroupSnapshots.get(key);
        const deletingUid = deletingGroupSnapshots.get(key);
        const ownerUid = groupSnapshotOwnerUid(snapshot, memberGroupName);
        if (activeUid !== undefined && (ownerUid === undefined || ownerUid === activeUid) && deletingUid !== activeUid) return;
      }
      if (content !== undefined && matchesRef(snapshot, content)) {
        for (const claim of claimList) {
          const claimNamespace = string(claim.metadata.namespace);
          if (claimNamespace !== undefined && restoresSnapshot(claim, snapshot) &&
            await allowsClaimReference(this.store, this.registry, claimNamespace, namespace, name, group, "VolumeSnapshot")) return;
        }
        if (content.metadata.deletionTimestamp === undefined) {
          const marked = structuredClone(content);
          addFinalizer(marked, contentFinalizer);
          marked.metadata.annotations = { ...marked.metadata.annotations, [beingDeleted]: "yes" };
          if (!isDeepStrictEqual(marked, content)) content = await this.store.update(contents, marked, content.metadata.resourceVersion);
          if (content.spec?.deletionPolicy === "Delete") {
            const deleting = structuredClone(content);
            deleting.metadata.deletionTimestamp = new Date().toISOString();
            deleting.metadata.deletionGracePeriodSeconds = 0;
            await this.store.update(contents, deleting, content.metadata.resourceVersion);
          }
        }
        if (content.spec?.deletionPolicy === "Delete") {
          await this.removeFinalizers(snapshots, snapshot, [sourceFinalizer, snapshotInGroupFinalizer]);
          return;
        }
      }
      await this.removeFinalizers(snapshots, snapshot, [sourceFinalizer, boundFinalizer, snapshotInGroupFinalizer]);
      return;
    }
    if ((claimName === undefined) === (staticName === undefined)) throw new Error("VolumeSnapshot must have exactly one source");
    if (string(snapshot.status?.volumeGroupSnapshotName) !== undefined) return;
    const updated = structuredClone(snapshot);
    let changed = addFinalizer(updated, sourceFinalizer);
    if (content !== undefined && matchesRef(snapshot, content, staticName !== undefined) &&
      content.spec?.deletionPolicy === "Delete" && addFinalizer(updated, boundFinalizer)) changed = true;
    if (changed) snapshot = await this.store.update(snapshots, updated, snapshot.metadata.resourceVersion);
    if (content !== undefined) {
      const contentSource = record(content.spec?.source);
      const volumeHandle = string(contentSource?.volumeHandle), snapshotHandle = string(contentSource?.snapshotHandle);
      if ((volumeHandle === undefined) === (snapshotHandle === undefined) ||
        (staticName !== undefined ? snapshotHandle : volumeHandle) === undefined ||
        !matchesRef(snapshot, content, staticName !== undefined)) throw new Error("VolumeSnapshotContent is bound to a different snapshot or source");
      if (content.metadata.deletionTimestamp !== undefined) throw new Error("VolumeSnapshotContent is being deleted");
      if (staticName !== undefined && string(record(content.spec?.volumeSnapshotRef)?.uid) === undefined) {
        const bound = structuredClone(content);
        bound.spec = { ...bound.spec, volumeSnapshotRef: { ...record(bound.spec?.volumeSnapshotRef), uid } };
        const className = string(snapshot.spec?.volumeSnapshotClassName);
        if (className !== undefined) bound.spec.volumeSnapshotClassName = className;
        addFinalizer(bound, contentFinalizer);
        content = await this.store.update(contents, bound, content.metadata.resourceVersion);
      }
    } else if (staticName !== undefined) {
      throw new Error("VolumeSnapshotContent is missing");
    } else {
      const claim = claimList.find((entry) => entry.metadata.namespace === namespace && entry.metadata.name === claimName);
      const volumeName = string(claim?.spec?.volumeName);
      const volume = volumeList.find((entry) => entry.metadata.name === volumeName);
      const ref = record(volume?.spec?.claimRef);
      if (claim === undefined || claim.status?.phase !== "Bound" || volume === undefined ||
        ref?.name !== claimName || ref?.namespace !== namespace ||
        (string(ref?.uid) !== undefined && ref?.uid !== claim.metadata.uid)) throw new Error("VolumeSnapshot source PVC is not bound to its PV");
      const csi = record(volume.spec?.csi);
      const driver = string(csi?.driver), handle = string(csi?.volumeHandle);
      if (driver === undefined || handle === undefined) throw new Error("VolumeSnapshot source PV must use CSI");
      const requestedClass = string(snapshot.spec?.volumeSnapshotClassName);
      const matching = requestedClass === undefined
        ? classList.filter((entry) => entry.driver === driver && entry.metadata.annotations?.[defaultClass] === "true")
        : classList.filter((entry) => entry.metadata.name === requestedClass);
      const snapshotClass = matching[0];
      if (matching.length !== 1 || snapshotClass === undefined) throw new Error("A unique VolumeSnapshotClass is required for the CSI driver");
      if (snapshotClass.driver !== driver || (snapshotClass.deletionPolicy !== "Delete" && snapshotClass.deletionPolicy !== "Retain")) {
        throw new Error("VolumeSnapshotClass driver or deletion policy is invalid");
      }
      const className = string(snapshotClass.metadata.name);
      if (className === undefined) throw new Error("VolumeSnapshotClass name is required");
      if (requestedClass === undefined) {
        const withClass = structuredClone(snapshot);
        withClass.spec = { ...withClass.spec, volumeSnapshotClassName: className };
        snapshot = await this.store.update(snapshots, withClass, snapshot.metadata.resourceVersion);
      }
      const annotations = contentSecretAnnotations(snapshot, contentName, snapshotClass);
      const protectedClaim = structuredClone(claim);
      if (claim.metadata.deletionTimestamp !== undefined && !(claim.metadata.finalizers ?? []).includes(claimFinalizer)) {
        throw new Error("VolumeSnapshot source PVC is being deleted");
      }
      if (addFinalizer(protectedClaim, claimFinalizer)) {
        await this.store.update(claims, protectedClaim, claim.metadata.resourceVersion);
      }
      const mode = string(volume.spec?.volumeMode);
      content = await this.store.create(contents, {
        apiVersion: group + "/v1", kind: "VolumeSnapshotContent",
        metadata: { name: contentName, finalizers: [contentFinalizer], ...(Object.keys(annotations).length ? { annotations } : {}) },
        spec: {
          volumeSnapshotRef: { apiVersion: group + "/v1", kind: "VolumeSnapshot", name, namespace, uid },
          driver, deletionPolicy: snapshotClass.deletionPolicy, volumeSnapshotClassName: className,
          source: { volumeHandle: handle }, ...(mode === undefined ? {} : { sourceVolumeMode: mode }),
        },
      });
    }
    const live = await this.store.get(snapshots, namespace, name);
    if (live === undefined || live.metadata.uid !== uid || live.metadata.deletionTimestamp !== undefined) return;
    const next = structuredClone(live);
    if (content.spec?.deletionPolicy === "Delete") addFinalizer(next, boundFinalizer);
    next.status = snapshotStatus(content, next.status ?? {});
    if (!isDeepStrictEqual(next, live)) await this.store.update(snapshots, next, live.metadata.resourceVersion);
  }

  private async setError(resource: ResourceDefinition, snapshot: KubernetesObject, message: string): Promise<void> {
    const name = string(snapshot.metadata.name), namespace = string(snapshot.metadata.namespace);
    if (name === undefined || namespace === undefined) return;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== snapshot.metadata.uid || current.metadata.deletionTimestamp !== undefined) return;
    if (record(current.status?.error)?.message === message && current.status?.readyToUse === false) return;
    const next = structuredClone(current);
    next.status = { ...next.status, readyToUse: false, error: { time: new Date().toISOString(), message } };
    await this.store.update(resource, next, current.metadata.resourceVersion);
  }

  private async removeFinalizers(resource: ResourceDefinition, object: KubernetesObject, finalizers: string[]): Promise<void> {
    const name = string(object.metadata.name);
    if (name === undefined) return;
    const current = await this.store.get(resource, resource.namespaced ? object.metadata.namespace : undefined, name);
    if (current === undefined || current.metadata.uid !== object.metadata.uid) return;
    const remaining = (current.metadata.finalizers ?? []).filter((entry) => !finalizers.includes(entry));
    if (remaining.length === (current.metadata.finalizers ?? []).length) return;
    const next = structuredClone(current);
    if (remaining.length === 0) delete next.metadata.finalizers;
    else next.metadata.finalizers = remaining;
    if (next.metadata.deletionTimestamp !== undefined) await this.updateFinalizing(resource, next);
    else await this.store.update(resource, next, current.metadata.resourceVersion);
  }
}
