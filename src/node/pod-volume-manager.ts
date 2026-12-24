import { record, records } from "../api/json.js";
import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import type { BigIntStats } from "node:fs";
import { chmod, chown, lstat, mkdir, readFile, readdir, readlink, rename, rm, rmdir, stat, symlink, writeFile } from "node:fs/promises";
import { dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { promisify } from "node:util";
import { KubernetesApiClient, KubernetesApiError } from "./kubernetes-api-client.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";
import type { KubernetesObject } from "../api/types.js";
import type { KeyValue } from "../runtime/generated/runtime/v1/KeyValue.js";
import type { Mount } from "../runtime/generated/runtime/v1/Mount.js";
import type { ImageSpec } from "../runtime/generated/runtime/v1/ImageSpec.js";
import type { MountPropagation } from "../runtime/generated/runtime/v1/MountPropagation.js";
import type { Device } from "../runtime/generated/runtime/v1/Device.js";
import { CsiNodePluginManager } from "./csi-node-plugins.js";
import { openOrCreateSubPath } from "./open-subpath.js";
import { normalizeTrustBundles } from "../api/cluster-trust-bundle.js";
import { matchesTrustBundleSelector } from "./cluster-trust-bundle.js";
import { PodCertificateManager } from "./pod-certificate-manager.js";
import { ephemeralClaimIsForPod, ephemeralClaimName, podVolumeClaimName } from "../storage/ephemeral-volume.js";
import { serviceEnvironment } from "./service-environment.js";
import { NfsVolumeMounter } from "./nfs-volume.js";
import { LocalVolumeMounter } from "./local-volume.js";
import { IscsiVolumeMounter } from "./iscsi-volume.js";
import { FibreChannelVolumeMounter } from "./fibre-channel-volume.js";
import { FlexVolumeMounter } from "./flex-volume.js";
import { flexDriverDirectory, type FlexVolumeSpec } from "../storage/flex-volume.js";
import { FilesystemVolumeStats } from "./filesystem-volume-stats.js";
import { csiAttachmentName } from "../storage/csi-identifiers.js";
import { inlineMigrationVolume, translatedPersistentVolume } from "../storage/csi-migration.js";
import { ensureHugePageVolume, hugePageVolumeSize } from "./hugepage-volume.js";
import { bindMountOptions, resolveRecursiveReadOnly } from "./volume-mount-options.js";
import { readEnvFile } from "./env-file.js";
import { setVolumeOwnership, volumeRootMatches } from "./volume-ownership.js";
import { goQuote } from "../util/go-string.js";

type JsonRecord = Record<string, unknown>;
type ResourceKind = "configmaps" | "secrets";

const runFile = promisify(execFile);
const diskUsageMetadataConcurrency = 8;

function decodedMountPoint(line: string): string | undefined {
  const before = line.split(" - ")[0];
  return before?.split(" ")[4]?.replace(/\\040/g, " ").replace(/\\011/g, "\t").replace(/\\012/g, "\n").replace(/\\134/g, "\\");
}

function mountPointsWithin(root: string, mountInfo: string): string[] {
  return mountInfo.split("\n").flatMap((line) => {
    const mountPoint = decodedMountPoint(line);
    if (mountPoint === undefined) return [];
    const relativePath = relative(root, mountPoint);
    return relativePath === "" || (!relativePath.startsWith(`..${sep}`) && relativePath !== ".." && !isAbsolute(relativePath))
      ? [mountPoint]
      : [];
  }).sort((left, right) => right.length - left.length);
}

async function removeTree(root: string): Promise<void> {
  try { await rm(root, { recursive: true, force: true }); }
  catch (error) {
    // Node removes by path, so a container could keep its volumes on disk by nesting directories beyond PATH_MAX.
    if (!isErrno(error, "ENAMETOOLONG")) throw error;
    await runFile("rm", ["-rf", "--", root]);
  }
}

async function mountedPathsWithin(root: string): Promise<string[]> {
  return process.platform === "linux" ? mountPointsWithin(root, await readFile("/proc/self/mountinfo", "utf8")) : [];
}

interface ProjectedFile {
  data: Buffer;
  mode: number;
  user?: number;
}

interface PodVolume {
  path: string;
  kind: string;
  readOnly: boolean;
  selinuxRelabel: boolean;
  block?: boolean;
  image?: { reference: string; pullPolicy: string };
}

interface BoundPersistentVolume {
  claim: KubernetesObject;
  claimName: string;
  volume: KubernetesObject;
  volumeName: string;
}

interface CsiMountState {
  name: string;
  driver: string;
  volumeId: string;
  targetPath: string;
  stagePath?: string;
  /** The volume needs no attachment to this Node. */
  unattached?: true;
}

interface CsiClaimResizeState {
  name: string;
  namespace: string;
  resourceVersion?: string;
  status: JsonRecord;
  annotations: JsonRecord;
}

export interface CsiVolumeStats {
  name: string;
  time: string;
  pvcRef?: { name: string; namespace: string };
  availableBytes?: bigint;
  capacityBytes?: bigint;
  usedBytes?: bigint;
  inodesFree?: bigint;
  inodes?: bigint;
  inodesUsed?: bigint;
}

export interface CsiVolumeHealth {
  name: string;
  healthConditions: Array<{ status: string; reason: string; message?: string }>;
}

export interface CsiVolumeReports {
  stats: CsiVolumeStats[];
  health: Map<string, CsiVolumeHealth["healthConditions"]>;
  mountedNames: Set<string>;
  statsSupportedNames: Set<string>;
  statsUpdatedNames: Set<string>;
  driverKnownNames: Set<string>;
  healthSupportedNames: Set<string>;
  healthUpdatedNames: Set<string>;
}

interface ResolvedCsiVolume {
  driver: string;
  volumeId: string;
  volumeContext: Record<string, string>;
  fsType: string;
  readOnly: boolean;
  block: boolean;
  accessModes: string[];
  mountOptions: string[];
  persistentVolumeName?: string;
  persistentVolumeClaim?: CsiClaimResizeState;
  capacityBytes?: bigint;
  stageSecretRef?: JsonRecord;
  publishSecretRef?: JsonRecord;
  nodeExpandSecretRef?: JsonRecord;
}

interface CachedToken {
  value: string;
  expiresAt: number;
  refreshAt: number;
}

export interface PreparedPodVolumes {
  pod: KubernetesObject;
  recursiveReadOnlySupported: boolean;
  volumes: Map<string, PodVolume>;
  resources: Map<string, Promise<KubernetesObject>>;
  imageSpecs: Map<string, ImageSpec>;
  nodeAllocatable?: Promise<JsonRecord>;
  trustBundles?: Promise<KubernetesObject[]>;
  signal?: AbortSignal;
}

export interface ContainerRuntimeSettings {
  envs: KeyValue[];
  command: string[];
  args: string[];
  mounts: Mount[];
  devices: Device[];
}

export interface PodLocalVolumeUsage {
  name: string;
  kind: string;
  usedBytes: bigint;
  sizeLimitBytes?: bigint;
}

interface PodRuntimeAddresses {
  hostIP: string;
  hostIPs?: string[];
  podIP?: string;
  podIPs?: string[];
}


function stringMap(value: unknown): Record<string, string> {
  const source = record(value) ?? {};
  return Object.fromEntries(Object.entries(source).map(([key, entry]) => {
    if (typeof entry !== "string") throw new Error(`${key} must be a string`);
    return [key, entry];
  }));
}

function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function numberValue(value: unknown): number | undefined {
  const parsed = typeof value === "number" ? value : typeof value === "string" ? Number(value) : Number.NaN;
  return Number.isSafeInteger(parsed) ? parsed : undefined;
}

function nonNegativeInteger(value: unknown, label: string): bigint | undefined {
  if (value === undefined || value === null) return undefined;
  let parsed: bigint;
  try {
    if (typeof value === "bigint") parsed = value;
    else if (typeof value === "number" && Number.isSafeInteger(value)) parsed = BigInt(value);
    else if (typeof value === "string" && /^\d+$/.test(value)) parsed = BigInt(value);
    else throw new Error();
  } catch {
    throw new Error(`CSI ${label} must be a non-negative integer`);
  }
  if (parsed < 0n) throw new Error(`CSI ${label} must be a non-negative integer`);
  return parsed;
}

function validEnvironmentName(value: string): boolean {
  return value.length > 0 && [...value].every((character) => {
    const code = character.charCodeAt(0);
    return code >= 0x20 && code <= 0x7e && code !== 0x3d;
  });
}

function safeRelativePath(value: string): string {
  if (value === "" || isAbsolute(value) || value.includes("\\")) {
    throw new Error(`volume file path ${JSON.stringify(value)} must be relative`);
  }
  const parts = value.split("/");
  if (parts.some((part) => part === "" || part === "." || part === ".." || part.startsWith(".."))) {
    throw new Error(`volume file path ${JSON.stringify(value)} must not contain empty, dot, or parent segments`);
  }
  return parts.join(sep);
}

function safeMode(value: unknown, fallback = 0o644): number {
  const mode = numberValue(value) ?? fallback;
  if (mode < 0 || mode > 0o777) throw new Error(`volume file mode ${mode} is outside 0000..0777`);
  return mode;
}


function mapPath(resourceKind: ResourceKind, namespace: string, name: string): string {
  return `/api/v1/namespaces/${encodeURIComponent(namespace)}/${resourceKind}/${encodeURIComponent(name)}`;
}

function fieldMapText(value: unknown): string {
  const source = record(value) ?? {};
  return Object.keys(source).sort().map((key) => {
    const raw = stringValue(source[key]) ?? "";
    return `${key}=${goQuote(raw)}`;
  }).join("\n");
}

export function expandValue(
  value: string, environment: Map<string, string>, serviceEnv?: Map<string, string>, missing?: Set<string>,
): string {
  let result = "";
  for (let index = 0; index < value.length; index++) {
    const current = value[index];
    const next = value[index + 1];
    if (current !== "$" || next === undefined) {
      result += current;
    } else if (next === "$") {
      result += "$";
      index++;
    } else if (next === "(") {
      const end = value.indexOf(")", index + 2);
      if (end < 0) {
        result += "$(";
        index++;
      } else {
        const name = value.slice(index + 2, end);
        const resolved = environment.get(name) ?? serviceEnv?.get(name);
        if (missing !== undefined && !resolved) missing.add(name);
        result += resolved ?? value.slice(index, end + 1);
        index = end;
      }
    } else {
      result += current;
    }
  }
  return result;
}

function decodeBase64(value: string): Buffer {
  return Buffer.from(value, "base64");
}

function isNotFound(error: unknown): boolean {
  return error instanceof KubernetesApiError && error.statusCode === 404;
}

function isErrno(error: unknown, code: string): boolean {
  return record(error)?.code === code;
}

const transientCsiRpcCodes = new Set([1, 4, 8, 10, 14]);

function isTransientCsiRpcError(error: unknown): boolean {
  const code = record(error)?.code;
  return typeof code !== "number" || transientCsiRpcCodes.has(code);
}

function resolveResourceValue(container: JsonRecord, selector: JsonRecord, fallback?: unknown): string {
  const resource = stringValue(selector.resource);
  if (resource === undefined) throw new Error("resourceFieldRef.resource is required");
  const [type, ...resourceParts] = resource.split(".");
  const resourceName = resourceParts.join(".");
  if ((type !== "requests" && type !== "limits") ||
      !["cpu", "memory", "ephemeral-storage"].includes(resourceName) && !resourceName.startsWith("hugepages-")) {
    throw new Error(`unsupported resourceFieldRef resource ${resource}`);
  }
  const resources = record(container.resources) ?? {};
  const values = record(resources[type]) ?? {};
  const specified = parseResourceQuantity(values[resourceName], resourceName);
  if (values[resourceName] !== undefined && specified === undefined) throw new Error(`invalid resource quantity for ${resource}`);
  const quantity = specified === undefined || specified === 0n
    ? parseResourceQuantity(fallback, resourceName) ?? 0n : specified;
  const parsedDivisor = parseResourceQuantity(selector.divisor ?? "1", resourceName);
  if (parsedDivisor === undefined) throw new Error(`invalid resourceFieldRef.divisor for ${resource}`);
  const divisor = parsedDivisor === 0n ? parseResourceQuantity("1", resourceName)! : parsedDivisor;
  return ((quantity + divisor - 1n) / divisor).toString();
}

function fieldValue(pod: KubernetesObject, fieldPath: string): string | undefined {
  const metadata = pod.metadata;
  const spec = record(pod.spec) ?? {};
  const status = record(pod.status) ?? {};
  if (fieldPath === "metadata.name") return stringValue(metadata.name);
  if (fieldPath === "metadata.namespace") return stringValue(metadata.namespace);
  if (fieldPath === "metadata.uid") return stringValue(metadata.uid);
  if (fieldPath === "metadata.creationTimestamp") return stringValue(metadata.creationTimestamp);
  if (fieldPath === "metadata.labels") return fieldMapText(metadata.labels);
  if (fieldPath === "metadata.annotations") return fieldMapText(metadata.annotations);
  if (fieldPath === "spec.nodeName" || fieldPath === "spec.host") return stringValue(spec.nodeName);
  if (fieldPath === "spec.serviceAccountName") return stringValue(spec.serviceAccountName) ?? "default";
  if (fieldPath === "status.hostIP") return stringValue(status.hostIP);
  if (fieldPath === "status.podIP") return stringValue(status.podIP);
  if (fieldPath === "status.hostIPs" || fieldPath === "status.podIPs") {
    const addresses = records(status[fieldPath === "status.hostIPs" ? "hostIPs" : "podIPs"])
      .map((entry) => stringValue(entry.ip))
      .filter((entry): entry is string => entry !== undefined);
    return addresses.join(",");
  }
  const mapField = /^metadata\.(labels|annotations)\['(.*)'\]$/.exec(fieldPath);
  if (mapField !== null) {
    const source = record(metadata[mapField[1] ?? ""]) ?? {};
    return stringValue(source[mapField[2] ?? ""]) ?? "";
  }
  return undefined;
}

export class PodVolumeManager {
  private tmpfsNoSwap = false;

  configureTmpfsNoSwap(supported: boolean): void {
    this.tmpfsNoSwap = supported;
  }

  private readonly podCertificates: PodCertificateManager;
  private readonly tokenCache = new Map<string, CachedToken>();
  private readonly projectionFingerprints = new Map<string, string>();
  private readonly fsGroupCache = new Map<string, number>();
  private readonly emptyDirPermissions = new Map<string, string>();
  private emptyDirVolumeMode = false;
  private envFiles = true;
  private certificateProjections = { clusterTrustBundle: true, podCertificate: true };

  configureCertificateProjections(enabled: { clusterTrustBundle: boolean; podCertificate: boolean }): void {
    this.certificateProjections = { ...enabled };
  }

  configureEmptyDirVolumeMode(enabled: boolean): void {
    this.emptyDirVolumeMode = enabled;
  }

  configureEnvFiles(enabled: boolean): void {
    this.envFiles = enabled;
  }
  private readonly csiMountsByPod = new Map<string, Map<string, CsiMountState>>();
  private csiMountsLoaded = false;
  private csiMountsError = "";
  private volumesInUseReporter?: (signal?: AbortSignal) => Promise<void>;
  private readonly reportedVolumes = new Map<string, Set<string>>();
  private readonly csiExpandedCapacityBytes = new Map<string, bigint>();
  private readonly csiExpansionOperations = new Map<string, Promise<void>>();
  private readonly volumeOperations = new Map<string, Promise<void>>();

  constructor(
    private readonly api: KubernetesApiClient,
    podDataDirectory: string,
    private readonly csiPlugins: CsiNodePluginManager,
    private readonly nodeName: string,
    private readonly atomicWriteVolumeUserFields = false,
    private readonly services?: () => readonly KubernetesObject[],
    private readonly nfsMounter = new NfsVolumeMounter(),
    localMounter?: LocalVolumeMounter,
    iscsiMounter?: IscsiVolumeMounter,
    fibreChannelMounter?: FibreChannelVolumeMounter,
    flexMounter?: FlexVolumeMounter,
  ) {
    this.podDataDirectory = resolve(podDataDirectory);
    this.localMounter = localMounter ?? new LocalVolumeMounter(this.podDataDirectory,
      resolve(this.podDataDirectory, "..", "plugins", "kubernetes.io~local-volume", "mounts"));
    this.iscsiMounter = iscsiMounter ?? new IscsiVolumeMounter(this.podDataDirectory,
      resolve(this.podDataDirectory, "..", "plugins", "kubernetes.io~iscsi", "mounts"));
    this.fibreChannelMounter = fibreChannelMounter ?? new FibreChannelVolumeMounter(this.podDataDirectory,
      resolve(this.podDataDirectory, "..", "plugins", "kubernetes.io~fc", "mounts"));
    this.flexMounter = flexMounter ?? new FlexVolumeMounter(this.podDataDirectory);
    this.podCertificates = new PodCertificateManager(api, nodeName);
  }

  private readonly podDataDirectory: string;
  private readonly localMounter: LocalVolumeMounter;
  private readonly iscsiMounter: IscsiVolumeMounter;
  private readonly fibreChannelMounter: FibreChannelVolumeMounter;
  private readonly flexMounter: FlexVolumeMounter;
  private readonly filesystemStats = new FilesystemVolumeStats();

  async prepare(
    pod: KubernetesObject,
    signal?: AbortSignal,
    addresses?: PodRuntimeAddresses,
    recursiveReadOnlySupported = false,
  ): Promise<PreparedPodVolumes> {
    const uid = stringValue(pod.metadata.uid);
    if (uid === undefined || uid === "" || uid === "." || uid === "..") throw new Error("Pod UID is required for volume setup");
    return this.withVolumeOperation("pod:" + uid, () => this.prepareVolumes(pod, signal, addresses, recursiveReadOnlySupported));
  }

  private async prepareVolumes(
    pod: KubernetesObject, signal?: AbortSignal, addresses?: PodRuntimeAddresses, recursiveReadOnlySupported = false,
  ): Promise<PreparedPodVolumes> {
    const uid = stringValue(pod.metadata.uid);
    const namespace = stringValue(pod.metadata.namespace);
    if (uid === undefined || namespace === undefined) throw new Error("Pod UID and namespace are required for volume setup");
    const root = join(this.podDataDirectory, encodeURIComponent(uid), "volumes");
    const fsGroup = numberValue(record(record(pod.spec)?.securityContext)?.fsGroup);
    await mkdir(root, { recursive: true, mode: 0o755 });
    const fieldPod: KubernetesObject = {
      ...pod,
      ...(addresses === undefined ? {} : {
        status: {
          ...(record(pod.status) ?? {}),
          hostIP: addresses.hostIP,
          hostIPs: (addresses.hostIPs ?? [addresses.hostIP]).map((ip) => ({ ip })),
          ...((addresses.podIPs ?? (addresses.podIP === undefined ? [] : [addresses.podIP])).length === 0 ? {} : {
            podIP: addresses.podIP ?? addresses.podIPs?.[0],
            podIPs: (addresses.podIPs ?? (addresses.podIP === undefined ? [] : [addresses.podIP])).map((ip) => ({ ip })),
          }),
        },
      }),
    };
    const context: PreparedPodVolumes = {
      pod: fieldPod,
      recursiveReadOnlySupported,
      volumes: new Map(),
      resources: new Map(),
      imageSpecs: new Map(),
      ...(signal === undefined ? {} : { signal }),
    };
    await this.csiMountState(uid);

    for (const volume of records(record(pod.spec)?.volumes)) {
      const name = stringValue(volume.name);
      if (name === undefined || name === "") throw new Error("Pod volume name is required");
      const sourceKeys = Object.keys(volume).filter((key) => key !== "name");
      if (sourceKeys.length !== 1) throw new Error(`Pod volume ${name} must define exactly one volume source`);
      const kind = sourceKeys[0];
      if (kind === undefined) throw new Error(`Pod volume ${name} has no source`);
      const source = record(volume[kind]);
      if (source === undefined) throw new Error(`Pod volume ${name} source ${kind} must be an object`);
      const path = kind === "iscsi" || kind === "fc"
        ? join(root, kind === "fc" ? "kubernetes.io~fc" : "kubernetes.io~iscsi", encodeURIComponent(name), "mount")
        : kind === "csi" || kind === "persistentVolumeClaim" || kind === "ephemeral"
        ? join(root, "kubernetes.io~csi", encodeURIComponent(name), "mount")
        : join(root, encodeURIComponent(name));
      let prepared: PodVolume;
      if (kind === "emptyDir") {
        prepared = await this.prepareEmptyDir(path, source, fsGroup, pod);
      } else if (kind === "hostPath") {
        prepared = await this.prepareHostPath(source);
      } else if (kind === "configMap" || kind === "secret") {
        const resourceKind: ResourceKind = kind === "configMap" ? "configmaps" : "secrets";
        const files = await this.objectFiles(context, resourceKind, kind === "secret" ? source.secretName : source.name,
          source.items, source.defaultMode, source.optional, source.defaultUser);
        if (kind === "secret") await this.ensureMemoryProjection(path);
        await this.writeProjection(path, files, fsGroup);
        prepared = { path, kind, readOnly: true, selinuxRelabel: true };
      } else if (kind === "downwardAPI") {
        const files = await this.downwardFiles(context, records(source.items), source.defaultMode, source.defaultUser);
        await this.ensureMemoryProjection(path);
        await this.writeProjection(path, files, fsGroup);
        prepared = { path, kind, readOnly: true, selinuxRelabel: true };
      } else if (kind === "projected") {
        const files = await this.projectedFiles(context, source, name, fsGroup);
        await this.ensureMemoryProjection(path);
        await this.writeProjection(path, files, fsGroup);
        prepared = { path, kind, readOnly: true, selinuxRelabel: true };
      } else if (kind === "nfs") {
        prepared = await this.prepareNfsVolume(context, name, kind, source, [], source.readOnly === true);
      } else if (kind === "iscsi") {
        prepared = await this.prepareIscsiVolume(context, source, path, fsGroup, false, source.readOnly === true);
      } else if (kind === "fc") {
        prepared = await this.prepareFibreChannelVolume(context, source, path, fsGroup, false, source.readOnly === true);
      } else if (kind === "flexVolume") {
        prepared = await this.prepareFlexVolume(context, name, name, source, fsGroup, source.readOnly === true);
      } else if (kind === "gitRepo") {
        throw new Error("git-repo volume plugin is disabled by the GitRepoVolumeDriver feature gate");
      } else if (kind === "image") {
        const reference = stringValue(source.reference);
        if (!reference) throw new Error(`Image volume ${name} requires a reference`);
        prepared = { path, kind, readOnly: true, selinuxRelabel: false,
          image: { reference, pullPolicy: stringValue(source.pullPolicy) ?? "IfNotPresent" } };
      } else if (kind === "csi" || kind === "persistentVolumeClaim" || kind === "ephemeral") {
        prepared = await this.prepareCsiVolume(context, name, kind, source, path, fsGroup);
      } else {
        const namespace = stringValue(pod.metadata.namespace) ?? "default";
        if (inlineMigrationVolume(volume, { name, namespace }) === undefined) {
          throw new Error(`Pod volume ${name} uses unsupported source ${kind}`);
        }
        prepared = await this.prepareCsiVolume(context, name, "migrated", volume,
          join(root, "kubernetes.io~csi", encodeURIComponent(name), "mount"), fsGroup);
      }
      context.volumes.set(name, prepared);
    }

    return context;
  }

  async containerSettings(
    container: JsonRecord,
    prepared: PreparedPodVolumes,
  ): Promise<ContainerRuntimeSettings> {
    const environment = await this.resolveEnvironment(prepared.pod, container, prepared);
    const values = new Map<string, string>();
    for (const entry of environment) {
      if (typeof entry.key === "string" && typeof entry.value === "string") values.set(entry.key, entry.value);
    }
    const command = Array.isArray(container.command)
      ? container.command.filter((entry): entry is string => typeof entry === "string").map((entry) => expandValue(entry, values))
      : [];
    const args = Array.isArray(container.args)
      ? container.args.filter((entry): entry is string => typeof entry === "string").map((entry) => expandValue(entry, values))
      : [];
    const mounts = await this.containerMounts(container, prepared, values);
    const devices = this.containerDevices(container, prepared);
    return { envs: environment.map(({ key, value }) => ({ key, value: Buffer.from(value, "utf8") })), command, args, mounts, devices };
  }

  async cleanupPod(uid: string, signal?: AbortSignal): Promise<void> {
    if (uid === "" || uid === "." || uid === "..") throw new Error("Pod UID is required for volume cleanup");
    await this.withVolumeOperation("pod:" + uid, () => this.cleanupPodVolumes(uid, signal));
  }

  private async cleanupPodVolumes(uid: string, signal?: AbortSignal): Promise<void> {
    this.podCertificates.cleanupPod(uid);
    this.reportedVolumes.delete(uid);
    const podRoot = join(this.podDataDirectory, encodeURIComponent(uid));
    const subpathRoot = join(podRoot, "subpaths");
    const volumeRoot = join(podRoot, "volumes");
    const mountInfo = await readFile("/proc/self/mountinfo", "utf8").catch(() => "");
    for (const path of mountPointsWithin(subpathRoot, mountInfo)) await runFile("umount", [path], { timeout: 15_000 });
    for (const path of await this.iscsiMounter.cleanupPod(podRoot, signal)) this.clearFsGroupCache(path);
    await this.fibreChannelMounter.cleanupPod(podRoot, signal);
    await this.flexMounter.cleanupPod(uid, signal);
    await this.cleanupCsiVolumes(uid, signal);
    await this.nfsMounter.unmountWithin(join(volumeRoot, "kubernetes.io~nfs"), signal);
    await this.localMounter.cleanupPod(podRoot, signal);
    const volumeMountInfo = await readFile("/proc/self/mountinfo", "utf8").catch(() => "");
    const memoryMounts = volumeMountInfo.split("\n").flatMap((line) => {
      const mountPoint = decodedMountPoint(line);
      const fileSystem = line.split(" - ")[1]?.split(" ")[0];
      return mountPoint !== undefined && (fileSystem === "tmpfs" || fileSystem === "hugetlbfs") && this.pathWithin(volumeRoot, mountPoint) ? [mountPoint] : [];
    }).sort((left, right) => right.length - left.length);
    for (const path of memoryMounts) await runFile("umount", [path], { timeout: 15_000 });
    const remainingMounts = await mountedPathsWithin(podRoot);
    if (remainingMounts.length > 0) throw new Error("Pod volume cleanup found mounted paths under " + podRoot);
    await removeTree(podRoot);
    for (const key of this.fsGroupCache.keys()) {
      if (key.startsWith(podRoot + sep)) this.fsGroupCache.delete(key);
    }
    for (const key of this.emptyDirPermissions.keys()) {
      if (key.startsWith(podRoot + sep)) this.emptyDirPermissions.delete(key);
    }
    for (const key of this.tokenCache.keys()) {
      if (key.startsWith(`${uid}/`)) this.tokenCache.delete(key);
    }
    for (const key of this.projectionFingerprints.keys()) {
      if (key.startsWith(`${podRoot}${sep}`)) this.projectionFingerprints.delete(key);
    }
  }

  async orphanedCsiPodUids(activePodUids: ReadonlySet<string>, signal?: AbortSignal): Promise<string[]> {
    let entries;
    try {
      entries = await readdir(this.podDataDirectory, { withFileTypes: true });
    } catch (error) {
      if (isErrno(error, "ENOENT")) return [];
      console.error("CSI mount reconstruction could not scan Pod data", error);
      return [];
    }

    const orphaned: string[] = [];
    for (const entry of entries) {
      if (signal?.aborted) return orphaned;
      if (!entry.isDirectory()) continue;
      let uid: string;
      try {
        uid = decodeURIComponent(entry.name);
      } catch {
        continue;
      }
      if (activePodUids.has(uid)) continue;
      const statePath = this.csiStatePath(uid);
      try {
        const metadata = await lstat(statePath);
        if (!metadata.isFile()) continue;
      } catch (error) {
        if (isErrno(error, "ENOENT")) continue;
        console.error(`CSI mount reconstruction could not inspect ${statePath}`, error);
        continue;
      }
      try {
        const mounts = await this.csiMountState(uid);
        if (mounts.size > 0) orphaned.push(uid);
      } catch (error) {
        console.error(`CSI mount reconstruction could not read ${statePath}`, error);
      }
    }
    return orphaned;
  }

  async orphanedPodVolumeUids(activePodUids: ReadonlySet<string>, signal?: AbortSignal): Promise<string[]> {
    const orphaned = new Set(await this.orphanedCsiPodUids(activePodUids, signal));
    const entries = await readdir(this.podDataDirectory, { withFileTypes: true }).catch((error: unknown) => {
      if (isErrno(error, "ENOENT")) return [];
      throw error;
    });
    const podUid = /^(?:[a-f0-9]{32}|[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12})$/;
    for (const entry of entries) {
      if (signal?.aborted) break;
      if (!entry.isDirectory() || !podUid.test(entry.name) || activePodUids.has(entry.name) || orphaned.has(entry.name)) continue;
      const root = join(this.podDataDirectory, entry.name);
      const metadata = await lstat(root).catch((error: unknown) => {
        if (isErrno(error, "ENOENT")) return undefined;
        throw error;
      });
      if (metadata === undefined || Date.now() - metadata.mtimeMs < 60_000) continue;
      for (const child of ["volumes", "subpaths"]) {
        const path = await lstat(join(root, child)).catch((error: unknown) => {
          if (isErrno(error, "ENOENT")) return undefined;
          throw error;
        });
        if (path?.isDirectory()) {
          orphaned.add(entry.name);
          break;
        }
      }
    }
    return [...orphaned];
  }

  private async prepareIscsiVolume(
    context: PreparedPodVolumes,
    source: JsonRecord,
    targetPath: string,
    fsGroup: number | undefined,
    block: boolean,
    readOnly: boolean,
    mountOptions: string[] = [],
  ): Promise<PodVolume> {
    const namespace = stringValue(context.pod.metadata.namespace);
    const uid = stringValue(context.pod.metadata.uid);
    if (namespace === undefined || uid === undefined) throw new Error("Pod UID and namespace are required for iSCSI volume setup");
    const secretRef = record(source.secretRef);
    const secret = await this.readCsiSecret(context, secretRef, namespace);
    const prepared = await this.iscsiMounter.prepare({
      source,
      secret,
      podVolumeDirectory: dirname(targetPath),
      targetPath,
      block,
      readOnly,
      mountOptions,
      ...this.volumeOwnership(context, fsGroup),
      ...(context.signal === undefined ? {} : { signal: context.signal }),
    });
    return {
      path: prepared.path,
      kind: "iscsi",
      readOnly: prepared.readOnly,
      selinuxRelabel: !prepared.block,
      ...(prepared.block ? { block: true } : {}),
    };
  }

  private async prepareFibreChannelVolume(
    context: PreparedPodVolumes, source: JsonRecord, targetPath: string, fsGroup: number | undefined,
    block: boolean, readOnly: boolean, mountOptions: string[] = [],
  ): Promise<PodVolume> {
    const prepared = await this.fibreChannelMounter.prepare({
      source, podVolumeDirectory: dirname(targetPath), block, readOnly, mountOptions,
      ...this.volumeOwnership(context, fsGroup),
      ...(context.signal === undefined ? {} : { signal: context.signal }),
    });
    return { path: prepared.path, kind: "fc", readOnly: prepared.readOnly, selinuxRelabel: !prepared.block,
      ...(prepared.block ? { block: true } : {}) };
  }

  configureVolumesInUse(report: (signal?: AbortSignal) => Promise<void>): void {
    this.volumesInUseReporter = report;
  }

  /** Controllers detach a volume that no Node reports, so its first mount in a Pod waits for the Node status. */
  private async reportVolumeInUse(uid: string, name: string, signal?: AbortSignal): Promise<boolean> {
    const reported = this.reportedVolumes.get(uid) ?? new Set();
    if (this.volumesInUseReporter === undefined || reported.has(name)) return false;
    await this.volumesInUseReporter(signal);
    this.reportedVolumes.set(uid, reported.add(name));
    return true;
  }

  /** The attached volumes that Pods of this Node may still use, under the names that controllers look for before they detach. */
  async volumesInUse(): Promise<string[]> {
    if (!this.csiMountsLoaded) {
      let failure = "";
      // Mounts of an earlier run of the agent count as well.
      const entries = await readdir(this.podDataDirectory, { withFileTypes: true }).catch((error: unknown) => {
        if (isErrno(error, "ENOENT")) return [];
        throw error;
      });
      for (const entry of entries) {
        if (!entry.isDirectory()) continue;
        try {
          const uid = decodeURIComponent(entry.name);
          if (!this.csiMountsByPod.has(uid) && (await lstat(this.csiStatePath(uid))).isFile()) await this.csiMountState(uid);
        } catch (error) {
          if (isErrno(error, "ENOENT")) continue;
          failure = "CSI volumes in use could not be read for " + entry.name + ": " + String(error);
        }
      }
      if (failure !== "" && failure !== this.csiMountsError) console.error(failure);
      this.csiMountsError = failure;
      this.csiMountsLoaded = failure === "";
    }
    const csi = [...this.csiMountsByPod.values()].flatMap((mounts) => [...mounts.values()])
      .filter((mount) => mount.unattached !== true).map((mount) => `kubernetes.io/csi/${mount.driver}^${mount.volumeId}`);
    return [...new Set([...csi, ...await this.flexMounter.volumesInUse()])].sort();
  }

  private async prepareFlexVolume(
    context: PreparedPodVolumes, volumeName: string, sourceName: string, source: JsonRecord,
    fsGroup: number | undefined, readOnly: boolean, bound?: BoundPersistentVolume,
  ): Promise<PodVolume> {
    const uid = stringValue(context.pod.metadata.uid);
    const namespace = stringValue(context.pod.metadata.namespace);
    const podName = stringValue(context.pod.metadata.name);
    const driver = stringValue(source.driver);
    if (uid === undefined || namespace === undefined || podName === undefined || driver === undefined || driver === "") {
      throw new Error("FlexVolume requires a driver and Pod identity");
    }
    flexDriverDirectory(driver);
    const secretRef = record(source.secretRef);
    let secrets: Record<string, string> = {};
    if (secretRef !== undefined) {
      const name = stringValue(secretRef.name);
      const secretNamespace = stringValue(secretRef.namespace) || namespace;
      if (!name) throw new Error("FlexVolume secret reference requires a name");
      const secret = await this.api.get<KubernetesObject>(
        `/api/v1/namespaces/${encodeURIComponent(secretNamespace)}/secrets/${encodeURIComponent(name)}`, context.signal,
      );
      secrets = Object.fromEntries(Object.entries(record(secret.data) ?? {}).map(([key, value]) => {
        if (typeof value !== "string") throw new Error("FlexVolume secret data must be base64 encoded");
        return [key, decodeBase64(value).toString("base64")];
      }));
    }
    const spec: FlexVolumeSpec = { driver, name: sourceName, source, readOnly: readOnly || source.readOnly === true };
    const prepared = await this.flexMounter.prepare({
      spec, podUID: uid, volumeName, podName, namespace,
      serviceAccount: stringValue(record(context.pod.spec)?.serviceAccountName) ?? "",
      attachedDevice: async (uniqueName) => {
        await this.reportVolumeInUse(uid, volumeName, context.signal);
        const node = await this.api.get<KubernetesObject>(`/api/v1/nodes/${encodeURIComponent(this.nodeName)}`, context.signal);
        const attachment = records(record(node.status)?.volumesAttached).find((entry) => entry.name === uniqueName);
        return attachment === undefined ? undefined : stringValue(attachment.devicePath) ?? "";
      },
      ...(fsGroup === undefined ? {} : { fsGroup }),
      ...this.volumeOwnership(context, fsGroup),
      ...(Object.keys(secrets).length === 0 ? {} : { secrets }),
      ...(context.signal === undefined ? {} : { signal: context.signal }),
    });
    if (bound !== undefined) await this.expandFlexVolume(context, bound, spec, volumeName);
    return { path: prepared.path, kind: "flexVolume", readOnly: prepared.readOnly, selinuxRelabel: prepared.selinuxRelabel };
  }

  private async expandFlexVolume(context: PreparedPodVolumes, bound: BoundPersistentVolume, spec: FlexVolumeSpec, volumeName: string): Promise<void> {
    const uid = stringValue(context.pod.metadata.uid), namespace = stringValue(bound.claim.metadata.namespace);
    const claimName = stringValue(bound.claim.metadata.name), volumeUID = stringValue(bound.volume.metadata.uid) ?? bound.volumeName;
    const target = parseResourceQuantity(record(bound.volume.spec?.capacity)?.storage, "storage");
    const status = record(bound.claim.status) ?? {};
    const current = parseResourceQuantity(record(status.capacity)?.storage, "storage");
    const resizeStatus = stringValue(record(status.allocatedResourceStatuses)?.storage) ?? "";
    const annotations = record(bound.claim.metadata.annotations) ?? {};
    const modes = Array.isArray(bound.claim.spec?.accessModes) ? bound.claim.spec.accessModes : [];
    const shared = resizeStatus === "" && target !== undefined && current !== undefined && current >= target && modes.includes("ReadWriteMany") &&
      !Object.hasOwn(annotations, "volume.kubernetes.io/node-expansion-not-required");
    if (uid === undefined || namespace === undefined || claimName === undefined || target === undefined || current === undefined ||
      current <= 0n || target <= 0n || !(shared || resizeStatus === "NodeResizePending" || resizeStatus === "NodeResizeInProgress" ||
        (resizeStatus === "" && current < target))) return;
    const path = `/api/v1/namespaces/${encodeURIComponent(namespace)}/persistentvolumeclaims/${encodeURIComponent(claimName)}`;
    let claim: CsiClaimResizeState = { name: claimName, namespace, status, annotations,
      ...(stringValue(bound.claim.metadata.resourceVersion) === undefined ? {} : { resourceVersion: stringValue(bound.claim.metadata.resourceVersion) }) };
    if (!shared && resizeStatus !== "NodeResizeInProgress") {
      const updated = await this.api.patchStatus<KubernetesObject>(path, claim.resourceVersion,
        { allocatedResourceStatuses: { storage: "NodeResizeInProgress" } }, context.signal);
      claim = { ...claim, resourceVersion: stringValue(updated.metadata.resourceVersion), status: record(updated.status) ?? status };
    }
    await this.flexMounter.expand({ spec, podUID: uid, volumeName, volumeUID, oldSize: current, newSize: target,
      ...(context.signal === undefined ? {} : { signal: context.signal }) });
    if (!shared) await this.finishCsiNodeExpansion(context, claim, current > target ? current : target);
  }

  async csiVolumeReports(
    pod: KubernetesObject,
    includeHealth: boolean,
    signal?: AbortSignal,
  ): Promise<CsiVolumeReports> {
    const uid = stringValue(pod.metadata.uid);
    if (uid === undefined) {
      return {
        stats: [],
        health: new Map(),
        mountedNames: new Set(),
        statsSupportedNames: new Set(),
        statsUpdatedNames: new Set(),
        driverKnownNames: new Set(),
        healthSupportedNames: new Set(),
        healthUpdatedNames: new Set(),
      };
    }
    const mounts = await this.csiMountState(uid);
    const namespace = stringValue(pod.metadata.namespace) ?? "default";
    const specsByName = new Map(records(record(pod.spec)?.volumes).flatMap((volume) => {
      const name = stringValue(volume.name);
      return name === undefined ? [] : [[name, volume] as const];
    }));
    const stats: CsiVolumeStats[] = [];
    const health = new Map<string, CsiVolumeHealth["healthConditions"]>();
    const mountedNames = new Set(mounts.keys());
    const statsSupportedNames = new Set<string>();
    const statsUpdatedNames = new Set<string>();
    const driverKnownNames = new Set<string>();
    const healthSupportedNames = new Set<string>();
    const healthUpdatedNames = new Set<string>();

    const nfsCandidates = [...specsByName].filter(([, volume]) =>
      record(volume.nfs) !== undefined || record(volume.persistentVolumeClaim) !== undefined || record(volume.ephemeral) !== undefined);
    if (nfsCandidates.length > 0 && process.platform === "linux") {
      const root = join(this.podDataDirectory, encodeURIComponent(uid), "volumes", "kubernetes.io~nfs");
      const targets = new Set(await this.nfsMounter.mountedTargetsWithin(root));
      const mounted = nfsCandidates.flatMap(([name, volume]) => {
        const path = join(root, encodeURIComponent(name), "mount");
        return targets.has(path) ? [{ name, volume, path }] : [];
      });
      for (let offset = 0; offset < mounted.length; offset += 8) {
        if (signal?.aborted) break;
        await Promise.all(mounted.slice(offset, offset + 8).map(async ({ name, volume, path }) => {
          mountedNames.add(name);
          driverKnownNames.add(name);
          statsSupportedNames.add(name);
          try {
            const claimName = podVolumeClaimName(pod, volume);
            stats.push({ name, time: new Date().toISOString(), ...await this.nfsMounter.volumeStats(path),
              ...(claimName === undefined ? {} : { pvcRef: { name: claimName, namespace } }) });
            statsUpdatedNames.add(name);
          } catch (error) {
            if (!signal?.aborted) console.error(`NFS volume statistics unavailable for ${name}`, error);
          }
        }));
      }
    }

    const localRoot = join(this.podDataDirectory, encodeURIComponent(uid), "volumes", "kubernetes.io~local-volume");
    const hasClaims = [...specsByName.values()].some((volume) =>
      record(volume.persistentVolumeClaim) !== undefined || record(volume.ephemeral) !== undefined);
    const localTargets = new Set(hasClaims ? await this.localMounter.mountedTargetsWithin(localRoot) : []);
    const localVolumes = [...specsByName].flatMap(([name, volume]) => {
      const path = join(localRoot, encodeURIComponent(name), "mount");
      return localTargets.has(path) ? [{ name, volume, path }] : [];
    });
    for (let offset = 0; offset < localVolumes.length; offset += 8) {
      if (signal?.aborted) break;
      await Promise.all(localVolumes.slice(offset, offset + 8).map(async ({ name, volume, path }) => {
        mountedNames.add(name);
        driverKnownNames.add(name);
        statsSupportedNames.add(name);
        try {
          const claimName = podVolumeClaimName(pod, volume);
          stats.push({ name, time: new Date().toISOString(), ...await this.filesystemStats.collect(path),
            ...(claimName === undefined ? {} : { pvcRef: { name: claimName, namespace } }) });
          statsUpdatedNames.add(name);
        } catch (error) {
          if (!signal?.aborted) console.error(`Local volume statistics unavailable for ${name}`, error);
        }
      }));
    }

    const iscsiCandidates = [...specsByName].filter(([, volume]) =>
      record(volume.iscsi) !== undefined || record(volume.persistentVolumeClaim) !== undefined || record(volume.ephemeral) !== undefined);
    const iscsiRoot = join(this.podDataDirectory, encodeURIComponent(uid), "volumes", "kubernetes.io~iscsi");
    const iscsiTargets = new Set(iscsiCandidates.length > 0 && process.platform === "linux"
      ? await this.iscsiMounter.mountedTargetsWithin(iscsiRoot) : []);
    const iscsiVolumes = iscsiCandidates.flatMap(([name, volume]) => {
      const path = join(iscsiRoot, encodeURIComponent(name), "mount");
      return iscsiTargets.has(path) ? [{ name, volume, path }] : [];
    });
    for (let offset = 0; offset < iscsiVolumes.length; offset += 8) {
      if (signal?.aborted) break;
      await Promise.all(iscsiVolumes.slice(offset, offset + 8).map(async ({ name, volume, path }) => {
        mountedNames.add(name);
        driverKnownNames.add(name);
        statsSupportedNames.add(name);
        try {
          const claimName = podVolumeClaimName(pod, volume);
          stats.push({ name, time: new Date().toISOString(), ...await this.filesystemStats.collect(path),
            ...(claimName === undefined ? {} : { pvcRef: { name: claimName, namespace } }) });
          statsUpdatedNames.add(name);
        } catch (error) {
          if (!signal?.aborted) console.error(`iSCSI volume statistics unavailable for ${name}`, error);
        }
      }));
    }

    const fcCandidates = [...specsByName].filter(([, volume]) =>
      record(volume.fc) !== undefined || record(volume.persistentVolumeClaim) !== undefined || record(volume.ephemeral) !== undefined);
    const fcRoot = join(this.podDataDirectory, encodeURIComponent(uid), "volumes", "kubernetes.io~fc");
    const fcTargets = new Set(fcCandidates.length > 0 && process.platform === "linux"
      ? await this.fibreChannelMounter.mountedTargetsWithin(fcRoot) : []);
    for (const [name, volume] of fcCandidates) {
      if (signal?.aborted) break;
      const path = join(fcRoot, encodeURIComponent(name), "mount");
      if (!fcTargets.has(path)) continue;
      mountedNames.add(name);
      driverKnownNames.add(name);
      statsSupportedNames.add(name);
      try {
        const claimName = podVolumeClaimName(pod, volume);
        stats.push({ name, time: new Date().toISOString(), ...await this.filesystemStats.collect(path),
          ...(claimName === undefined ? {} : { pvcRef: { name: claimName, namespace } }) });
        statsUpdatedNames.add(name);
      } catch (error) {
        if (!signal?.aborted) console.error(`Fibre Channel volume statistics unavailable for ${name}`, error);
      }
    }

    for (const { name, path } of await this.flexMounter.metricVolumes(uid)) {
      if (signal?.aborted) break;
      mountedNames.add(name);
      driverKnownNames.add(name);
      statsSupportedNames.add(name);
      try {
        const volume = specsByName.get(name);
        const claimName = volume === undefined ? undefined : podVolumeClaimName(pod, volume);
        stats.push({ name, time: new Date().toISOString(), ...await this.filesystemStats.collect(path),
          ...(claimName === undefined ? {} : { pvcRef: { name: claimName, namespace } }) });
        statsUpdatedNames.add(name);
      } catch (error) {
        if (!signal?.aborted) console.error(`FlexVolume statistics unavailable for ${name}`, error);
      }
    }

    const mountList = [...mounts.values()];
    for (let offset = 0; offset < mountList.length; offset += 8) {
      if (signal?.aborted) break;
      const batch = mountList.slice(offset, offset + 8);
      await Promise.all(batch.map(async (mount) => {
        if (signal?.aborted) return;
        const driver = this.csiPlugins.getDriver(mount.driver);
        if (driver === undefined) return;
        driverKnownNames.add(mount.name);
        const volume = specsByName.get(mount.name);
        const claimName = volume === undefined ? undefined : podVolumeClaimName(pod, volume);
        const pvcRef = claimName === undefined ? undefined : { name: claimName, namespace };
        const requests: Promise<void>[] = [];

        if (driver.supports("GET_VOLUME_STATS")) {
          statsSupportedNames.add(mount.name);
          requests.push((async () => {
            try {
              const response = await driver.call<JsonRecord>("NodeGetVolumeStats", {
                volume_id: mount.volumeId,
                volume_path: mount.targetPath,
              }, signal);
              if (!Array.isArray(response.usage)) throw new Error("NodeGetVolumeStats returned no usage list");
              const sample: CsiVolumeStats = {
                name: mount.name,
                time: new Date().toISOString(),
                ...(pvcRef === undefined ? {} : { pvcRef }),
              };
              for (const usage of records(response.usage)) {
                const unit = stringValue(usage.unit);
                if (unit === "BYTES") {
                  sample.availableBytes = nonNegativeInteger(usage.available, "available bytes");
                  sample.capacityBytes = nonNegativeInteger(usage.total, "total bytes");
                  sample.usedBytes = nonNegativeInteger(usage.used, "used bytes");
                } else if (unit === "INODES") {
                  sample.inodesFree = nonNegativeInteger(usage.available, "available inodes");
                  sample.inodes = nonNegativeInteger(usage.total, "total inodes");
                  sample.inodesUsed = nonNegativeInteger(usage.used, "used inodes");
                }
              }
              if (sample.capacityBytes !== undefined || sample.inodes !== undefined) {
                stats.push(sample);
                statsUpdatedNames.add(mount.name);
              } else {
                console.error(`CSI NodeGetVolumeStats returned no recognized usage units for ${mount.driver}/${mount.volumeId}`);
              }
            } catch (error) {
              if (!signal?.aborted) console.error(`CSI volume statistics unavailable for ${mount.name}`, error);
            }
          })());
        }

        if (includeHealth && driver.supports("GET_VOLUME_HEALTH")) {
          healthSupportedNames.add(mount.name);
          requests.push((async () => {
            try {
              const response = await driver.call<JsonRecord>("NodeGetVolumeHealth", {
                volume_id: mount.volumeId,
                volume_publish_path: mount.targetPath,
                ...(mount.stagePath === undefined ? {} : { staging_target_path: mount.stagePath }),
              }, signal);
              const volumeHealth = record(response.volume_health);
              if (volumeHealth === undefined) throw new Error("NodeGetVolumeHealth returned no volume health object");
              const conditions: CsiVolumeHealth["healthConditions"] = [];
              const identities = new Set<string>();
              for (const entry of records(volumeHealth.health_statuses).slice(0, 16)) {
                const rawStatus = stringValue(entry.status);
                const status = rawStatus === "INACCESSIBLE"
                  ? "Inaccessible"
                  : rawStatus === "DATA_LOSS"
                    ? "DataLoss"
                    : rawStatus === "DEGRADED"
                      ? "Degraded"
                      : undefined;
                if (status === undefined) continue;
                const reason = stringValue(entry.reason) ?? "";
                const identity = `${status}\0${reason}`;
                if (identities.has(identity)) continue;
                identities.add(identity);
                const message = stringValue(entry.message);
                conditions.push({ status, reason, ...(message === undefined ? {} : { message }) });
              }
              health.set(mount.name, conditions);
              healthUpdatedNames.add(mount.name);
            } catch (error) {
              if (!signal?.aborted) console.error(`CSI volume health unavailable for ${mount.name}`, error);
            }
          })());
        }
        await Promise.all(requests);
      }));
    }

    return {
      stats,
      health,
      mountedNames,
      statsSupportedNames,
      statsUpdatedNames,
      driverKnownNames,
      healthSupportedNames,
      healthUpdatedNames,
    };
  }

  async localVolumeUsage(pod: KubernetesObject): Promise<PodLocalVolumeUsage[]> {
    const uid = stringValue(pod.metadata.uid);
    if (uid === undefined) throw new Error("Pod UID is required to measure local volume usage");
    const volumeRoot = join(this.podDataDirectory, encodeURIComponent(uid), "volumes");
    const result: PodLocalVolumeUsage[] = [];
    for (const volume of records(record(pod.spec)?.volumes)) {
      const name = stringValue(volume.name);
      if (name === undefined || name === "") continue;
      const sourceKey = Object.keys(volume).find((key) => key !== "name");
      if (sourceKey === undefined) continue;
      const source = record(volume[sourceKey]) ?? {};
      const medium = stringValue(source.medium) ?? "";
      if (sourceKey === "emptyDir" && (medium === "Memory" || medium.startsWith("HugePages"))) continue;
      if (!["emptyDir", "hostPath", "configMap", "secret", "downwardAPI", "projected"].includes(sourceKey)) continue;
      const path = sourceKey === "hostPath"
        ? stringValue(source.path)
        : join(volumeRoot, encodeURIComponent(name));
      if (path === undefined) continue;
      const usedBytes = await this.measureDiskUsage(path);
      const sizeLimit = sourceKey === "emptyDir" && source.sizeLimit !== undefined
        ? parseResourceQuantity(source.sizeLimit, "ephemeral-storage")
        : undefined;
      if (sourceKey === "emptyDir" && source.sizeLimit !== undefined && sizeLimit === undefined) {
        throw new Error(`emptyDir ${name} has an invalid sizeLimit`);
      }
      result.push({
        name,
        kind: sourceKey,
        usedBytes,
        ...(sizeLimit === undefined ? {} : { sizeLimitBytes: sizeLimit }),
      });
    }
    return result;
  }

  async pathUsage(path: string): Promise<bigint> {
    return this.measureDiskUsage(path, false);
  }

  private async measureDiskUsage(path: string, missingAsZero = true): Promise<bigint> {
    let metadata;
    try {
      metadata = await lstat(path, { bigint: true });
    } catch (error) {
      if (isErrno(error, "ENOENT") && missingAsZero) return 0n;
      throw error;
    }
    const dedupedInodes = new Set<string>();
    try { return await this.measureDiskUsageWithin(path, metadata.dev, dedupedInodes, metadata); }
    catch (error) {
      // A tree nested beyond PATH_MAX must still count towards storage limits.
      if (!isErrno(error, "ENAMETOOLONG")) throw error;
      const { stdout } = await runFile("du", ["-s", "-x", "-k", "--", path], { timeout: 60_000 });
      return BigInt(stdout.split("\t")[0]!) * 1024n;
    }
  }

  private async measureDiskUsageWithin(
    path: string,
    device: bigint,
    dedupedInodes: Set<string>,
    knownMetadata?: BigIntStats,
  ): Promise<bigint> {
    let metadata = knownMetadata;
    if (metadata === undefined) {
      try {
        metadata = await lstat(path, { bigint: true });
      } catch (error) {
        if (isErrno(error, "ENOENT")) return 0n;
        throw error;
      }
    }
    if (metadata.dev !== device) return 0n;
    if (metadata.nlink > 1n) {
      const inode = `${metadata.dev}:${metadata.ino}`;
      if (dedupedInodes.has(inode)) return 0n;
      dedupedInodes.add(inode);
    }
    let used = metadata.blocks * 512n;
    if (metadata.isDirectory()) {
      let entries;
      try {
        entries = await readdir(path, { withFileTypes: true });
      } catch (error) {
        if (isErrno(error, "ENOENT")) return used;
        throw error;
      }
      for (let offset = 0; offset < entries.length; offset += diskUsageMetadataConcurrency) {
        const paths = entries.slice(offset, offset + diskUsageMetadataConcurrency).map((entry) => join(path, entry.name));
        const metadata = await Promise.all(paths.map(async (child) => {
          try {
            return await lstat(child, { bigint: true });
          } catch (error) {
            if (isErrno(error, "ENOENT")) return undefined;
            throw error;
          }
        }));
        for (let index = 0; index < paths.length; index++) {
          const child = metadata[index];
          if (child !== undefined) used += await this.measureDiskUsageWithin(paths[index]!, device, dedupedInodes, child);
        }
      }
    }
    return used;
  }

  private async prepareEmptyDir(path: string, source: JsonRecord, fsGroup: number | undefined, pod: KubernetesObject): Promise<PodVolume> {
    const mode = this.emptyDirVolumeMode && source.mode != null ? source.mode : 0o777;
    if (typeof mode !== "number" || !Number.isInteger(mode) || mode < 0 || mode > 0o1777) {
      throw new Error("emptyDir.mode must be between 0000 and 01777");
    }
    await mkdir(path, { recursive: true, mode });
    const medium = stringValue(source.medium) ?? "";
    if (medium === "Memory") {
      const sizeLimit = source.sizeLimit === undefined ? undefined : parseResourceQuantity(source.sizeLimit, "memory");
      if (source.sizeLimit !== undefined && sizeLimit === undefined) throw new Error("emptyDir.sizeLimit is not a valid resource quantity");
      await this.ensureTmpfs(path, sizeLimit, mode);
    } else if (medium === "HugePages" || medium.startsWith("HugePages-")) {
      await ensureHugePageVolume(path, hugePageVolumeSize(medium, pod));
    } else if (medium !== "") {
      throw new Error(`emptyDir medium ${medium} is not supported on this node`);
    }
    const current = await stat(path);
    const identity = `${current.dev}:${current.ino}:${mode}`;
    if (this.emptyDirPermissions.get(path) !== identity) {
      if (process.platform !== "win32") await chmod(path, mode);
      this.clearFsGroupCache(path);
      this.emptyDirPermissions.set(path, identity);
    }
    if (fsGroup !== undefined) await this.applyFsGroup(path, fsGroup);
    return { path, kind: "emptyDir", readOnly: false, selinuxRelabel: true };
  }


  private async ensureMemoryProjection(path: string): Promise<void> {
    await mkdir(path, { recursive: true, mode: 0o755 });
    await this.ensureTmpfs(path, undefined, 0o755);
  }

  private async ensureTmpfs(path: string, sizeLimit: bigint | undefined, mode = 0o777): Promise<void> {
    const mountInfo = await readFile("/proc/self/mountinfo", "utf8").catch(() => "");
    const escapedPath = path.replace(/\\/g, "\\134").replace(/ /g, "\\040").replace(/\t/g, "\\011").replace(/\n/g, "\\012");
    const existing = mountInfo.split("\n").find((line) => line.split(" - ")[0]?.split(" ")[4] === escapedPath);
    if (existing !== undefined) {
      if (existing.split(" - ")[1]?.split(" ")[0] !== "tmpfs") throw new Error(`emptyDir path ${path} is mounted with a non-tmpfs filesystem`);
      return;
    }
    const options = ["mode=0" + mode.toString(8)];
    if (this.tmpfsNoSwap) options.push("noswap");
    if (sizeLimit !== undefined && sizeLimit > 0n) options.push(`size=${sizeLimit.toString()}`);
    await runFile("mount", ["-t", "tmpfs", "-o", options.join(","), "tmpfs", path], { timeout: 15_000 });
  }

  private async prepareHostPath(source: JsonRecord): Promise<PodVolume> {
    const path = stringValue(source.path);
    if (path === undefined || !isAbsolute(path)) throw new Error("hostPath.path must be an absolute path");
    const type = stringValue(source.type) ?? "";
    if (type === "DirectoryOrCreate") {
      try {
        await stat(path);
      } catch (error) {
        if (!isErrno(error, "ENOENT")) throw error;
        await mkdir(path, { recursive: true, mode: 0o755 });
        await chmod(path, 0o755);
      }
      if (!(await stat(path)).isDirectory()) throw new Error(`hostPath ${path} is not a directory`);
    } else if (type === "FileOrCreate") {
      await mkdir(dirname(path), { recursive: true, mode: 0o755 });
      try {
        await writeFile(path, Buffer.alloc(0), { flag: "wx", mode: 0o644 });
      } catch (error) {
        if (!isErrno(error, "EEXIST")) throw error;
      }
      if (!(await stat(path)).isFile()) throw new Error(`hostPath ${path} is not a regular file`);
    }
    if (type !== "" && type !== "DirectoryOrCreate" && type !== "FileOrCreate") {
      const existing = await stat(path).catch((error: unknown) => {
        if (isErrno(error, "ENOENT")) throw new Error(`hostPath ${path} does not exist`);
        throw error;
      });
      const valid = type === "Directory" ? existing.isDirectory()
        : type === "File" ? existing.isFile()
          : type === "Socket" ? existing.isSocket()
            : type === "CharDevice" ? existing.isCharacterDevice()
              : type === "BlockDevice" ? existing.isBlockDevice()
                : false;
      if (!valid) throw new Error(`hostPath ${path} does not match type ${type}`);
    }
    return { path, kind: "hostPath", readOnly: false, selinuxRelabel: false };
  }

  private projectionUser(defaultUser: unknown, itemUser?: unknown): number | undefined {
    if (!this.atomicWriteVolumeUserFields) return undefined;
    const user = itemUser ?? defaultUser;
    if (user == null) return undefined;
    if (typeof user !== "number" || !Number.isInteger(user) || user < 0 || user > 2_147_483_647) {
      throw new Error("projection user must be a valid Unix user ID");
    }
    return user;
  }

  private async objectFiles(
    context: PreparedPodVolumes,
    kind: ResourceKind,
    nameValue: unknown,
    itemsValue: unknown,
    defaultModeValue: unknown,
    optionalValue: unknown,
    defaultUser?: unknown,
  ): Promise<Map<string, ProjectedFile>> {
    const optional = optionalValue === true;
    const name = stringValue(nameValue);
    if (name === undefined || name === "") throw new Error(`${kind} volume reference requires a name`);
    let object: KubernetesObject;
    try {
      object = await this.getResource(context, kind, name);
    } catch (error) {
      if (!optional || !isNotFound(error)) throw error;
      object = { apiVersion: "v1", kind: kind === "secrets" ? "Secret" : "ConfigMap", metadata: { name } };
    }
    const defaultMode = safeMode(defaultModeValue);
    const data = new Map<string, Buffer>();
    const objectData = record(object.data) ?? {};
    for (const [key, value] of Object.entries(objectData)) {
      if (typeof value !== "string") continue;
      data.set(key, kind === "secrets" ? decodeBase64(value) : Buffer.from(value, "utf8"));
    }
    if (kind === "configmaps") {
      const binaryData = record(object.binaryData) ?? {};
      for (const [key, value] of Object.entries(binaryData)) {
        if (typeof value === "string") data.set(key, decodeBase64(value));
      }
    }
    const items = records(itemsValue);
    const files = new Map<string, ProjectedFile>();
    if (items.length === 0) {
      const user = this.projectionUser(defaultUser);
      for (const [key, value] of data) files.set(safeRelativePath(key), { data: value, mode: defaultMode, ...(user === undefined ? {} : { user }) });
      return files;
    }
    for (const item of items) {
      const key = stringValue(item.key);
      const path = stringValue(item.path);
      if (key === undefined || path === undefined) throw new Error(`${kind} volume items require key and path`);
      const value = data.get(key);
      if (value === undefined) {
        if (optional) continue;
        throw new Error(`${kind} ${name} does not contain key ${key}`);
      }
      const target = safeRelativePath(path);
      const user = this.projectionUser(defaultUser, item.user);
      files.set(target, { data: value, mode: safeMode(item.mode, defaultMode), ...(user === undefined ? {} : { user }) });
    }
    return files;
  }

  private async downwardFiles(
    context: PreparedPodVolumes,
    items: JsonRecord[],
    defaultModeValue: unknown,
    defaultUser?: unknown,
  ): Promise<Map<string, ProjectedFile>> {
    const defaultMode = safeMode(defaultModeValue);
    const files = new Map<string, ProjectedFile>();
    for (const item of items) {
      const path = stringValue(item.path);
      if (path === undefined) throw new Error("downwardAPI item path is required");
      let value: string | undefined;
      const fieldRef = record(item.fieldRef);
      if (fieldRef !== undefined) {
        const fieldPath = stringValue(fieldRef.fieldPath);
        if (fieldPath === undefined) throw new Error("downwardAPI fieldRef.fieldPath is required");
        value = fieldValue(context.pod, fieldPath);
      } else {
        const resourceRef = record(item.resourceFieldRef);
        if (resourceRef !== undefined) {
          const spec = record(context.pod.spec) ?? {};
          const candidates = [...records(spec.initContainers), ...records(spec.containers)];
          const containerName = stringValue(resourceRef.containerName);
          const selected = containerName === undefined || containerName === ""
            ? candidates[0]
            : candidates.find((entry) => entry.name === containerName);
          if (selected === undefined) throw new Error(`downwardAPI resourceFieldRef container ${containerName ?? ""} was not found`);
          value = await this.resourceValue(context, selected, resourceRef);
        }
      }
      if (value === undefined) throw new Error(`downwardAPI item ${path} references an unsupported or unavailable Pod field`);
      const target = safeRelativePath(path);
      const user = this.projectionUser(defaultUser, item.user);
      files.set(target, { data: Buffer.from(value, "utf8"), mode: safeMode(item.mode, defaultMode), ...(user === undefined ? {} : { user }) });
    }
    return files;
  }

  private async projectedFiles(context: PreparedPodVolumes, source: JsonRecord, volume: string, fsGroup?: number): Promise<Map<string, ProjectedFile>> {
    const files = new Map<string, ProjectedFile>();
    const defaultMode = safeMode(source.defaultMode);
    for (const [index, projection] of records(source.sources).entries()) {
      const kinds = Object.keys(projection).filter((key) => projection[key] != null);
      if (kinds.length > 1) throw new Error("each projected volume source may define only one projection");
      const kind = kinds[0];
      if (kind === undefined) continue;
      const value = record(projection[kind]);
      if (value === undefined) throw new Error(`projected volume source ${kind} must be an object`);
      let projected = new Map<string, ProjectedFile>();
      if (kind === "configMap" || kind === "secret") {
        projected = await this.objectFiles(
          context,
          kind === "configMap" ? "configmaps" : "secrets",
          value.name,
          value.items,
          defaultMode,
          value.optional,
          source.defaultUser,
        );
      } else if (kind === "downwardAPI") {
        projected = await this.downwardFiles(context, records(value.items), defaultMode, source.defaultUser);
      } else if (kind === "serviceAccountToken") {
        const path = stringValue(value.path);
        if (path === undefined) throw new Error("serviceAccountToken.path is required");
        const token = await this.serviceAccountToken(context, value);
        const user = this.projectionUser(source.defaultUser, value.user);
        projected.set(safeRelativePath(path), { data: Buffer.from(token, "utf8"),
          mode: fsGroup === undefined && user === undefined ? defaultMode : 0o600, ...(user === undefined ? {} : { user }) });
      } else if (kind === "clusterTrustBundle") {
        if (!this.certificateProjections.clusterTrustBundle) throw new Error("ClusterTrustBundle projection is not supported in static kubelet mode");
        const path = stringValue(value.path);
        if (path === undefined) throw new Error("clusterTrustBundle.path is required");
        const bundles = await this.projectTrustBundles(context, value);
        const user = this.projectionUser(source.defaultUser, value.user);
        projected.set(safeRelativePath(path), { data: Buffer.from(bundles, "utf8"),
          mode: fsGroup === undefined && user === undefined ? defaultMode : 0o600, ...(user === undefined ? {} : { user }) });
      } else if (kind === "podCertificate") {
        if (!this.certificateProjections.podCertificate) throw new Error("unimplemented");
        const credential = await this.podCertificates.credential(context.pod, volume, index, value, context.signal);
        const user = this.projectionUser(source.defaultUser, value.user);
        const mode = user !== undefined || fsGroup !== undefined ? 0o600 : defaultMode;
        for (const [path, data] of [
          [value.credentialBundlePath, credential.key + credential.chain],
          [value.keyPath, credential.key],
          [value.certificateChainPath, credential.chain],
        ] as const) {
          if (typeof path !== "string" || path === "") continue;
          projected.set(safeRelativePath(path), { data: Buffer.from(data, "utf8"), mode, ...(user === undefined ? {} : { user }) });
        }
      } else {
        throw new Error(`projected volume source ${kind} is not supported yet`);
      }
      for (const [path, file] of projected) files.set(path, file);
    }
    return files;
  }

  private async projectTrustBundles(context: PreparedPodVolumes, projection: JsonRecord): Promise<string> {
    const name = stringValue(projection.name);
    const signer = stringValue(projection.signerName);
    if ((name === undefined) === (signer === undefined) || (name !== undefined && projection.labelSelector !== undefined)) {
      throw new Error("clusterTrustBundle requires either name or signerName with an optional labelSelector");
    }
    let bundles: KubernetesObject[];
    if (name !== undefined) {
      const key = `clustertrustbundles/${name}`;
      let pending = context.resources.get(key);
      if (pending === undefined) {
        pending = this.api.get<KubernetesObject>(`/apis/certificates.k8s.io/v1/clustertrustbundles/${encodeURIComponent(name)}`, context.signal);
        context.resources.set(key, pending);
      }
      try { bundles = [await pending]; }
      catch (error) {
        if (projection.optional !== true || !isNotFound(error)) throw error;
        bundles = [];
      }
    } else if (projection.labelSelector === undefined || projection.labelSelector === null) {
      bundles = [];
    } else {
      context.trustBundles ??= this.api.list<KubernetesObject>("/apis/certificates.k8s.io/v1/clustertrustbundles", context.signal)
        .then((list) => list.items);
      bundles = (await context.trustBundles).filter((bundle) => bundle.spec?.signerName === signer &&
        matchesTrustBundleSelector(bundle, projection.labelSelector));
    }
    if (bundles.length === 0 && projection.optional !== true) throw new Error("clusterTrustBundle selection matched no bundles");
    return normalizeTrustBundles(bundles.map((bundle) => {
      const trust = stringValue(bundle.spec?.trustBundle);
      if (trust === undefined) throw new Error("ClusterTrustBundle has no trustBundle");
      return trust;
    }));
  }

  private async serviceAccountToken(context: PreparedPodVolumes, projection: JsonRecord): Promise<string> {
    const pod = context.pod;
    const uid = stringValue(pod.metadata.uid);
    const namespace = stringValue(pod.metadata.namespace);
    if (uid === undefined || namespace === undefined) throw new Error("Pod UID and namespace are required for service account token projection");
    const spec = record(pod.spec) ?? {};
    const serviceAccountName = stringValue(spec.serviceAccountName) ?? "default";
    const audience = stringValue(projection.audience) ?? "";
    const requestedSeconds = numberValue(projection.expirationSeconds) ?? 3_600;
    if (requestedSeconds < 600) throw new Error("serviceAccountToken.expirationSeconds must be at least 600");
    const cacheKey = `${uid}/${serviceAccountName}/${audience}/${requestedSeconds}/${stringValue(projection.path) ?? ""}`;
    const now = Date.now();
    const cached = this.tokenCache.get(cacheKey);
    if (cached !== undefined && now < cached.refreshAt && now < cached.expiresAt) return cached.value;

    const request = {
      apiVersion: "authentication.k8s.io/v1",
      kind: "TokenRequest",
      spec: {
        ...(audience === "" ? {} : { audiences: [audience] }),
        expirationSeconds: requestedSeconds,
        boundObjectRef: {
          apiVersion: "v1",
          kind: "Pod",
          name: stringValue(pod.metadata.name) ?? "",
          uid,
        },
      },
    };
    const response = await this.api.create<KubernetesObject>(
      `/api/v1/namespaces/${encodeURIComponent(namespace)}/serviceaccounts/${encodeURIComponent(serviceAccountName)}/token`,
      request,
      context.signal,
    );
    const status = record(response.status) ?? {};
    const token = stringValue(status.token);
    if (token === undefined || token === "") throw new Error("TokenRequest returned an empty service account token");
    const expirationTimestamp = stringValue(status.expirationTimestamp);
    const expiresAt = expirationTimestamp === undefined
      ? now + requestedSeconds * 1_000
      : Date.parse(expirationTimestamp);
    if (!Number.isFinite(expiresAt) || expiresAt <= now) throw new Error("TokenRequest returned an invalid expirationTimestamp");
    this.tokenCache.set(cacheKey, {
      value: token,
      expiresAt,
      refreshAt: Math.min(now + (expiresAt - now) * 0.8, now + 24 * 60 * 60 * 1_000),
    });
    return token;
  }

  private async resourceValue(context: PreparedPodVolumes, container: JsonRecord, selector: JsonRecord): Promise<string> {
    const resource = stringValue(selector.resource) ?? "";
    const resourceName = resource.slice("limits.".length);
    let fallback: unknown;
    if (resource.startsWith("limits.") && ["cpu", "memory", "ephemeral-storage"].includes(resourceName)) {
      const limits = record(record(container.resources)?.limits) ?? {};
      const limit = parseResourceQuantity(limits[resourceName], resourceName);
      if (limit === undefined || limit === 0n) {
        context.nodeAllocatable ??= this.api.get<KubernetesObject>(`/api/v1/nodes/${encodeURIComponent(this.nodeName)}`, context.signal)
          .then((node) => record(record(node.status)?.allocatable) ?? {});
        const allocatable = await context.nodeAllocatable;
        const podLimits = record(record(record(context.pod.spec)?.resources)?.limits) ?? {};
        const podLimit = parseResourceQuantity(podLimits[resourceName], resourceName);
        if (allocatable[resourceName] !== undefined) {
          fallback = podLimit !== undefined && podLimit > 0n ? podLimits[resourceName] : allocatable[resourceName];
        }
      }
    }
    return resolveResourceValue(container, selector, fallback);
  }

  private async resolveEnvironment(
    pod: KubernetesObject,
    container: JsonRecord,
    context: PreparedPodVolumes,
  ): Promise<{ key: string; value: string }[]> {
    const environment = new Map<string, string>();
    const serviceEnv = serviceEnvironment(this.services?.() ?? [], stringValue(pod.metadata.namespace) ?? "default",
      record(pod.spec)?.enableServiceLinks !== false);
    for (const source of records(container.envFrom)) {
      const prefix = stringValue(source.prefix) ?? "";
      const configMap = record(source.configMapRef);
      const secret = record(source.secretRef);
      if ((configMap === undefined) === (secret === undefined)) throw new Error("envFrom must select one ConfigMap or Secret");
      const resourceKind: ResourceKind = secret === undefined ? "configmaps" : "secrets";
      const reference = configMap ?? secret ?? {};
      const name = stringValue(reference.name);
      if (name === undefined || name === "") throw new Error("envFrom reference requires a name");
      let resource: KubernetesObject;
      try {
        resource = await this.getResource(context, resourceKind, name);
      } catch (error) {
        if (reference.optional === true && isNotFound(error)) continue;
        throw error;
      }
      const data = record(resource.data) ?? {};
      for (const [key, value] of Object.entries(data)) {
        const envName = prefix + key;
        if (typeof value === "string" && validEnvironmentName(envName)) environment.set(envName, resourceKind === "secrets" ? decodeBase64(value).toString("utf8") : value);
      }
    }

    for (const env of records(container.env)) {
      const name = stringValue(env.name);
      if (name === undefined || name === "") continue;
      const valueFrom = record(env.valueFrom);
      if (valueFrom === undefined) {
        environment.set(name, expandValue(stringValue(env.value) ?? "", environment, serviceEnv));
        continue;
      }
      const resolved = await this.resolveValueFrom(pod, container, valueFrom, context);
      if (resolved !== undefined) environment.set(name, resolved);
    }
    for (const [name, value] of serviceEnv) if (!environment.has(name)) environment.set(name, value);
    return [...environment].map(([key, value]) => ({ key, value }));
  }

  private async resolveValueFrom(
    pod: KubernetesObject,
    container: JsonRecord,
    valueFrom: JsonRecord,
    context: PreparedPodVolumes,
  ): Promise<string | undefined> {
    const fieldRef = record(valueFrom.fieldRef);
    if (fieldRef !== undefined) {
      const fieldPath = stringValue(fieldRef.fieldPath);
      if (fieldPath === undefined) throw new Error("env.valueFrom.fieldRef.fieldPath is required");
      const value = fieldValue(pod, fieldPath);
      if (value === undefined) throw new Error(`env fieldRef ${fieldPath} is not supported`);
      return value;
    }
    const resourceRef = record(valueFrom.resourceFieldRef);
    if (resourceRef !== undefined) {
      const name = stringValue(resourceRef.containerName);
      let selected = container;
      if (name !== undefined && name !== "") {
        const spec = record(pod.spec) ?? {};
        const candidates = [...records(spec.initContainers), ...records(spec.containers)];
        const found = candidates.find((entry) => entry.name === name);
        if (found === undefined) throw new Error(`resourceFieldRef container ${name} was not found`);
        selected = found;
      }
      return this.resourceValue(context, selected, resourceRef);
    }
    for (const resourceKind of ["configMapKeyRef", "secretKeyRef"] as const) {
      const reference = record(valueFrom[resourceKind]);
      if (reference === undefined) continue;
      const kind: ResourceKind = resourceKind === "configMapKeyRef" ? "configmaps" : "secrets";
      const name = stringValue(reference.name);
      const key = stringValue(reference.key);
      if (name === undefined || key === undefined) throw new Error(`${resourceKind} requires name and key`);
      let resource: KubernetesObject;
      try {
        resource = await this.getResource(context, kind, name);
      } catch (error) {
        if (reference.optional === true && isNotFound(error)) return undefined;
        throw error;
      }
      const data = record(resource.data) ?? {};
      const value = data[key];
      if (typeof value !== "string") {
        if (reference.optional === true) return undefined;
        throw new Error(`${kind} ${name} does not contain key ${key}`);
      }
      return kind === "secrets" ? decodeBase64(value).toString("utf8") : value;
    }
    const fileRef = record(valueFrom.fileKeyRef);
    if (fileRef !== undefined) {
      if (!this.envFiles) return "";
      const volumeName = stringValue(fileRef.volumeName);
      const path = stringValue(fileRef.path);
      const key = stringValue(fileRef.key);
      if (volumeName === undefined || path === undefined || key === undefined) {
        throw new Error("fileKeyRef requires volumeName, path, and key");
      }
      const volume = context.volumes.get(volumeName);
      if (volume === undefined || volume.kind !== "emptyDir") throw new Error("fileKeyRef must reference an emptyDir volume");
      let value: string;
      try {
        value = await readEnvFile(volume.path, path, key, context.signal);
      } catch {
        context.signal?.throwIfAborted();
        throw new Error("couldn't parse env file");
      }
      if (value === "") {
        if (fileRef.optional === true) return undefined;
        throw new Error(`environment variable key ${JSON.stringify(key)} not found in file ${JSON.stringify(path)}`);
      }
      return value;
    }
    throw new Error("env.valueFrom must select a supported field, resource, ConfigMap, or Secret value");
  }

  private async prepareCsiVolume(
    context: PreparedPodVolumes,
    name: string,
    sourceKind: "csi" | "persistentVolumeClaim" | "ephemeral" | "migrated",
    source: JsonRecord,
    requestedTargetPath: string,
    fsGroup: number | undefined,
  ): Promise<PodVolume> {
    const bound = sourceKind === "csi" || sourceKind === "migrated"
      ? undefined : await this.readBoundVolume(context, name, sourceKind, source);
    if (bound !== undefined) {
      const spec = record(bound.volume.spec) ?? {};
      const local = record(spec.local);
      const hostPath = record(spec.hostPath);
      const nfs = record(spec.nfs);
      if (nfs !== undefined) {
        if (spec.volumeMode === "Block" || bound.claim.spec?.volumeMode === "Block") {
          throw new Error("PersistentVolume " + bound.volumeName + " cannot use NFS in block mode");
        }
        const options = Array.isArray(spec.mountOptions)
          ? spec.mountOptions.filter((option): option is string => typeof option === "string") : [];
        return this.prepareNfsVolume(context, name, sourceKind, nfs, options, source.readOnly === true || nfs.readOnly === true);
      }
      const iscsi = record(spec.iscsi);
      if (iscsi !== undefined) {
        const volumeMode = stringValue(bound.claim.spec?.volumeMode) ?? stringValue(spec.volumeMode) ?? "Filesystem";
        if (volumeMode !== "Filesystem" && volumeMode !== "Block") {
          throw new Error(`PersistentVolumeClaim ${stringValue(context.pod.metadata.namespace) ?? ""}/${bound.claimName} uses unsupported volumeMode ${volumeMode}`);
        }
        const uid = stringValue(context.pod.metadata.uid);
        if (uid === undefined) throw new Error("Pod UID is required for iSCSI PersistentVolume setup");
        const volumeDirectory = join(this.podDataDirectory, encodeURIComponent(uid), "volumes", "kubernetes.io~iscsi", encodeURIComponent(name));
        const options = Array.isArray(spec.mountOptions)
          ? spec.mountOptions.filter((option): option is string => typeof option === "string") : [];
        return this.prepareIscsiVolume(context, iscsi, join(volumeDirectory, "mount"), fsGroup,
          volumeMode === "Block", source.readOnly === true, options);
      }
      const fc = record(spec.fc);
      if (fc !== undefined) {
        const volumeMode = stringValue(bound.claim.spec?.volumeMode) ?? stringValue(spec.volumeMode) ?? "Filesystem";
        if (volumeMode !== "Filesystem" && volumeMode !== "Block") {
          throw new Error(`PersistentVolumeClaim ${stringValue(context.pod.metadata.namespace) ?? ""}/${bound.claimName} uses unsupported volumeMode ${volumeMode}`);
        }
        const uid = stringValue(context.pod.metadata.uid);
        if (uid === undefined) throw new Error("Pod UID is required for Fibre Channel PersistentVolume setup");
        const directory = join(this.podDataDirectory, encodeURIComponent(uid), "volumes", "kubernetes.io~fc", encodeURIComponent(name));
        const options = Array.isArray(spec.mountOptions)
          ? spec.mountOptions.filter((option): option is string => typeof option === "string") : [];
        return this.prepareFibreChannelVolume(context, fc, join(directory, "mount"), fsGroup,
          volumeMode === "Block", source.readOnly === true, options);
      }
      const flex = record(spec.flexVolume);
      if (flex !== undefined) {
        if ((stringValue(bound.claim.spec?.volumeMode) ?? stringValue(spec.volumeMode) ?? "Filesystem") !== "Filesystem") {
          throw new Error("FlexVolume does not support raw block volumes");
        }
        if (Array.isArray(spec.mountOptions) && spec.mountOptions.length > 0) {
          throw new Error("Mount options are not supported for FlexVolume");
        }
        return this.prepareFlexVolume(context, name, bound.volumeName, flex, fsGroup, source.readOnly === true, bound);
      }
      if (local !== undefined) {
        const sourcePath = stringValue(local.path);
        const uid = stringValue(context.pod.metadata.uid);
        if (sourcePath === undefined || uid === undefined) throw new Error("Local PersistentVolume requires a path and Pod UID");
        const block = spec.volumeMode === "Block" || bound.claim.spec?.volumeMode === "Block";
        const options = Array.isArray(spec.mountOptions)
          ? spec.mountOptions.filter((option): option is string => typeof option === "string") : [];
        const fsType = stringValue(local.fsType);
        const path = await this.localMounter.mount({
          source: sourcePath, target: join(this.podDataDirectory, encodeURIComponent(uid), "volumes", "kubernetes.io~local-volume", encodeURIComponent(name), "mount"),
          volumeName: bound.volumeName, block, readOnly: source.readOnly === true, options,
          ...(fsType === undefined ? {} : { fsType }), ...(context.signal === undefined ? {} : { signal: context.signal }),
          ...this.volumeOwnership(context, fsGroup),
        });
        return { path, kind: sourceKind, readOnly: source.readOnly === true, selinuxRelabel: !block, ...(block ? { block: true } : {}) };
      }
      if (hostPath !== undefined) {
        const path = stringValue(hostPath.path);
        if (path === undefined || !isAbsolute(path)) throw new Error("PersistentVolume " + bound.volumeName + " requires an absolute path");
        const metadata = await stat(path);
        const block = spec.volumeMode === "Block" || bound.claim.spec?.volumeMode === "Block";
        if (block ? !metadata.isBlockDevice() : !metadata.isDirectory() && !metadata.isFile()) {
          throw new Error("PersistentVolume " + bound.volumeName + " path does not match its volume mode");
        }
        return { path, kind: sourceKind, readOnly: source.readOnly === true,
          selinuxRelabel: false, ...(block ? { block: true } : {}) };
      }
    }
    const resolved = await this.resolveCsiVolume(context, name, sourceKind, source, bound);
    const driver = this.csiPlugins.getDriver(resolved.driver);
    if (driver === undefined) throw new Error(`CSI driver ${resolved.driver} is not registered on node ${this.nodeName}`);
    const driverObject = await this.readCsiDriver(resolved.driver, context.signal);
    const driverSpec = record(driverObject?.spec) ?? {};
    const lifecycleModes = Array.isArray(driverSpec.volumeLifecycleModes)
      ? driverSpec.volumeLifecycleModes.filter((entry): entry is string => typeof entry === "string")
      : ["Persistent"];
    if (sourceKind === "csi" && !lifecycleModes.includes("Ephemeral")) {
      throw new Error(`CSI driver ${resolved.driver} does not support ephemeral volumes`);
    }
    if (sourceKind !== "csi" && !lifecycleModes.includes("Persistent")) {
      throw new Error(`CSI driver ${resolved.driver} does not support persistent volumes`);
    }

    const pod = context.pod;
    const podName = stringValue(pod.metadata.name) ?? "";
    const namespace = stringValue(pod.metadata.namespace) ?? "";
    const uid = stringValue(pod.metadata.uid) ?? "";
    const serviceAccountName = stringValue(record(pod.spec)?.serviceAccountName) ?? "default";
    const stageVolumeContext = { ...resolved.volumeContext };
    const volumeContext = { ...resolved.volumeContext };
    if (sourceKind === "csi") volumeContext["csi.storage.k8s.io/ephemeral"] = "true";
    if (driverSpec.podInfoOnMount === true) {
      Object.assign(volumeContext, {
        "csi.storage.k8s.io/pod.name": podName,
        "csi.storage.k8s.io/pod.namespace": namespace,
        "csi.storage.k8s.io/pod.uid": uid,
        "csi.storage.k8s.io/serviceAccount.name": serviceAccountName,
      });
    }

    const publishSecrets = await this.readCsiSecret(context, resolved.publishSecretRef, namespace);
    const stageSecrets = await this.readCsiSecret(context, resolved.stageSecretRef, namespace);
    const tokenRequests = records(driverSpec.tokenRequests);
    if (tokenRequests.length > 0) {
      const tokenStatuses: Record<string, JsonRecord> = {};
      for (const tokenRequest of tokenRequests) {
        const audience = stringValue(tokenRequest.audience) ?? "";
        const expirationSeconds = numberValue(tokenRequest.expirationSeconds) ?? 3_600;
        const cachePath = `csi/${resolved.driver}/${audience}`;
        const token = await this.serviceAccountToken(context, { audience, expirationSeconds, path: cachePath });
        const tokenCacheKey = `${uid}/${serviceAccountName}/${audience}/${expirationSeconds}/${cachePath}`;
        const cachedToken = this.tokenCache.get(tokenCacheKey);
        tokenStatuses[audience] = {
          token,
          expirationTimestamp: new Date(cachedToken?.expiresAt ?? Date.now() + expirationSeconds * 1_000).toISOString(),
        };
      }
      const tokenPayload = JSON.stringify(tokenStatuses);
      if (driverSpec.serviceAccountTokenInSecrets === true) {
        publishSecrets["csi.storage.k8s.io/serviceAccount.tokens"] = tokenPayload;
      } else {
        volumeContext["csi.storage.k8s.io/serviceAccount.tokens"] = tokenPayload;
      }
    }

    const attachRequired = sourceKind !== "csi" && driverSpec.attachRequired !== false;
    const readPublishContext = () => this.readVolumeAttachmentContext(
      resolved.persistentVolumeName, resolved.driver, resolved.volumeId, context.signal);
    let publishContext = attachRequired ? await readPublishContext() : {};
    return this.withVolumeOperation(this.csiOperationKey(resolved.driver, resolved.volumeId), async () => {
      const stagePath = driver.supports("STAGE_UNSTAGE_VOLUME")
        ? this.csiStagePath(resolved.driver, resolved.volumeId)
        : undefined;
      const targetPath = resolved.block ? join(dirname(requestedTargetPath), "device") : requestedTargetPath;
      const state: CsiMountState = {
        name,
        driver: resolved.driver,
        volumeId: resolved.volumeId,
        targetPath,
        ...(stagePath === undefined ? {} : { stagePath }),
        ...(attachRequired ? {} : { unattached: true as const }),
      };
      const podUid = stringValue(pod.metadata.uid) ?? "";
      const mounted = await this.csiMountState(podUid);
      mounted.set(name, state);
      await this.persistCsiMountState(podUid, mounted);
      // The controller may have started to detach the volume before the Node reported it.
      if (attachRequired && await this.reportVolumeInUse(podUid, name, context.signal)) publishContext = await readPublishContext();

      const accessMode = this.csiAccessMode(resolved.accessModes[0]);
      const driverFsGroupPolicy = stringValue(driverSpec.fsGroupPolicy) ?? "ReadWriteOnceWithFSType";
      const supportsFsGroup = fsGroup !== undefined && !resolved.readOnly && !resolved.block &&
        (driverFsGroupPolicy === "File" ||
          driverFsGroupPolicy === "ReadWriteOnceWithFSType" && resolved.fsType !== "" && resolved.accessModes.includes("ReadWriteOnce"));
      const mountGroup = supportsFsGroup && driver.supports("VOLUME_MOUNT_GROUP") ? String(fsGroup) : undefined;
      const volumeCapability = {
        access_mode: { mode: accessMode },
        ...(resolved.block ? { block: {} } : {
          mount: {
            ...(resolved.fsType === "" ? {} : { fs_type: resolved.fsType }),
            mount_flags: resolved.mountOptions,
            ...(mountGroup === undefined ? {} : { volume_mount_group: mountGroup }),
          },
        }),
      };
      await mkdir(dirname(targetPath), { recursive: true, mode: 0o750 });
      if (stagePath !== undefined) {
        await mkdir(stagePath, { recursive: true, mode: 0o750 });
        await driver.call<JsonRecord>("NodeStageVolume", {
          volume_id: resolved.volumeId,
          publish_context: publishContext,
          staging_target_path: stagePath,
          volume_capability: volumeCapability,
          secrets: stageSecrets,
          volume_context: stageVolumeContext,
        }, context.signal);
      }
      await driver.call<JsonRecord>("NodePublishVolume", {
        volume_id: resolved.volumeId,
        publish_context: publishContext,
        ...(stagePath === undefined ? {} : { staging_target_path: stagePath }),
        target_path: targetPath,
        volume_capability: volumeCapability,
        readonly: resolved.readOnly,
        secrets: publishSecrets,
        volume_context: volumeContext,
      }, context.signal);

      await this.expandCsiVolume(context, resolved, driver, targetPath, stagePath);

      if (supportsFsGroup && mountGroup === undefined) await this.volumeOwnership(context, fsGroup).setOwnership?.(targetPath);
      return {
        path: targetPath,
        kind: sourceKind,
        readOnly: resolved.readOnly,
        selinuxRelabel: driverSpec.seLinuxMount !== true,
        block: resolved.block,
      };
    });
  }

  private async prepareNfsVolume(
    context: PreparedPodVolumes, name: string, kind: string, source: JsonRecord, options: string[], readOnly: boolean,
  ): Promise<PodVolume> {
    const uid = stringValue(context.pod.metadata.uid);
    if (uid === undefined) throw new Error("Pod UID is required for NFS volume setup");
    const path = join(this.podDataDirectory, encodeURIComponent(uid), "volumes", "kubernetes.io~nfs", encodeURIComponent(name), "mount");
    await this.nfsMounter.mount(source, path, options, readOnly, context.signal);
    return { path, kind, readOnly, selinuxRelabel: false };
  }

  private async resolveCsiVolume(
    context: PreparedPodVolumes,
    name: string,
    sourceKind: "csi" | "persistentVolumeClaim" | "ephemeral" | "migrated",
    source: JsonRecord,
    bound?: BoundPersistentVolume,
  ): Promise<ResolvedCsiVolume> {
    if (sourceKind === "csi") {
      const driver = stringValue(source.driver);
      if (driver === undefined || driver === "") throw new Error(`CSI volume ${name} requires a driver`);
      const uid = stringValue(context.pod.metadata.uid) ?? "";
      const publishSecretRef = record(source.nodePublishSecretRef);
      return {
        driver,
        volumeId: `ephemeral-${uid}-${name}`,
        volumeContext: stringMap(source.volumeAttributes),
        fsType: stringValue(source.fsType) ?? "",
        readOnly: source.readOnly === true,
        block: false,
        accessModes: ["ReadWriteOnce"],
        mountOptions: [],
        ...(publishSecretRef === undefined ? {} : { publishSecretRef }),
      };
    }
    if (sourceKind === "migrated") {
      const namespace = stringValue(context.pod.metadata.namespace) ?? "default";
      const volume = inlineMigrationVolume(source, { name, namespace });
      const csi = record(volume?.spec?.csi);
      const driver = stringValue(csi?.driver), volumeId = stringValue(csi?.volumeHandle);
      if (volume === undefined || csi === undefined || driver === undefined || volumeId === undefined) {
        throw new Error("Migrated volume " + name + " has an incomplete CSI source");
      }
      const stageSecretRef = record(csi.nodeStageSecretRef);
      const publishSecretRef = record(csi.nodePublishSecretRef);
      const nodeExpandSecretRef = record(csi.nodeExpandSecretRef);
      return {
        driver, volumeId,
        volumeContext: stringMap(csi.volumeAttributes),
        fsType: stringValue(csi.fsType) ?? "",
        readOnly: csi.readOnly === true || Array.isArray(volume.spec?.accessModes) && volume.spec.accessModes.includes("ReadOnlyMany"),
        block: false,
        accessModes: Array.isArray(volume.spec?.accessModes)
          ? volume.spec.accessModes.filter((entry): entry is string => typeof entry === "string") : ["ReadWriteOnce"],
        mountOptions: [],
        ...(stageSecretRef === undefined ? {} : { stageSecretRef }),
        ...(publishSecretRef === undefined ? {} : { publishSecretRef }),
        ...(nodeExpandSecretRef === undefined ? {} : { nodeExpandSecretRef }),
      };
    }

    const resolved = bound ?? await this.readBoundVolume(context, name, sourceKind, source);
    const { claim, claimName, volume: persistentVolume, volumeName } = resolved;
    const namespace = stringValue(context.pod.metadata.namespace) ?? "";
    const claimSpec = record(claim.spec) ?? {};
    const persistentVolumeSpec = record(translatedPersistentVolume(persistentVolume)?.spec) ?? record(persistentVolume.spec) ?? {};
    const csiSource = record(persistentVolumeSpec.csi);
    if (csiSource === undefined) throw new Error(`PersistentVolume ${volumeName} does not use a CSI driver`);
    const driver = stringValue(csiSource.driver);
    const volumeId = stringValue(csiSource.volumeHandle);
    if (driver === undefined || driver === "" || volumeId === undefined || volumeId === "") {
      throw new Error(`PersistentVolume ${volumeName} has an incomplete CSI source`);
    }
    const volumeMode = stringValue(claimSpec.volumeMode) ?? stringValue(persistentVolumeSpec.volumeMode) ?? "Filesystem";
    if (volumeMode !== "Filesystem" && volumeMode !== "Block") {
      throw new Error(`PersistentVolumeClaim ${namespace}/${claimName} uses unsupported volumeMode ${volumeMode}`);
    }
    const stageSecretRef = record(csiSource.nodeStageSecretRef);
    const publishSecretRef = record(csiSource.nodePublishSecretRef);
    const nodeExpandSecretRef = record(csiSource.nodeExpandSecretRef);
    const claimMetadata = claim.metadata;
    const claimStatus = record(claim.status) ?? {};
    const capacityBytes = parseResourceQuantity(record(persistentVolumeSpec.capacity)?.storage, "storage");
    return {
      driver,
      volumeId,
      volumeContext: stringMap(csiSource.volumeAttributes),
      fsType: stringValue(csiSource.fsType) ?? "",
      readOnly: source.readOnly === true || csiSource.readOnly === true ||
        (Array.isArray(persistentVolumeSpec.accessModes) && persistentVolumeSpec.accessModes.includes("ReadOnlyMany")),
      block: volumeMode === "Block",
      accessModes: Array.isArray(persistentVolumeSpec.accessModes)
        ? persistentVolumeSpec.accessModes.filter((entry): entry is string => typeof entry === "string")
        : ["ReadWriteOnce"],
      mountOptions: Array.isArray(persistentVolumeSpec.mountOptions)
        ? persistentVolumeSpec.mountOptions.filter((entry): entry is string => typeof entry === "string")
        : [],
      persistentVolumeName: volumeName,
      persistentVolumeClaim: {
        name: claimName,
        namespace,
        ...(stringValue(claimMetadata.resourceVersion) === undefined ? {} : { resourceVersion: stringValue(claimMetadata.resourceVersion) }),
        status: claimStatus,
        annotations: record(claimMetadata.annotations) ?? {},
      },
      ...(capacityBytes === undefined ? {} : { capacityBytes }),
      ...(stageSecretRef === undefined ? {} : { stageSecretRef }),
      ...(publishSecretRef === undefined ? {} : { publishSecretRef }),
      ...(nodeExpandSecretRef === undefined ? {} : { nodeExpandSecretRef }),
    };
  }

  private async readBoundVolume(
    context: PreparedPodVolumes, name: string, sourceKind: "persistentVolumeClaim" | "ephemeral", source: JsonRecord,
  ): Promise<BoundPersistentVolume> {
    const namespace = stringValue(context.pod.metadata.namespace) ?? "";
    const claimName = sourceKind === "ephemeral" ? ephemeralClaimName(context.pod, name) : stringValue(source.claimName);
    if (claimName === undefined || claimName === "") throw new Error("PersistentVolumeClaim volume " + name + " requires a claimName");
    const claim = await this.api.get<KubernetesObject>(
      "/api/v1/namespaces/" + encodeURIComponent(namespace) + "/persistentvolumeclaims/" + encodeURIComponent(claimName),
      context.signal,
    );
    if (sourceKind === "ephemeral" && !ephemeralClaimIsForPod(claim, context.pod)) {
      throw new Error("PersistentVolumeClaim " + namespace + "/" + claimName + " is not controlled by this Pod");
    }
    const volumeName = stringValue(claim.spec?.volumeName);
    if (volumeName === undefined || volumeName === "") {
      throw new Error("PersistentVolumeClaim " + namespace + "/" + claimName + " is waiting for a bound PersistentVolume");
    }
    const volume = await this.api.get<KubernetesObject>(
      "/api/v1/persistentvolumes/" + encodeURIComponent(volumeName), context.signal,
    );
    const claimRef = record(volume.spec?.claimRef);
    if (claimRef?.name !== claimName || claimRef.namespace !== namespace ||
      typeof claim.metadata.uid !== "string" || claimRef.uid !== claim.metadata.uid) {
      throw new Error("PersistentVolume " + volumeName + " is not bound to claim " + namespace + "/" + claimName);
    }
    return { claim, claimName, volume, volumeName };
  }

  private async expandCsiVolume(
    context: PreparedPodVolumes,
    resolved: ResolvedCsiVolume,
    driver: NonNullable<ReturnType<CsiNodePluginManager["getDriver"]>>,
    targetPath: string,
    stagePath: string | undefined,
  ): Promise<void> {
    const claim = resolved.persistentVolumeClaim;
    const targetCapacity = resolved.capacityBytes;
    if (claim === undefined || targetCapacity === undefined || targetCapacity <= 0n ||
      !driver.supports("EXPAND_VOLUME")) return;

    const status = claim.status;
    const capacity = record(status.capacity) ?? {};
    const currentCapacity = parseResourceQuantity(capacity.storage, "storage") ?? 0n;
    const allocatedStatuses = record(status.allocatedResourceStatuses) ?? {};
    const recordedResizeStatus = stringValue(allocatedStatuses.storage);
    const resizeStatus = recordedResizeStatus === "" ? undefined : recordedResizeStatus;
    const nodeResizePending = resizeStatus === "NodeResizePending" || resizeStatus === "NodeResizeInProgress";
    const pvcAlreadyUpdated = currentCapacity >= targetCapacity && resizeStatus === undefined;
    const nodeExpansionNotRequired = Object.prototype.hasOwnProperty.call(
      claim.annotations,
      "volume.kubernetes.io/node-expansion-not-required",
    );
    const sharedVolumeNeedsNodeExpansion = pvcAlreadyUpdated &&
      resolved.accessModes.includes("ReadWriteMany") && !nodeExpansionNotRequired;
    const legacyResizePending = resizeStatus === undefined && currentCapacity < targetCapacity;
    if (!nodeResizePending && !legacyResizePending && !sharedVolumeNeedsNodeExpansion) return;

    const operationKey = `${resolved.driver}\0${resolved.volumeId}`;
    const active = this.csiExpansionOperations.get(operationKey);
    if (active !== undefined) {
      await active;
      return;
    }

    const operation = this.expandCsiVolumeLocked(
      context,
      resolved,
      driver,
      claim,
      targetCapacity,
      currentCapacity,
      pvcAlreadyUpdated,
      targetPath,
      stagePath,
      operationKey,
    );
    this.csiExpansionOperations.set(operationKey, operation);
    try {
      await operation;
    } finally {
      if (this.csiExpansionOperations.get(operationKey) === operation) {
        this.csiExpansionOperations.delete(operationKey);
      }
    }
  }

  private async expandCsiVolumeLocked(
    context: PreparedPodVolumes,
    resolved: ResolvedCsiVolume,
    driver: NonNullable<ReturnType<CsiNodePluginManager["getDriver"]>>,
    initialClaim: CsiClaimResizeState,
    targetCapacity: bigint,
    currentCapacity: bigint,
    pvcAlreadyUpdated: boolean,
    targetPath: string,
    stagePath: string | undefined,
    operationKey: string,
  ): Promise<void> {
    const previousCapacity = this.csiExpandedCapacityBytes.get(operationKey);
    if (previousCapacity !== undefined && previousCapacity >= targetCapacity) {
      if (!pvcAlreadyUpdated) {
        const completedCapacity = currentCapacity > targetCapacity ? currentCapacity : targetCapacity;
        await this.finishCsiNodeExpansion(context, initialClaim, completedCapacity);
      }
      return;
    }

    let claim = initialClaim;
    if (!pvcAlreadyUpdated) {
      const path = `/api/v1/namespaces/${encodeURIComponent(claim.namespace)}/persistentvolumeclaims/${encodeURIComponent(claim.name)}`;
      const updated = await this.api.patchStatus<KubernetesObject>(
        path,
        claim.resourceVersion,
        { allocatedResourceStatuses: { storage: "NodeResizeInProgress" } },
        context.signal,
      );
      claim = {
        ...claim,
        ...(stringValue(updated.metadata.resourceVersion) === undefined ? {} : { resourceVersion: stringValue(updated.metadata.resourceVersion) }),
        status: record(updated.status) ?? {
          ...claim.status,
          allocatedResourceStatuses: {
            ...(record(claim.status.allocatedResourceStatuses) ?? {}),
            storage: "NodeResizeInProgress",
          },
        },
      };
    }

    const secrets = await this.readCsiSecret(context, resolved.nodeExpandSecretRef, claim.namespace);
    const volumeCapability = {
      access_mode: { mode: this.csiAccessMode(resolved.accessModes[0]) },
      ...(resolved.block ? { block: {} } : {
        mount: {
          ...(resolved.fsType === "" ? {} : { fs_type: resolved.fsType }),
          mount_flags: resolved.mountOptions,
        },
      }),
    };
    try {
      await driver.call<JsonRecord>("NodeExpandVolume", {
        volume_id: resolved.volumeId,
        volume_path: targetPath,
        capacity_range: { required_bytes: targetCapacity.toString() },
        ...(stagePath === undefined ? {} : { staging_target_path: stagePath }),
        volume_capability: volumeCapability,
        secrets,
      }, context.signal);
    } catch (error) {
      if (!isTransientCsiRpcError(error)) {
        await this.markCsiNodeExpansionInfeasible(context, claim, error);
      }
      throw error;
    }
    const expandedCapacity = currentCapacity > targetCapacity ? currentCapacity : targetCapacity;
    this.csiExpandedCapacityBytes.set(operationKey, expandedCapacity);
    if (!pvcAlreadyUpdated) await this.finishCsiNodeExpansion(context, claim, expandedCapacity);
  }

  private async finishCsiNodeExpansion(
    context: PreparedPodVolumes,
    claim: CsiClaimResizeState,
    capacityBytes: bigint,
  ): Promise<void> {
    const path = `/api/v1/namespaces/${encodeURIComponent(claim.namespace)}/persistentvolumeclaims/${encodeURIComponent(claim.name)}`;
    const resizeConditions = new Set([
      "FileSystemResizePending",
      "Resizing",
      "ControllerResizeError",
      "NodeResizeError",
    ]);
    const conditions = records(claim.status.conditions)
      .filter((condition) => !resizeConditions.has(stringValue(condition.type) ?? ""));
    await this.api.patchStatus(
      path,
      claim.resourceVersion,
      {
        capacity: { storage: capacityBytes.toString() },
        allocatedResources: { storage: null },
        allocatedResourceStatuses: { storage: null },
        conditions,
      },
      context.signal,
    );
  }

  private async markCsiNodeExpansionInfeasible(
    context: PreparedPodVolumes,
    claim: CsiClaimResizeState,
    error: unknown,
  ): Promise<void> {
    const path = `/api/v1/namespaces/${encodeURIComponent(claim.namespace)}/persistentvolumeclaims/${encodeURIComponent(claim.name)}`;
    const conditions = records(claim.status.conditions)
      .filter((condition) => condition.type !== "NodeResizeError");
    conditions.push({
      type: "NodeResizeError",
      status: "True",
      lastTransitionTime: new Date().toISOString(),
      message: `Node volume expansion failed: ${error instanceof Error ? error.message : String(error)}`,
    });
    await this.api.patchStatus(
      path,
      claim.resourceVersion,
      {
        allocatedResourceStatuses: { storage: "NodeResizeInfeasible" },
        conditions,
      },
      context.signal,
    );
  }

  private csiAccessMode(value: string | undefined): string {
    switch (value ?? "ReadWriteOnce") {
      case "ReadWriteOnce": return "SINGLE_NODE_WRITER";
      case "ReadOnlyMany": return "MULTI_NODE_READER_ONLY";
      case "ReadWriteMany": return "MULTI_NODE_MULTI_WRITER";
      case "ReadWriteOncePod": return "SINGLE_NODE_SINGLE_WRITER";
      default: throw new Error(`PersistentVolume uses unsupported CSI access mode ${String(value)}`);
    }
  }

  private async readCsiDriver(name: string, signal?: AbortSignal): Promise<KubernetesObject | undefined> {
    try {
      return await this.api.get<KubernetesObject>(`/apis/storage.k8s.io/v1/csidrivers/${encodeURIComponent(name)}`, signal);
    } catch (error) {
      if (error instanceof KubernetesApiError && error.statusCode === 404) return undefined;
      throw error;
    }
  }

  private async readCsiSecret(
    context: PreparedPodVolumes,
    reference: JsonRecord | undefined,
    defaultNamespace: string,
  ): Promise<Record<string, string>> {
    if (reference === undefined) return {};
    const name = stringValue(reference.name);
    const referencedNamespace = stringValue(reference.namespace);
    const namespace = referencedNamespace === undefined || referencedNamespace === "" ? defaultNamespace : referencedNamespace;
    if (name === undefined || name === "") throw new Error("CSI secret reference requires a name");
    const secret = await this.api.get<KubernetesObject>(
      `/api/v1/namespaces/${encodeURIComponent(namespace)}/secrets/${encodeURIComponent(name)}`,
      context.signal,
    );
    const data = record(secret.data) ?? {};
    const values: Record<string, string> = {};
    for (const [key, value] of Object.entries(data)) {
      if (typeof value !== "string") throw new Error(`Secret ${namespace}/${name} contains a non-string data entry`);
      values[key] = decodeBase64(value).toString("utf8");
    }
    return values;
  }

  private async readVolumeAttachmentContext(
    persistentVolumeName: string | undefined,
    driverName: string,
    volumeHandle: string,
    signal?: AbortSignal,
  ): Promise<Record<string, string>> {
    const displayName = persistentVolumeName ?? volumeHandle;
    const name = csiAttachmentName(volumeHandle, driverName, this.nodeName);
    let attachment: KubernetesObject;
    try {
      attachment = await this.api.get<KubernetesObject>("/apis/storage.k8s.io/v1/volumeattachments/" + name, signal);
    } catch (error) {
      if (error instanceof KubernetesApiError && error.statusCode === 404) {
        throw new Error(`CSI volume ${displayName} is waiting for attachment to node ${this.nodeName}`, { cause: error });
      }
      throw error;
    }
    const spec = record(attachment.spec) ?? {};
    const source = record(spec.source) ?? {};
    let matches = persistentVolumeName !== undefined && source.persistentVolumeName === persistentVolumeName;
    if (!matches) {
      let csi = record(record(source.inlineVolumeSpec)?.csi);
      const otherName = stringValue(source.persistentVolumeName);
      if (csi === undefined && otherName !== undefined) {
        const otherVolume = await this.api.get<KubernetesObject>(
          "/api/v1/persistentvolumes/" + encodeURIComponent(otherName), signal,
        );
        csi = record(translatedPersistentVolume(otherVolume)?.spec?.csi);
      }
      matches = csi?.driver === driverName && csi.volumeHandle === volumeHandle;
    }
    if (spec.attacher !== driverName || spec.nodeName !== this.nodeName || !matches) {
      throw new Error(`CSI volume attachment ${name} does not match the requested volume`);
    }
    if (record(attachment.metadata)?.deletionTimestamp !== undefined) {
      throw new Error("CSI volume " + displayName + " is waiting for detachment from node " + this.nodeName);
    }
    const status = record(attachment.status) ?? {};
    if (status.attached !== true) {
      const attachError = record(status.attachError);
      const message = stringValue(attachError?.message);
      throw new Error(message === undefined
        ? `CSI volume ${displayName} is waiting for the attach controller`
        : `CSI volume ${displayName} attach failed: ${message}`);
    }
    return stringMap(status.attachmentMetadata);
  }

  private csiStagePath(driver: string, volumeId: string): string {
    const key = createHash("sha256").update(`${driver}\0${volumeId}`).digest("hex");
    return join(dirname(this.podDataDirectory), "plugins/kubernetes.io/csi/pv", key, "globalmount");
  }

  private async withVolumeOperation<T>(key: string, operation: () => Promise<T>): Promise<T> {
    const previous = this.volumeOperations.get(key) ?? Promise.resolve();
    let release!: () => void;
    const completion = new Promise<void>((resolve) => { release = resolve; });
    this.volumeOperations.set(key, completion);
    await previous;
    try {
      return await operation();
    } finally {
      release();
      if (this.volumeOperations.get(key) === completion) this.volumeOperations.delete(key);
    }
  }

  private csiOperationKey(driver: string, volumeId: string): string {
    return "csi:" + JSON.stringify([driver, volumeId]);
  }

  private async removeUnmountedCsiPath(path: string): Promise<void> {
    const mounts = await mountedPathsWithin(path);
    if (mounts.length > 0) throw new Error("CSI path is still mounted: " + path);
    const metadata = await lstat(path).catch((error: unknown) => {
      if (isErrno(error, "ENOENT")) return undefined;
      throw error;
    });
    if (metadata === undefined) return;
    if (metadata.isDirectory()) await rmdir(path);
    else await rm(path, { force: true });
  }

  private csiStatePath(uid: string): string {
    return join(this.podDataDirectory, encodeURIComponent(uid), ".csi-volume-state.json");
  }

  private async csiMountState(uid: string): Promise<Map<string, CsiMountState>> {
    const current = this.csiMountsByPod.get(uid);
    if (current !== undefined) return current;
    const mounts = new Map<string, CsiMountState>();
    const statePath = this.csiStatePath(uid);
    try {
      const text = await readFile(statePath, "utf8");
      const parsed = record(JSON.parse(text) as unknown);
      if (parsed?.version !== 1) throw new Error(`CSI volume state file ${statePath} has an unsupported version`);
      const podRoot = join(this.podDataDirectory, encodeURIComponent(uid));
      for (const entry of records(parsed.mounts)) {
        const name = stringValue(entry.name);
        const driver = stringValue(entry.driver);
        const volumeId = stringValue(entry.volumeId);
        const targetPath = stringValue(entry.targetPath);
        const stagePath = stringValue(entry.stagePath);
        if (name === undefined || driver === undefined || volumeId === undefined || targetPath === undefined ||
          !this.pathWithin(join(podRoot, "volumes"), targetPath) ||
          stagePath !== undefined && stagePath !== this.csiStagePath(driver, volumeId)) {
          throw new Error(`CSI volume state file ${statePath} contains an invalid mount record`);
        }
        mounts.set(name, {
          name,
          driver,
          volumeId,
          targetPath,
          ...(stagePath === undefined ? {} : { stagePath }),
          ...(entry.unattached === true ? { unattached: true as const } : {}),
        });
      }
    } catch (error) {
      if (!isErrno(error, "ENOENT")) throw error;
    }
    this.csiMountsByPod.set(uid, mounts);
    return mounts;
  }

  private pathWithin(root: string, target: string): boolean {
    const path = relative(resolve(root), resolve(target));
    return path !== ".." && !path.startsWith(`..${sep}`) && !isAbsolute(path);
  }

  private async persistCsiMountState(uid: string, mounts: Map<string, CsiMountState>): Promise<void> {
    const statePath = this.csiStatePath(uid);
    await mkdir(dirname(statePath), { recursive: true, mode: 0o750 });
    const temporaryPath = `${statePath}.${randomUUID()}.tmp`;
    await writeFile(temporaryPath, JSON.stringify({ version: 1, mounts: [...mounts.values()] }), { mode: 0o600 });
    await rename(temporaryPath, statePath);
  }

  private async cleanupCsiVolumes(uid: string, signal?: AbortSignal): Promise<void> {
    const mounts = await this.csiMountState(uid);
    const operations = new Map([...mounts.values()].map((mount) =>
      [this.csiOperationKey(mount.driver, mount.volumeId), mount] as const));
    for (const [key, representative] of operations) {
      await this.withVolumeOperation(key, async () => {
        const group = [...mounts.values()].filter((mount) =>
          mount.driver === representative.driver && mount.volumeId === representative.volumeId);
        if (group.length === 0) return;
        const driver = this.csiPlugins.getDriver(representative.driver);
        if (driver === undefined) throw new Error("CSI driver " + representative.driver + " is required for volume cleanup");
        for (const mount of group) {
          await driver.call<JsonRecord>("NodeUnpublishVolume", {
            volume_id: mount.volumeId,
            target_path: mount.targetPath,
          }, signal);
          await this.removeUnmountedCsiPath(mount.targetPath);
        }
        const stagePath = representative.stagePath;
        if (stagePath !== undefined && !await this.csiStageInUseOutsidePod(uid, stagePath)) {
          await driver.call<JsonRecord>("NodeUnstageVolume", {
            volume_id: representative.volumeId,
            staging_target_path: stagePath,
          }, signal);
          await this.removeUnmountedCsiPath(stagePath);
        }
        for (const mount of group) mounts.delete(mount.name);
        if (mounts.size > 0) await this.persistCsiMountState(uid, mounts);
        else await rm(this.csiStatePath(uid), { force: true });
      });
    }
    await rm(this.csiStatePath(uid), { force: true });
    this.csiMountsByPod.delete(uid);
  }

  private async csiStageInUseOutsidePod(uid: string, stagePath: string): Promise<boolean> {
    for (const [otherUid, mounts] of this.csiMountsByPod) {
      if (otherUid !== uid && [...mounts.values()].some((mount) => mount.stagePath === stagePath)) return true;
    }
    const entries = await readdir(this.podDataDirectory, { withFileTypes: true }).catch((error: unknown) => {
      if (isErrno(error, "ENOENT")) return [];
      throw error;
    });
    for (const entry of entries) {
      if (!entry.isDirectory() || entry.name === encodeURIComponent(uid)) continue;
      try {
        const text = await readFile(join(this.podDataDirectory, entry.name, ".csi-volume-state.json"), "utf8");
        const parsed = record(JSON.parse(text) as unknown);
        if (records(parsed?.mounts).some((mount) => mount.stagePath === stagePath)) return true;
      } catch (error) {
        if (!isErrno(error, "ENOENT")) throw error;
      }
    }
    return false;
  }

  private async containerMounts(
    container: JsonRecord,
    prepared: PreparedPodVolumes,
    environment: Map<string, string>,
  ): Promise<Mount[]> {
    const mounts: Mount[] = [];
    for (const mount of records(container.volumeMounts)) {
      const name = stringValue(mount.name);
      const mountPath = stringValue(mount.mountPath);
      if (name === undefined || mountPath === undefined || !isAbsolute(mountPath)) {
        throw new Error("volumeMount requires a volume name and an absolute mountPath");
      }
      const volume = prepared.volumes.get(name);
      if (volume === undefined) throw new Error(`volumeMount ${name} does not reference a Pod volume`);
      if (volume.block === true) throw new Error(`block volume ${name} must be exposed through volumeDevices`);
      const expression = stringValue(mount.subPathExpr) ?? "";
      const missing = new Set<string>();
      const subPath = expression === "" ? stringValue(mount.subPath) ?? "" : expandValue(expression, environment, undefined, missing);
      if (missing.size > 0) throw new Error(`missing value for ${[...missing].sort().join(", ")}`);
      const recursiveReadOnly = resolveRecursiveReadOnly(mount, prepared.recursiveReadOnlySupported);
      const options = bindMountOptions(mount);
      if (volume.kind === "image") {
        if (options.length > 0) throw new Error(`Image volume ${name} cannot use bindMountOptions`);
        if (subPath !== "" && (isAbsolute(subPath) || subPath.split(/[\\/]/).includes(".."))) {
          throw new Error(`Image volume ${name} has an invalid subPath`);
        }
        const image = prepared.imageSpecs.get(name);
        if (image === undefined) throw new Error(`Image volume ${name} has not been prepared`);
        mounts.push({ container_path: mountPath, readonly: true, selinux_relabel: false,
          propagation: "PROPAGATION_PRIVATE", image, ...(recursiveReadOnly ? { recursive_read_only: true } : {}),
          ...(subPath === "" ? {} : { image_sub_path: subPath }) });
        continue;
      }
      let hostPath = volume.path;
      if (subPath !== "") {
        const podUid = stringValue(prepared.pod.metadata.uid);
        if (podUid === undefined) throw new Error("Pod UID is required to prepare a volume subPath");
        hostPath = await this.resolveSubPath(
          volume.path,
          subPath,
          podUid,
          stringValue(container.name) ?? "container",
          mountPath,
        );
      }
      const readOnly = volume.readOnly || mount.readOnly === true;
      const propagationValue = stringValue(mount.mountPropagation);
      const propagation: MountPropagation = propagationValue === "HostToContainer"
        ? "PROPAGATION_HOST_TO_CONTAINER"
        : propagationValue === "Bidirectional"
          ? "PROPAGATION_BIDIRECTIONAL"
          : "PROPAGATION_PRIVATE";
      mounts.push({
        container_path: mountPath,
        host_path: hostPath,
        readonly: readOnly,
        selinux_relabel: volume.selinuxRelabel,
        propagation,
        ...(recursiveReadOnly ? { recursive_read_only: true } : {}),
        ...(options.length > 0 ? { mount_options: options } : {}),
      });
    }
    return mounts;
  }

  private containerDevices(container: JsonRecord, prepared: PreparedPodVolumes): Device[] {
    const devices: Device[] = [];
    for (const device of records(container.volumeDevices)) {
      const name = stringValue(device.name);
      const devicePath = stringValue(device.devicePath);
      if (name === undefined || devicePath === undefined || !isAbsolute(devicePath)) {
        throw new Error("volumeDevice requires a volume name and an absolute devicePath");
      }
      const volume = prepared.volumes.get(name);
      if (volume === undefined) throw new Error(`volumeDevice ${name} does not reference a Pod volume`);
      if (volume.block !== true) throw new Error(`filesystem volume ${name} must be exposed through volumeMounts`);
      devices.push({
        container_path: devicePath,
        host_path: volume.path,
        permissions: volume.readOnly ? "r" : "mrw",
      });
    }
    return devices;
  }

  private async resolveSubPath(
    volumePath: string,
    subPath: string,
    podUid: string,
    containerName: string,
    mountPath: string,
  ): Promise<string> {
    const subpathRoot = join(this.podDataDirectory, encodeURIComponent(podUid), "subpaths");
    const identifier = createHash("sha256").update(`${containerName}\0${mountPath}`).digest("hex");
    const stagingPath = join(subpathRoot, identifier);
    const sourceHandle = await openOrCreateSubPath(volumePath, subPath);
    try {
      const existingMounts = mountPointsWithin(stagingPath, await readFile("/proc/self/mountinfo", "utf8").catch(() => ""));
      if (existingMounts.includes(stagingPath)) return stagingPath;
      const metadata = await sourceHandle.stat();
      await mkdir(subpathRoot, { recursive: true, mode: 0o755 });
      await rm(stagingPath, { recursive: true, force: true });
      if (metadata.isDirectory()) await mkdir(stagingPath, { mode: 0o700 });
      else await writeFile(stagingPath, Buffer.alloc(0), { flag: "wx", mode: 0o600 });
      await runFile("mount", ["--bind", "--no-canonicalize", `/proc/${process.pid}/fd/${sourceHandle.fd}`, stagingPath], {
        timeout: 15_000,
      });
      return stagingPath;
    } catch (error) {
      await rm(stagingPath, { recursive: true, force: true }).catch(() => undefined);
      throw error;
    } finally {
      await sourceHandle.close();
    }
  }

  private async getResource(context: PreparedPodVolumes, kind: ResourceKind, name: string): Promise<KubernetesObject> {
    const namespace = stringValue(context.pod.metadata.namespace);
    if (namespace === undefined) throw new Error("Pod namespace is required to read volume resources");
    const key = `${kind}/${namespace}/${name}`;
    let pending = context.resources.get(key);
    if (pending === undefined) {
      pending = this.api.get<KubernetesObject>(mapPath(kind, namespace, name), context.signal).catch((error: unknown) => {
        context.resources.delete(key);
        throw error;
      });
      context.resources.set(key, pending);
    }
    return pending;
  }

  private async writeProjection(root: string, files: Map<string, ProjectedFile>, fsGroup: number | undefined): Promise<void> {
    await mkdir(root, { recursive: true, mode: 0o755 });
    const fingerprint = createHash("sha256").update(String(fsGroup ?? "")).update("\0");
    for (const [path, file] of [...files].sort(([left], [right]) => left.localeCompare(right))) {
      fingerprint.update(path).update("\0").update(String(file.mode)).update("\0").update(String(file.user ?? "")).update("\0").update(file.data).update("\0");
    }
    const digest = fingerprint.digest("hex");
    if (this.projectionFingerprints.get(root) === digest) {
      const current = await stat(join(root, "..data")).catch((error: unknown) => {
        if (isErrno(error, "ENOENT")) return undefined;
        throw error;
      });
      if (current?.isDirectory()) {
        await this.reconcileProjectionLinks(root, files);
        return;
      }
    }

    const generationName = ".." + Date.now() + "_" + randomUUID();
    const generationPath = join(root, generationName);
    const dataLink = join(root, "..data");
    const previousGeneration = await readlink(dataLink).catch((error: unknown) => {
      if (isErrno(error, "ENOENT")) return undefined;
      throw error;
    });
    if (previousGeneration !== undefined && !/^\.\.[0-9][a-zA-Z0-9_-]*$/.test(previousGeneration)) {
      throw new Error("projection data link has an unexpected target");
    }
    await mkdir(generationPath, { recursive: true, mode: 0o755 });
    let switched = false;
    const temporaryLink = join(root, "..data_tmp_" + randomUUID());
    try {
      for (const [filePath, file] of files) {
        const target = join(generationPath, safeRelativePath(filePath));
        await mkdir(dirname(target), { recursive: true, mode: 0o755 });
        await writeFile(target, file.data, { mode: file.mode });
        await chmod(target, file.mode);
        if (file.user !== undefined) await chown(target, file.user, -1);
      }
      await this.applyFsGroup(generationPath, fsGroup, true);
      await symlink(generationName, temporaryLink);
      await rename(temporaryLink, dataLink);
      switched = true;
      await this.reconcileProjectionLinks(root, files);
      this.projectionFingerprints.set(root, digest);
    } catch (error) {
      if (switched) {
        if (previousGeneration === undefined) await rm(dataLink, { force: true });
        else {
          await symlink(previousGeneration, temporaryLink);
          await rename(temporaryLink, dataLink);
        }
      }
      await rm(temporaryLink, { force: true });
      await rm(generationPath, { recursive: true, force: true });
      this.clearFsGroupCache(generationPath);
      throw error;
    }
    if (previousGeneration !== undefined && previousGeneration !== generationName) {
      await rm(join(root, previousGeneration), { recursive: true, force: true });
      this.clearFsGroupCache(join(root, previousGeneration));
    }
  }

  private clearFsGroupCache(root: string): void {
    for (const path of this.fsGroupCache.keys()) {
      if (path === root || path.startsWith(root + sep)) this.fsGroupCache.delete(path);
    }
  }

  private async applyFsGroup(root: string, group: number | undefined, readOnly = false): Promise<void> {
    if (group === undefined || this.fsGroupCache.get(root) === group) return;
    await setVolumeOwnership(root, group, readOnly);
    this.fsGroupCache.set(root, group);
  }

  private volumeOwnership(context: PreparedPodVolumes, group: number | undefined): { setOwnership?: (path: string) => Promise<void> } {
    if (group === undefined) return {};
    const policy = record(record(context.pod.spec)?.securityContext)?.fsGroupChangePolicy;
    return { setOwnership: async (path) => {
      if (policy === "OnRootMismatch" && volumeRootMatches(await stat(path), group)) return;
      await this.applyFsGroup(path, group);
    } };
  }

  private async reconcileProjectionLinks(root: string, files: Map<string, ProjectedFile>): Promise<void> {
    const desired = new Set([...files.keys()].map((entry) => safeRelativePath(entry).split(sep)[0]!));
    for (const name of desired) {
      const destination = join(root, name);
      const target = join("..data", name);
      const current = await lstat(destination).catch((error: unknown) => {
        if (isErrno(error, "ENOENT")) return undefined;
        throw error;
      });
      if (current?.isSymbolicLink() && await readlink(destination) === target) continue;
      if (current?.isDirectory() && await this.isLegacyProjectionDirectory(root, destination)) {
        await rm(destination, { recursive: true });
      } else if (current !== undefined) {
        throw new Error("projection path " + name + " is occupied by a non-managed file");
      }
      await symlink(target, destination);
    }
    for (const entry of await readdir(root, { withFileTypes: true })) {
      if (entry.name.startsWith("..") || desired.has(entry.name)) continue;
      const path = join(root, entry.name);
      if (entry.isSymbolicLink() && await readlink(path) === join("..data", entry.name)) await rm(path);
      else if (entry.isDirectory() && await this.isLegacyProjectionDirectory(root, path)) await rm(path, { recursive: true });
    }
  }

  private async isLegacyProjectionDirectory(root: string, directory: string): Promise<boolean> {
    let found = false;
    for (const entry of await readdir(directory, { withFileTypes: true })) {
      const path = join(directory, entry.name);
      if (entry.isDirectory()) {
        if (!await this.isLegacyProjectionDirectory(root, path)) return false;
        found = true;
      } else if (entry.isSymbolicLink()) {
        const target = relative(dirname(path), join(root, "..data", relative(root, path)));
        if (await readlink(path) !== target) return false;
        found = true;
      } else return false;
    }
    return found;
  }
}
