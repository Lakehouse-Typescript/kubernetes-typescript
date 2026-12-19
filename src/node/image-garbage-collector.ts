import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import type { CriV1Client } from "../runtime/cri-client.js";
import type { ImagePullRecords } from "./image-pull-records.js";
import { imageRuntimeKey } from "./image-runtime-key.js";

interface ImageFilesystemStats {
  capacityBytes: bigint;
  availableBytes: bigint;
}

interface ImageRecord {
  firstDetectedAt: number;
  lastUsedAt: number;
  sizeBytes: bigint;
  pinned: boolean;
}

interface ImageCandidate extends ImageRecord {
  id: string;
  key: string;
  runtimeHandler: string;
}

interface ImageGarbageCollectorOptions {
  highThresholdPercent?: number;
  lowThresholdPercent?: number;
  minimumAgeMs?: number;
  maximumAgeMs?: number;
  runtimeClassInImage?: boolean;
}

interface ImageCollectionResult {
  triggered: boolean;
  removedImages: number;
  freedBytes: bigint;
  requiredBytes: bigint;
}

type JsonRecord = Record<string, unknown>;


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function referenceKeys(value: string): Set<string> {
  const keys = new Set<string>();
  let reference = value.trim();
  if (reference === "") return keys;
  keys.add(reference);
  reference = reference.replace(/^(?:docker-pullable|docker|containerd|cri-o):\/\//, "");
  keys.add(reference);

  const digestMatches = reference.match(/sha256:[a-fA-F0-9]{32,}/g) ?? [];
  for (const digest of digestMatches) keys.add(digest.toLowerCase());

  const digestIndex = reference.indexOf("@");
  if (digestIndex >= 0) {
    const repository = normalizeRepository(reference.slice(0, digestIndex));
    const digest = reference.slice(digestIndex + 1).toLowerCase();
    if (repository !== "") keys.add(`${repository}@${digest}`);
    keys.add(digest);
    return keys;
  }

  if (/^sha256:[a-fA-F0-9]{32,}$/.test(reference)) return keys;
  const normalized = normalizeTaggedImage(reference);
  if (normalized !== "") keys.add(normalized);
  return keys;
}

function normalizeRepository(repository: string): string {
  let normalized = repository.trim().toLowerCase();
  if (normalized === "") return "";
  const firstSlash = normalized.indexOf("/");
  const firstComponent = firstSlash < 0 ? normalized : normalized.slice(0, firstSlash);
  if (firstSlash < 0) {
    normalized = `docker.io/library/${normalized}`;
  } else if (firstComponent !== "localhost" && !firstComponent.includes(".") && !firstComponent.includes(":")) {
    normalized = `docker.io/${normalized}`;
  }
  if (normalized.startsWith("index.docker.io/")) normalized = `docker.io/${normalized.slice("index.docker.io/".length)}`;
  if (normalized.startsWith("docker.io/") && normalized.slice("docker.io/".length).indexOf("/") < 0) {
    normalized = `docker.io/library/${normalized.slice("docker.io/".length)}`;
  }
  return normalized;
}

function normalizeTaggedImage(reference: string): string {
  if (reference === "") return "";
  const slashIndex = reference.lastIndexOf("/");
  const colonIndex = reference.lastIndexOf(":");
  const hasTag = colonIndex > slashIndex;
  const repository = hasTag ? reference.slice(0, colonIndex) : reference;
  const tag = hasTag ? reference.slice(colonIndex + 1) : "latest";
  const normalizedRepository = normalizeRepository(repository);
  return normalizedRepository === "" ? "" : `${normalizedRepository}:${tag.toLowerCase()}`;
}

function imageIdentifiers(image: JsonRecord): Set<string> {
  const identifiers = new Set<string>();
  for (const key of ["id", "repo_tags", "repo_digests"]) {
    const values = Array.isArray(image[key]) ? image[key] as unknown[] : [image[key]];
    for (const value of values) {
      if (typeof value !== "string") continue;
      for (const candidate of referenceKeys(value)) identifiers.add(candidate);
    }
  }
  return identifiers;
}

function addImageReference(references: Set<string>, value: unknown): void {
  if (typeof value !== "string") return;
  for (const key of referenceKeys(value)) references.add(key);
}

function podImageReferences(pods: KubernetesObject[]): Set<string> {
  const references = new Set<string>();
  for (const pod of pods) {
    const status = record(pod.status);
    if (status?.phase === "Succeeded" || status?.phase === "Failed") continue;
    const spec = record(pod.spec);
    if (spec === undefined) continue;
    for (const field of ["containers", "initContainers", "ephemeralContainers"]) {
      const containers = Array.isArray(spec[field]) ? spec[field] as unknown[] : [];
      for (const containerValue of containers) {
        addImageReference(references, record(containerValue)?.image);
      }
    }
    for (const volume of Array.isArray(spec.volumes) ? spec.volumes : []) {
      addImageReference(references, record(record(volume)?.image)?.reference);
    }
  }
  return references;
}

function addRuntimeImageReference(references: Set<string>, value: unknown, handler: string): void {
  const keys = new Set<string>();
  addImageReference(keys, value);
  for (const key of keys) references.add(imageRuntimeKey(key, handler));
}

function containerImageReferences(containers: JsonRecord[], scoped: Set<string>, runtimeClassInImage: boolean): Set<string> {
  const references = new Set<string>();
  for (const container of containers) {
    if (container.state === "CONTAINER_EXITED" || container.state === 2) continue;
    const image = record(container.image);
    const handler = runtimeClassInImage ? stringValue(image?.runtime_handler) ?? "" : "";
    for (const value of [container.image_id, container.image_ref, image?.image, image?.user_specified_image, image?.image_ref]) {
      if (handler) addRuntimeImageReference(scoped, value, handler);
      else addImageReference(references, value);
    }
  }
  return references;
}

function parseSize(value: unknown): bigint {
  try {
    const size = BigInt(typeof value === "number" ? Math.trunc(value) : typeof value === "string" ? value : 0);
    return size > 0n ? size : 0n;
  } catch {
    return 0n;
  }
}

export class ImageGarbageCollector {
  private readonly highThresholdPercent: number;
  private readonly lowThresholdPercent: number;
  private readonly minimumAgeMs: number;
  private readonly maximumAgeMs: number;
  private readonly runtimeClassInImage: boolean;
  private readonly startedAt: number;
  private readonly imageRecords = new Map<string, ImageRecord>();
  private inFlight?: Promise<ImageCollectionResult>;
  private lastPullRecordPrune = -Infinity;

  constructor(
    private readonly cri: CriV1Client,
    options: ImageGarbageCollectorOptions = {},
    private readonly pullRecords?: ImagePullRecords,
    private readonly now: () => number = Date.now,
  ) {
    this.startedAt = this.now();
    this.runtimeClassInImage = options.runtimeClassInImage ?? false;
    this.highThresholdPercent = this.percent(options.highThresholdPercent ?? 85, "image GC high threshold");
    this.lowThresholdPercent = this.percent(options.lowThresholdPercent ?? 80, "image GC low threshold");
    if (this.lowThresholdPercent >= this.highThresholdPercent) {
      throw new Error("image GC low threshold must be less than the high threshold");
    }
    this.minimumAgeMs = options.minimumAgeMs ?? 2 * 60_000;
    if (!Number.isSafeInteger(this.minimumAgeMs) || this.minimumAgeMs < 0) {
      throw new Error("image GC minimum age must be a non-negative integer number of milliseconds");
    }
    this.maximumAgeMs = options.maximumAgeMs ?? 0;
    if (!Number.isSafeInteger(this.maximumAgeMs) || this.maximumAgeMs < 0 ||
      this.maximumAgeMs > 0 && this.maximumAgeMs <= this.minimumAgeMs) {
      throw new Error("image GC maximum age must be zero or greater than the minimum age");
    }
  }

  async collectIfNeeded(
    pods: KubernetesObject[],
    filesystem: ImageFilesystemStats | undefined,
    signal?: AbortSignal,
  ): Promise<ImageCollectionResult> {
    if (this.inFlight !== undefined) return this.inFlight;
    const collection = this.collect(pods, filesystem, signal);
    this.inFlight = collection;
    try { return await collection; }
    finally { if (this.inFlight === collection) this.inFlight = undefined; }
  }

  private async collect(
    pods: KubernetesObject[],
    filesystem: ImageFilesystemStats | undefined,
    signal?: AbortSignal,
  ): Promise<ImageCollectionResult> {
    const now = this.now();
    const [imageResponse, containerResponse] = await Promise.all([
      this.cri.listImages({}, { signal }),
      this.cri.listContainers({}, { signal }),
    ]);
    const images = imageResponse.images.map((image) => record(image)).filter((image): image is JsonRecord => image !== undefined);
    const runtimeContainers = containerResponse.containers
      .map((container) => record(container))
      .filter((container): container is JsonRecord => container !== undefined);
    const referencesInUse = podImageReferences(pods);
    const scopedReferences = new Set<string>();
    for (const reference of containerImageReferences(runtimeContainers, scopedReferences, this.runtimeClassInImage)) referencesInUse.add(reference);
    for (const container of runtimeContainers) {
      const id = stringValue(container.id);
      if (id === undefined || id === "") continue;
      const response = await this.cri.containerStatus({ container_id: id }, { signal });
      const status = record(response.status);
      for (const mount of Array.isArray(status?.mounts) ? status.mounts : []) {
        const image = record(record(mount)?.image);
        const handler = this.runtimeClassInImage ? stringValue(image?.runtime_handler) ?? "" : "";
        for (const value of [image?.image, image?.image_ref]) {
          if (handler) addRuntimeImageReference(scopedReferences, value, handler);
          else addImageReference(referencesInUse, value);
        }
      }
    }

    const currentImageIds = new Set<string>();
    const candidates: ImageCandidate[] = [];
    for (const image of images) {
      const id = stringValue(image.id);
      if (id === undefined || id === "") continue;
      const runtimeHandler = this.runtimeClassInImage ? stringValue(record(image.spec)?.runtime_handler) ?? "" : "";
      const key = imageRuntimeKey(id, runtimeHandler);
      currentImageIds.add(key);
      const existing = this.imageRecords.get(key);
      const imageRecord: ImageRecord = {
        firstDetectedAt: existing?.firstDetectedAt ?? now,
        lastUsedAt: existing?.lastUsedAt ?? 0,
        sizeBytes: parseSize(image.size),
        pinned: image.pinned === true,
      };
      const used = [...imageIdentifiers(image)].some((identifier) =>
        referencesInUse.has(identifier) || scopedReferences.has(imageRuntimeKey(identifier, runtimeHandler)));
      if (used) imageRecord.lastUsedAt = now;
      this.imageRecords.set(key, imageRecord);
      if (!imageRecord.pinned && !used) candidates.push({ id, key, runtimeHandler, ...imageRecord });
    }
    for (const imageId of this.imageRecords.keys()) {
      if (!currentImageIds.has(imageId)) this.imageRecords.delete(imageId);
    }

    candidates.sort((left, right) => left.lastUsedAt - right.lastUsedAt || left.firstDetectedAt - right.firstDetectedAt);
    let freedBytes = 0n;
    let removedImages = 0;
    const deletionErrors: string[] = [];
    const remove = async (candidate: ImageCandidate): Promise<boolean> => {
      if (signal?.aborted) return false;
      try {
        await this.cri.removeImage({ image: { image: candidate.id,
          ...(candidate.runtimeHandler ? { runtime_handler: candidate.runtimeHandler } : {}) } }, { signal });
        this.imageRecords.delete(candidate.key);
        currentImageIds.delete(candidate.key);
        freedBytes += candidate.sizeBytes;
        removedImages++;
        return true;
      } catch (error) {
        deletionErrors.push(candidate.id + ": " + (error instanceof Error ? error.message : String(error)));
        return false;
      }
    };
    if (this.maximumAgeMs > 0 && now - this.startedAt > this.maximumAgeMs) {
      for (const candidate of candidates) {
        if (now - candidate.lastUsedAt > this.maximumAgeMs) await remove(candidate);
      }
    }

    let pressure = false;
    let requiredBytes = 0n;
    if (filesystem !== undefined && filesystem.capacityBytes > 0n) {
      const capacity = filesystem.capacityBytes;
      const available = filesystem.availableBytes > capacity ? capacity : filesystem.availableBytes;
      const enabled = this.highThresholdPercent < 100 || this.maximumAgeMs > 0;
      pressure = enabled && 100 - Number(available * 100n / capacity) >= this.highThresholdPercent;
      if (pressure) {
        const target = capacity * BigInt(100 - this.lowThresholdPercent) / 100n;
        requiredBytes = target > available ? target - available : 0n;
      }
    }
    if (pressure) {
      for (const candidate of candidates) {
        if (freedBytes >= requiredBytes || signal?.aborted) break;
        if (!currentImageIds.has(candidate.key) || now - candidate.firstDetectedAt < this.minimumAgeMs) continue;
        await remove(candidate);
      }
    }
    if (this.pullRecords?.enabled && (removedImages > 0 || now - this.lastPullRecordPrune >= 300_000)) {
      try {
        this.pullRecords.prune(currentImageIds, now);
        this.lastPullRecordPrune = now;
      } catch (error) { console.warn("Unable to prune image pull records", error); }
    }
    if (removedImages > 0) console.info("Image garbage collection removed " + removedImages + " images and freed " + freedBytes + " bytes");
    if (pressure && freedBytes < requiredBytes || deletionErrors.length > 0) {
      const reason = deletionErrors.length > 0 ? "; removal errors: " + deletionErrors.join("; ") : "";
      console.warn("Image garbage collection freed " + freedBytes + " of " + requiredBytes + " required bytes" + reason);
    }
    return { triggered: pressure || removedImages > 0, removedImages, freedBytes, requiredBytes };
  }

  private percent(value: number, name: string): number {
    if (!Number.isSafeInteger(value) || value < 0 || value > 100) {
      throw new Error(`${name} must be an integer between 0 and 100`);
    }
    return value;
  }
}
