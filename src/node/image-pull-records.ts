import { createHash, randomUUID } from "node:crypto";
import {
  closeSync, fsyncSync, mkdirSync, openSync, readFileSync, readdirSync,
  renameSync, unlinkSync, writeFileSync,
} from "node:fs";
import { join } from "node:path";
import { record } from "../api/json.js";
import type { ImageCredentialSource, TrackedImageCredential } from "./image-pull-credentials.js";
import { parseImageReference } from "../api/image-reference.js";
import { imageRuntimeKey } from "./image-runtime-key.js";

export type ImageVerificationPolicy = "NeverVerify" | "NeverVerifyPreloadedImages" |
  "NeverVerifyAllowlistedImages" | "AlwaysVerify";

export interface ImagePullRecordOptions {
  enabled?: boolean;
  policy?: string;
  allowList?: string[];
}

interface PulledRecord {
  version: 1;
  imageRef: string;
  updatedAt: number;
  mappings: { repository: string; sources: ImageCredentialSource[] }[];
}

function missing(error: unknown): boolean {
  return (error as NodeJS.ErrnoException).code === "ENOENT";
}

function filename(value: string): string {
  return `sha256-${createHash("sha256").update(value).digest("hex")}`;
}

function repository(image: string): string {
  const withoutDigest = image.split("@", 1)[0] ?? "";
  const colon = withoutDigest.lastIndexOf(":");
  return colon > withoutDigest.lastIndexOf("/") ? withoutDigest.slice(0, colon) : withoutDigest;
}

function validRepository(value: string): boolean {
  try {
    const parsed = parseImageReference(value);
    return parsed.tag === undefined && parsed.digest === undefined;
  } catch { return false; }
}

function validSource(value: unknown): value is ImageCredentialSource {
  const source = record(value);
  if (source?.kind === "Node") return true;
  if (source?.kind === "Unknown") return true;
  if (source?.kind !== "Secret" && source?.kind !== "ServiceAccount") return false;
  if (![source.namespace, source.name, source.uid].every((part) => typeof part === "string" && part !== "")) return false;
  return source.kind !== "Secret" || typeof source.hash === "string" && /^[a-f0-9]{64}$/.test(source.hash);
}

function sameIdentity(left: ImageCredentialSource, right: ImageCredentialSource): boolean {
  if ((left.kind !== "Secret" && left.kind !== "ServiceAccount") || left.kind !== right.kind) return false;
  if (right.kind !== "Secret" && right.kind !== "ServiceAccount") return false;
  return left.uid === right.uid && left.name === right.name && left.namespace === right.namespace;
}

function matches(left: ImageCredentialSource, right: ImageCredentialSource): boolean {
  if (left.kind === "Node") return right.kind === "Node";
  if (left.kind === "Secret" && right.kind === "Secret") return left.hash === right.hash || sameIdentity(left, right);
  return left.kind === "ServiceAccount" && sameIdentity(left, right);
}

function atomicWrite(path: string, directory: string, value: unknown): void {
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  const temporary = `${path}.${randomUUID()}.tmp`;
  let fd: number | undefined;
  try {
    fd = openSync(temporary, "wx", 0o600);
    writeFileSync(fd, JSON.stringify(value));
    fsyncSync(fd);
    closeSync(fd);
    fd = undefined;
    renameSync(temporary, path);
    const dir = openSync(directory, "r");
    try { fsyncSync(dir); } finally { closeSync(dir); }
  } finally {
    if (fd !== undefined) closeSync(fd);
    try { unlinkSync(temporary); }
    catch (error) { if (!missing(error)) console.warn("Unable to remove temporary image pull record", error); }
  }
}

export class ImagePullRecords {
  readonly enabled: boolean;
  private readonly policy: ImageVerificationPolicy;
  private readonly exact = new Set<string>();
  private readonly prefixes: string[] = [];
  private readonly pulling: string;
  private readonly pulled: string;
  private readonly active = new Map<string, { count: number; keepIntent: boolean }>();

  constructor(directory: string, options: ImagePullRecordOptions = {}) {
    this.enabled = options.enabled ?? true;
    const policy = options.policy ?? "NeverVerifyPreloadedImages";
    if (!["NeverVerify", "NeverVerifyPreloadedImages", "NeverVerifyAllowlistedImages", "AlwaysVerify"].includes(policy)) {
      throw new Error(`Unknown image pull credentials verification policy ${policy}`);
    }
    this.policy = policy as ImageVerificationPolicy;
    this.pulling = join(directory, "image_manager", "pulling");
    this.pulled = join(directory, "image_manager", "pulled");
    for (const pattern of options.allowList ?? []) {
      const wildcard = pattern.endsWith("/*");
      const value = wildcard ? pattern.slice(0, -2) : pattern;
      if (pattern !== pattern.trim() || !validRepository(wildcard ? value + "/placeholder" : value)) {
        throw new Error(`Invalid image pull allowlist pattern ${pattern}`);
      }
      if (wildcard) this.prefixes.push(`${value}/`);
      else this.exact.add(value);
    }
  }

  private intentPath(image: string, handler = ""): string { return join(this.pulling, filename(imageRuntimeKey(image, handler))); }
  private recordPath(imageRef: string): string { return join(this.pulled, filename(imageRef)); }

  private intentExists(image: string, handler = ""): boolean {
    try {
      const intent = record(JSON.parse(readFileSync(this.intentPath(image, handler), "utf8")) as unknown);
      if (intent?.version !== 1 || intent.image !== image || (intent.runtimeHandler ?? "") !== handler) {
        throw new Error("Invalid image pull intent");
      }
      return true;
    } catch (error) { if (missing(error)) return false; throw error; }
  }

  private read(imageRef: string): PulledRecord | undefined {
    let value: unknown;
    try { value = JSON.parse(readFileSync(this.recordPath(imageRef), "utf8")) as unknown; }
    catch (error) { if (missing(error)) return undefined; throw error; }
    const parsed = record(value);
    if (parsed?.version !== 1 || parsed.imageRef !== imageRef || typeof parsed.updatedAt !== "number" ||
      !Array.isArray(parsed.mappings) || parsed.mappings.some((item: unknown) => {
        const mapping = record(item);
        return typeof mapping?.repository !== "string" || !Array.isArray(mapping.sources) ||
          !mapping.sources.every(validSource);
      })) throw new Error("Invalid image pull record");
    return parsed as unknown as PulledRecord;
  }

  async mustPull(
    image: string, imageRef: string, getCredentials: () => Promise<TrackedImageCredential[]>, handler = "",
  ): Promise<boolean> {
    if (!this.enabled) return false;
    if (imageRef === "") return true;
    let pulled: PulledRecord | undefined;
    let tracked: boolean;
    try {
      pulled = this.read(imageRef);
      tracked = pulled !== undefined || this.active.has(imageRuntimeKey(image, handler)) || this.intentExists(image, handler);
    } catch {
      return true;
    }
    const repo = repository(image);
    const verify = this.policy === "AlwaysVerify" ||
      this.policy === "NeverVerifyPreloadedImages" && tracked ||
      this.policy === "NeverVerifyAllowlistedImages" &&
        !this.exact.has(repo) && !this.prefixes.some((prefix) => repo.startsWith(prefix));
    if (!verify) return false;
    const mapping = pulled?.mappings.find((entry) => entry.repository === repo);
    if (mapping === undefined) return true;
    if (mapping.sources.some((source) => source.kind === "Node")) return false;
    if (mapping.sources.length === 0) return true;
    const credentials = await getCredentials();
    for (const { source } of credentials) {
      if (!mapping.sources.some((cached) => matches(cached, source))) continue;
      if (source.kind === "Secret" && mapping.sources.length < 100 &&
        !mapping.sources.some((cached) => sameIdentity(cached, source) && cached.kind === "Secret" && cached.hash === source.hash)) {
        try { this.recordPulled(image, imageRef, source); }
        catch (error) { console.warn("Unable to update image pull record", error); }
      }
      return false;
    }
    return true;
  }

  begin(image: string, handler = ""): void {
    if (!this.enabled) return;
    const key = imageRuntimeKey(image, handler);
    const active = this.active.get(key);
    if (active !== undefined) { active.count++; return; }
    let keepIntent: boolean;
    try { keepIntent = this.intentExists(image, handler); }
    catch { keepIntent = true; }
    atomicWrite(this.intentPath(image, handler), this.pulling, { version: 1, image, ...(handler ? { runtimeHandler: handler } : {}) });
    this.active.set(key, { count: 1, keepIntent });
  }

  finish(image: string, imageRef?: string, source?: ImageCredentialSource, handler = ""): void {
    if (!this.enabled) return;
    const key = imageRuntimeKey(image, handler);
    const active = this.active.get(key);
    if (active === undefined) return;
    if (imageRef !== undefined && imageRef !== "" && source !== undefined) {
      try {
        this.recordPulled(image, imageRef, source);
        active.keepIntent = false;
      } catch (error) {
        active.keepIntent = true;
        console.warn("Unable to record successful image pull", error);
      }
    } else if (imageRef !== undefined) {
      active.keepIntent = true;
    }
    if (--active.count > 0) return;
    this.active.delete(key);
    if (!active.keepIntent) {
      try { unlinkSync(this.intentPath(image, handler)); }
      catch (error) { if (!missing(error)) console.warn("Unable to remove image pull intent", error); }
    }
  }

  private recordPulled(image: string, imageRef: string, source: ImageCredentialSource): void {
    const repo = repository(image);
    if (!validRepository(repo) || !validSource(source)) throw new Error("Invalid image pull identity");
    let pulled: PulledRecord | undefined;
    try { pulled = this.read(imageRef); } catch { /* Replace an unreadable record after a successful pull. */ }
    pulled ??= { version: 1, imageRef, updatedAt: Date.now(), mappings: [] };
    let mapping = pulled.mappings.find((entry) => entry.repository === repo);
    if (mapping === undefined) {
      mapping = { repository: repo, sources: [] };
      pulled.mappings.push(mapping);
    }
    if (source.kind === "Node") mapping.sources = [source];
    else if (source.kind !== "Unknown" && !mapping.sources.some((entry) => entry.kind === "Node")) {
      const index = mapping.sources.findIndex((entry) => sameIdentity(entry, source));
      if (index < 0) mapping.sources.push(source);
      else mapping.sources[index] = source;
    }
    pulled.updatedAt = Date.now();
    atomicWrite(this.recordPath(imageRef), this.pulled, pulled);
  }

  prune(imageRefs: Set<string>, before: number): void {
    if (!this.enabled) return;
    let files: string[];
    try { files = readdirSync(this.pulled); }
    catch (error) { if (missing(error)) return; throw error; }
    for (const file of files) {
      if (!/^sha256-[a-f0-9]{64}$/.test(file)) continue;
      const path = join(this.pulled, file);
      try {
        const parsed = record(JSON.parse(readFileSync(path, "utf8")) as unknown);
        if (typeof parsed?.imageRef === "string" && typeof parsed.updatedAt === "number" &&
          parsed.updatedAt < before && !imageRefs.has(parsed.imageRef)) unlinkSync(path);
      } catch (error) { if (!missing(error)) console.warn("Unable to prune image pull record", error); }
    }
  }
}
