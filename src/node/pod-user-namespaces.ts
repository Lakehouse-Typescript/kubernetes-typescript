import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { mkdir, open, readFile, readdir, rename, unlink } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import type { UserNamespace } from "../runtime/generated/runtime/v1/UserNamespace.js";

const run = promisify(execFile);
export const userNamespaceIdUnit = 65_536;
const idSpace = 2 ** 32;
const maxId = idSpace - 1;

export interface UserNamespaceConfiguration {
  idsPerPod?: number;
}

interface Mapping {
  hostId: number;
  containerId: number;
  length: number;
}

interface Range {
  start: number;
  length: number;
}

function errorCode(error: unknown): string | number | undefined {
  return error instanceof Error && "code" in error ? error.code as string | number | undefined : undefined;
}

export function validateUserNamespaceIdsPerPod(value: number): number {
  if (!Number.isSafeInteger(value) || value < userNamespaceIdUnit || value > maxId || value % userNamespaceIdUnit !== 0) {
    throw new Error("userNamespaces.idsPerPod must be a positive uint32 multiple of 65536");
  }
  return value;
}

function parseSubIds(output: string): Range {
  const lines = output.trim().split("\n");
  const fields = lines[0]?.trim().split(/\s+/) ?? [];
  if (lines.length !== 1 || fields.length !== 4 || !/^\d+$/.test(fields[2] ?? "") || !/^\d+$/.test(fields[3] ?? "")) {
    throw new Error("getsubids must return one subordinate ID range for kubelet");
  }
  const start = Number(fields[2]);
  const length = Number(fields[3]);
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(length) || start > maxId || length > maxId) {
    throw new Error("getsubids returned an invalid subordinate ID range");
  }
  return { start, length };
}

async function kubeletAccountExists(): Promise<boolean> {
  try {
    const { stdout } = await run("getent", ["passwd", "kubelet"], { encoding: "utf8", timeout: 5_000, maxBuffer: 65_536 });
    return stdout.split(":")[0] === "kubelet";
  } catch (error) {
    if (errorCode(error) === 2) return false;
    if (errorCode(error) !== "ENOENT") throw error;
    const passwd = await readFile("/etc/passwd", "utf8");
    return passwd.split("\n").some((line) => line.split(":")[0] === "kubelet");
  }
}

async function discoverRange(idsPerPod: number): Promise<Range> {
  const fallback = { start: idsPerPod, length: idSpace - 2 * idsPerPod };
  if (!(await kubeletAccountExists())) return fallback;
  try {
    const [uids, gids] = await Promise.all([
      run("getsubids", ["kubelet"], { encoding: "utf8", timeout: 5_000, maxBuffer: 65_536 }),
      run("getsubids", ["-g", "kubelet"], { encoding: "utf8", timeout: 5_000, maxBuffer: 65_536 }),
    ]);
    if (uids.stdout !== gids.stdout) throw new Error("subordinate UID and GID ranges for kubelet must match");
    return parseSubIds(uids.stdout);
  } catch (error) {
    if (errorCode(error) === "ENOENT") return fallback;
    throw error;
  }
}

function validUid(uid: string): void {
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(uid)) throw new Error("invalid Pod UID for user namespace");
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
}

function readMapping(value: unknown): Mapping | undefined {
  const entry = asRecord(value);
  if (entry === undefined || !Number.isSafeInteger(entry.hostId) || !Number.isSafeInteger(entry.containerId) ||
    !Number.isSafeInteger(entry.length)) return undefined;
  return { hostId: entry.hostId as number, containerId: entry.containerId as number, length: entry.length as number };
}

async function syncDirectory(path: string): Promise<void> {
  const directory = await open(path, "r");
  try { await directory.sync(); } finally { await directory.close(); }
}

export class PodUserNamespaces {
  private readonly allocations = new Map<string, number>();
  private readonly owners = new Map<number, string>();
  private readonly pendingWrites = new Set<string>();
  private initialization?: Promise<void>;
  private queue: Promise<void> = Promise.resolve();
  private range?: Range;
  readonly idsPerPod: number;

  constructor(private readonly podDirectory: string, idsPerPod = userNamespaceIdUnit, private readonly maxPods = 110) {
    this.idsPerPod = validateUserNamespaceIdsPerPod(idsPerPod);
    if (!Number.isSafeInteger(maxPods) || maxPods < 1) throw new Error("maxPods must be a positive integer");
  }

  initialize(): Promise<void> {
    this.initialization ??= this.restore();
    return this.initialization;
  }

  private async restore(): Promise<void> {
    const range = await discoverRange(this.idsPerPod);
    if (range.start < this.idsPerPod || range.start % this.idsPerPod !== 0 ||
      range.length <= 0 || range.length % this.idsPerPod !== 0 || range.start + range.length > maxId ||
      range.length / this.idsPerPod < this.maxPods) {
      throw new Error("subordinate ID range must be aligned, exclude host IDs, and cover the maximum Pod count");
    }
    this.range = range;
    await mkdir(this.podDirectory, { recursive: true, mode: 0o700 });
    for (const entry of await readdir(this.podDirectory, { withFileTypes: true })) {
      if (!entry.isDirectory()) continue;
      const path = join(this.podDirectory, entry.name, "userns");
      let file;
      try { file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW); }
      catch (error) { if (errorCode(error) === "ENOENT") continue; throw error; }
      try {
        const stat = await file.stat();
        if (!stat.isFile() || stat.size > 4096) throw new Error("invalid user namespace checkpoint");
        const data = asRecord(JSON.parse(await file.readFile("utf8")) as unknown);
        const uid = Array.isArray(data?.uidMappings) && data.uidMappings.length === 1 ? readMapping(data.uidMappings[0]) : undefined;
        const gid = Array.isArray(data?.gidMappings) && data.gidMappings.length === 1 ? readMapping(data.gidMappings[0]) : undefined;
        if (uid === undefined || gid === undefined || uid.hostId !== gid.hostId || uid.containerId !== 0 ||
          gid.containerId !== 0 || uid.length !== this.idsPerPod || gid.length !== uid.length ||
          !this.validStart(uid.hostId) || this.owners.has(uid.hostId)) {
          throw new Error("invalid or conflicting user namespace checkpoint for Pod " + entry.name);
        }
        validUid(entry.name);
        this.allocations.set(entry.name, uid.hostId);
        this.owners.set(uid.hostId, entry.name);
      } finally { await file.close(); }
    }
  }

  private validStart(start: number): boolean {
    const range = this.range;
    return range !== undefined && Number.isSafeInteger(start) && start % this.idsPerPod === 0 &&
      start >= range.start && start + this.idsPerPod <= range.start + range.length;
  }

  private exclusive<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.queue.then(operation);
    this.queue = result.then(() => {}, () => {});
    return result;
  }

  async getOrCreate(uid: string): Promise<UserNamespace> {
    validUid(uid);
    await this.initialize();
    return this.exclusive(async () => {
      let start = this.allocations.get(uid);
      if (start === undefined) {
        const range = this.range;
        if (range === undefined) throw new Error("user namespace range is unavailable");
        for (let candidate = range.start; candidate < range.start + range.length; candidate += this.idsPerPod) {
          if (!this.owners.has(candidate)) { start = candidate; break; }
        }
        if (start === undefined) throw new Error("no user namespace ranges are available");
        this.allocations.set(uid, start);
        this.owners.set(start, uid);
        this.pendingWrites.add(uid);
      }
      if (this.pendingWrites.has(uid)) {
        await this.persist(uid, start);
        this.pendingWrites.delete(uid);
      }
      const mapping = { host_id: start, container_id: 0, length: this.idsPerPod };
      return { mode: "POD", uids: [mapping], gids: [mapping] };
    });
  }

  private async persist(uid: string, start: number): Promise<void> {
    const mapping: Mapping = { hostId: start, containerId: 0, length: this.idsPerPod };
    const dir = join(this.podDirectory, uid);
    const path = join(dir, "userns");
    const temporary = path + "." + randomUUID();
    try {
      await mkdir(dir, { recursive: true, mode: 0o700 });
      const file = await open(temporary, "wx", 0o600);
      try {
        await file.writeFile(JSON.stringify({ uidMappings: [mapping], gidMappings: [mapping] }));
        await file.sync();
      } finally { await file.close(); }
      await rename(temporary, path);
      await syncDirectory(dir);
      await syncDirectory(this.podDirectory);
    } catch (error) {
      try { await unlink(temporary); } catch (cleanup) { if (errorCode(cleanup) !== "ENOENT") console.error("User namespace checkpoint cleanup failed", cleanup); }
      throw new Error("could not persist user namespace allocation", { cause: error });
    }
  }

  async release(uid: string): Promise<void> {
    await this.initialize();
    await this.exclusive(async () => {
      const start = this.allocations.get(uid);
      if (start === undefined) return;
      this.pendingWrites.add(uid);
      const dir = join(this.podDirectory, uid);
      try {
        try { await unlink(join(dir, "userns")); } catch (error) { if (errorCode(error) !== "ENOENT") throw error; }
        try { await syncDirectory(dir); } catch (error) {
          if (errorCode(error) !== "ENOENT") throw error;
          await syncDirectory(this.podDirectory);
        }
      } catch (error) {
        throw new Error("could not release user namespace allocation", { cause: error });
      }
      this.allocations.delete(uid);
      this.owners.delete(start);
      this.pendingWrites.delete(uid);
    });
  }

  async allocatedPods(): Promise<string[]> {
    await this.initialize();
    return this.exclusive(async () => [...this.allocations.keys()]);
  }

  async hasAllocation(uid: string): Promise<boolean> {
    await this.initialize();
    return this.exclusive(async () => this.allocations.has(uid) && !this.pendingWrites.has(uid));
  }
}
