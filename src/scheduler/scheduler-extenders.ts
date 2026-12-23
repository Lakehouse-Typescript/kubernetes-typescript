import { readFileSync } from "node:fs";
import { request as httpRequest } from "node:http";
import { request as httpsRequest, type RequestOptions } from "node:https";
import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";

interface ExtenderTlsConfig {
  insecure?: boolean;
  serverName?: string;
  certFile?: string;
  keyFile?: string;
  caFile?: string;
  certData?: string;
  keyData?: string;
  caData?: string;
}

export interface SchedulerExtenderConfig {
  urlPrefix: string;
  filterVerb?: string;
  preemptVerb?: string;
  prioritizeVerb?: string;
  bindVerb?: string;
  weight: number;
  enableHTTPS: boolean;
  tlsConfig?: ExtenderTlsConfig;
  timeoutMs: number;
  nodeCacheCapable: boolean;
  managedResources: Array<{ name: string; ignoredByScheduler: boolean }>;
  ignorable: boolean;
}

export interface ExtenderVictims {
  victims: KubernetesObject[];
  pdbViolations: number;
}

export interface ExtenderFilterResult {
  nodes: KubernetesObject[];
  unresolvable: Set<string>;
  reasons: Map<string, string>;
}

function field(value: Record<string, unknown> | undefined, name: string): unknown {
  if (value === undefined) return undefined;
  const key = Object.keys(value).find((candidate) => candidate.toLowerCase() === name.toLowerCase());
  return key === undefined ? undefined : value[key];
}

function timeoutMilliseconds(value: unknown): number {
  if (value === undefined || value === "0" || value === 0) return 5_000;
  if (typeof value !== "string") throw new Error("extender httpTimeout must be a duration");
  const units: Record<string, number> = { h: 3_600_000, m: 60_000, s: 1_000, ms: 1, us: 0.001, "µs": 0.001, ns: 0.000001 };
  const parts = [...value.matchAll(/(\d+(?:\.\d+)?)(ms|us|µs|ns|h|m|s)/g)];
  const ms = parts.reduce((sum, part) => sum + Number(part[1]) * (units[part[2] ?? ""] ?? 0), 0);
  if (parts.length === 0 || parts.map((part) => part[0]).join("") !== value || ms > 2_147_483_647) {
    throw new Error("extender httpTimeout must be a positive duration");
  }
  return ms === 0 ? 5_000 : Math.ceil(ms);
}

function checkedFields(value: Record<string, unknown>, allowed: string[], path: string): void {
  for (const key of Object.keys(value)) if (!allowed.includes(key)) throw new Error(path + "." + key + " is not supported");
}

function boolean(value: unknown, path: string): boolean {
  if (value === undefined) return false;
  if (typeof value !== "boolean") throw new Error(path + " must be a boolean");
  return value;
}

function optionalString(value: unknown, path: string): string | undefined {
  if (value === undefined || value === "") return undefined;
  if (typeof value !== "string") throw new Error(path + " must be a string");
  return value;
}

function extendedResource(name: string): boolean {
  const parts = name.split("/");
  const domain = parts[0] ?? "", resource = parts[1] ?? "";
  return parts.length === 2 && domain.length <= 253 && resource.length <= 63 &&
    domain !== "kubernetes.io" && !domain.endsWith(".kubernetes.io") && !name.startsWith("requests.") &&
    domain.split(".").every((part) => part.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(part)) &&
    /^[A-Za-z0-9](?:[-A-Za-z0-9_.]*[A-Za-z0-9])?$/.test(resource);
}

export function parseSchedulerExtenders(value: unknown): SchedulerExtenderConfig[] {
  if (value === undefined || value === null) return [];
  if (!Array.isArray(value)) throw new Error("extenders must be a list");
  const resources = new Set<string>();
  let binders = 0;
  const configs = value.map((raw, index) => {
    const path = "extenders[" + index + "]";
    const config = record(raw);
    if (config === undefined) throw new Error(path + " must be an object");
    checkedFields(config, ["urlPrefix", "filterVerb", "preemptVerb", "prioritizeVerb", "bindVerb", "weight",
      "enableHTTPS", "tlsConfig", "httpTimeout", "nodeCacheCapable", "managedResources", "ignorable"], path);
    const prefix = optionalString(config.urlPrefix, path + ".urlPrefix");
    let url: URL;
    try { url = new URL(prefix ?? ""); } catch { throw new Error(path + ".urlPrefix must be an absolute HTTP URL"); }
    if (!["http:", "https:"].includes(url.protocol) || url.search !== "" || url.hash !== "" || url.username !== "" || url.password !== "") {
      throw new Error(path + ".urlPrefix must be an HTTP URL without credentials, query, or fragment");
    }
    const filterVerb = optionalString(config.filterVerb, path + ".filterVerb");
    const preemptVerb = optionalString(config.preemptVerb, path + ".preemptVerb");
    const prioritizeVerb = optionalString(config.prioritizeVerb, path + ".prioritizeVerb");
    const bindVerb = optionalString(config.bindVerb, path + ".bindVerb");
    if (bindVerb !== undefined) binders++;
    const weight = config.weight ?? 0;
    if (typeof weight !== "number" || !Number.isSafeInteger(weight) || weight < 0 || (prioritizeVerb !== undefined && weight === 0)) {
      throw new Error(path + ".weight must be positive when prioritization is enabled");
    }
    let tlsConfig: ExtenderTlsConfig | undefined;
    if (config.tlsConfig !== undefined && config.tlsConfig !== null) {
      const tls = record(config.tlsConfig);
      if (tls === undefined) throw new Error(path + ".tlsConfig must be an object");
      const keys = ["serverName", "certFile", "keyFile", "caFile", "certData", "keyData", "caData"] as const;
      checkedFields(tls, ["insecure", ...keys], path + ".tlsConfig");
      tlsConfig = { insecure: boolean(tls.insecure, path + ".tlsConfig.insecure") };
      for (const key of keys) {
        const setting = optionalString(tls[key], path + ".tlsConfig." + key);
        if (setting !== undefined) tlsConfig[key] = setting;
      }
    }
    if (config.managedResources !== undefined && !Array.isArray(config.managedResources)) {
      throw new Error(path + ".managedResources must be a list");
    }
    const managedResources = (Array.isArray(config.managedResources) ? config.managedResources : []).map((entry: unknown) => {
      const resource = record(entry);
      if (resource === undefined) throw new Error(path + ".managedResources entries must be objects");
      checkedFields(resource, ["name", "ignoredByScheduler"], path + ".managedResources");
      const name = optionalString(resource.name, path + ".managedResources.name");
      if (name === undefined || !extendedResource(name) || resources.has(name)) {
        throw new Error(path + ".managedResources must contain unique extended resource names");
      }
      resources.add(name);
      return { name, ignoredByScheduler: boolean(resource.ignoredByScheduler, path + ".managedResources.ignoredByScheduler") };
    });
    return {
      urlPrefix: (prefix ?? "").replace(/\/+$/, ""), filterVerb, preemptVerb, prioritizeVerb, bindVerb, weight,
      enableHTTPS: boolean(config.enableHTTPS, path + ".enableHTTPS"), tlsConfig,
      timeoutMs: timeoutMilliseconds(config.httpTimeout), nodeCacheCapable: boolean(config.nodeCacheCapable, path + ".nodeCacheCapable"),
      managedResources, ignorable: boolean(config.ignorable, path + ".ignorable"),
    };
  });
  if (binders > 1) throw new Error("only one scheduler extender may implement binding");
  return configs;
}

function tlsBytes(data: string | undefined, file: string | undefined): Buffer | undefined {
  if (data !== undefined) {
    if (!/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(data)) {
      throw new Error("extender TLS data must be base64 encoded");
    }
    return Buffer.from(data, "base64");
  }
  return file === undefined ? undefined : readFileSync(file);
}

class SchedulerExtender {
  private readonly tls: RequestOptions;

  constructor(readonly config: SchedulerExtenderConfig) {
    const tls = config.tlsConfig;
    const ca = tlsBytes(tls?.caData, tls?.caFile);
    const cert = tlsBytes(tls?.certData, tls?.certFile);
    const key = tlsBytes(tls?.keyData, tls?.keyFile);
    if ((cert === undefined) !== (key === undefined)) throw new Error("extender TLS requires both a client certificate and key");
    this.tls = {
      ...(ca === undefined ? {} : { ca }), ...(cert === undefined ? {} : { cert }), ...(key === undefined ? {} : { key }),
      ...(tls?.serverName === undefined ? {} : { servername: tls.serverName }),
      rejectUnauthorized: !(tls?.insecure === true || config.enableHTTPS && ca === undefined),
    };
  }

  interested(pod: KubernetesObject): boolean {
    if (this.config.managedResources.length === 0) return true;
    const managed = new Set(this.config.managedResources.map((resource) => resource.name));
    return [...records(pod.spec?.containers), ...records(pod.spec?.initContainers)].some((container) => {
      const resources = record(container.resources);
      return [record(resources?.requests), record(resources?.limits)].some((list) =>
        Object.keys(list ?? {}).some((name) => managed.has(name)));
    });
  }

  nodeArguments(pod: KubernetesObject, nodes: KubernetesObject[]): Record<string, unknown> {
    return this.config.nodeCacheCapable
      ? { Pod: pod, Nodes: null, NodeNames: nodes.map((node) => node.metadata.name) }
      : { Pod: pod, Nodes: { metadata: {}, items: nodes }, NodeNames: null };
  }

  async send(verb: string, body: unknown, signal?: AbortSignal): Promise<unknown> {
    const url = new URL(this.config.urlPrefix + "/" + verb);
    const data = Buffer.from(JSON.stringify(body));
    return new Promise((resolve, reject) => {
      const options: RequestOptions = {
        ...this.tls, method: "POST", signal: signal === undefined
          ? AbortSignal.timeout(this.config.timeoutMs)
          : AbortSignal.any([signal, AbortSignal.timeout(this.config.timeoutMs)]),
        headers: { "content-type": "application/json", "content-length": data.length },
      };
      const request = (url.protocol === "https:" ? httpsRequest : httpRequest)(url, options, (response) => {
        if (response.statusCode !== 200) {
          response.resume();
          reject(new Error("scheduler extender " + verb + " returned HTTP " + response.statusCode));
          return;
        }
        const chunks: Buffer[] = [];
        let size = 0;
        response.on("data", (chunk: Buffer) => {
          size += chunk.length;
          if (size > 16 * 1024 * 1024) response.destroy(new Error("scheduler extender response exceeds the size limit"));
          else chunks.push(chunk);
        });
        response.on("error", reject);
        response.on("end", () => {
          try { resolve(JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown); } catch (error) { reject(error); }
        });
      });
      request.on("error", reject);
      request.end(data);
    });
  }
}

export class SchedulerExtenders {
  private readonly clients: SchedulerExtender[];
  private signal: AbortSignal | undefined;
  readonly ignoredResources: string[];

  constructor(configs: SchedulerExtenderConfig[], private readonly onError: (error: unknown) => void) {
    this.clients = configs.map((config) => new SchedulerExtender(config));
    this.ignoredResources = configs.flatMap((config) =>
      config.managedResources.filter((resource) => resource.ignoredByScheduler).map((resource) => resource.name));
  }

  setSignal(signal: AbortSignal): void { this.signal = signal; }
  get configured(): boolean { return this.clients.length > 0; }
  // Such an extender needs more than the first feasible node.
  get comparesNodes(): boolean {
    return this.clients.some(({ config }) => config.filterVerb !== undefined || config.prioritizeVerb !== undefined);
  }

  async filter(pod: KubernetesObject, nodes: KubernetesObject[]): Promise<ExtenderFilterResult> {
    let candidates = nodes;
    const unresolvable = new Set<string>();
    const reasons = new Map<string, string>();
    for (const client of this.clients) {
      const verb = client.config.filterVerb;
      if (verb === undefined || candidates.length === 0 || !client.interested(pod)) continue;
      try {
        const result = record(await client.send(verb, client.nodeArguments(pod, candidates), this.signal));
        const error = field(result, "Error");
        if (typeof error === "string" && error !== "") throw new Error(error);
        const failed = record(field(result, "FailedNodes")) ?? {};
        const hardFailed = record(field(result, "FailedAndUnresolvableNodes")) ?? {};
        const inputNames = new Set(candidates.map((node) => node.metadata.name));
        for (const [name, reason] of Object.entries({ ...failed, ...hardFailed })) {
          if (inputNames.has(name) && typeof reason === "string") reasons.set(name, reason);
        }
        for (const name of Object.keys(hardFailed)) if (inputNames.has(name)) unresolvable.add(name);
        const names = field(result, "NodeNames");
        const list = record(field(result, "Nodes"))?.items;
        const selected = client.config.nodeCacheCapable && Array.isArray(names) ? names
          : Array.isArray(list) ? list.map((node: unknown) => record(record(node)?.metadata)?.name) : [];
        const known = new Map(candidates.map((node) => [node.metadata.name, node]));
        const seen = new Set<unknown>();
        candidates = selected.map((name: unknown) => {
          const node = typeof name === "string" ? known.get(name) : undefined;
          if (node === undefined || seen.has(name)) throw new Error("scheduler extender returned an unknown or duplicate node");
          seen.add(name);
          return node;
        });
      } catch (error) {
        if (!client.config.ignorable) throw error;
        this.onError(error);
      }
    }
    return { nodes: candidates, unresolvable, reasons };
  }

  async prioritize(pod: KubernetesObject, nodes: KubernetesObject[]): Promise<Map<string, number>> {
    const scores = new Map<string, number>();
    const names = new Set(nodes.map((node) => node.metadata.name));
    await Promise.all(this.clients.map(async (client) => {
      const verb = client.config.prioritizeVerb;
      if (verb === undefined || nodes.length === 0 || !client.interested(pod)) return;
      try {
        const result = await client.send(verb, client.nodeArguments(pod, nodes), this.signal);
        if (!Array.isArray(result)) throw new Error("scheduler extender returned an invalid priority list");
        for (const raw of result) {
          const item = record(raw), host = field(item, "Host"), score = field(item, "Score");
          if (typeof host !== "string" || !names.has(host) || typeof score !== "number" ||
            !Number.isSafeInteger(score) || score < 0 || score > 10) continue;
          scores.set(host, (scores.get(host) ?? 0) + score * client.config.weight * 10);
        }
      } catch (error) { this.onError(error); }
    }));
    return scores;
  }

  async bind(pod: KubernetesObject, node: string): Promise<boolean> {
    const client = this.clients.find((entry) => entry.config.bindVerb !== undefined && entry.interested(pod));
    if (client?.config.bindVerb === undefined) return false;
    try {
      const result = record(await client.send(client.config.bindVerb, {
        PodName: pod.metadata.name ?? "", PodNamespace: pod.metadata.namespace ?? "", PodUID: pod.metadata.uid ?? "", Node: node,
      }, this.signal));
      const error = field(result, "Error");
      if (typeof error === "string" && error !== "") throw new Error(error);
      return true;
    } catch (error) {
      // The default binder takes over from an ignorable extender, as upstream does.
      if (!client.config.ignorable || this.signal?.aborted === true) throw error;
      this.onError(error);
      return false;
    }
  }

  async preempt(
    pod: KubernetesObject, candidates: Map<string, ExtenderVictims>, pods: KubernetesObject[],
  ): Promise<Map<string, ExtenderVictims>> {
    let current = candidates;
    for (const client of this.clients) {
      const verb = client.config.preemptVerb;
      if (verb === undefined || current.size === 0 || !client.interested(pod)) continue;
      try {
        const entries = Object.fromEntries([...current].map(([node, value]) => [node, {
          Pods: client.config.nodeCacheCapable ? value.victims.map((victim) => ({ UID: victim.metadata.uid })) : value.victims,
          NumPDBViolations: value.pdbViolations,
        }]));
        const result = record(await client.send(verb, {
          Pod: pod,
          NodeNameToVictims: client.config.nodeCacheCapable ? null : entries,
          NodeNameToMetaVictims: client.config.nodeCacheCapable ? entries : null,
        }, this.signal));
        const returned = record(field(result, "NodeNameToMetaVictims")) ?? {};
        const next = new Map<string, ExtenderVictims>();
        for (const [node, raw] of Object.entries(returned)) {
          if (!current.has(node)) throw new Error("scheduler extender returned an unknown preemption node");
          const value = record(raw), victims = field(value, "Pods"), violations = field(value, "NumPDBViolations");
          if (!Array.isArray(victims) || typeof violations !== "number" || !Number.isSafeInteger(violations) || violations < 0) {
            throw new Error("scheduler extender returned invalid preemption victims");
          }
          const seen = new Set<string>();
          const priority = (item: KubernetesObject): number =>
            typeof item.spec?.priority === "number" && Number.isSafeInteger(item.spec.priority) ? item.spec.priority : 0;
          const resolved = victims.map((victim: unknown) => {
            const uid = field(record(victim), "UID");
            const found = pods.find((item) => item.metadata.uid === uid && item.spec?.nodeName === node);
            if (typeof uid !== "string" || found === undefined || seen.has(uid) || priority(found) >= priority(pod)) {
              throw new Error("scheduler extender returned an invalid preemption victim");
            }
            seen.add(uid);
            return found;
          });
          next.set(node, { victims: resolved, pdbViolations: violations });
        }
        current = next;
      } catch (error) {
        if (!client.config.ignorable) throw error;
        this.onError(error);
      }
    }
    return current;
  }
}
