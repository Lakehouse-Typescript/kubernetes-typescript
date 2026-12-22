import { isRecord } from "../api/types.js";
import type { IncomingMessage, ServerResponse } from "node:http";
import {
  loadAuditPolicy,
  matchingAuditRule,
  type AuditPolicy,
  type AuditRequestMatch,
  type AuditStage,
} from "./audit-policy.js";
import { AuditEventSinks, type AuditEventSinkOptions } from "./audit-event-sinks.js";
import type { UserInfo } from "../auth/authentication.js";

export interface AuditLoggerOptions extends AuditEventSinkOptions {
  policyFile?: string;
  policy?: AuditPolicy;
}

export interface AuditRequestContext {
  auditID: string;
  requestURI: string;
  match: AuditRequestMatch;
  objectRef?: Record<string, unknown>;
  sourceIPs: string[];
  userAgent?: string;
}

function withoutManagedFields(value: unknown, removeManagedFields: boolean): unknown {
  if (Array.isArray(value)) return value.map((entry) => withoutManagedFields(entry, removeManagedFields));
  if (!isRecord(value)) return value;
  const copy: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(value)) {
    if (removeManagedFields && key === "metadata" && isRecord(entry)) {
      const metadata: Record<string, unknown> = {};
      for (const [metadataKey, metadataValue] of Object.entries(entry)) {
        if (metadataKey !== "managedFields") {
          metadata[metadataKey] = withoutManagedFields(metadataValue, removeManagedFields);
        }
      }
      copy[key] = metadata;
    } else {
      copy[key] = withoutManagedFields(entry, removeManagedFields);
    }
  }
  return copy;
}

function userInfo(user: UserInfo | undefined): Record<string, unknown> {
  if (user === undefined) return { username: "system:anonymous", groups: ["system:unauthenticated"] };
  return {
    username: user.username,
    ...(user.uid === undefined ? {} : { uid: user.uid }),
    groups: [...user.groups],
    ...(user.extra === undefined ? {} : { extra: user.extra }),
  };
}

function successfulStatus(code: number): Record<string, unknown> {
  return {
    apiVersion: "v1",
    kind: "Status",
    metadata: {},
    status: code >= 400 ? "Failure" : "Success",
    code,
  };
}

function eventResponseStatus(value: unknown, code: number): unknown {
  return isRecord(value) && value.kind === "Status" ? value : successfulStatus(code);
}

const requestSessions = new WeakMap<IncomingMessage, AuditRequestSession>();

export function captureAuditRequestObject(request: IncomingMessage, value: unknown): void {
  requestSessions.get(request)?.setRequestObject(value);
}

export function captureAuditAnnotation(request: IncomingMessage, key: string, value: string): void {
  requestSessions.get(request)?.addAnnotation(key, value);
}

export function captureAuditResponseObject(response: ServerResponse, value: unknown): void {
  requestSessions.get(response.req)?.setResponseObject(value);
}

// The caller transfers an immutable response to the audit session.
export function captureOwnedAuditResponseObject(response: ServerResponse, value: unknown): void {
  requestSessions.get(response.req)?.setResponseObject(value, true);
}

export function auditRequiresResponseObject(response: ServerResponse): boolean {
  return requestSessions.get(response.req)?.requiresResponseObject() ?? false;
}

export function recordAuditResponseStarted(response: ServerResponse): void {
  requestSessions.get(response.req)?.responseStarted(response);
}

export class AuditRequestSession {
  private user: UserInfo | undefined;
  private impersonatedUser: UserInfo | undefined;
  private requestObject: unknown;
  private responseObject: unknown;
  private ownsResponseObject = false;
  private readonly annotations: Record<string, string> = {};
  private requestRule: ReturnType<typeof matchingAuditRule> | undefined;

  constructor(
    private readonly policy: AuditPolicy,
    private readonly sinks: AuditEventSinks,
    private readonly context: AuditRequestContext,
    private readonly requestReceivedAt = new Date().toISOString(),
  ) {}

  setUser(user: UserInfo | undefined): void {
    this.user = user;
    this.requestRule = undefined;
  }

  setImpersonatedUser(user: UserInfo | undefined): void {
    this.impersonatedUser = user;
  }

  setRequestObject(value: unknown): void {
    this.requestObject = value;
    this.updateObjectReference(value);
  }

  setResponseObject(value: unknown, owned = false): void {
    this.responseObject = value;
    this.ownsResponseObject = owned;
    this.updateObjectReference(value);
  }

  requiresResponseObject(): boolean {
    return this.context.match.nonResourceURL === undefined && this.rule().level === "RequestResponse";
  }

  addAnnotation(key: string, value: string): void {
    if (!Object.hasOwn(this.annotations, key)) this.annotations[key] = value;
  }

  responseStarted(response: ServerResponse): void {
    this.record("ResponseStarted", eventResponseStatus(undefined, response.statusCode));
  }

  responseComplete(response: ServerResponse): void {
    this.record("ResponseComplete", eventResponseStatus(this.responseObject, response.statusCode));
  }

  record(stage: AuditStage, responseStatus?: unknown): void {
    const rule = this.rule();
    if (rule.level === "None") return;
    if (this.policy.omitStages.includes(stage) || rule.omitStages.includes(stage)) return;

    const event: Record<string, unknown> = {
      apiVersion: "audit.k8s.io/v1",
      kind: "Event",
      level: rule.level,
      auditID: this.context.auditID,
      stage,
      requestURI: this.context.requestURI,
      verb: this.context.match.verb,
      user: userInfo(this.user),
      ...(this.impersonatedUser === undefined ? {} : { impersonatedUser: userInfo(this.impersonatedUser) }),
      sourceIPs: this.context.sourceIPs,
      requestReceivedTimestamp: this.requestReceivedAt,
      stageTimestamp: stage === "RequestReceived" ? this.requestReceivedAt : new Date().toISOString(),
      ...(this.context.userAgent === undefined ? {} : { userAgent: this.context.userAgent }),
      ...(this.context.objectRef === undefined ? {} : { objectRef: this.context.objectRef }),
      ...(Object.keys(this.annotations).length === 0 ? {} : { annotations: { ...this.annotations } }),
      ...(responseStatus === undefined ? {} : { responseStatus }),
    };
    if (this.context.match.nonResourceURL === undefined && (rule.level === "Request" || rule.level === "RequestResponse")) {
      if (this.requestObject !== undefined) {
        event.requestObject = withoutManagedFields(this.requestObject, rule.omitManagedFields ?? this.policy.omitManagedFields);
      }
      if (rule.level === "RequestResponse" && this.responseObject !== undefined) {
        const omitManagedFields = rule.omitManagedFields ?? this.policy.omitManagedFields;
        event.responseObject = this.ownsResponseObject && !omitManagedFields
          ? this.responseObject : withoutManagedFields(this.responseObject, omitManagedFields);
      }
    }
    this.sinks.record(event);
  }

  private rule(): ReturnType<typeof matchingAuditRule> {
    if (this.requestRule !== undefined) return this.requestRule;
    this.requestRule = matchingAuditRule(this.policy, {
      ...this.context.match,
      username: this.user?.username ?? "system:anonymous",
      groups: this.user?.groups ?? ["system:unauthenticated"],
    });
    return this.requestRule;
  }

  private updateObjectReference(value: unknown): void {
    if (this.context.objectRef === undefined || !isRecord(value) || !isRecord(value.metadata)) return;
    const metadata = value.metadata;
    const reference = this.context.objectRef;
    if (reference.name === undefined && typeof metadata.name === "string" && metadata.name !== "") {
      reference.name = metadata.name;
    }
    if (reference.uid === undefined && typeof metadata.uid === "string" && metadata.uid !== "") {
      reference.uid = metadata.uid;
    }
    if (reference.resourceVersion === undefined && typeof metadata.resourceVersion === "string" && metadata.resourceVersion !== "") {
      reference.resourceVersion = metadata.resourceVersion;
    }
  }
}

export class AuditLogger {
  private readonly policy: AuditPolicy | undefined;
  private readonly sinks: AuditEventSinks | undefined;

  constructor(options: AuditLoggerOptions = {}) {
    const hasOutput = options.logPath !== undefined || options.webhookConfigFile !== undefined;
    const hasPolicy = options.policy !== undefined || options.policyFile !== undefined;
    const hasAuditSettings = hasPolicy || hasOutput || Object.entries(options).some(([key, value]) =>
      value !== undefined && key !== "policy" && key !== "policyFile" && key !== "logPath" && key !== "webhookConfigFile",
    );
    if (!hasAuditSettings) {
      this.policy = undefined;
      this.sinks = undefined;
      return;
    }
    if (!hasPolicy) throw new Error("audit outputs require an audit policy file");
    if (!hasOutput) throw new Error("an audit policy requires an audit log path or webhook kubeconfig");
    this.policy = options.policy ?? (options.policyFile === undefined ? undefined : loadAuditPolicy(options.policyFile));
    if (this.policy === undefined) throw new Error("an audit policy is required");
    this.sinks = new AuditEventSinks(options);
  }

  get enabled(): boolean {
    return this.policy !== undefined && this.sinks !== undefined;
  }

  start(context: AuditRequestContext, request: IncomingMessage): AuditRequestSession | undefined {
    if (this.policy === undefined || this.sinks === undefined) return undefined;
    const session = new AuditRequestSession(this.policy, this.sinks, context);
    requestSessions.set(request, session);
    return session;
  }

  async close(): Promise<void> {
    await this.sinks?.close();
  }
}
