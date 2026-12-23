import { record } from "../api/json.js";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import { semanticallyEqual } from "../api/semantic-equality.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore, StoreChange } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { goQuote } from "../util/go-string.js";
import type { UserInfo } from "./authentication.js";
import { NodeAuthorization, nodeIdentity } from "./node-authorization.js";
import { NodeRestriction } from "./node-restriction.js";
import { policyRulesAreSubset } from "./rbac-policy-coverage.js";

const rbacGroup = "rbac.authorization.k8s.io";

export interface AuthorizationAttributes {
  verb: string;
  nonResourceURL?: string;
  group?: string;
  resource?: string;
  subresource?: string;
  namespace?: string;
  name?: string;
  fieldSelector?: string;
  labelSelector?: string;
}


function strings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

function wildcardMatch(patterns: string[], value: string): boolean {
  return patterns.some((pattern) => pattern === "*" || pattern === value);
}

function nonResourceMatch(patterns: string[], path: string): boolean {
  return patterns.some((pattern) => {
    if (pattern === "*") return true;
    if (pattern.endsWith("*")) return path.startsWith(pattern.replace(/\*+$/, ""));
    return path === pattern;
  });
}

function matchesResource(
  rule: Record<string, unknown>,
  attributes: AuthorizationAttributes,
): boolean {
  if (!wildcardMatch(strings(rule.apiGroups), attributes.group ?? "")) return false;
  const resource = attributes.resource ?? "";
  const fullResource = attributes.subresource === undefined
    ? resource
    : resource + "/" + attributes.subresource;
  const resourcePatterns = strings(rule.resources);
  const resourceMatches = resourcePatterns.some((pattern) =>
    pattern === "*" ||
    pattern === fullResource ||
    (attributes.subresource !== undefined && pattern === "*/" + attributes.subresource),
  );
  if (!resourceMatches) return false;

  const resourceNames = strings(rule.resourceNames);
  if (resourceNames.length > 0) {
    if (
      attributes.verb === "deletecollection" ||
      attributes.name === undefined ||
      !resourceNames.includes(attributes.name)
    ) return false;
  }
  return true;
}

function matchesRule(rule: unknown, attributes: AuthorizationAttributes): boolean {
  const policy = record(rule);
  if (policy === undefined || !wildcardMatch(strings(policy.verbs), attributes.verb)) return false;
  const nonResourceURLs = strings(policy.nonResourceURLs);
  const hasResourceFields = strings(policy.apiGroups).length > 0 || strings(policy.resources).length > 0 ||
    strings(policy.resourceNames).length > 0;
  // A mixed rule must never grant permissions through either branch.
  if (nonResourceURLs.length > 0 && hasResourceFields) return false;
  if (attributes.nonResourceURL !== undefined) {
    if (nonResourceURLs.length === 0) return false;
    return nonResourceMatch(nonResourceURLs, attributes.nonResourceURL);
  }
  if (nonResourceURLs.length > 0) return false;
  return matchesResource(policy, attributes);
}

function subjectMatches(subject: unknown, user: UserInfo, bindingNamespace: string | undefined): boolean {
  const value = record(subject);
  if (value === undefined || typeof value.name !== "string") return false;
  switch (value.kind) {
    case "User":
      return value.name === user.username;
    case "Group":
      return user.groups.includes(value.name);
    case "ServiceAccount": {
      const namespace = typeof value.namespace === "string" && value.namespace !== "" ? value.namespace : bindingNamespace;
      return namespace !== undefined && user.username === "system:serviceaccount:" + namespace + ":" + value.name;
    }
    default:
      return false;
  }
}

function bindingMatches(binding: KubernetesObject, user: UserInfo): boolean {
  const namespace = binding.kind === "RoleBinding" ? binding.metadata.namespace : undefined;
  return Array.isArray(binding.subjects) && binding.subjects.some((subject) => subjectMatches(subject, user, namespace));
}

function roleReference(binding: KubernetesObject): Record<string, unknown> | undefined {
  return record(binding.roleRef);
}

function onlyGarbageCollectionFieldsChanged(object: KubernetesObject, previous: KubernetesObject): boolean {
  const comparable = ({ metadata, ...fields }: KubernetesObject): unknown => ({
    ...fields,
    metadata: { ...metadata, labels: metadata.labels ?? {}, annotations: metadata.annotations ?? {},
      ownerReferences: undefined, finalizers: undefined, managedFields: undefined },
  });
  return semanticallyEqual(comparable(object), comparable(previous));
}

export function forbiddenError(user: UserInfo, attributes: AuthorizationAttributes, reason = ""): ApiError {
  const { verb, name = "", namespace = "", group = "", resource = "", subresource = "" } = attributes;
  const action = "User " + goQuote(user.username) + " cannot " + verb + " " + (attributes.nonResourceURL !== undefined
    ? "path " + goQuote(attributes.nonResourceURL)
    : "resource " + goQuote(resource + (subresource === "" ? "" : "/" + subresource)) + " in API group " + goQuote(group) +
      (namespace === "" ? " at the cluster scope" : " in the namespace " + goQuote(namespace)));
  // Kubernetes escapes the message so that it cannot be mistaken for HTML.
  const sanitized = action.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
  const message = sanitized + (reason === "" ? "" : ": " + reason);
  if (attributes.nonResourceURL !== undefined) return new ApiError("Forbidden", "forbidden: " + message);
  return new ApiError("Forbidden", (group === "" ? resource : resource + "." + group) +
    (name === "" ? "" : " " + goQuote(name)) + " is forbidden: " + message, {
    ...(name === "" ? {} : { name }),
    ...(group === "" ? {} : { group }),
    kind: resource,
  });
}

export class RbacAuthorizer {
  private readonly nodeAuthorization: NodeAuthorization;
  readonly nodeRestriction: NodeRestriction;
  private readonly cacheAbort = new AbortController();
  private readonly objectCaches = new Map<string, Map<string, KubernetesObject>>();
  private readonly cacheTasks: Promise<void>[] = [];
  private cacheStarted = false;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: { serviceAccountNodeAudienceRestriction?: boolean } = {},
  ) {
    this.nodeAuthorization = new NodeAuthorization(store, registry);
    this.nodeRestriction = new NodeRestriction(store, registry, options.serviceAccountNodeAudienceRestriction);
  }

  async start(): Promise<void> {
    if (this.cacheStarted) return;
    this.cacheStarted = true;
    const resources = ["clusterrolebindings", "rolebindings", "clusterroles", "roles"]
      .map((plural) => this.registry.getByPlural(plural, rbacGroup, "v1"))
      .filter((resource): resource is ResourceDefinition => resource !== undefined);
    await Promise.all(resources.map((resource) => new Promise<void>((resolve) => {
      const task = this.runObjectCache(resource, resolve);
      this.cacheTasks.push(task);
      void task.catch(() => undefined);
    })));
  }

  close(): void {
    this.cacheAbort.abort();
    this.objectCaches.clear();
  }

  private async runObjectCache(resource: ResourceDefinition, ready: () => void): Promise<void> {
    const signal = this.cacheAbort.signal;
    let readyResolved = false;
    const resolveReady = (): void => {
      if (readyResolved) return;
      readyResolved = true;
      ready();
    };
    const applyChange = (objects: Map<string, KubernetesObject>, change: StoreChange): void => {
      const key = this.cachedObjectKey(resource, change.object);
      if (change.type === "DELETED") objects.delete(key);
      else objects.set(key, structuredClone(change.object));
    };
    try {
      await runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
        onInitial: (changes) => {
          const objects = new Map<string, KubernetesObject>();
          for (const change of changes) applyChange(objects, change);
          this.objectCaches.set(resource.plural, objects);
          resolveReady();
        },
        onChange: (change) => {
          const objects = this.objectCaches.get(resource.plural);
          if (objects !== undefined) applyChange(objects, change);
        },
        onReconnect: () => {
          this.objectCaches.delete(resource.plural);
        },
        onError: (error) => {
          this.objectCaches.delete(resource.plural);
          resolveReady();
          console.error("RBAC authorization cache watch failed", error);
        },
      });
    } finally {
      resolveReady();
    }
  }

  private cachedObjectKey(resource: ResourceDefinition, object: KubernetesObject): string {
    return (resource.namespaced ? (object.metadata.namespace ?? "") + "/" : "") + (object.metadata.name ?? "");
  }

  private cachedResourceKey(resource: ResourceDefinition, namespace: string | undefined, name: string): string {
    return (resource.namespaced ? (namespace ?? "") + "/" : "") + name;
  }

  async authorize(user: UserInfo, attributes: AuthorizationAttributes): Promise<void> {
    if (nodeIdentity(user) !== undefined && attributes.group === "certificates.k8s.io" &&
        attributes.resource === "podcertificaterequests" &&
        !["create", "get", "list", "watch"].includes(attributes.verb)) {
      throw new ApiError("Forbidden", "Nodes may only create PodCertificateRequests");
    }
    if (await this.isAllowed(user, attributes)) return;
    throw forbiddenError(user, attributes);
  }

  async isAllowed(user: UserInfo, attributes: AuthorizationAttributes): Promise<boolean> {
    if (user.groups.includes("system:masters")) return true;
    const node = nodeIdentity(user);
    if (node !== undefined && await this.nodeAuthorization.allows(node, attributes)) return true;
    // A RoleBinding never grants access to non-resource paths.
    const rules = await this.rulesGrantedToUser(user, attributes.nonResourceURL === undefined ? attributes.namespace : undefined);
    return rules.some((rule) => matchesRule(rule, attributes));
  }

  async rulesFor(user: UserInfo, namespace: string): Promise<unknown[]> {
    return this.rulesGrantedToUser(user, namespace);
  }

  rulesIncomplete(user: UserInfo): boolean { return nodeIdentity(user) !== undefined; }

  async authorizeObjectWrite(
    user: UserInfo,
    resource: ResourceDefinition,
    object: KubernetesObject,
    namespace: string | undefined,
    previous?: KubernetesObject,
    subresource?: string,
    // The name in the request path. POST requests do not have one.
    requestName?: string,
  ): Promise<void> {
    await this.nodeRestriction.write(user, resource, object, previous, subresource);
    if (resource.group === "certificates.k8s.io" && resource.kind === "CertificateSigningRequest" && previous !== undefined) {
      const signer = typeof previous.spec?.signerName === "string" ? previous.spec.signerName : "";
      const statusChanged = !isDeepStrictEqual(previous.status?.certificate, object.status?.certificate) ||
        !isDeepStrictEqual(previous.status?.conditions ?? [], object.status?.conditions ?? []);
      const verb = subresource === "approval" ? "approve" : subresource === "status" && statusChanged ? "sign" : undefined;
      if (verb !== undefined) {
        const attributes = { verb, group: "certificates.k8s.io", resource: "signers" };
        if (!await this.isAllowed(user, { ...attributes, name: signer }) &&
            !await this.isAllowed(user, { ...attributes, name: signer.split("/")[0] + "/*" })) {
          throw new ApiError("Forbidden", "User \"" + user.username + "\" cannot " + verb + " requests with signerName \"" + signer + "\"");
        }
      }
    }
    if (resource.group === "certificates.k8s.io" && resource.kind === "PodCertificateRequest") {
      const spec = record(object.spec) ?? {};
      const signer = typeof spec.signerName === "string" ? spec.signerName : "";
      const node = nodeIdentity(user);
      if (previous !== undefined && node !== undefined) throw new ApiError("Forbidden", "Nodes may only create PodCertificateRequests");
      if (previous !== undefined && !isDeepStrictEqual(object.status, previous.status)) {
        const attributes = { verb: "sign", group: "certificates.k8s.io", resource: "signers" };
        if (!await this.isAllowed(user, { ...attributes, name: signer }) &&
            !await this.isAllowed(user, { ...attributes, name: signer.split("/")[0] + "/*" })) {
          throw new ApiError("Forbidden", `User "${user.username}" cannot sign for signerName "${signer}"`);
        }
      }
      if (previous === undefined && node !== undefined) {
        const ns = namespace ?? object.metadata.namespace;
        const nodes = this.registry.getByPlural("nodes");
        const pods = this.registry.getByPlural("pods");
        const accounts = this.registry.getByPlural("serviceaccounts");
        const deny = (): never => { throw new ApiError("Forbidden", "PodCertificateRequest must match a Pod on the requesting node"); };
        if (ns === undefined || nodes === undefined || pods === undefined || accounts === undefined ||
            spec.nodeName !== node || typeof spec.podName !== "string" || typeof spec.serviceAccountName !== "string") return deny();
        const [nodeObject, pod, account] = await Promise.all([
          this.store.get(nodes, undefined, node), this.store.get(pods, ns, spec.podName), this.store.get(accounts, ns, spec.serviceAccountName),
        ]);
        if (nodeObject === undefined || pod === undefined || account === undefined ||
            nodeObject.metadata.uid !== spec.nodeUID || pod.metadata.uid !== spec.podUID ||
            account.metadata.uid !== spec.serviceAccountUID || pod.spec?.nodeName !== node ||
            pod.spec?.serviceAccountName !== spec.serviceAccountName || pod.metadata.annotations?.["kubernetes.io/config.mirror"] !== undefined) return deny();
        const volumes = Array.isArray(pod.spec?.volumes) ? pod.spec.volumes : [];
        const mounted = volumes.some((volume: unknown) => {
          const projected = record(record(volume)?.projected);
          return Array.isArray(projected?.sources) && projected.sources.some((source: unknown) => record(record(source)?.podCertificate)?.signerName === signer);
        });
        if (!mounted && !await this.isAllowed(user, {
          verb: "request-serviceaccounts-podcertificate-signer", group: "certificates.k8s.io",
          resource: signer.replaceAll("/", ":"), namespace: ns, name: spec.serviceAccountName,
        })) return deny();
      }
    }
    if (resource.group === "certificates.k8s.io" && resource.kind === "ClusterTrustBundle") {
      const signer = object.spec?.signerName;
      const onlyGcChanges = previous !== undefined && isDeepStrictEqual(object.spec, previous.spec) &&
        isDeepStrictEqual(object.metadata.labels, previous.metadata.labels) &&
        isDeepStrictEqual(object.metadata.annotations, previous.metadata.annotations);
      if (typeof signer === "string" && signer !== "" && !onlyGcChanges) {
        const attributes = { verb: "attest", group: "certificates.k8s.io", resource: "signers" };
        const domain = signer.split("/")[0];
        if (!await this.isAllowed(user, { ...attributes, name: signer }) &&
            !await this.isAllowed(user, { ...attributes, name: domain + "/*" })) {
          throw new ApiError("Forbidden", `User "${user.username}" cannot attest for signerName "${signer}"`);
        }
      }
    }
    if (resource.group !== rbacGroup) return;
    const name = object.metadata.name;
    const scopedNamespace = resource.namespaced ? namespace ?? object.metadata.namespace : undefined;

    if (resource.plural === "roles" || resource.plural === "clusterroles") {
      const permissionResource = resource.plural;
      const escalateName = previous === undefined ? requestName : name;
      const escalate = await this.isAllowed(user, {
        verb: "escalate",
        group: rbacGroup,
        resource: permissionResource,
        ...(scopedNamespace === undefined ? {} : { namespace: scopedNamespace }),
        ...(escalateName === undefined ? {} : { name: escalateName }),
      });
      if (escalate) return;
      if (previous !== undefined && onlyGarbageCollectionFieldsChanged(object, previous)) return;
      // Aggregation can add permissions after this request, and removing the rule prevents them from being tightened.
      if (resource.plural === "clusterroles" && (object.aggregationRule != null || previous?.aggregationRule != null)) {
        throw new ApiError("Forbidden", "User \"" + user.username + "\" cannot set or remove a ClusterRole aggregationRule without escalation permission");
      }
      const grantedRules = await this.rulesGrantedToUser(user, scopedNamespace);
      const requestedRules = Array.isArray(object.rules) ? object.rules : [];
      if (!policyRulesAreSubset(requestedRules, grantedRules)) {
        throw new ApiError("Forbidden", "User \"" + user.username + "\" cannot escalate permissions in " + resource.kind + " " + (name ?? ""));
      }
      return;
    }

    if (resource.plural !== "rolebindings" && resource.plural !== "clusterrolebindings") return;
    if (previous !== undefined && onlyGarbageCollectionFieldsChanged(object, previous)) return;
    const reference = record(object.roleRef);
    if (
      reference === undefined ||
      reference.apiGroup !== rbacGroup ||
      typeof reference.kind !== "string" ||
      typeof reference.name !== "string" || reference.name === ""
    ) {
      throw new ApiError("Invalid", "roleRef must identify an RBAC Role or ClusterRole", {
        name,
        kind: resource.kind,
      });
    }
    const targetNamespace = reference.kind === "Role" ? scopedNamespace : undefined;
    const targetResourceName = reference.kind === "Role" ? "roles" : "clusterroles";
    if (
      (reference.kind !== "Role" && reference.kind !== "ClusterRole") ||
      (resource.plural === "clusterrolebindings" && reference.kind !== "ClusterRole") ||
      (reference.kind === "Role" && targetNamespace === undefined)
    ) {
      throw new ApiError("Invalid", "roleRef kind does not match the binding scope", {
        name,
        kind: resource.kind,
      });
    }

    // Namespaced bind permission lets a user bind selected ClusterRoles within that namespace.
    const bind = await this.isAllowed(user, {
      verb: "bind",
      group: rbacGroup,
      resource: targetResourceName,
      ...(scopedNamespace === undefined ? {} : { namespace: scopedNamespace }),
      name: reference.name,
    });
    if (bind) return;

    const roleResource = this.registry.getByPlural(targetResourceName, rbacGroup, "v1");
    const role = roleResource === undefined
      ? undefined
      : await this.store.get(roleResource, targetNamespace, reference.name);
    if (role === undefined) {
      throw new ApiError("NotFound", "roleRef does not identify an existing role", {
        name: reference.name,
        kind: String(reference.kind),
      });
    }

    const grantedRules = await this.rulesGrantedToUser(user, scopedNamespace);
    const requestedRules = Array.isArray(role.rules) ? role.rules : [];
    if (!policyRulesAreSubset(requestedRules, grantedRules)) {
      throw new ApiError("Forbidden", "User \"" + user.username + "\" cannot bind role " + reference.name);
    }
  }

  private async rulesGrantedToUser(user: UserInfo, namespace?: string): Promise<unknown[]> {
    const clusterBindingsResource = this.registry.getByPlural("clusterrolebindings", rbacGroup, "v1");
    const roleBindingsResource = this.registry.getByPlural("rolebindings", rbacGroup, "v1");
    const clusterBindingCache = this.objectCaches.get("clusterrolebindings");
    const roleBindingCache = this.objectCaches.get("rolebindings");
    const [clusterBindings, roleBindings] = await Promise.all([
      clusterBindingsResource === undefined
        ? Promise.resolve([] as KubernetesObject[])
        : clusterBindingCache === undefined
          ? this.store.list(clusterBindingsResource).then((result) => result.items)
          : Promise.resolve([...clusterBindingCache.values()]),
      roleBindingsResource === undefined || namespace === undefined
        ? Promise.resolve([] as KubernetesObject[])
        : roleBindingCache === undefined
          ? this.store.list(roleBindingsResource, namespace).then((result) => result.items)
          : Promise.resolve([...roleBindingCache.values()].filter((binding) => binding.metadata.namespace === namespace)),
    ]);
    const roleCache = new Map<string, KubernetesObject | undefined>();
    const rules: unknown[] = [];
    for (const binding of clusterBindings) {
      if (bindingMatches(binding, user)) {
        rules.push(...await this.rulesForBinding(binding, undefined, roleCache));
      }
    }
    if (namespace !== undefined) {
      for (const binding of roleBindings) {
        if (binding.metadata.namespace === namespace && bindingMatches(binding, user)) {
          rules.push(...await this.rulesForBinding(binding, namespace, roleCache));
        }
      }
    }
    return rules;
  }

  private async rulesForBinding(
    binding: KubernetesObject,
    bindingNamespace: string | undefined,
    roleCache: Map<string, KubernetesObject | undefined>,
  ): Promise<unknown[]> {
    const reference = roleReference(binding);
    if (
      reference === undefined ||
      reference.apiGroup !== rbacGroup ||
      typeof reference.kind !== "string" ||
      typeof reference.name !== "string"
    ) return [];

    let resource: ResourceDefinition | undefined;
    let namespace: string | undefined;
    if (reference.kind === "ClusterRole") {
      resource = this.registry.getByPlural("clusterroles", rbacGroup, "v1");
    } else if (reference.kind === "Role" && bindingNamespace !== undefined) {
      resource = this.registry.getByPlural("roles", rbacGroup, "v1");
      namespace = bindingNamespace;
    }
    if (resource === undefined) return [];

    const cacheKey = resource.plural + "/" + (namespace ?? "") + "/" + reference.name;
    let role = roleCache.get(cacheKey);
    if (!roleCache.has(cacheKey)) {
      const roleObjectCache = this.objectCaches.get(resource.plural);
      role = roleObjectCache === undefined
        ? await this.store.get(resource, namespace, reference.name)
        : roleObjectCache.get(this.cachedResourceKey(resource, namespace, reference.name));
      roleCache.set(cacheKey, role);
    }
    return Array.isArray(role?.rules) ? role.rules : [];
  }
}
