import type { KubernetesObject } from "../api/types.js";
import { KubernetesApiError } from "../error-definitions.js";
import type { KubernetesApiClient, KubernetesList } from "./kubernetes-api-client.js";

type ListClient = Pick<KubernetesApiClient, "list">;

export async function* listPages<T>(
  api: ListClient, path: string, signal?: AbortSignal,
): AsyncGenerator<KubernetesList<T>> {
  // Only the path and query go to the client, which owns the actual API endpoint.
  const url = new URL(path, "http://localhost");
  const query = url.searchParams;
  if (!query.has("limit")) query.set("limit", "500");
  const seen = new Set<string>();
  const initial = query.get("continue");
  if (initial) seen.add(initial);
  let revision: string | undefined;
  while (true) {
    signal?.throwIfAborted();
    const page = await api.list<T>(url.pathname + url.search, signal);
    signal?.throwIfAborted();
    if (!Array.isArray(page?.items)) throw new Error("Kubernetes list page is missing its items array");
    const token = page.metadata?.continue;
    if (token !== undefined && typeof token !== "string") throw new Error("Kubernetes list returned an invalid continuation");
    const version = page.metadata?.resourceVersion;
    // Some unpaged APIs omit list metadata. A continuation must always belong to one snapshot.
    if ((token || seen.size > 0) && (typeof version !== "string" || !version || (revision !== undefined && version !== revision))) {
      throw new Error("Kubernetes list pages must share a resource version");
    }
    if (token && seen.has(token)) throw new Error("Kubernetes list repeated a continuation");
    revision = version;
    yield page;
    if (!token) return;
    seen.add(token);
    // The token pins the revision. Kubernetes rejects version constraints alongside it.
    query.delete("resourceVersion");
    query.delete("resourceVersionMatch");
    query.set("continue", token);
  }
}

// Collect only the fields needed by the node. Unlike a public page iterator, we
// can discard an expired snapshot and start over before publishing any items.
export async function listProjectedPods(
  api: ListClient, path: string, project: (pod: KubernetesObject) => KubernetesObject, signal?: AbortSignal,
): Promise<KubernetesList> {
  for (let attempt = 0; ; attempt++) {
    const items: KubernetesObject[] = [];
    let resourceVersion: string | undefined;
    try {
      for await (const page of listPages<KubernetesObject>(api, path, signal)) {
        resourceVersion = page.metadata?.resourceVersion;
        for (const pod of page.items) items.push(project(pod));
      }
      signal?.throwIfAborted();
      return { metadata: { resourceVersion }, items };
    } catch (error) {
      if (!(error instanceof KubernetesApiError) || error.statusCode !== 410 || attempt > 0) throw error;
    }
  }
}
