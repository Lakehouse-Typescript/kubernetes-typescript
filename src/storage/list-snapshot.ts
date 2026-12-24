import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore, StoreList, StoreListPage, StoreListSnapshot, StoreListSnapshotOptions } from "./object-store.js";
import { withAbortSignal } from "./abortable.js";

export async function openStoreListSnapshot(
  store: ObjectStore, resource: ResourceDefinition, namespace: string | undefined, options: StoreListSnapshotOptions,
): Promise<StoreListSnapshot> {
  options.signal?.throwIfAborted();
  const wait = <T>(operation: Promise<T>): Promise<T> => options.signal === undefined ? operation : withAbortSignal(operation, options.signal);
  if (store.openListSnapshot !== undefined) return wait(store.openListSnapshot(resource, namespace, options));
  let first: StoreListPage | undefined = await wait(store.listPage(resource, namespace, options));
  const revision = first.revision;
  const pages = (async function* (): AsyncGenerator<KubernetesObject[]> {
    let page = first!;
    first = undefined;
    while (true) {
      options.signal?.throwIfAborted();
      const last = page.items.at(-1);
      const after = last?.metadata.name === undefined ? undefined : {
        namespace: last.metadata.namespace ?? "", name: last.metadata.name,
      };
      if (page.more && after === undefined) throw new Error("storage returned an empty list page with more results");
      yield page.items;
      if (!page.more) return;
      page = await wait(store.listPage(resource, namespace, { ...options, revision, after }));
    }
  })();
  return { revision, pages };
}

/** Lists what storage holds at this moment. The cached list may not have the last writes of other API servers yet. */
export async function listCurrent(store: ObjectStore, resource: ResourceDefinition, namespace: string | undefined): Promise<StoreList> {
  const { revision, pages } = await openStoreListSnapshot(store, resource, namespace, { limit: 500 });
  const items: KubernetesObject[] = [];
  for await (const page of pages) for (const item of page) items.push(item);
  return { revision, items };
}
