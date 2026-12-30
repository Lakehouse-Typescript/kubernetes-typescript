import assert from "node:assert/strict";
import { generateKeyPairSync, verify } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { rootCertificates } from "node:tls";
import test from "node:test";
import { record, records } from "../../src/api/json.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { RootCaPublisher, validateRootCaBundle } from "../../src/cluster/root-ca-publisher.js";
import type { CsiNodePluginManager } from "../../src/node/csi-node-plugins.js";
import { KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../src/node/pod-volume-manager.js";
import { withoutMemoryMounts } from "../helpers/volume-mounts.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

async function eventually(check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (!(await check())) {
    if (Date.now() > deadline) assert.fail("root CA publication did not converge");
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

test("service account admission projects credentials and publishes the API CA", { timeout: 20_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "service-account-admission-"));
  const keys = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const keyFile = join(directory, "signing.key");
  const publicKeyFile = join(directory, "verification.key");
  await writeFile(keyFile, keys.privateKey.export({ type: "pkcs8", format: "pem" }));
  await writeFile(publicKeyFile, keys.publicKey.export({ type: "spki", format: "pem" }));
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test",
    serviceAccountSigningKeyFile: keyFile, serviceAccountKeyFiles: [publicKeyFile], serviceAccountIssuer: "https://api.example.test" });
  const stop = new AbortController();
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port;
  const client = new KubernetesApiClient(base, "test");
  const errors: unknown[] = [];
  const ca = rootCertificates[0]!;
  const publisher = new RootCaPublisher(server.controllerStore, server.registry, ca, (error) => errors.push(error));
  const running = publisher.run(stop.signal);
  const post = async (path: string, body: unknown, expected: number): Promise<KubernetesObject> => {
    const response = await fetch(base + path, { method: "POST",
      headers: { authorization: "Bearer test", "content-type": "application/json" }, body: JSON.stringify(body) });
    const result = await response.json() as KubernetesObject;
    assert.equal(response.status, expected, JSON.stringify(result));
    return result;
  };
  const pod = (name: string, spec: Record<string, unknown> = {}, annotations?: Record<string, string>) => ({
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", ...(annotations ? { annotations } : {}) },
    spec: { containers: [{ name: "app", image: "app" }], ...spec },
  });
  const pods = "/api/v1/namespaces/ns/pods";
  try {
    await post("/api/v1/namespaces", { apiVersion: "v1", kind: "Namespace", metadata: { name: "ns" } }, 201);
    await eventually(async () => {
      const cm = await server.controllerStore.get(server.registry.getByPlural("configmaps")!, "ns", "kube-root-ca.crt");
      return cm?.data?.["ca.crt"] === ca;
    });
    await post("/api/v1/namespaces/ns/serviceaccounts", { apiVersion: "v1", kind: "ServiceAccount",
      metadata: { name: "custom" }, automountServiceAccountToken: false, imagePullSecrets: [{ name: "registry" }] }, 201);
    const defaultPod = await post(pods, pod("default-pod"), 201);
    assert.equal(defaultPod.spec?.serviceAccountName, "default");
    assert.equal(defaultPod.spec?.serviceAccount, "default");
    const volume = records(defaultPod.spec?.volumes)[0]!;
    assert.match(String(volume.name), /^kube-api-access-[a-f0-9]{5}$/);
    const sources = records(record(volume.projected)?.sources);
    assert.equal(record(sources[0]?.serviceAccountToken)?.expirationSeconds, 3607);
    assert.equal(record(sources[1]?.configMap)?.name, "kube-root-ca.crt");
    const root = join(directory, "volumes");
    const manager = withoutMemoryMounts(new PodVolumeManager(client, root, {} as CsiNodePluginManager, "worker"));
    await manager.prepare(defaultPod);
    const volumeRoot = join(root, defaultPod.metadata.uid!, "volumes", String(volume.name));
    assert.equal(await readFile(join(volumeRoot, "ca.crt"), "utf8"), ca);
    assert.equal(await readFile(join(volumeRoot, "namespace"), "utf8"), "ns");
    const token = await readFile(join(volumeRoot, "token"), "utf8");
    const [header, payload, signature] = token.split(".");
    assert.ok(header && payload && signature);
    assert.ok(verify("sha256", Buffer.from(header + "." + payload), keys.publicKey, Buffer.from(signature, "base64url")));
    assert.equal((JSON.parse(Buffer.from(payload, "base64url").toString()) as { sub: string }).sub,
      "system:serviceaccount:ns:default");

    const disabled = await post(pods, pod("disabled", { serviceAccountName: "custom" }), 201);
    assert.equal(records(disabled.spec?.volumes).length, 0);
    assert.deepEqual(disabled.spec?.imagePullSecrets, [{ name: "registry" }]);
    const enabled = await post(pods, pod("enabled", { serviceAccountName: "custom", automountServiceAccountToken: true,
      imagePullSecrets: [{ name: "own" }], initContainers: [{ name: "init", image: "init" }],
      containers: [{ name: "app", image: "app", volumeMounts: [{ name: "own", mountPath: "/var/run/secrets/kubernetes.io/serviceaccount" }] }],
      volumes: [{ name: "own", emptyDir: {} }] }), 201);
    assert.deepEqual(enabled.spec?.imagePullSecrets, [{ name: "own" }]);
    assert.equal(records(records(enabled.spec?.initContainers)[0]?.volumeMounts).length, 1);
    assert.equal(records(records(enabled.spec?.containers)[0]?.volumeMounts).length, 1);
    const reused = await post(pods, pod("reused", { volumes: [{ name: "kube-api-access-existing", emptyDir: {} }] }), 201);
    assert.equal(records(reused.spec?.volumes).length, 1);
    assert.equal(records(records(reused.spec?.containers)[0]?.volumeMounts)[0]?.name, "kube-api-access-existing");
    await post(pods, pod("missing", { serviceAccountName: "missing" }), 403);
    const mirror = { "kubernetes.io/config.mirror": "hash" };
    const mirrorPod = await post(pods, pod("mirror", {}, mirror), 201);
    assert.equal(mirrorPod.spec?.serviceAccountName, undefined);
    assert.equal(records(mirrorPod.spec?.volumes).length, 0);
    await post(pods, pod("mirror-account", { serviceAccountName: "default" }, mirror), 403);
    await post(pods, pod("mirror-secret", { volumes: [{ name: "secret", secret: { secretName: "secret" } }] }, mirror), 403);
    await post(pods, pod("mirror-token", { volumes: [{ name: "token", projected: { sources: [
      { serviceAccountToken: { path: "token" } },
    ] } }] }, mirror), 403);

    const podResource = server.registry.getByPlural("pods")!;
    const managed = await server.controllerStore.create(podResource, pod("controller-pod") as KubernetesObject);
    assert.equal(managed.spec?.serviceAccountName, "default");
    assert.equal(records(managed.spec?.volumes).length, 1);
    await post("/api/v1/namespaces/ns/serviceaccounts", { apiVersion: "v1", kind: "ServiceAccount",
      metadata: { name: "restricted", annotations: { "kubernetes.io/enforce-mountable-secrets": "true" } },
      secrets: [{ name: "allowed" }] }, 201);
    await post(pods, pod("restricted", { serviceAccountName: "restricted", automountServiceAccountToken: false,
      volumes: [{ name: "secret", secret: { secretName: "other" } }] }), 403);

    const configMaps = server.registry.getByPlural("configmaps")!;
    const current = (await server.controllerStore.get(configMaps, "ns", "kube-root-ca.crt"))!;
    current.data = { "ca.crt": "changed" };
    await server.controllerStore.update(configMaps, current, current.metadata.resourceVersion);
    await eventually(async () => (await server.controllerStore.get(configMaps, "ns", "kube-root-ca.crt"))?.data?.["ca.crt"] === ca);
    const restored = (await server.controllerStore.get(configMaps, "ns", "kube-root-ca.crt"))!;
    await server.controllerStore.delete(configMaps, "ns", "kube-root-ca.crt", restored.metadata.resourceVersion);
    await eventually(async () => (await server.controllerStore.get(configMaps, "ns", "kube-root-ca.crt"))?.data?.["ca.crt"] === ca);
    assert.deepEqual(errors, []);
    assert.throws(() => validateRootCaBundle("invalid"));
  } finally {
    stop.abort();
    await running;
    await server.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("root CA publication preserves existing ConfigMaps when no bundle is configured", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  const namespaces = server.registry.getByPlural("namespaces")!;
  await server.controllerStore.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "empty-ca" } });
  await server.controllerStore.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "new-ca" } });
  const configMaps = server.registry.getByPlural("configmaps")!;
  const existing = await server.controllerStore.create(configMaps, { apiVersion: "v1", kind: "ConfigMap",
    metadata: { name: "kube-root-ca.crt", namespace: "empty-ca" }, data: { "ca.crt": rootCertificates[0]! } });
  const publisher = new RootCaPublisher(server.controllerStore, server.registry, undefined);
  await publisher.run(new AbortController().signal);
  await publisher.reconcile("empty-ca");
  await publisher.reconcile("new-ca");
  assert.deepEqual(await server.controllerStore.get(configMaps, "empty-ca", "kube-root-ca.crt"), existing);
  assert.equal(await server.controllerStore.get(configMaps, "new-ca", "kube-root-ca.crt"), undefined);
  assert.throws(() => validateRootCaBundle(""), /PEM certificate/);
  assert.throws(() => new RootCaPublisher(server.controllerStore, server.registry, ""), /PEM certificate/);
});
