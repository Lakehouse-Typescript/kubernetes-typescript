import { mkdir, realpath } from "node:fs/promises";
import { basename, isAbsolute, join, relative, sep } from "node:path";

// Seed isolated host-path volumes for storage-dependent smoke checks.
const [scratch] = process.argv.slice(2);
const server = process.env.KUBERNETES_API_SERVER;
const token = process.env.KUBERNETES_API_TOKEN;
if (!scratch || !basename(scratch).startsWith("cluster-cri-smoke-") || server !== "https://10.200.0.1:16443" || !token) {
  throw new Error("The isolated smoke directory and API settings are required");
}
const root = await realpath("/tmp");
const directory = await realpath(scratch);
const child = relative(root, directory);
if (child === "" || child === ".." || child.startsWith(".." + sep) || isAbsolute(child)) {
  throw new Error("The isolated smoke directory must be beneath /tmp");
}

async function create(path, object) {
  const response = await fetch(server + path, {
    method: "POST",
    headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
    body: JSON.stringify(object),
  });
  if (!response.ok) throw new Error(`Creating ${object.kind} failed with ${response.status}: ${await response.text()}`);
}

await create("/apis/storage.k8s.io/v1/storageclasses", {
  apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
  metadata: { name: "smoke-static", annotations: { "storageclass.kubernetes.io/is-default-class": "true" } },
  provisioner: "kubernetes.io/no-provisioner", reclaimPolicy: "Delete", volumeBindingMode: "Immediate",
});

for (let index = 0; index < 32; index += 1) {
  const path = join(directory, "storage", String(index));
  await mkdir(path, { recursive: true });
  await create("/api/v1/persistentvolumes", {
    apiVersion: "v1", kind: "PersistentVolume", metadata: { name: `smoke-volume-${index}` },
    spec: { capacity: { storage: "10Gi" }, accessModes: ["ReadWriteOnce"],
      persistentVolumeReclaimPolicy: "Delete", storageClassName: "smoke-static", hostPath: { path } },
  });
}
