import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";

const execute = promisify(execFile);
const kubeconfig = process.env.KUBERNETES_CONFORMANCE_KUBECONFIG;

test("live cluster serves a rolling workload through DNS and the Service proxy", {
  skip: !kubeconfig, timeout: 600_000,
}, async () => {
  const namespace = `ts-conformance-${randomUUID().slice(0, 12)}`;
  const directory = await mkdtemp(join(tmpdir(), "cluster-live-"));
  const kubectl = async (...args: string[]) => (await execute("kubectl", ["--kubeconfig", kubeconfig!, "--request-timeout=150s", ...args], {
    timeout: 180_000, maxBuffer: 8 * 1024 * 1024,
  })).stdout;
  let namespaceUid: string | undefined;
  try {
    const created = JSON.parse(await kubectl("create", "namespace", namespace, "-o", "json")) as { metadata: { uid: string } };
    namespaceUid = created.metadata.uid;
    assert.ok(namespaceUid);
    const manifest = join(directory, "workload.json");
    await writeFile(manifest, JSON.stringify({ apiVersion: "v1", kind: "List", items: [
      { apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "web", namespace }, spec: {
        replicas: 2, selector: { matchLabels: { app: "web" } }, template: {
          metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "web",
            image: process.env.KUBERNETES_CONFORMANCE_IMAGE ?? "registry.k8s.io/e2e-test-images/agnhost:2.66.1",
            args: ["netexec", "--http-port=8080"], ports: [{ containerPort: 8080 }],
            readinessProbe: { httpGet: { path: "/healthz", port: 8080 }, periodSeconds: 2 },
          }] },
        },
      } },
      { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace }, spec: {
        selector: { app: "web" }, ports: [{ port: 80, targetPort: 8080 }],
      } },
    ] }));
    await kubectl("create", "-f", manifest);
    await kubectl("-n", namespace, "rollout", "status", "deployment/web", "--timeout=120s");
    await kubectl("-n", namespace, "logs", "deployment/web", "--tail=1");
    await kubectl("-n", namespace, "exec", "deployment/web", "--", "/agnhost", "connect", "--timeout=10s", "web:80");
    await kubectl("-n", namespace, "patch", "deployment/web", "--type=merge", "-p",
      JSON.stringify({ spec: { template: { metadata: { annotations: { "conformance.example/revision": "2" } } } } }));
    await kubectl("-n", namespace, "rollout", "status", "deployment/web", "--timeout=120s");
    await kubectl("-n", namespace, "scale", "deployment/web", "--replicas=1");
    await kubectl("-n", namespace, "rollout", "status", "deployment/web", "--timeout=120s");
    const deployment = JSON.parse(await kubectl("-n", namespace, "get", "deployment/web", "-o", "json")) as {
      status: { availableReplicas: number; updatedReplicas: number };
    };
    assert.equal(deployment.status.availableReplicas, 1);
    assert.equal(deployment.status.updatedReplicas, 1);
  } finally {
    try {
      if (namespaceUid !== undefined) {
        const current = await kubectl("get", "namespace", namespace, "--ignore-not-found", "-o", "json");
        if (current.trim() !== "") {
          const object = JSON.parse(current) as { metadata: { uid: string } };
          assert.equal(object.metadata.uid, namespaceUid, "namespace identity changed before cleanup");
          const options = join(directory, "delete.json");
          await writeFile(options, JSON.stringify({ apiVersion: "v1", kind: "DeleteOptions", preconditions: { uid: namespaceUid } }));
          await kubectl("delete", "--raw", `/api/v1/namespaces/${namespace}`, "-f", options);
          await kubectl("wait", "--for=delete", `namespace/${namespace}`, "--timeout=120s");
        }
      }
    } finally { await rm(directory, { recursive: true, force: true }); }
  }
});
