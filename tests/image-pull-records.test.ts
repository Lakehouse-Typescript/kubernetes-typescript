import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { imageRuntimeKey } from "../src/node/image-runtime-key.js";
import { credentialHash, type ImageCredentialSource, type TrackedImageCredential } from "../src/node/image-pull-credentials.js";
import { ImagePullRecords } from "../src/node/image-pull-records.js";

const image = "registry.example/team/app:v1";
const ref = "sha256:abc";
const secret = (name: string, password: string, namespace = "ns"): ImageCredentialSource => ({
  kind: "Secret", name, namespace, uid: name + "-uid", hash: credentialHash({ username: "user", password }),
});
const credentials = (...sources: ImageCredentialSource[]): (() => Promise<TrackedImageCredential[]>) =>
  async () => sources.map((source) => ({ auth: {}, source }));

test("image credential hashes treat omitted authentication fields as empty", () => {
  assert.equal(credentialHash({}), credentialHash({ username: "", password: "", auth: "", server_address: "",
    identity_token: "", registry_token: "" }));
});

test("image pull records verify the repository and credential source across restarts", async () => {
  const directory = mkdtempSync(join(tmpdir(), "pull-records-"));
  try {
    const records = new ImagePullRecords(directory);
    assert.equal(await records.mustPull(image, ref, credentials()), false);
    records.begin(image);
    assert.equal(await records.mustPull(image, ref, credentials()), true);
    records.finish(image, ref, secret("first", "password"));
    const restarted = new ImagePullRecords(directory);
    assert.equal(await restarted.mustPull(image, ref, credentials(secret("first", "password"))), false);
    assert.equal(await restarted.mustPull(image, ref, credentials(secret("other", "different"))), true);
    assert.equal(await restarted.mustPull("registry.example/other/app:v1", ref, credentials(secret("first", "password"))), true);
    assert.equal(await restarted.mustPull(image, ref, credentials(secret("copy", "password", "other"))), false);
    assert.equal(await restarted.mustPull(image, ref, credentials(secret("copy", "new-password", "other"))), false);
    assert.equal(await restarted.mustPull("registry.example/team/app:v2", ref, credentials(secret("first", "rotated"))), false);
    const files = readdirSync(join(directory, "image_manager", "pulled"));
    const contents = readFileSync(join(directory, "image_manager", "pulled", files[0]!), "utf8");
    assert.ok(!contents.includes('"password"') && !contents.includes("new-password"));
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test("image pull policies, interrupted pulls and failed records fail safely", async () => {
  const directory = mkdtempSync(join(tmpdir(), "pull-policy-"));
  try {
    const always = new ImagePullRecords(directory, { policy: "AlwaysVerify" });
    const never = new ImagePullRecords(directory, { policy: "NeverVerify" });
    const allowed = new ImagePullRecords(directory, {
      policy: "NeverVerifyAllowlistedImages", allowList: ["registry.example/team/*", "registry.example/exact"],
    });
    assert.equal(await always.mustPull(image, ref, credentials()), true);
    assert.equal(await never.mustPull(image, ref, credentials()), false);
    assert.equal(await allowed.mustPull(image, ref, credentials()), false);
    assert.equal(await allowed.mustPull("registry.example/team-other/app", ref, credentials()), true);
    assert.equal(await allowed.mustPull("registry.example/exact:tag", ref, credentials()), false);
    for (const pattern of ["*", "/*", "a/*/b", "a:tag", "a@sha256:abc", " a"]) {
      assert.throws(() => new ImagePullRecords(directory, { allowList: [pattern] }), /allowlist/);
    }
    assert.throws(() => new ImagePullRecords(directory, { policy: "unknown" }), /policy/);
    const records = new ImagePullRecords(directory);
    records.begin(image);
    records.finish(image);
    assert.equal(await records.mustPull(image, ref, credentials()), false);
    records.begin(image);
    const restarted = new ImagePullRecords(directory);
    assert.equal(await restarted.mustPull(image, ref, credentials()), true);
    restarted.begin(image);
    restarted.finish(image);
    assert.equal(await restarted.mustPull(image, ref, credentials()), true);
    restarted.begin(image);
    restarted.finish(image, ref, { kind: "Node" });
    assert.equal(await restarted.mustPull(image, ref, credentials()), false);
    const file = readdirSync(join(directory, "image_manager", "pulled"))[0]!;
    writeFileSync(join(directory, "image_manager", "pulled", file), "{");
    assert.equal(await restarted.mustPull(image, ref, credentials()), true);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test("concurrent pulls merge sources and service account identities stay scoped", async () => {
  const directory = mkdtempSync(join(tmpdir(), "pull-sources-"));
  try {
    const records = new ImagePullRecords(directory);
    const account: ImageCredentialSource = { kind: "ServiceAccount", namespace: "ns", name: "app", uid: "uid" };
    records.begin(image);
    records.begin(image);
    records.finish(image, ref, account);
    assert.equal(await records.mustPull(image, ref, credentials(account)), false);
    records.finish(image, ref, secret("other", "value"));
    assert.equal(await records.mustPull(image, ref, credentials(account)), false);
    assert.equal(await records.mustPull(image, ref, credentials(secret("other", "value"))), false);
    assert.equal(await records.mustPull(image, ref, credentials({ ...account, uid: "new" })), true);
    records.prune(new Set(), Date.now() + 1);
    assert.equal(await new ImagePullRecords(directory, { policy: "AlwaysVerify" }).mustPull(image, ref, credentials(account)), true);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test("image credentials and interrupted pulls are scoped to the runtime handler", async () => {
  const directory = mkdtempSync(join(tmpdir(), "pull-runtime-"));
  try {
    const records = new ImagePullRecords(directory, { policy: "AlwaysVerify" });
    const first = imageRuntimeKey(ref, "first");
    const second = imageRuntimeKey(ref, "second");
    records.begin(image, "first");
    records.begin(image, "second");
    records.finish(image, first, secret("first", "password"), "first");
    assert.equal(await records.mustPull(image, first, credentials(secret("first", "password")), "first"), false);
    assert.equal(await records.mustPull(image, second, credentials(secret("first", "password")), "second"), true);
    const restarted = new ImagePullRecords(directory);
    assert.equal(await restarted.mustPull(image, second, credentials(), "second"), true);
    assert.equal(await restarted.mustPull(image, imageRuntimeKey(ref), credentials()), false);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});
