import assert from "node:assert/strict";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { imageRuntimeKey } from "../../../src/node/image-runtime-key.js";
import { credentialHash, type ImageCredentialSource, type TrackedImageCredential } from "../../../src/node/image-pull-credentials.js";
import { ImagePullRecords } from "../../../src/node/image-pull-records.js";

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

test("image pull records handle empty, invalid and node credential mappings", async () => {
  const directory = mkdtempSync(join(tmpdir(), "pull-record-edges-"));
  const records = new ImagePullRecords(directory, { policy: "AlwaysVerify" });
  const internal = records as unknown as { recordPath(imageRef: string): string };
  const path = internal.recordPath(ref);
  mkdirSync(join(directory, "image_manager", "pulled"), { recursive: true });
  const write = (sources: unknown[], repository = "registry.example/team/app") => writeFileSync(path, JSON.stringify({
    version: 1, imageRef: ref, updatedAt: Date.now(), mappings: [{ repository, sources }],
  }));
  try {
    write([]);
    assert.equal(await records.mustPull(image, ref, credentials()), true);
    write([{ kind: "Secret", namespace: "ns", name: "secret", uid: "uid", hash: "invalid" }]);
    assert.equal(await records.mustPull(image, ref, credentials()), true);
    write([{ kind: "Other" }]);
    assert.equal(await records.mustPull(image, ref, credentials()), true);
    write([{ kind: "Secret", namespace: "", name: "secret", uid: "uid", hash: "a".repeat(64) }]);
    assert.equal(await records.mustPull(image, ref, credentials()), true);
    write([{ kind: "Unknown" }], "registry.example/other/app");
    assert.equal(await records.mustPull(image, ref, credentials()), true);
    write([{ kind: "Node" }]);
    assert.equal(await records.mustPull(image, ref, credentials()), false);

    const brokenIntent = internal as unknown as { intentPath(image: string, handler?: string): string };
    const intent = brokenIntent.intentPath(image);
    mkdirSync(join(directory, "image_manager", "pulling"), { recursive: true });
    writeFileSync(intent, "{");
    records.begin(image);
    records.finish(image);
    assert.equal(existsSync(intent), true);

    writeFileSync(intent, JSON.stringify({ version: 2, image, runtimeHandler: "" }));
    assert.equal(await new ImagePullRecords(directory, { policy: "AlwaysVerify" })
      .mustPull(image, "sha256:invalid-intent", credentials()), true);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test("disabled image pull records skip persistence and empty image IDs require a pull", async () => {
  const directory = mkdtempSync(join(tmpdir(), "pull-record-disabled-"));
  const records = new ImagePullRecords(directory, { enabled: false, policy: "AlwaysVerify" });
  try {
    assert.equal(await records.mustPull(image, "", credentials()), false);
    assert.equal(await records.mustPull(image, ref, credentials()), false);
    assert.equal(await new ImagePullRecords(directory, { policy: "AlwaysVerify" }).mustPull(image, "", credentials()), true);
    records.begin(image);
    records.finish(image, ref, secret("one", "password"));
    records.prune(new Set(), Date.now() + 1);
    assert.equal(existsSync(join(directory, "image_manager")), false);
    assert.equal(await new ImagePullRecords(directory, { policy: "AlwaysVerify" }).mustPull(image, ref, credentials()), true);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test("successful pulls replace unreadable records and preserve intent after an invalid source", async (context) => {
  context.mock.method(console, "warn", () => undefined);
  const directory = mkdtempSync(join(tmpdir(), "pull-record-repair-"));
  const records = new ImagePullRecords(directory);
  const internal = records as unknown as { recordPath(imageRef: string): string; intentPath(image: string, handler?: string): string };
  try {
    records.begin(image);
    const path = internal.recordPath(ref);
    mkdirSync(join(directory, "image_manager", "pulled"), { recursive: true });
    writeFileSync(path, "{");
    records.finish(image, ref, secret("fixed", "password"));
    assert.equal(await records.mustPull(image, ref, credentials(secret("fixed", "password"))), false);

    records.begin(image);
    records.finish(image, ref, { kind: "Other" } as unknown as ImageCredentialSource);
    assert.equal(existsSync(internal.intentPath(image)), true);

    records.finish("registry.example/team/never-started:v1");
    records.begin(image);
    records.finish(image, ref);
    assert.equal(existsSync(internal.intentPath(image)), true);

    const active = new ImagePullRecords(directory, { policy: "NeverVerify" });
    const activeInternal = active as unknown as { intentPath(image: string, handler?: string): string };
    active.begin(image, "missing-file");
    rmSync(activeInternal.intentPath(image, "missing-file"));
    active.finish(image, undefined, undefined, "missing-file");
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test("image record pruning skips malformed entries and preserves active references", async (context) => {
  const directory = mkdtempSync(join(tmpdir(), "pull-record-prune-"));
  const records = new ImagePullRecords(directory);
  const internal = records as unknown as { recordPath(imageRef: string): string; pulled: string };
  const path = internal.recordPath(ref);
  mkdirSync(internal.pulled, { recursive: true });
  const malformedName = "sha256-" + "0".repeat(64);
  writeFileSync(path, JSON.stringify({ version: 1, imageRef: ref, updatedAt: 1, mappings: [] }));
  writeFileSync(join(internal.pulled, malformedName), "{");
  writeFileSync(join(internal.pulled, "unrelated"), "{}");
  const warnings: unknown[][] = [];
  context.mock.method(console, "warn", (...args: unknown[]) => { warnings.push(args); });
  try {
    records.prune(new Set([ref]), Date.now());
    assert.equal(existsSync(path), true);
    assert.equal(warnings.length, 1);
    records.prune(new Set(), Date.now());
    assert.equal(existsSync(path), false);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test("image record pruning succeeds when no records have been written", () => {
  const directory = mkdtempSync(join(tmpdir(), "pull-record-no-prune-dir-"));
  try {
    new ImagePullRecords(directory).prune(new Set(), Date.now());
  } finally { rmSync(directory, { recursive: true, force: true }); }
});
