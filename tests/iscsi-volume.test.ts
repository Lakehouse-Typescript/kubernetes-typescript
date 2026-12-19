import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, readFile, readdir, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { IscsiVolumeMounter, type IscsiVolumeInput, type IscsiVolumeOperations } from "../src/node/iscsi-volume.js";

async function fixture() {
  const root = await mkdtemp(join(tmpdir(), "iscsi-volume-"));
  const pods = join(root, "pods"), global = join(root, "global");
  const mounts = new Map<string, { type: string; source: string; options: string }>();
  const calls: Array<{ command: string; args: string[] }> = [];
  const interfaces = new Map<string, string>();
  let sessionInterface = "default";
  const iqn = "iqn.2024-01.example:disk";
  const operations: IscsiVolumeOperations = {
    async mountInfo() { return [...mounts].map(([path, entry], index) =>
      `${index + 1} 0 8:1 / ${path} ${entry.options} - ${entry.type} ${entry.source} rw`).join("\n"); },
    async readFile(path) {
      if (path.startsWith("/sys/class/iscsi_session/")) {
        const field = path.split("/").at(-1);
        return ({ targetname: iqn, persistent_address: "192.0.2.10", persistent_port: "3260", ifacename: sessionInterface })[field as string] ?? "";
      }
      return readFile(path, "utf8");
    },
    async readLinkDirectory(path) {
      if (path === "/sys/class/iscsi_session") return ["session1"];
      if (path.endsWith("/session1/device")) return ["target3:0:0"];
      return readdir(path);
    },
    async realpath(path) { return path.startsWith("/dev/disk/by-path/") ? "/dev/sda" : path; },
    async isBlockDevice(path) { return path.startsWith("/dev/disk/by-path/"); },
    async makeDirectory(path) { await mkdir(path, { recursive: true }); },
    async removePath(path) { await rm(path, { recursive: true, force: true }); },
    async rename(from, to) { await rename(from, to); },
    async setMode(path, mode) { await chmod(path, mode); },
    async writeFile(path, value, mode) { if (!path.startsWith("/sys/")) await writeFile(path, value, { mode }); },
    async pause() {},
    async run(command, args) {
      calls.push({ command, args });
      if (command === "iscsiadm" && args[1] === "iface") {
        const iface = args[3]!, action = args[5];
        if (action === "show") {
          if (iface === "default") return "iface.transport_name = tcp\niface.initiatorname = <empty>";
          const name = interfaces.get(iface);
          if (name === undefined) throw new Error("interface missing");
          return `iface.initiatorname = ${name}`;
        }
        if (action === "new") interfaces.set(iface, "");
        if (action === "update" && args[7] === "iface.initiatorname") interfaces.set(iface, args[9] ?? "");
        if (action === "delete") interfaces.delete(iface);
      }
      if (command === "iscsiadm" && args.includes("--login")) sessionInterface = args[args.indexOf("-I") + 1] ?? "default";
      if (command === "mount") {
        const target = args.at(-1)!;
        if (args[0] === "--bind") mounts.set(target, { ...mounts.get(args[1]!)! });
        else if (args[0] === "-o") mounts.set(target, { ...mounts.get(target)!, options: "ro" });
        else mounts.set(target, { type: "ext4", source: "/dev/sda", options: "rw" });
      } else if (command === "umount") mounts.delete(args[0]!);
      return "";
    },
  };
  const mounter = new IscsiVolumeMounter(pods, global, operations);
  const input = (uid: string, readOnly = false): IscsiVolumeInput => {
    const podVolumeDirectory = join(pods, uid, "volumes", "kubernetes.io~iscsi", "disk");
    return { source: { targetPortal: "192.0.2.10", iqn }, secret: {}, podVolumeDirectory,
      targetPath: join(podVolumeDirectory, "mount"), block: false, readOnly };
  };
  return { root, pods, global, mounts, calls, mounter, input };
}

test("iSCSI volumes share their global mount and release it after the last Pod", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  try {
    const first = f.input("first", true), second = f.input("second");
    let ownership = 0;
    first.setOwnership = async () => { ownership++; };
    assert.deepEqual(await f.mounter.prepare(first), { path: first.targetPath, block: false, readOnly: true });
    assert.deepEqual(await f.mounter.prepare(second), { path: second.targetPath, block: false, readOnly: false });
    assert.equal(ownership, 1);
    assert.equal([...f.mounts.keys()].filter((path) => path.startsWith(f.global)).length, 1);
    assert.equal(f.mounts.get(first.targetPath)?.options, "ro");
    assert.deepEqual(await f.mounter.cleanupPod(join(f.pods, "first")), []);
    assert.equal(f.calls.some((call) => call.args.includes("--logout")), false);
    const released = await f.mounter.cleanupPod(join(f.pods, "second"));
    assert.equal(released.length, 1);
    assert.equal(f.mounts.size, 0);
    assert.equal(f.calls.filter((call) => call.args.includes("--logout")).length, 1);
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI validates volume inputs and supports block volumes", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  try {
    const input = f.input("pod");
    for (const source of [
      { targetPortal: "invalid", iqn: "iqn.test" }, { targetPortal: "192.0.2.10:0", iqn: "iqn.test" },
      { targetPortal: "192.0.2.10", iqn: "invalid" }, { targetPortal: "192.0.2.10", iqn: "iqn.test", lun: -1 },
      { targetPortal: "192.0.2.10", iqn: "iqn.test", chapAuthSession: true },
    ]) await assert.rejects(f.mounter.prepare({ ...input, source }));
    await assert.rejects(f.mounter.prepare({ ...input, targetPath: join(f.root, "outside") }), /managed directories/);
    assert.deepEqual(await f.mounter.prepare({ ...input, block: true }), { path: "/dev/sda", block: true, readOnly: false });
    assert.equal(f.mounts.size, 0);
    await f.mounter.cleanupPod(join(f.pods, "pod"));
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI configures and releases an owned interface with CHAP", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  try {
    const input = f.input("pod");
    input.block = true;
    input.source = { ...input.source, initiatorName: "iqn.2024-01.example:initiator", chapAuthDiscovery: true, chapAuthSession: true };
    input.secret = { "discovery.sendtargets.auth.username": "test-user", "discovery.sendtargets.auth.password": "test-password",
      "node.session.auth.username": "test-user", "node.session.auth.password": "test-password" };
    await f.mounter.prepare(input);
    const created = f.calls.find((call) => call.args[1] === "iface" && call.args[5] === "new");
    assert.match(created?.args[3] ?? "", /^k8s-[a-f0-9]{20}$/);
    assert.ok(f.calls.some((call) => call.args.includes("discovery.sendtargets.auth.authmethod")));
    assert.ok(f.calls.some((call) => call.args.includes("node.session.auth.authmethod")));
    await f.mounter.cleanupPod(join(f.pods, "pod"));
    assert.ok(f.calls.some((call) => call.args[1] === "iface" && call.args[3] === created?.args[3] && call.args[5] === "delete"));
  } finally { await rm(f.root, { recursive: true, force: true }); }
});
