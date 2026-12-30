import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, readFile, readdir, rename, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { IscsiVolumeMounter, type IscsiVolumeInput, type IscsiVolumeOperations } from "../../../src/node/iscsi-volume.js";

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
  return { root, pods, global, mounts, calls, operations, mounter, input };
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

test("iSCSI rejects invalid settings before recording state or running commands", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  try {
    const input = f.input("pod");
    for (const source of [
      { targetPortal: "[not-ip]:3260" }, { targetPortal: "192.0.2.10:bad" },
      { targetPortal: "192.0.2.10:65536" }, { portals: "192.0.2.11" }, { portals: [42] },
      { iqn: "bad name" }, { iqn: "naa.123" }, { lun: 2_147_483_648 }, { lun: 0.5 },
      { iscsiInterface: "bad/interface" }, { initiatorName: "invalid" }, { fsType: "bad,type" },
      { chapAuthDiscovery: true },
    ]) await assert.rejects(f.mounter.prepare({ ...input, source: { ...input.source, ...source } }));
    await assert.rejects(f.mounter.prepare({ ...input, mountOptions: ["bad,option"] }));
    await assert.rejects(f.mounter.prepare({ ...input, podVolumeDirectory: "relative" }));
    assert.deepEqual(f.calls, []);
    await assert.rejects(readFile(join(input.podVolumeDirectory, ".iscsi.json")), { code: "ENOENT" });
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI reuses compatible mounts and refuses incompatible ones", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  try {
    const input = f.input("pod");
    await f.mounter.prepare(input);
    const globalPath = [...f.mounts.keys()].find((path) => path.startsWith(f.global))!;
    const original = f.mounts.get(globalPath)!;
    const mountsBefore = f.calls.filter((call) => call.command === "mount").length;
    await f.mounter.prepare(input);
    assert.equal(f.calls.filter((call) => call.command === "mount").length, mountsBefore);
    f.mounts.set(globalPath, { ...original, type: "xfs" });
    await assert.rejects(f.mounter.prepare(input), /incompatible filesystem/);
    f.mounts.set(globalPath, { ...original, source: "/dev/other" });
    await assert.rejects(f.mounter.prepare(input), /different device/);
    f.mounts.set(globalPath, original);
    const target = f.mounts.get(input.targetPath)!;
    f.mounts.set(input.targetPath, { ...target, options: "ro" });
    await assert.rejects(f.mounter.prepare(input), /incompatible device or access mode/);
    f.mounts.set(input.targetPath, target);
    assert.equal((await f.mounter.mountedTargetsWithin(f.pods)).length, 1);
    await f.mounter.cleanupPod(join(f.pods, "pod"));
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI rolls back a failed read-only bind and can retry cleanup", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const run = f.operations.run.bind(f.operations);
  let failRemount = true, failUnmount = false;
  f.operations.run = async (command, args, signal) => {
    if (failRemount && command === "mount" && args[0] === "-o") throw new Error("remount failed");
    if (failUnmount && command === "umount") throw new Error("unmount failed");
    return run(command, args, signal);
  };
  try {
    const input = f.input("pod", true);
    await assert.rejects(f.mounter.prepare(input), /Pod mount failed/);
    assert.equal(f.mounts.has(input.targetPath), false);
    assert.ok(f.calls.some((call) => call.command === "umount" && call.args[0] === input.targetPath));
    failRemount = false;
    await f.mounter.prepare(input);
    failUnmount = true;
    await assert.rejects(f.mounter.cleanupPod(join(f.pods, "pod")), /Pod volume could not be unmounted/);
    assert.equal(f.mounts.has(input.targetPath), true);
    failUnmount = false;
    assert.equal((await f.mounter.cleanupPod(join(f.pods, "pod"))).length, 1);
    assert.equal(f.mounts.size, 0);
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI resolves multipath devices and preserves state when cleanup cannot trust it", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const run = f.operations.run.bind(f.operations), isBlockDevice = f.operations.isBlockDevice.bind(f.operations);
  f.operations.run = async (command, args, signal) => command === "multipath"
    ? "mpatha (example-id) dm-3 disk\n  1:0:0:0 sda 8:0 active ready running" : run(command, args, signal);
  f.operations.isBlockDevice = async (path) => path === "/dev/mapper/mpatha" || isBlockDevice(path);
  try {
    const input = { ...f.input("pod"), block: true };
    assert.deepEqual(await f.mounter.prepare(input), { path: "/dev/mapper/mpatha", block: true, readOnly: false });
    const statePath = join(input.podVolumeDirectory, ".iscsi.json");
    const state = await readFile(statePath, "utf8");
    await writeFile(statePath, "{invalid");
    await assert.rejects(f.mounter.cleanupPod(join(f.pods, "pod")), /state .* is invalid/);
    await writeFile(statePath, JSON.stringify({ ...JSON.parse(state), targetPath: join(f.root, "outside") }));
    await assert.rejects(f.mounter.cleanupPod(join(f.pods, "pod")), /state .* is invalid/);
    assert.equal(f.calls.some((call) => call.args.includes("--logout")), false);
    await writeFile(statePath, state);
    await f.mounter.cleanupPod(join(f.pods, "pod"));
    assert.ok(f.calls.some((call) => call.args.includes("--logout")));
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI retries filesystem mounts and preserves cleanup state until logout succeeds", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const run = f.operations.run.bind(f.operations);
  let mountFails = true, logoutFails = false;
  f.operations.run = async (command, args, signal) => {
    if (mountFails && command === "mount" && args[0] === "-t") throw new Error("mount unavailable");
    if (logoutFails && args.includes("--logout")) throw new Error("session unavailable");
    return run(command, args, signal);
  };
  try {
    const input = f.input("pod"), root = join(f.pods, "pod"), statePath = join(input.podVolumeDirectory, ".iscsi.json");
    await assert.rejects(f.mounter.prepare(input), /filesystem mount failed/);
    assert.equal(f.mounts.size, 0);
    assert.ok(await readFile(statePath, "utf8"));
    mountFails = false;
    await f.mounter.prepare(input);
    logoutFails = true;
    await assert.rejects(f.mounter.cleanupPod(root), /session could not be logged out/);
    assert.equal(f.mounts.size, 0);
    assert.ok(await readFile(statePath, "utf8"));
    logoutFails = false;
    await f.mounter.cleanupPod(root);
    await assert.rejects(readFile(statePath, "utf8"), { code: "ENOENT" });
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI removes an incomplete interface and can retry its configuration", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const run = f.operations.run.bind(f.operations);
  let updateFails = true;
  f.operations.run = async (command, args, signal) => {
    if (updateFails && args[1] === "iface" && args[5] === "update") throw new Error("interface unavailable");
    return run(command, args, signal);
  };
  try {
    const input = f.input("pod");
    input.source.initiatorName = "iqn.2024-01.example:initiator";
    await assert.rejects(f.mounter.prepare(input), /interface settings could not be applied/);
    assert.ok(f.calls.some((call) => call.args[1] === "iface" && call.args[5] === "delete"));
    updateFails = false;
    await f.mounter.prepare(input);
    await f.mounter.cleanupPod(join(f.pods, "pod"));
    assert.equal(f.mounts.size, 0);
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI discovers udev device names after an exact path is unavailable", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const readDirectory = f.operations.readLinkDirectory.bind(f.operations);
  const isBlockDevice = f.operations.isBlockDevice.bind(f.operations);
  const device = "pci-example-ip-192.0.2.10:3260-iscsi-iqn.2024-01.example:disk-lun-0";
  f.operations.readLinkDirectory = async (path) => path === "/dev/disk/by-path" ? [device] : readDirectory(path);
  f.operations.isBlockDevice = async (path) => path === `/dev/disk/by-path/${device}` ||
    (!path.startsWith("/dev/disk/by-path/") && await isBlockDevice(path));
  try {
    const input = { ...f.input("pod"), block: true };
    assert.deepEqual(await f.mounter.prepare(input), { path: "/dev/sda", block: true, readOnly: false });
    await f.mounter.cleanupPod(join(f.pods, "pod"));
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI scans IPv4 and IPv6 portals before selecting their multipath device", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const readFileOperation = f.operations.readFile.bind(f.operations);
  const readDirectory = f.operations.readLinkDirectory.bind(f.operations);
  const realpath = f.operations.realpath.bind(f.operations);
  const isBlockDevice = f.operations.isBlockDevice.bind(f.operations);
  const writeFileOperation = f.operations.writeFile.bind(f.operations);
  const run = f.operations.run.bind(f.operations);
  const scans: Array<[string, string]> = [];
  f.operations.readFile = async (path) => {
    if (path.includes("/session2/")) {
      if (path.endsWith("/persistent_address")) return "2001:db8::10";
      if (path.endsWith("/persistent_port")) return "3261";
    }
    return readFileOperation(path.replace("/session2/", "/session1/"));
  };
  f.operations.readLinkDirectory = async (path) => {
    if (path === "/sys/class/iscsi_session") return ["session1", "session2"];
    if (path.endsWith("/session2/device")) return ["target4:0:0"];
    return readDirectory(path);
  };
  f.operations.realpath = async (path) => path.includes("ip-2001:db8::10:3261-") ? "/dev/sdb" : realpath(path);
  f.operations.isBlockDevice = async (path) => path === "/dev/mapper/mpath2" || await isBlockDevice(path);
  f.operations.writeFile = async (path, value, mode) => {
    if (path.startsWith("/sys/")) scans.push([path, value]);
    await writeFileOperation(path, value, mode);
  };
  f.operations.run = async (command, args, signal) => command === "multipath"
    ? "mpath2 (example-id) dm-4 disk\n  4:0:0:3 sdb 8:16 active ready running" : run(command, args, signal);
  try {
    const input = { ...f.input("pod"), block: true };
    input.source = { ...input.source, lun: 3, portals: ["[2001:db8::10]:3261", "192.0.2.10:3260"] };
    assert.deepEqual(await f.mounter.prepare(input), { path: "/dev/mapper/mpath2", block: true, readOnly: false });
    assert.deepEqual(scans, [["/sys/class/scsi_host/host3/scan", "0 0 3"], ["/sys/class/scsi_host/host4/scan", "0 0 3"]]);
    await f.mounter.cleanupPod(join(f.pods, "pod"));
    assert.equal(f.calls.filter((call) => call.args.includes("--logout")).length, 2);
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI retries unavailable portals and retains the working path", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const run = f.operations.run.bind(f.operations);
  let failures = 0, retries = 0;
  f.operations.pause = async () => { retries++; };
  f.operations.run = async (command, args, signal) => {
    if (command === "iscsiadm" && args.includes("discovery") && args.includes("192.0.2.11:3260")) {
      failures++;
      throw new Error("portal unavailable");
    }
    if (command === "multipath") return "mpath1 (example-id) dm-3 disk\n  3:0:0:0 sda 8:0 active ready running";
    return run(command, args, signal);
  };
  const isBlockDevice = f.operations.isBlockDevice.bind(f.operations);
  f.operations.isBlockDevice = async (path) => path === "/dev/mapper/mpath1" || await isBlockDevice(path);
  try {
    const input = { ...f.input("pod"), block: true };
    input.source.portals = ["192.0.2.11"];
    assert.deepEqual(await f.mounter.prepare(input), { path: "/dev/mapper/mpath1", block: true, readOnly: false });
    assert.equal(failures, 5);
    assert.equal(retries, 4);
    await f.mounter.cleanupPod(join(f.pods, "pod"));
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI removes temporary state and rejects an interface owned by another initiator", { skip: process.platform !== "linux" }, async () => {
  const failedWrite = await fixture();
  const removePath = failedWrite.operations.removePath.bind(failedWrite.operations);
  let removedTemporary = false;
  failedWrite.operations.setMode = async () => { throw new Error("mode unavailable"); };
  failedWrite.operations.removePath = async (path) => {
    if (path.endsWith(".tmp")) removedTemporary = true;
    await removePath(path);
  };
  try {
    await assert.rejects(failedWrite.mounter.prepare(failedWrite.input("pod")), /mode unavailable/);
    assert.equal(removedTemporary, true);
    assert.deepEqual(failedWrite.calls, []);
  } finally { await rm(failedWrite.root, { recursive: true, force: true }); }

  const conflict = await fixture();
  const run = conflict.operations.run.bind(conflict.operations);
  const input = conflict.input("pod");
  input.source.initiatorName = "iqn.2024-01.example:initiator";
  conflict.operations.run = async (command, args, signal) => {
    if (command === "iscsiadm" && args[1] === "iface" && args[5] === "show" && args[3] !== "default") {
      return "iface.initiatorname = iqn.2024-01.example:another";
    }
    return run(command, args, signal);
  };
  try {
    await assert.rejects(conflict.mounter.prepare(input), /interface already exists with a different initiator name/);
  } finally { await rm(conflict.root, { recursive: true, force: true }); }
});

test("iSCSI reuses an existing interface and reports base or creation failures", { skip: process.platform !== "linux" }, async () => {
  const initiator = "iqn.2024-01.example:initiator";
  const existing = await fixture();
  const existingRun = existing.operations.run.bind(existing.operations);
  const existingInput = { ...existing.input("pod"), block: true };
  existingInput.source.initiatorName = initiator;
  existing.operations.run = async (command, args, signal) => {
    if (command === "iscsiadm" && args[1] === "iface" && args[3] !== "default" && args[5] === "show") {
      return `iface.initiatorname = ${initiator}`;
    }
    return existingRun(command, args, signal);
  };
  try {
    assert.deepEqual(await existing.mounter.prepare(existingInput), { path: "/dev/sda", block: true, readOnly: false });
    await existing.mounter.cleanupPod(join(existing.pods, "pod"));
  } finally { await rm(existing.root, { recursive: true, force: true }); }

  const missingBase = await fixture();
  const missingBaseRun = missingBase.operations.run.bind(missingBase.operations);
  const missingBaseInput = missingBase.input("pod");
  missingBaseInput.source.initiatorName = initiator;
  missingBase.operations.run = async (command, args, signal) => {
    if (command === "iscsiadm" && args[1] === "iface" && args[5] === "show" && args[3] !== "default") {
      throw new Error("new interface missing");
    }
    if (command === "iscsiadm" && args[1] === "iface" && args[5] === "show" && args[3] === "default") {
      throw new Error("base interface missing");
    }
    return missingBaseRun(command, args, signal);
  };
  try {
    await assert.rejects(missingBase.mounter.prepare(missingBaseInput), /base interface could not be read/);
  } finally { await rm(missingBase.root, { recursive: true, force: true }); }

  const createConflict = await fixture();
  const createConflictRun = createConflict.operations.run.bind(createConflict.operations);
  const createConflictInput = createConflict.input("pod");
  createConflictInput.source.initiatorName = initiator;
  let generatedShows = 0;
  createConflict.operations.run = async (command, args, signal) => {
    if (command === "iscsiadm" && args[1] === "iface" && args[3] !== "default") {
      if (args[5] === "show") {
        generatedShows++;
        if (generatedShows === 1) throw new Error("new interface missing");
        return "iface.initiatorname = iqn.2024-01.example:other";
      }
      if (args[5] === "new") throw new Error("interface creation raced");
    }
    return createConflictRun(command, args, signal);
  };
  try {
    await assert.rejects(createConflict.mounter.prepare(createConflictInput), /interface could not be created/);
  } finally { await rm(createConflict.root, { recursive: true, force: true }); }
});

test("iSCSI interface creation handles races and an already logged-in session", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const run = f.operations.run.bind(f.operations);
  const input = { ...f.input("pod"), block: true };
  const initiator = "iqn.2024-01.example:initiator";
  input.source.initiatorName = initiator;
  let generatedInterfaceShows = 0;
  f.operations.run = async (command, args, signal) => {
    if (command === "iscsiadm" && args[1] === "iface" && args[3] !== "default") {
      if (args[5] === "show") {
        generatedInterfaceShows++;
        if (generatedInterfaceShows === 1) throw new Error("interface does not exist");
        return `iface.initiatorname = ${initiator}`;
      }
      if (args[5] === "new") throw new Error("another process created the interface");
    }
    if (command === "iscsiadm" && args.includes("--login")) {
      await run(command, args, signal);
      throw Object.assign(new Error("already logged in"), { code: 15 });
    }
    return run(command, args, signal);
  };
  try {
    assert.deepEqual(await f.mounter.prepare(input), { path: "/dev/sda", block: true, readOnly: false });
    assert.equal(generatedInterfaceShows, 2);
    await f.mounter.cleanupPod(join(f.pods, "pod"));
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI CHAP and session scan failures report the missing prerequisite", { skip: process.platform !== "linux" }, async () => {
  const missingCredentials = await fixture();
  const missing = missingCredentials.input("pod");
  missing.source.chapAuthSession = true;
  missing.secret = { unrelated: "value" };
  try {
    await assert.rejects(missingCredentials.mounter.prepare(missing), /CHAP Secret requires a username and password/);
  } finally { await rm(missingCredentials.root, { recursive: true, force: true }); }

  const partialReverseCredentials = await fixture();
  const partial = partialReverseCredentials.input("pod");
  partial.source.chapAuthSession = true;
  partial.secret = { "node.session.auth.username": "user", "node.session.auth.password": "password",
    "node.session.auth.username_in": "reverse-user" };
  try {
    await assert.rejects(partialReverseCredentials.mounter.prepare(partial), /requires both reverse credentials/);
  } finally { await rm(partialReverseCredentials.root, { recursive: true, force: true }); }

  const invalidChap = await fixture();
  const invalid = invalidChap.input("pod");
  invalid.source.chapAuthSession = true;
  invalid.secret = { "node.session.auth.username": "user\0bad", "node.session.auth.password": "password" };
  try {
    await assert.rejects(invalidChap.mounter.prepare(invalid), /CHAP settings could not be applied/);
  } finally { await rm(invalidChap.root, { recursive: true, force: true }); }

  const abortedChap = await fixture();
  const aborted = abortedChap.input("pod");
  aborted.source.chapAuthSession = true;
  aborted.secret = { "node.session.auth.username": "user", "node.session.auth.password": "password" };
  const abort = new AbortController();
  aborted.signal = abort.signal;
  const run = abortedChap.operations.run.bind(abortedChap.operations);
  abortedChap.operations.run = async (command, args, signal) => {
    if (command === "iscsiadm" && args.includes("node.session.auth.authmethod")) {
      abort.abort(new Error("cancelled CHAP setup"));
      throw new Error("update failed");
    }
    return run(command, args, signal);
  };
  try {
    await assert.rejects(abortedChap.mounter.prepare(aborted), /cancelled CHAP setup/);
  } finally { await rm(abortedChap.root, { recursive: true, force: true }); }

  const scanFailure = await fixture();
  const write = scanFailure.operations.writeFile.bind(scanFailure.operations);
  scanFailure.operations.writeFile = async (path, value, mode) => {
    if (path.startsWith("/sys/class/scsi_host/")) throw new Error("scan unavailable");
    await write(path, value, mode);
  };
  try {
    await assert.rejects(scanFailure.mounter.prepare(scanFailure.input("pod")), /LUN scan failed/);
  } finally { await rm(scanFailure.root, { recursive: true, force: true }); }

  const unavailable = await fixture();
  unavailable.operations.readLinkDirectory = async (path) => {
    if (path === "/sys/class/iscsi_session") throw new Error("sysfs unavailable");
    return readdir(path);
  };
  try {
    await assert.rejects(unavailable.mounter.prepare(unavailable.input("pod")), /session information is unavailable/);
  } finally { await rm(unavailable.root, { recursive: true, force: true }); }
});

test("iSCSI reports CHAP discovery errors and devices that never appear", { skip: process.platform !== "linux" }, async (context) => {
  const discovery = await fixture();
  const discoveryInput = discovery.input("pod");
  discoveryInput.source.chapAuthDiscovery = true;
  discoveryInput.secret = { "discovery.sendtargets.auth.username": "user", "discovery.sendtargets.auth.password": "password" };
  const discoveryRun = discovery.operations.run.bind(discovery.operations);
  discovery.operations.run = async (command, args, signal) => {
    if (command === "iscsiadm" && args.includes("--discover")) throw new Error("target unavailable");
    return discoveryRun(command, args, signal);
  };
  try {
    await assert.rejects(discovery.mounter.prepare(discoveryInput), /CHAP target discovery failed/);
  } finally { await rm(discovery.root, { recursive: true, force: true }); }

  let now = 1_000;
  context.mock.method(Date, "now", () => now);
  const missing = await fixture();
  const readDirectory = missing.operations.readLinkDirectory.bind(missing.operations);
  missing.operations.isBlockDevice = async () => false;
  missing.operations.readLinkDirectory = async (path) => path === "/dev/disk/by-path" ? [] : readDirectory(path);
  missing.operations.pause = async (milliseconds) => { now += milliseconds; };
  try {
    await assert.rejects(missing.mounter.prepare({ ...missing.input("pod"), block: true }), /device did not appear after login/);
  } finally { await rm(missing.root, { recursive: true, force: true }); }
});

test("iSCSI cleanup validates saved session state and skips missing volume records", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const root = join(f.pods, "pod");
  try {
    assert.deepEqual(await f.mounter.cleanupPod(join(f.pods, "missing")), []);
    await mkdir(join(root, "volumes", "kubernetes.io~iscsi", "empty"), { recursive: true });
    assert.deepEqual(await f.mounter.cleanupPod(root), []);
    await f.mounter.prepare({ ...f.input("pod"), block: true });
    const statePath = join(f.input("pod").podVolumeDirectory, ".iscsi.json");
    const state = JSON.parse(await readFile(statePath, "utf8")) as { sessions: Array<{ portal: string }> };
    state.sessions[0]!.portal = "invalid portal";
    await writeFile(statePath, JSON.stringify(state));
    await assert.rejects(f.mounter.cleanupPod(root), /state .* is invalid/);
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI logout ignores absent records and cleanup tolerates an owned-interface delete failure", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const run = f.operations.run.bind(f.operations);
  const input = { ...f.input("pod"), block: true };
  input.source.initiatorName = "iqn.2024-01.example:initiator";
  f.operations.run = async (command, args, signal) => {
    if (command === "iscsiadm" && args[1] === "node" && args.includes("--logout")) {
      throw Object.assign(new Error("session is already gone"), { code: 2 });
    }
    if (command === "iscsiadm" && args[1] === "node" && args.at(-1) === "delete") {
      throw Object.assign(new Error("node record is already gone"), { code: 21 });
    }
    if (command === "iscsiadm" && args[1] === "iface" && args.at(-1) === "delete") throw new Error("interface is already gone");
    return run(command, args, signal);
  };
  try {
    await f.mounter.prepare(input);
    const released = await f.mounter.cleanupPod(join(f.pods, "pod"));
    assert.equal(released.length, 1);
    assert.ok(released[0]?.startsWith(f.global));
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI waits for multipath discovery and retains an available device", { skip: process.platform !== "linux" }, async (context) => {
  let now = 1_000;
  context.mock.method(Date, "now", () => now);
  const f = await fixture();
  const run = f.operations.run.bind(f.operations);
  const readFileOperation = f.operations.readFile.bind(f.operations);
  const readDirectory = f.operations.readLinkDirectory.bind(f.operations);
  const isBlockDevice = f.operations.isBlockDevice.bind(f.operations);
  f.operations.pause = async (milliseconds) => { now += milliseconds; };
  f.operations.readFile = async (path) => path.includes("/session2/") && path.endsWith("/persistent_address")
    ? "192.0.2.11" : readFileOperation(path);
  f.operations.readLinkDirectory = async (path) => path === "/sys/class/iscsi_session"
    ? ["session1", "session2"] : path.endsWith("/session2/device") ? ["target4:0:0"] : readDirectory(path);
  f.operations.run = async (command, args, signal) => command === "multipath" ? "no matching map" : run(command, args, signal);
  f.operations.isBlockDevice = isBlockDevice;
  try {
    const input = { ...f.input("pod"), block: true };
    input.source.portals = ["192.0.2.11"];
    assert.deepEqual(await f.mounter.prepare(input), { path: "/dev/sda", block: true, readOnly: false });
    assert.ok(now >= 11_000);
    await f.mounter.cleanupPod(join(f.pods, "pod"));
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI falls back from a mapper path to its direct device path", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const run = f.operations.run.bind(f.operations);
  const isBlockDevice = f.operations.isBlockDevice.bind(f.operations);
  f.operations.run = async (command, args, signal) => command === "multipath"
    ? "mpatha (example-id) dm-3 disk\n  3:0:0:0 sda 8:0 active ready running" : run(command, args, signal);
  f.operations.isBlockDevice = async (path) => {
    if (path === "/dev/mapper/mpatha") throw new Error("mapper path unavailable");
    if (path === "/dev/mpatha") return true;
    return isBlockDevice(path);
  };
  try {
    const input = { ...f.input("pod"), block: true };
    assert.deepEqual(await f.mounter.prepare(input), { path: "/dev/mpatha", block: true, readOnly: false });
    await f.mounter.cleanupPod(join(f.pods, "pod"));
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI retries device paths that appear during udev discovery", { skip: process.platform !== "linux" }, async () => {
  const exactUnavailable = await fixture();
  const readDirectory = exactUnavailable.operations.readLinkDirectory.bind(exactUnavailable.operations);
  const device = "pci-example-ip-192.0.2.10:3260-iscsi-iqn.2024-01.example:disk-lun-0";
  exactUnavailable.operations.readLinkDirectory = async (path) => path === "/dev/disk/by-path" ? [device] : readDirectory(path);
  exactUnavailable.operations.isBlockDevice = async (path) => {
    if (path === "/dev/disk/by-path/ip-192.0.2.10:3260-iscsi-iqn.2024-01.example:disk-lun-0") {
      throw new Error("exact device path is not ready");
    }
    return path === `/dev/disk/by-path/${device}`;
  };
  exactUnavailable.operations.realpath = async (path) => path === `/dev/disk/by-path/${device}` ? "/dev/sdb" : path;
  try {
    assert.deepEqual(await exactUnavailable.mounter.prepare({ ...exactUnavailable.input("pod"), block: true }),
      { path: "/dev/sdb", block: true, readOnly: false });
    await exactUnavailable.mounter.cleanupPod(join(exactUnavailable.pods, "pod"));
  } finally { await rm(exactUnavailable.root, { recursive: true, force: true }); }

  const candidateRetry = await fixture();
  const candidateReadDirectory = candidateRetry.operations.readLinkDirectory.bind(candidateRetry.operations);
  candidateRetry.operations.readLinkDirectory = async (path) => path === "/dev/disk/by-path" ? [device] : candidateReadDirectory(path);
  let candidateChecks = 0;
  candidateRetry.operations.isBlockDevice = async (path) => {
    if (path === `/dev/disk/by-path/${device}`) {
      candidateChecks++;
      if (candidateChecks === 1) throw new Error("udev has not finished creating the device");
      return true;
    }
    return false;
  };
  candidateRetry.operations.realpath = async (path) => path === `/dev/disk/by-path/${device}` ? "/dev/sdb" : path;
  try {
    assert.deepEqual(await candidateRetry.mounter.prepare({ ...candidateRetry.input("pod"), block: true }),
      { path: "/dev/sdb", block: true, readOnly: false });
    assert.equal(candidateChecks, 2);
    await candidateRetry.mounter.cleanupPod(join(candidateRetry.pods, "pod"));
  } finally { await rm(candidateRetry.root, { recursive: true, force: true }); }
});

test("iSCSI keeps compatible global mounts when their device paths cannot be resolved", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const realpath = f.operations.realpath.bind(f.operations);
  try {
    const input = f.input("pod");
    await f.mounter.prepare(input);
    let calls = 0;
    f.operations.realpath = async (path) => {
      if (path === "/dev/sda" && ++calls > 1) throw new Error("device path is temporarily unavailable");
      return realpath(path);
    };
    assert.deepEqual(await f.mounter.prepare(input), { path: input.targetPath, block: false, readOnly: false });
    assert.equal(calls, 3);
    await f.mounter.cleanupPod(join(f.pods, "pod"));
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI cleanup handles missing directories and propagates unsafe filesystem errors", { skip: process.platform !== "linux" }, async () => {
  const absent = await fixture();
  try {
    await rm(absent.pods, { recursive: true, force: true });
    assert.deepEqual(await absent.mounter.cleanupPod(join(absent.pods, "missing")), []);
  } finally { await rm(absent.root, { recursive: true, force: true }); }

  const linked = await fixture();
  try {
    await mkdir(linked.pods, { recursive: true });
    await symlink("loop", join(linked.pods, "loop"));
    await assert.rejects(linked.mounter.cleanupPod(join(linked.pods, "missing")), { code: "ELOOP" });
    await rm(join(linked.pods, "loop"));
    await writeFile(join(linked.pods, "not-a-directory"), "file");
    assert.deepEqual(await linked.mounter.cleanupPod(join(linked.pods, "missing")), []);
  } finally { await rm(linked.root, { recursive: true, force: true }); }

  const unreadable = await fixture();
  const input = { ...unreadable.input("pod"), block: true };
  try {
    await unreadable.mounter.prepare(input);
    const read = unreadable.operations.readFile.bind(unreadable.operations);
    unreadable.operations.readFile = async (path) => {
      if (path.endsWith(".iscsi.json")) throw Object.assign(new Error("state permissions denied"), { code: "EACCES" });
      return read(path);
    };
    await assert.rejects(unreadable.mounter.cleanupPod(join(unreadable.pods, "pod")), /state permissions denied/);
  } finally { await rm(unreadable.root, { recursive: true, force: true }); }
});

test("iSCSI node record deletion errors preserve cleanup state", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const run = f.operations.run.bind(f.operations);
  f.operations.run = async (command, args, signal) => {
    if (command === "iscsiadm" && args[1] === "node" && args.at(-1) === "delete") throw new Error("node record is busy");
    return run(command, args, signal);
  };
  try {
    await f.mounter.prepare({ ...f.input("pod"), block: true });
    await assert.rejects(f.mounter.cleanupPod(join(f.pods, "pod")), /node record could not be removed/);
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI rejects filesystem mounts that cannot be observed", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const run = f.operations.run.bind(f.operations);
  f.operations.run = async (command, args, signal) => command === "mount" && args[0] === "-t" ? "" : run(command, args, signal);
  const mountFilesystem = (f.mounter as unknown as { mountFilesystem(value: {
    device: string; fsType: string; options: string[]; globalReadOnly: boolean; targetReadOnly: boolean;
    globalMountPath: string; targetPath: string;
  }): Promise<string> }).mountFilesystem.bind(f.mounter);
  try {
    await assert.rejects(mountFilesystem({ device: "/dev/sda", fsType: "ext4", options: [], globalReadOnly: false,
      targetReadOnly: false, globalMountPath: join(f.global, "missing-mount"), targetPath: join(f.pods, "pod", "mount") }),
    /filesystem mount was not observed/);
  } finally { await rm(f.root, { recursive: true, force: true }); }
});

test("iSCSI cleanup reports failed and lingering global mounts before releasing state", { skip: process.platform !== "linux" }, async () => {
  const f = await fixture();
  const run = f.operations.run.bind(f.operations);
  let globalUnmountFails = true;
  f.operations.run = async (command, args, signal) => {
    if (command === "umount" && args[0]?.startsWith(f.global) && globalUnmountFails) throw new Error("busy");
    return run(command, args, signal);
  };
  try {
    const root = join(f.pods, "pod");
    await f.mounter.prepare(f.input("pod"));
    const globalPath = [...f.mounts.keys()].find((path) => path.startsWith(f.global))!;
    await assert.rejects(f.mounter.cleanupPod(root), /global volume could not be unmounted/);
    globalUnmountFails = false;
    const originalRun = f.operations.run.bind(f.operations);
    let keepGlobalMount = true;
    f.operations.run = async (command, args, signal) => {
      if (command === "umount" && args[0]?.startsWith(f.global) && keepGlobalMount) return "";
      return originalRun(command, args, signal);
    };
    await assert.rejects(f.mounter.cleanupPod(root), /global volume remained mounted/);
    keepGlobalMount = false;
    assert.deepEqual(await f.mounter.cleanupPod(root), [globalPath]);
  } finally { await rm(f.root, { recursive: true, force: true }); }
});
