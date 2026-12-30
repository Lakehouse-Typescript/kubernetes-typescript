import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";
import test from "node:test";
import {
  FlexVolumeDriver,
  FlexVolumeDrivers,
  flexDriverDirectory,
  flexExecutablePaths,
  flexPluginDirectory,
  flexVolumeOptions,
  type FlexVolumeSpec,
} from "../../../src/storage/flex-volume.js";

const driverName = "example.com/storage";

test("FlexVolume resolves its plugin directory and rejects malformed driver options", () => {
  const previousDirectory = process.env.KUBERNETES_FLEX_VOLUME_PLUGIN_DIR;
  try {
    process.env.KUBERNETES_FLEX_VOLUME_PLUGIN_DIR = "/tmp/flex-plugins";
    assert.equal(flexPluginDirectory(), "/tmp/flex-plugins");
  } finally {
    if (previousDirectory === undefined) delete process.env.KUBERNETES_FLEX_VOLUME_PLUGIN_DIR;
    else process.env.KUBERNETES_FLEX_VOLUME_PLUGIN_DIR = previousDirectory;
  }

  assert.throws(() => flexDriverDirectory("example.com/storage/extra"), /Invalid FlexVolume driver name/);
  const spec: FlexVolumeSpec = {
    driver: driverName,
    name: "volume",
    source: { options: { token: 123 } },
    readOnly: false,
  };
  assert.throws(() => flexVolumeOptions(spec), /FlexVolume options must be strings/);
});

test("FlexVolume shares concurrent initialization and caches unsupported init", async () => {
  let calls = 0;
  let releaseInitialization!: () => void;
  const initializationGate = new Promise<void>((resolve) => { releaseInitialization = resolve; });
  const driver = new FlexVolumeDriver(driverName, "unused", async () => {
    calls += 1;
    await initializationGate;
    return JSON.stringify({ status: "Success", Capabilities: { attach: false, supportsMetrics: true } });
  });

  const first = driver.initialize();
  const second = driver.initialize();
  assert.equal(calls, 1);
  releaseInitialization();
  const [firstCapabilities, secondCapabilities] = await Promise.all([first, second]);
  assert.deepEqual(firstCapabilities, {
    attach: false,
    selinuxRelabel: true,
    supportsMetrics: true,
    fsGroup: true,
    requiresFSResize: true,
  });
  assert.deepEqual(secondCapabilities, firstCapabilities);

  let unsupportedCalls = 0;
  const unsupported = new FlexVolumeDriver(driverName, "unused", async () => {
    unsupportedCalls += 1;
    return JSON.stringify({ status: "Not supported" });
  });
  await assert.rejects(unsupported.initialize(), /FlexVolume driver does not support init/);
  assert.equal(await unsupported.call("init", []), undefined);
  assert.equal(unsupportedCalls, 1);
});

test("FlexVolume normalizes optional response fields and reports malformed responses", async () => {
  const driver = new FlexVolumeDriver(driverName, "unused", async () => JSON.stringify({
    status: "Success",
    capabilities: { attach: false, fsGroup: "yes" },
    device: "/dev/example",
    attached: true,
    volumeNewSize: 2048,
  }));
  assert.deepEqual(await driver.call("attach", []), {
    status: "Success",
    capabilities: {
      attach: false,
      selinuxRelabel: true,
      supportsMetrics: false,
      fsGroup: true,
      requiresFSResize: true,
    },
    device: "/dev/example",
    attached: true,
    volumeNewSize: 2048,
  });

  const invalidJson = new FlexVolumeDriver(driverName, "unused", async () => "not-json");
  await assert.rejects(invalidJson.call("mount", []), /Invalid FlexVolume mount response/);
  const invalidStatus = new FlexVolumeDriver(driverName, "unused", async () => JSON.stringify({ status: "Failure" }));
  await assert.rejects(invalidStatus.call("mount", []), /FlexVolume mount failed: Failure/);
  const missingStatus = new FlexVolumeDriver(driverName, "unused", async () => JSON.stringify({}));
  await assert.rejects(missingStatus.call("mount", []), /FlexVolume mount failed: invalid status/);
});

test("FlexVolume skips non-file plugins and surfaces unexpected filesystem errors", async () => {
  const root = await mkdtemp(join(tmpdir(), "flex-plugin-discovery-"));
  try {
    const executable = flexExecutablePaths(root, driverName, process.platform)[0]!;
    await mkdir(executable, { recursive: true });
    await assert.rejects(new FlexVolumeDrivers(root, process.platform).get(driverName), /is not installed/);

    const fileRoot = join(root, "plugin-root-file");
    await writeFile(fileRoot, "file");
    await assert.rejects(new FlexVolumeDrivers(fileRoot, process.platform).get(driverName), (error: unknown) =>
      typeof error === "object" && error !== null && "code" in error && error.code === "ENOTDIR");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("FlexVolume sanitizes failed process output and forwards abort signals", { skip: process.platform === "win32" }, async () => {
  const root = await mkdtemp(join(tmpdir(), "flex-process-errors-"));
  const executable = flexExecutablePaths(root, driverName, process.platform)[0]!;
  try {
    await mkdir(join(root, flexDriverDirectory(driverName)), { recursive: true });
    await writeFile(executable, "#!/bin/sh\nif [ \"$1\" = \"fail\" ]; then printf 'not-json'; exit 3; fi\nprintf '{\"status\":\"Success\",\"attached\":true}'\n");
    await chmod(executable, 0o755);
    const driver = await new FlexVolumeDrivers(root).get(driverName);
    const result = await driver.call("attach", [], new AbortController().signal);
    assert.equal(result?.attached, true);
    await assert.rejects(driver.call("fail", []), /FlexVolume driver process failed/);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("FlexVolume runs simulated Windows batch and PowerShell plugins", { skip: process.platform === "win32" }, async () => {
  const root = await mkdtemp(join(tmpdir(), "flex-windows-plugins-"));
  const originalPlatform = process.platform;
  const originalPath = process.env.PATH;
  const originalPowershellScript = process.env.FLEX_POWERSHELL_SCRIPT;
  try {
    const batch = join(root, "driver.cmd");
    await writeFile(batch, "#!/bin/sh\ncase \"$1\" in\n" +
      "attach) printf '%s' '{\"status\":\"Success\",\"attached\":true}' ;;\n" +
      "unsupported) printf '%s' '{\"status\":\"Not supported\"}'; exit 1 ;;\n" +
      "invalid) printf '%s' 'not-json'; exit 1 ;;\n" +
      "oversized) head -c 1048577 /dev/zero | tr '\\000' x ;;\n" +
      "esac\n");
    await chmod(batch, 0o755);

    const powershellDirectory = join(root, "bin");
    const powershell = join(powershellDirectory, "powershell.exe");
    const script = join(root, "driver.ps1");
    await mkdir(powershellDirectory);
    await writeFile(script, "");
    await writeFile(powershell, "#!/bin/sh\n[ \"$1\" = \"-NoLogo\" ] && [ \"$2\" = \"-NoProfile\" ] && " +
      "[ \"$3\" = \"-NonInteractive\" ] && [ \"$4\" = \"-File\" ] && " +
      "[ \"$5\" = \"$FLEX_POWERSHELL_SCRIPT\" ] && [ \"$6\" = \"init\" ] || exit 1\n" +
      "printf '%s' '{\"status\":\"Success\",\"device\":\"powershell\"}'\n");
    await chmod(powershell, 0o755);

    Object.defineProperty(process, "platform", { value: "win32", configurable: true });
    process.env.PATH = [powershellDirectory, originalPath].filter(Boolean).join(delimiter);
    process.env.FLEX_POWERSHELL_SCRIPT = script;

    const batchDriver = new FlexVolumeDriver(driverName, batch);
    assert.equal((await batchDriver.call("attach", [], new AbortController().signal))?.attached, true);
    const unsupportedDriver = new FlexVolumeDriver(driverName, batch);
    assert.equal(await unsupportedDriver.call("unsupported", []), undefined);
    await assert.rejects(batchDriver.call("invalid", []), /FlexVolume driver process failed/);
    await assert.rejects(new FlexVolumeDriver(driverName, batch).call("oversized", []), /output exceeded the limit/);

    const powershellDriver = new FlexVolumeDriver(driverName, script);
    assert.equal((await powershellDriver.call("init", []))?.device, "powershell");
  } finally {
    Object.defineProperty(process, "platform", { value: originalPlatform, configurable: true });
    if (originalPath === undefined) delete process.env.PATH;
    else process.env.PATH = originalPath;
    if (originalPowershellScript === undefined) delete process.env.FLEX_POWERSHELL_SCRIPT;
    else process.env.FLEX_POWERSHELL_SCRIPT = originalPowershellScript;
    await rm(root, { recursive: true, force: true });
  }
});
