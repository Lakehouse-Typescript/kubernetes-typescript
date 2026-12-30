import assert from "node:assert/strict";
import { chmod, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { PowerShellHcnTransport } from "../../../src/node/hcn-bridge.js";

test("HCN transport validates inventory and serializes changes", { skip: process.platform === "win32" }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "hcn-transport-"));
  const binary = join(directory, "powershell"), requests = join(directory, "requests"), reply = join(directory, "reply");
  try {
    await writeFile(binary, `#!${process.execPath}\n` + `
      const fs = require("node:fs");
      let input = "";
      process.stdin.setEncoding("utf8");
      process.stdin.on("data", (chunk) => input += chunk);
      process.stdin.on("end", () => {
        const request = JSON.parse(Buffer.from(input, "base64").toString("utf8"));
        fs.appendFileSync(${JSON.stringify(requests)}, JSON.stringify(request) + "\\n");
        const response = fs.readFileSync(${JSON.stringify(reply)}, "utf8");
        if (response === "fail") { process.stderr.write("transport failed"); process.exitCode = 1; }
        else process.stdout.write(response);
      });
    `);
    await chmod(binary, 0o755);
    const transport = new PowerShellHcnTransport(binary);
    const inventory = { networks: [{ Name: "network" }], endpoints: [], loadBalancers: [] };
    await writeFile(reply, JSON.stringify(inventory));
    assert.deepEqual(await transport.inventory(), inventory);
    await transport.apply([]);
    await transport.apply([{ action: "create", kind: "endpoint", id: "endpoint", networkId: "network", settings: { Name: "web" } },
      { action: "delete", kind: "loadBalancer", id: "old" }]);
    const captured = (await readFile(requests, "utf8")).trim().split("\n").map((line) => JSON.parse(line) as unknown);
    assert.deepEqual(captured, [{ action: "inventory" }, { action: "apply", operations: [
      { action: "create", kind: "endpoint", id: "endpoint", networkId: "network", settings: '{"Name":"web"}' },
      { action: "delete", kind: "loadBalancer", id: "old" },
    ] }]);
    for (const response of ["null", "{}", '{"networks":[],"endpoints":[]}']) {
      await writeFile(reply, response);
      await assert.rejects(transport.inventory(), /invalid HCN inventory/);
    }
    await writeFile(reply, "fail");
    await assert.rejects(transport.inventory(), /transport failed/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
