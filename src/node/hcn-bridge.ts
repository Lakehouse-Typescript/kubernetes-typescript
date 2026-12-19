import { runCommand } from "./service-proxy.js";

export type HcnKind = "endpoint" | "loadBalancer";

export interface HcnObject {
  ID?: string;
  Id?: string;
  Owner?: string;
  Name?: string;
  Type?: string;
  HostComputeNetwork?: string;
  HostComputeEndpoints?: string[];
  IpConfigurations?: { IpAddress?: string }[];
  Policies?: { Type?: string; Settings?: Record<string, unknown> }[];
  MacAddress?: string;
  Flags?: number;
  [key: string]: unknown;
}

export interface HcnInventory {
  networks: HcnObject[];
  endpoints: HcnObject[];
  loadBalancers: HcnObject[];
}

export type HcnOperation =
  | { action: "create"; kind: HcnKind; id: string; networkId?: string; settings: HcnObject }
  | { action: "delete"; kind: HcnKind; id: string };

export interface HcnTransport {
  inventory(signal?: AbortSignal): Promise<HcnInventory>;
  apply(operations: HcnOperation[], signal?: AbortSignal): Promise<void>;
}

// HCN allocates its result strings with CoTaskMemAlloc. Keep allocation and
// handle lifetimes inside the bridge so callers only exchange JSON.
const nativeSource = String.raw`
using System;
using System.Runtime.InteropServices;
using System.Text.RegularExpressions;
using System.Collections.Generic;

public static class KubernetesHcn {
  const string Dll = "computenetwork.dll";
  const string Query = "{\"SchemaVersion\":{\"Major\":2,\"Minor\":0},\"Flags\":0}";
  [DllImport(Dll, CharSet=CharSet.Unicode)] static extern int HcnEnumerateNetworks(string q, out IntPtr p, out IntPtr e);
  [DllImport(Dll, CharSet=CharSet.Unicode)] static extern int HcnEnumerateEndpoints(string q, out IntPtr p, out IntPtr e);
  [DllImport(Dll, CharSet=CharSet.Unicode)] static extern int HcnEnumerateLoadBalancers(string q, out IntPtr p, out IntPtr e);
  [DllImport(Dll)] static extern int HcnOpenNetwork(ref Guid id, out IntPtr h, out IntPtr e);
  [DllImport(Dll)] static extern int HcnOpenEndpoint(ref Guid id, out IntPtr h, out IntPtr e);
  [DllImport(Dll)] static extern int HcnOpenLoadBalancer(ref Guid id, out IntPtr h, out IntPtr e);
  [DllImport(Dll, CharSet=CharSet.Unicode)] static extern int HcnQueryNetworkProperties(IntPtr h, string q, out IntPtr p, out IntPtr e);
  [DllImport(Dll, CharSet=CharSet.Unicode)] static extern int HcnQueryEndpointProperties(IntPtr h, string q, out IntPtr p, out IntPtr e);
  [DllImport(Dll, CharSet=CharSet.Unicode)] static extern int HcnQueryLoadBalancerProperties(IntPtr h, string q, out IntPtr p, out IntPtr e);
  [DllImport(Dll)] static extern int HcnCloseNetwork(IntPtr h);
  [DllImport(Dll)] static extern int HcnCloseEndpoint(IntPtr h);
  [DllImport(Dll)] static extern int HcnCloseLoadBalancer(IntPtr h);
  [DllImport(Dll, CharSet=CharSet.Unicode)] static extern int HcnCreateEndpoint(IntPtr n, ref Guid id, string s, out IntPtr h, out IntPtr e);
  [DllImport(Dll, CharSet=CharSet.Unicode)] static extern int HcnCreateLoadBalancer(ref Guid id, string s, out IntPtr h, out IntPtr e);
  [DllImport(Dll)] static extern int HcnDeleteEndpoint(ref Guid id, out IntPtr e);
  [DllImport(Dll)] static extern int HcnDeleteLoadBalancer(ref Guid id, out IntPtr e);
  delegate int Enumerate(string q, out IntPtr p, out IntPtr e);
  delegate int Open(ref Guid id, out IntPtr h, out IntPtr e);
  delegate int QueryObject(IntPtr h, string q, out IntPtr p, out IntPtr e);
  delegate int Close(IntPtr h);
  static void Check(int hr, IntPtr e) {
    string detail = e == IntPtr.Zero ? "" : Marshal.PtrToStringUni(e);
    if (e != IntPtr.Zero) Marshal.FreeCoTaskMem(e);
    if (hr < 0) throw new Exception("HCN HRESULT 0x" + hr.ToString("X8") + " " + detail);
  }
  static string Take(IntPtr p) {
    if (p == IntPtr.Zero) return "";
    try { return Marshal.PtrToStringUni(p); } finally { Marshal.FreeCoTaskMem(p); }
  }
  static string List(Enumerate enumerate, Open open, QueryObject query, Close close) {
    IntPtr p, e;
    int hr = enumerate(Query, out p, out e);
    try { Check(hr, e); } catch { Take(p); throw; }
    string ids = Take(p);
    List<string> objects = new List<string>();
    foreach (Match match in Regex.Matches(ids, @"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")) {
      Guid id = new Guid(match.Value);
      IntPtr h;
      hr = open(ref id, out h, out e);
      Check(hr, e);
      try {
        hr = query(h, Query, out p, out e);
        try { Check(hr, e); } catch { Take(p); throw; }
        objects.Add(Take(p));
      } finally { close(h); }
    }
    return "[" + String.Join(",", objects.ToArray()) + "]";
  }
  public static string Inventory() {
    return "{\"networks\":" + List(HcnEnumerateNetworks, HcnOpenNetwork, HcnQueryNetworkProperties, HcnCloseNetwork)
      + ",\"endpoints\":" + List(HcnEnumerateEndpoints, HcnOpenEndpoint, HcnQueryEndpointProperties, HcnCloseEndpoint)
      + ",\"loadBalancers\":" + List(HcnEnumerateLoadBalancers, HcnOpenLoadBalancer, HcnQueryLoadBalancerProperties, HcnCloseLoadBalancer) + "}";
  }
  public static void Create(string kind, string idText, string networkText, string settings) {
    Guid id = new Guid(idText);
    IntPtr h, e;
    if (kind == "endpoint") {
      Guid network = new Guid(networkText);
      IntPtr n;
      int hr = HcnOpenNetwork(ref network, out n, out e);
      Check(hr, e);
      try {
        hr = HcnCreateEndpoint(n, ref id, settings, out h, out e);
        Check(hr, e);
        Check(HcnCloseEndpoint(h), IntPtr.Zero);
      } finally { HcnCloseNetwork(n); }
    } else if (kind == "loadBalancer") {
      int hr = HcnCreateLoadBalancer(ref id, settings, out h, out e);
      Check(hr, e);
      Check(HcnCloseLoadBalancer(h), IntPtr.Zero);
    } else throw new ArgumentException("Unknown HCN kind");
  }
  public static void Delete(string kind, string idText) {
    Guid id = new Guid(idText);
    IntPtr e;
    int hr;
    if (kind == "endpoint") hr = HcnDeleteEndpoint(ref id, out e);
    else if (kind == "loadBalancer") hr = HcnDeleteLoadBalancer(ref id, out e);
    else throw new ArgumentException("Unknown HCN kind");
    Check(hr, e);
  }
}
`;

const script = `
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)
try {
  Add-Type -TypeDefinition @'
${nativeSource}
'@
  $request = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String([Console]::In.ReadToEnd().Trim())) | ConvertFrom-Json
  if ($request.action -eq 'inventory') {
    [Console]::WriteLine([KubernetesHcn]::Inventory())
  } else {
    foreach ($operation in $request.operations) {
      if ($operation.action -eq 'create') {
        [KubernetesHcn]::Create($operation.kind, $operation.id, $operation.networkId, $operation.settings)
      } elseif ($operation.action -eq 'delete') {
        [KubernetesHcn]::Delete($operation.kind, $operation.id)
      } else { throw 'Unknown HCN operation' }
    }
  }
} catch {
  [Console]::Error.WriteLine($_.Exception.ToString())
  exit 1
}
`;

const encodedScript = Buffer.from(script, "utf16le").toString("base64");

export class PowerShellHcnTransport implements HcnTransport {
  constructor(private readonly binary = "powershell.exe") {}

  private async request(value: unknown, signal?: AbortSignal): Promise<string> {
    const input = Buffer.from(JSON.stringify(value), "utf8").toString("base64");
    return runCommand(this.binary, ["-NoProfile", "-NonInteractive", "-EncodedCommand", encodedScript], {
      input, signal, timeoutMs: 120_000,
    });
  }

  async inventory(signal?: AbortSignal): Promise<HcnInventory> {
    const value: unknown = JSON.parse(await this.request({ action: "inventory" }, signal));
    if (value === null || typeof value !== "object" ||
      !Array.isArray((value as HcnInventory).networks) ||
      !Array.isArray((value as HcnInventory).endpoints) ||
      !Array.isArray((value as HcnInventory).loadBalancers)) throw new Error("invalid HCN inventory");
    return value as HcnInventory;
  }

  async apply(operations: HcnOperation[], signal?: AbortSignal): Promise<void> {
    if (operations.length === 0) return;
    const encoded = operations.map((operation) => operation.action === "create"
      ? { ...operation, settings: JSON.stringify(operation.settings) }
      : operation);
    await this.request({ action: "apply", operations: encoded }, signal);
  }
}
