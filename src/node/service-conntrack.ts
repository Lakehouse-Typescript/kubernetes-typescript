import { ipAddressBytes, type IpFamily } from "./ip-address.js";
import { attribute, attributes, LinuxNetlinkError, LinuxNetlinkTransport } from "./linux-netlink.js";

export type UdpConntrackPlan = Map<IpFamily, Map<string, Set<string>>>;

function tupleKey(address: Buffer, port: number): string {
  return address.toString("hex") + "/" + port;
}

export function conntrackEndpointKey(family: IpFamily, address: string, port: number): string | undefined {
  const bytes = ipAddressBytes(address, family);
  return bytes === undefined ? undefined : tupleKey(bytes, port);
}

interface ConntrackTuple {
  protocol: number;
  source: Buffer;
  destination: Buffer;
  sourcePort: number;
  destinationPort: number;
}

function decodeTuple(data: Buffer, family: IpFamily): ConntrackTuple | undefined {
  const fields = attributes(data);
  const ip = fields.get(1);
  const protocol = fields.get(2);
  if (ip === undefined || protocol === undefined) return undefined;
  const addresses = attributes(ip);
  const ports = attributes(protocol);
  const source = addresses.get(family === 4 ? 1 : 3);
  const destination = addresses.get(family === 4 ? 2 : 4);
  const number = ports.get(1);
  const sourcePort = ports.get(2);
  const destinationPort = ports.get(3);
  const length = family === 4 ? 4 : 16;
  if (source?.length !== length || destination?.length !== length || number?.length !== 1 ||
    sourcePort?.length !== 2 || destinationPort?.length !== 2) return undefined;
  return {
    protocol: number[0]!, source, destination,
    sourcePort: sourcePort.readUInt16BE(), destinationPort: destinationPort.readUInt16BE(),
  };
}

interface StaleConnection {
  original: Buffer;
  zone?: Buffer;
  id?: Buffer;
}

function nfgen(family: IpFamily, attrs = Buffer.alloc(0)): Buffer {
  return Buffer.concat([Buffer.from([family === 4 ? 2 : 10, 0, 0, 0]), attrs]);
}

// A UDP flow may keep its old NAT destination alive as long as packets arrive.
// Keep flows to any serving endpoint, including endpoints outside the current
// traffic policy, so changes to topology do not disrupt existing connections.
export async function reconcileUdpConntrack(plan: UdpConntrackPlan, python: string, signal: AbortSignal): Promise<number> {
  if (![...plan.values()].some((frontends) => frontends.size > 0)) return 0;
  // NETLINK_NETFILTER, NFNL_SUBSYS_CTNETLINK, IPCTNL_MSG_CT_GET / DELETE.
  const socket = new LinuxNetlinkTransport(python, signal, 12);
  let deleted = 0;
  try {
    for (const [family, frontends] of plan) {
      if (frontends.size === 0 || signal.aborted) continue;
      const stale: StaleConnection[] = [];
      await socket.rawRequest(0x101, nfgen(family), true, (message) => {
        if (message.length < 4 || message[0] !== (family === 4 ? 2 : 10)) return;
        const fields = attributes(message.subarray(4));
        const original = fields.get(1);
        const reply = fields.get(2);
        if (original === undefined || reply === undefined) return;
        const forward = decodeTuple(original, family);
        const reverse = decodeTuple(reply, family);
        if (forward?.protocol !== 17 || reverse?.protocol !== 17) return;
        const endpoints = frontends.get(tupleKey(forward.destination, forward.destinationPort));
        if (endpoints === undefined || endpoints.has(tupleKey(reverse.source, reverse.sourcePort))) return;
        const zone = fields.get(18);
        const id = fields.get(12);
        stale.push({ original: Buffer.from(original), ...(zone === undefined ? {} : { zone: Buffer.from(zone) }),
          ...(id === undefined ? {} : { id: Buffer.from(id) }) });
      });
      for (const connection of stale) {
        if (signal.aborted) break;
        const attrs = [attribute(0x8001, connection.original)];
        if (connection.zone !== undefined) attrs.push(attribute(18, connection.zone));
        if (connection.id !== undefined) attrs.push(attribute(12, connection.id));
        try {
          await socket.rawRequest(0x102, nfgen(family, Buffer.concat(attrs)), false);
          deleted++;
        } catch (error) {
          // The entry may have expired or been replaced since the dump.
          if (!(error instanceof LinuxNetlinkError) || error.errno !== 2) throw error;
        }
      }
    }
    return deleted;
  } finally {
    socket.close();
  }
}
