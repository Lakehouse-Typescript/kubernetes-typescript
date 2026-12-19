import { attribute, attributes, LinuxNetlinkTransport, read16, read32, u16, u32 } from "./linux-netlink.js";
export { LinuxNetlinkError as IpvsNetlinkError } from "./linux-netlink.js";
import { ipAddressNumber, type IpFamily } from "./service-proxy.js";

const protocolNumbers = { tcp: 6, udp: 17, sctp: 132 } as const;
export type IpvsProtocol = keyof typeof protocolNumbers;

export interface IpvsService {
  family: IpFamily;
  address: string;
  port: number;
  protocol: IpvsProtocol;
  scheduler: string;
  flags: number;
  timeout: number;
}

export interface IpvsDestination {
  address: string;
  port: number;
  weight: number;
  active: number;
  inactive: number;
}

function ipBytes(address: string, family: IpFamily): Buffer {
  const parsed = ipAddressNumber(address);
  if (parsed === undefined || parsed.family !== family) throw new Error("Invalid IPVS address: " + address);
  const size = family === 4 ? 4 : 16;
  const bytes = Buffer.alloc(size);
  let value = parsed.value;
  for (let index = size - 1; index >= 0; index--) {
    bytes[index] = Number(value & 255n);
    value >>= 8n;
  }
  return bytes;
}

function ipText(bytes: Buffer, family: IpFamily): string {
  if (bytes.length < (family === 4 ? 4 : 16)) throw new Error("Invalid IPVS address length");
  if (family === 4) return [...bytes.subarray(0, 4)].join(".");
  return Array.from({ length: 8 }, (_, index) => bytes.readUInt16BE(index * 2).toString(16)).join(":");
}

export function ipvsServiceKey(service: Pick<IpvsService, "family" | "address" | "port" | "protocol">): string {
  return [service.family, service.protocol, ipBytes(service.address, service.family).toString("hex"), service.port].join("/");
}

export function ipvsDestinationKey(destination: Pick<IpvsDestination, "address" | "port">, family: IpFamily): string {
  return ipBytes(destination.address, family).toString("hex") + "/" + destination.port;
}

function serviceSelector(service: IpvsService): Buffer {
  return Buffer.concat([
    attribute(1, u16(service.family === 4 ? 2 : 10)),
    attribute(2, u16(protocolNumbers[service.protocol])),
    attribute(3, ipBytes(service.address, service.family)),
    attribute(4, u16(service.port, true)),
  ]);
}

function serviceAttributes(service: IpvsService, full: boolean): Buffer {
  const fields = [serviceSelector(service)];
  if (full) {
    fields.push(
      attribute(6, Buffer.from(service.scheduler + "\0")),
      attribute(7, Buffer.concat([u32(service.flags), u32(0xffffffff)])),
      attribute(8, u32(service.timeout)),
      attribute(9, u32(service.family === 4 ? 0xffffffff : 128)),
    );
  }
  return attribute(1, Buffer.concat(fields));
}

function destinationAttributes(destination: IpvsDestination, family: IpFamily): Buffer {
  return attribute(2, Buffer.concat([
    attribute(1, ipBytes(destination.address, family)),
    attribute(2, u16(destination.port, true)),
    attribute(3, u32(0)),
    attribute(4, u32(destination.weight)),
    attribute(5, u32(0)),
    attribute(6, u32(0)),
  ]));
}

function required(fields: Map<number, Buffer>, type: number): Buffer {
  const value = fields.get(type);
  if (value === undefined) throw new Error("Missing IPVS netlink attribute " + type);
  return value;
}

function decodeService(data: Buffer): IpvsService | undefined {
  const fields = attributes(required(attributes(data.subarray(4)), 1));
  if (fields.has(5)) return undefined;
  const af = read16(required(fields, 1));
  const family = af === 2 ? 4 : af === 10 ? 6 : undefined;
  const protocolNumber = read16(required(fields, 2));
  const protocol = (Object.keys(protocolNumbers) as IpvsProtocol[]).find((key) => protocolNumbers[key] === protocolNumber);
  if (family === undefined || protocol === undefined) return undefined;
  return {
    family, protocol,
    address: ipText(required(fields, 3), family),
    port: read16(required(fields, 4), true),
    scheduler: required(fields, 6).toString("utf8").replace(/\0.*$/, ""),
    flags: read32(required(fields, 7)),
    timeout: read32(required(fields, 8)),
  };
}

function decodeDestination(data: Buffer, family: IpFamily): IpvsDestination {
  const fields = attributes(required(attributes(data.subarray(4)), 2));
  return {
    address: ipText(required(fields, 1), family),
    port: read16(required(fields, 2), true),
    weight: read32(required(fields, 4)),
    active: read32(required(fields, 7)),
    inactive: read32(required(fields, 8)),
  };
}

export class IpvsNetlink {
  private constructor(private readonly socket: LinuxNetlinkTransport, private readonly family: number) {}

  static async open(python: string, signal: AbortSignal): Promise<IpvsNetlink> {
    const socket = new LinuxNetlinkTransport(python, signal);
    try {
      const [message] = await socket.request(16, 3, attribute(2, Buffer.from("IPVS\0")), false);
      if (message === undefined) throw new Error("IPVS generic netlink family was not found");
      const family = read16(required(attributes(message.subarray(4)), 1));
      return new IpvsNetlink(socket, family);
    } catch (error) {
      socket.close();
      throw error;
    }
  }

  async services(): Promise<IpvsService[]> {
    const messages = await this.socket.request(this.family, 4, attribute(1, Buffer.alloc(0)), true);
    return messages.flatMap((message) => {
      const service = decodeService(message);
      return service === undefined ? [] : [service];
    });
  }

  async destinations(service: IpvsService): Promise<IpvsDestination[]> {
    const messages = await this.socket.request(this.family, 8, serviceAttributes(service, false), true);
    return messages.map((message) => decodeDestination(message, service.family));
  }

  async service(command: "add" | "update" | "delete", service: IpvsService): Promise<void> {
    const code = command === "add" ? 1 : command === "update" ? 2 : 3;
    await this.socket.request(this.family, code, serviceAttributes(service, command !== "delete"), false);
  }

  async destination(command: "add" | "update" | "delete", service: IpvsService, destination: IpvsDestination): Promise<void> {
    const code = command === "add" ? 5 : command === "update" ? 6 : 7;
    await this.socket.request(this.family, code,
      Buffer.concat([serviceAttributes(service, false), destinationAttributes(destination, service.family)]), false);
  }

  close(): void {
    this.socket.close();
  }
}
