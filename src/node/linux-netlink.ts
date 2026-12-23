import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { endianness } from "node:os";
import { createInterface } from "node:readline";
import { LinuxNetlinkError } from '../error-definitions.js';
import { hasStreams } from "./child-streams.js";


const little = endianness() === "LE";

// Node's socket APIs do not expose AF_NETLINK. This bridge only transports
// frames; the protocol encoding and reconciliation remain in TypeScript.
const transport = `
import base64, json, socket, struct, sys
s = socket.socket(socket.AF_NETLINK, socket.SOCK_RAW, int(sys.argv[1]))
s.bind((0, 0))
s.settimeout(15)
s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1048576)
for line in sys.stdin.buffer:
    try:
        frame = base64.b64decode(line)
        seq = struct.unpack_from("=I", frame, 8)[0]
        s.sendto(frame, (0, 0))
        done = False
        while not done:
            data, _, flags, _ = s.recvmsg(1048576)
            if flags & socket.MSG_TRUNC:
                raise RuntimeError("truncated netlink response")
            offset, chunks = 0, []
            while offset + 16 <= len(data):
                size, kind, _, response_seq, _ = struct.unpack_from("=IHHII", data, offset)
                if size < 16 or offset + size > len(data):
                    raise RuntimeError("invalid netlink response")
                if response_seq == seq:
                    chunks.append(data[offset:offset + size] + bytes((-size) % 4))
                    if kind in (2, 3, 4):
                        done = True
                offset += (size + 3) & ~3
            if chunks:
                print(json.dumps({"data": base64.b64encode(b"".join(chunks)).decode("ascii")}), flush=True)
        result = {"done": True}
    except Exception as exc:
        result = {"error": str(exc)}
    print(json.dumps(result), flush=True)
s.close()
`;

export function u16(value: number, network = false): Buffer {
  const data = Buffer.alloc(2);
  if (network || !little) data.writeUInt16BE(value);
  else data.writeUInt16LE(value);
  return data;
}

export function u32(value: number): Buffer {
  const data = Buffer.alloc(4);
  if (little) data.writeUInt32LE(value >>> 0);
  else data.writeUInt32BE(value >>> 0);
  return data;
}

export function read16(data: Buffer, network = false): number {
  return network || !little ? data.readUInt16BE() : data.readUInt16LE();
}

export function read32(data: Buffer): number {
  return little ? data.readUInt32LE() : data.readUInt32BE();
}

function signed32(data: Buffer): number {
  return little ? data.readInt32LE() : data.readInt32BE();
}

export function attribute(type: number, value: Buffer): Buffer {
  const size = value.length + 4;
  return Buffer.concat([u16(size), u16(type), value, Buffer.alloc((-size) & 3)]);
}

export function attributes(data: Buffer): Map<number, Buffer> {
  const result = new Map<number, Buffer>();
  for (let offset = 0; offset + 4 <= data.length;) {
    const size = read16(data.subarray(offset));
    const type = read16(data.subarray(offset + 2)) & 0x3fff;
    if (size < 4 || offset + size > data.length) throw new Error("Invalid netlink attribute");
    result.set(type, data.subarray(offset + 4, offset + size));
    offset += (size + 3) & ~3;
  }
  return result;
}

export { LinuxNetlinkError } from '../error-definitions.js';

export class LinuxNetlinkTransport {
  private readonly child: ChildProcessWithoutNullStreams;
  private pending?: {
    receive: (data: Buffer) => void;
    resolve: () => void;
    reject: (error: Error) => void;
    error?: Error;
  };
  private failure?: Error;
  private sequence = 0;

  constructor(python: string, signal: AbortSignal, protocol = 16) {
    this.child = spawn(python, ["-u", "-c", transport, String(protocol)], { stdio: "pipe", signal });
    let stderr = "";
    const fail = (error: Error): void => {
      this.failure ??= error;
      this.pending?.reject(error);
      this.pending = undefined;
    };
    this.child.on("error", fail);
    if (!hasStreams(this.child)) {
      this.failure = new Error("Linux netlink bridge could not be started");
      return;
    }
    this.child.stderr.on("data", (chunk: Buffer) => { stderr = (stderr + chunk.toString()).slice(-4096); });
    this.child.on("exit", (code) => fail(new Error("Linux netlink bridge exited (" + code + "): " + stderr)));
    this.child.stdin.on("error", fail);
    createInterface({ input: this.child.stdout }).on("line", (line) => {
      const pending = this.pending;
      if (pending === undefined) return;
      try {
        const response = JSON.parse(line) as { data?: string; done?: boolean; error?: string };
        if (response.error !== undefined) throw new Error(response.error);
        if (response.data !== undefined) {
          if (pending.error === undefined) pending.receive(Buffer.from(response.data, "base64"));
          return;
        }
        if (response.done !== true) throw new Error("Invalid Linux netlink bridge response");
        this.pending = undefined;
        if (pending.error !== undefined) pending.reject(pending.error);
        else pending.resolve();
      } catch (error) {
        const failure = error instanceof Error ? error : new Error(String(error));
        if (line.includes('"data"')) pending.error = failure;
        else {
          this.pending = undefined;
          pending.reject(failure);
        }
      }
    });
  }

  async request(family: number, command: number, attrs: Buffer, dump: boolean): Promise<Buffer[]> {
    return this.rawRequest(family, Buffer.concat([Buffer.from([command, 1, 0, 0]), attrs]), dump);
  }

  async rawRequest(
    family: number, payload: Buffer, dump: boolean, onMessage?: (data: Buffer) => void,
  ): Promise<Buffer[]> {
    if (this.failure !== undefined) throw this.failure;
    if (this.pending !== undefined) throw new Error("Concurrent Linux netlink requests are not supported");
    const sequence = ++this.sequence;
    const header = Buffer.concat([u32(16 + payload.length), u16(family), u16(dump ? 0x301 : 0x5), u32(sequence), u32(0)]);
    const messages: Buffer[] = [];
    const receive = (response: Buffer): void => {
      for (let offset = 0; offset + 16 <= response.length;) {
        const size = read32(response.subarray(offset));
        const kind = read16(response.subarray(offset + 4));
        const flags = read16(response.subarray(offset + 6));
        if (size < 16 || offset + size > response.length) throw new Error("Invalid Linux netlink message");
        if ((flags & 0x10) !== 0) throw new Error("Linux netlink dump changed during reading");
        const data = response.subarray(offset + 16, offset + size);
        if (kind === 2 || kind === 3) {
          if (data.length >= 4) {
            const code = signed32(data);
            if (code < 0) throw new LinuxNetlinkError(-code);
          }
        } else if (kind === 4) {
          throw new Error("Linux netlink response overrun");
        } else if (onMessage !== undefined) {
          onMessage(data);
        } else {
          messages.push(data);
        }
        offset += (size + 3) & ~3;
      }
    };
    await new Promise<void>((resolve, reject) => {
      this.pending = { receive, resolve, reject };
      this.child.stdin.write(Buffer.concat([header, payload]).toString("base64") + "\n");
    });
    return messages;
  }

  close(): void {
    if (hasStreams(this.child)) this.child.stdin.end();
  }
}

