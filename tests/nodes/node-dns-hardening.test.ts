import assert from "node:assert/strict";
import { createSocket, type RemoteInfo } from "node:dgram";
import { on, once } from "node:events";
import { createConnection, createServer, type AddressInfo, type Server, type Socket } from "node:net";
import test, { type TestContext } from "node:test";
import { ClusterDnsServer } from "../../src/node/cluster-dns-server.js";
import { KubernetesApiClient, KubernetesApiError } from "../../src/node/kubernetes-api-client.js";

type Handle = (packet: Buffer, overTcp: boolean, remoteAddress: string | undefined) => Promise<Buffer | undefined>;

function name(value: string): Buffer {
  return Buffer.concat([...value.split(".").map((label) => Buffer.concat([Buffer.from([label.length]), Buffer.from(label, "latin1")])), Buffer.from([0])]);
}

function query(value: string, options: { id?: number; flags?: number; tail?: Buffer; counts?: [number, number, number] } = {}): Buffer {
  const header = Buffer.alloc(12);
  header.writeUInt16BE(options.id ?? 0x1234, 0);
  header.writeUInt16BE(options.flags ?? 0x0100, 2);
  header.writeUInt16BE(1, 4);
  (options.counts ?? [0, 0, 0]).forEach((count, index) => header.writeUInt16BE(count, 6 + index * 2));
  return Buffer.concat([header, name(value), Buffer.from([0, 1, 0, 1]), options.tail ?? Buffer.alloc(0)]);
}

function answer(packet: Buffer, address: number[]): Buffer {
  const response = Buffer.concat([packet, Buffer.from([0xc0, 0x0c, 0, 1, 0, 1, 0, 0, 0, 60, 0, 4, ...address])]);
  response.writeUInt16BE(0x8180, 2);
  response.writeUInt16BE(1, 6);
  return response;
}

async function freePort(): Promise<number> {
  const probe = createServer().listen(0, "127.0.0.1");
  await once(probe, "listening");
  const { port } = probe.address() as AddressInfo;
  probe.close();
  await once(probe, "close");
  return port;
}

const api = { list: () => Promise.resolve({ items: [], metadata: { resourceVersion: "1" } }) } as unknown as KubernetesApiClient;

async function startServer(context: TestContext): Promise<{ server: ClusterDnsServer; port: number }> {
  const port = await freePort();
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], port, forwardClientCidrs: ["127.0.0.0/8"], resolvConf: "/dev/null" });
  await server.listen();
  context.after(() => server.close());
  return { server, port };
}

test("the DNS server never answers responses or truncated headers", async (context) => {
  const { port } = await startServer(context);
  const client = createSocket("udp4");
  context.after(() => client.close());
  await new Promise<void>((resolve) => client.bind(0, "127.0.0.1", resolve));
  const replies: Buffer[] = [];
  client.on("message", (message) => replies.push(message));
  const header = Buffer.alloc(12);
  header.writeUInt16BE(0x8181, 2);
  for (const packet of [Buffer.alloc(0), Buffer.from([1]), Buffer.alloc(11), header,
    query("kubernetes.default.svc.cluster.local", { flags: 0x8180 }), query("example.com", { id: 7 })]) client.send(packet, port, "127.0.0.1");
  while (replies.length === 0) await new Promise((resolve) => setTimeout(resolve, 5));
  await new Promise((resolve) => setTimeout(resolve, 50));
  assert.deepEqual(replies.map((reply) => reply.readUInt16BE(0)), [7]);
});

test("DNS queries with other opcodes, extra sections or hostile names are refused quickly", async () => {
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"] });
  const handle: Handle = (server as unknown as { handleMessage: Handle }).handleMessage.bind(server);
  try {
    const update = await handle(query("cluster.local", { flags: 0x2900 }), false, undefined);
    assert.equal(update?.readUInt16BE(2), 0xa904);
    for (const counts of [[2, 0, 0], [0, 2, 0], [0, 0, 3]] as [number, number, number][]) {
      assert.equal((await handle(query("cluster.local", { counts }), true, undefined))!.readUInt16BE(2) & 15, 1);
    }
    // One label per two bytes, followed by records whose names all point back into it.
    const labels = Buffer.concat(Array.from({ length: 6_000 }, () => Buffer.from([1, 0x61])));
    const records = Buffer.concat(Array.from({ length: 4_000 }, () => Buffer.from([0xc0, 0x40, 0, 1, 0, 1, 0, 0, 0, 0, 0, 0])));
    const hostile = query("a.cluster.local", { counts: [0, 0, 4_001], tail: Buffer.concat([labels, records]) });
    const started = performance.now();
    assert.equal((await handle(hostile, true, undefined))!.readUInt16BE(2) & 15, 1);
    assert.ok(performance.now() - started < 200);
    // High bytes are data. They must not turn into the ASCII name of a real record.
    const disguised = query("dns-version.cluster.local");
    disguised[13] = disguised[13]! | 0x80;
    assert.equal((await handle(disguised, false, undefined))!.readUInt16BE(2) & 15, 3);
  } finally { server.close(); }
});

test("forwarded queries use their own ID and ignore answers that do not match", async (context) => {
  const upstream = createSocket("udp4");
  context.after(() => upstream.close());
  await new Promise<void>((resolve) => upstream.bind(0, "127.0.0.1", resolve));
  const ids: number[] = [];
  upstream.on("message", (packet: Buffer, remote: RemoteInfo) => {
    ids.push(packet.readUInt16BE(0));
    const send = (response: Buffer): void => upstream.send(response, remote.port, remote.address);
    const wrongId = answer(packet, [6, 6, 6, 6]);
    wrongId.writeUInt16BE(packet.readUInt16BE(0) ^ 1, 0);
    send(wrongId);
    send(answer(query("other.example", { id: packet.readUInt16BE(0) }), [6, 6, 6, 6]));
    send(Buffer.from("junk"));
    setTimeout(() => send(answer(packet, [192, 0, 2, 1])), 20);
  });
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.2"] });
  const internal = server as unknown as {
    forward(packet: Buffer, tcp: boolean, resolvers: { address: string; family: 4; port: number }[]): Promise<Buffer>;
  };
  try {
    const resolvers = [{ address: "127.0.0.1", family: 4 as const, port: (upstream.address() as AddressInfo).port }];
    for (let index = 0; index < 8; index++) {
      const response = await internal.forward(query("example.com", { id: 0x1234 }), false, resolvers);
      assert.equal(response.readUInt16BE(0), 0x1234);
      assert.deepEqual([...response.subarray(-4)], [192, 0, 2, 1]);
    }
    assert.ok(new Set(ids).size > 1);
  } finally { server.close(); }
});

test("DNS forwarding is refused beyond its concurrency limit", async () => {
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"] });
  const internal = server as unknown as {
    forward(packet: Buffer, tcp: boolean, resolvers: { address: string; family: 4 }[]): Promise<Buffer>;
    forwardUdp(packet: Buffer): Promise<Buffer>;
  };
  const waiting: (() => void)[] = [];
  internal.forwardUdp = (packet) => new Promise((resolve) => waiting.push(() => resolve(answer(packet, [192, 0, 2, 1]))));
  try {
    const resolvers = [{ address: "192.0.2.53", family: 4 as const }];
    const active = Array.from({ length: 1_000 }, () => internal.forward(query("example.com"), false, resolvers));
    const refused = await internal.forward(query("example.com"), false, resolvers);
    assert.equal(refused.readUInt16BE(2) & 15, 5);
    assert.equal(waiting.length, 1_000);
    for (const finish of waiting) finish();
    assert.ok((await Promise.all(active)).every((response) => (response.readUInt16BE(2) & 15) === 0));
    const next = internal.forward(query("example.com"), false, resolvers);
    waiting.at(-1)!();
    assert.equal((await next).readUInt16BE(2) & 15, 0);
  } finally { server.close(); }
});

test("DNS over TCP bounds idle clients, pipelining and connections", { timeout: 30_000 }, async (context) => {
  const { server, port } = await startServer(context);
  const clients: Socket[] = [];
  context.after(() => { for (const client of clients) client.destroy(); });
  const connect = async (): Promise<Socket> => {
    const client = createConnection({ host: "127.0.0.1", port, allowHalfOpen: true });
    client.on("error", () => undefined);
    clients.push(client);
    await once(client, "connect");
    return client;
  };
  const framed = (packet: Buffer): Buffer => Buffer.concat([Buffer.from([packet.length >> 8, packet.length & 255]), packet]);

  // A client that closes its sending side still gets every pipelined answer.
  const pipelining = await connect();
  const received: Buffer[] = [];
  pipelining.on("data", (chunk: Buffer) => received.push(chunk));
  pipelining.end(Buffer.concat(Array.from({ length: 50 }, (_, id) => framed(query("dns-version.cluster.local", { id })))));
  await once(pipelining, "end");
  let answers = 0;
  for (let data = Buffer.concat(received); data.length > 0; data = data.subarray(data.readUInt16BE(0) + 2)) {
    assert.equal(data.readUInt16BE(2), answers++);
  }
  assert.equal(answers, 50);

  const { tcpClients: tracked, tcpClientsPerAddress, tcpServers } = server as unknown as {
    tcpClients: Set<Socket>; tcpClientsPerAddress: Map<string, number>; tcpServers: Server[];
  };
  const empty = await connect();
  empty.resume();
  empty.write(Buffer.from([0, 0]));
  await Promise.race([once(empty, "end"), once(empty, "close")]);
  // The client can connect before the server accepts or rejects its socket.
  const connections = on(tcpServers[0]!, "connection");
  context.after(async () => { await connections.return?.(); });
  const idle = await Promise.all(Array.from({ length: 140 }, connect));
  for (const _client of idle) await connections.next();
  assert.ok(tracked.size > 0 && tracked.size <= 128);
  assert.deepEqual([...tcpClientsPerAddress.values()], [tracked.size]);
  // Each client has its own deadline, starting when the server accepts it.
  const closed = Promise.all(Array.from(tracked, (socket) => once(socket, "close")));

  const [first] = tracked;
  const slow = idle.find(client => client.localPort === first!.remotePort);
  assert.ok(slow);
  const started = performance.now();
  const dribble = setInterval(() => { if (!slow.destroyed) slow.write(Buffer.from([1])); }, 1_000);
  slow.resume();
  await Promise.race([once(slow, "end"), once(slow, "close")]);
  clearInterval(dribble);
  assert.ok(performance.now() - started < 9_500);
  await closed;
  assert.equal(tracked.size, 0);
  assert.equal(tcpClientsPerAddress.size, 0);

  const open = await connect();
  await connections.next();
  open.resume();
  server.close();
  await Promise.race([once(open, "end"), once(open, "close")]);
});

test("a failing DNS watch is reported once per distinct failure, and again after it worked", { timeout: 20_000 }, async (context) => {
  const failures: Array<Error | "event"> = [
    new KubernetesApiError(403, "Forbidden", "watch refused"), new KubernetesApiError(403, "Forbidden", "watch refused"),
    new KubernetesApiError(410, "Expired", "revision expired"),
    new TypeError("fetch failed", { cause: new Error("connect ECONNREFUSED") }), new KubernetesApiError(403, "Forbidden", "watch refused"),
    new TypeError("fetch failed", { cause: new Error("getaddrinfo ENOTFOUND") }),
    "event", new KubernetesApiError(403, "Forbidden", "watch refused"),
  ];
  const controller = new AbortController();
  const server = new ClusterDnsServer({
    ...api,
    async *watch() {
      const next = failures.shift();
      if (next === undefined) { controller.abort(); return; }
      if (next !== "event") throw next;
      yield { type: "BOOKMARK", object: { metadata: { resourceVersion: "2" } } };
      throw new KubernetesApiError(410, "Expired", "revision expired");
    },
  } as unknown as KubernetesApiClient, { bindAddresses: ["127.0.0.1"], port: 1, resolvConf: "/dev/null" });
  const errors = context.mock.method(console, "error", () => {});
  // The retries are a second apart.
  const timer = globalThis.setTimeout;
  context.mock.method(globalThis, "setTimeout", (callback: () => void) => timer(callback, 0));
  await server.runServiceCache(controller.signal);
  assert.deepEqual(errors.mock.calls.map((call) => String((call.arguments[1] as Error).cause ?? (call.arguments[1] as Error).message)),
    ["watch refused", "Error: connect ECONNREFUSED", "Error: getaddrinfo ENOTFOUND", "watch refused"]);
  assert.match(String(errors.mock.calls[0]?.arguments[0]), /\/api\/v1\/services/);
});

test("a DNS watch reports an API server that stays unreachable", { timeout: 20_000 }, async (context) => {
  const controller = new AbortController();
  let requests = 0;
  context.mock.method(globalThis, "fetch", async (input: URL) => {
    if (!input.searchParams.has("watch")) return Response.json({ items: [], metadata: { resourceVersion: "1" } });
    requests += 1;
    if (requests === 3) controller.abort();
    throw new TypeError("fetch failed", { cause: new Error("connect ECONNREFUSED") });
  });
  const errors = context.mock.method(console, "error", () => {});
  const server = new ClusterDnsServer(new KubernetesApiClient("https://127.0.0.1:1", "token"),
    { bindAddresses: ["127.0.0.1"], port: 1, resolvConf: "/dev/null" });
  await server.runServiceCache(controller.signal);
  assert.equal(requests, 3);
  assert.equal(errors.mock.callCount(), 1);
});
