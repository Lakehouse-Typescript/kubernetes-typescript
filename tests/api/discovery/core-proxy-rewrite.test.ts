import assert from "node:assert/strict";
import { Readable, Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import test from "node:test";
import { deflateRawSync, gzipSync, gunzipSync, inflateRawSync } from "node:zlib";
import { proxyHTMLTransforms, rewriteProxyURL, type ProxyRewriteContext } from "../../../src/server/core-proxy-rewrite.js";

const context: ProxyRewriteContext = {
  sourcePath: "/api/v1/namespaces/default/pods/web/proxy/hello/",
  sourceHost: "api.example:6443", targetPath: "/hello/", targetHost: "10.0.0.2:8080",
};
const prefix = "/api/v1/namespaces/default/pods/web/proxy";

async function rewrite(chunks: Buffer[], encoding = ""): Promise<Buffer> {
  const result: Buffer[] = [];
  const output = new Writable({ write(chunk: Buffer, _encoding, callback) { result.push(Buffer.from(chunk)); callback(); } });
  await pipeline([Readable.from(chunks), ...proxyHTMLTransforms(encoding, context), output]);
  return Buffer.concat(result);
}

test("proxy URLs preserve external and relative links and rewrite local absolute paths", () => {
  for (const value of ["relative/file", "?query", "#fragment", "mailto:a@example.com", "https://other.example/a", "/bad%zz"]) {
    assert.equal(rewriteProxyURL(value, context), value);
  }
  assert.equal(rewriteProxyURL("/file?x=1#part", context), prefix + "/file?x=1#part");
  assert.equal(rewriteProxyURL("/", context), prefix + "/");
  assert.equal(rewriteProxyURL("http://10.0.0.2:8080/file/", context), prefix + "/file/");
  assert.equal(rewriteProxyURL("https://api.example:6443/file", context), prefix + "/file");
  assert.equal(rewriteProxyURL(prefix + "/file", context), prefix + "/file");
});

test("proxy HTML rewrites URL attributes while preserving markup and raw text", async () => {
  const html = `<a HREF='/file?a=1&amp;b=2'>go</a><img src="/image"><div data-url="/keep"></div>` +
    `<script>const value = '<a href="/keep">';</script><a href="https://other.example/a">external</a>`;
  const expected = `<a HREF="${prefix}/file?a=1&amp;b=2">go</a><img src="${prefix}/image"><div data-url="/keep"></div>` +
    `<script>const value = '<a href="/keep">';</script><a href="https://other.example/a">external</a>`;
  const bytes = Buffer.from(html);
  assert.equal((await rewrite([...bytes].map((byte) => Buffer.from([byte])))).toString(), expected);
  for (const [encoding, encode, decode] of [
    ["", (value: Buffer) => value, (value: Buffer) => value],
    ["gzip", gzipSync, gunzipSync], ["deflate", deflateRawSync, inflateRawSync],
  ] as const) {
    const result = await rewrite([encode(Buffer.from(html))], encoding);
    assert.equal(decode(result).toString(), expected, encoding);
  }
});

test("proxy HTML rewriting handles long text and split Unicode", async () => {
  const text = "α🙂".repeat(200_000);
  const html = Buffer.from(text + '<a href="/end">end</a>');
  const chunks = Array.from({ length: Math.ceil(html.length / 8191) }, (_, index) => html.subarray(index * 8191, (index + 1) * 8191));
  assert.equal((await rewrite(chunks)).toString(), text + '<a href="' + prefix + '/end">end</a>');
});

test("proxy HTML handles custom tags with inherited object names", async () => {
  const html = '<constructor href="/keep"></constructor><__proto__ href="/keep">';
  assert.equal((await rewrite([Buffer.from(html)])).toString(), html);
});

test("proxy HTML emits completed text before the response ends", async () => {
  const stream = proxyHTMLTransforms("", context)[0]!;
  let emitted = 0;
  stream.on("data", (chunk: Buffer) => { emitted += chunk.length; });
  for (let index = 0; index < 16; index++) {
    await new Promise<void>((resolve, reject) => stream.write(Buffer.alloc(32_768, "x"), (error) => error ? reject(error) : resolve()));
  }
  assert.ok(emitted > 0);
  await new Promise<void>((resolve, reject) => stream.end((error?: Error | null) => error ? reject(error) : resolve()));
});
