import { posix } from "node:path";
import { Transform, type TransformCallback } from "node:stream";
import { StringDecoder } from "node:string_decoder";
import { createDeflateRaw, createGunzip, createGzip, createInflateRaw } from "node:zlib";
import { SAXParser } from "parse5-sax-parser";

const urlAttributes: Record<string, readonly string[]> = {
  a: ["href"], applet: ["codebase"], area: ["href"], audio: ["src"], base: ["href"],
  blockquote: ["cite"], body: ["background"], button: ["formaction"], command: ["icon"], del: ["cite"],
  embed: ["src"], form: ["action"], frame: ["longdesc", "src"], head: ["profile"], html: ["manifest"],
  iframe: ["longdesc", "src"], img: ["longdesc", "src", "usemap"], input: ["src", "usemap", "formaction"],
  ins: ["cite"], link: ["href"], object: ["classid", "codebase", "data", "usemap"], q: ["cite"],
  script: ["src"], source: ["src"], video: ["poster", "src"],
};

export interface ProxyRewriteContext {
  sourcePath: string;
  sourceHost: string;
  targetPath: string;
  targetHost: string;
}

function pathPrepend(context: ProxyRewriteContext): string {
  return context.sourcePath.endsWith(context.targetPath)
    ? context.sourcePath.slice(0, -context.targetPath.length) : context.sourcePath;
}

export function rewriteProxyURL(value: string, context: ProxyRewriteContext): string {
  if ((!value.startsWith("/") && !/^[a-z][a-z\d+.-]*:\/\//i.test(value)) || /%(?![\da-f]{2})/i.test(value)) return value;
  let parsed: URL;
  try { parsed = new URL(value, "http://" + context.targetHost); } catch { return value; }
  const hasAuthority = value.startsWith("//") || /^[a-z][a-z\d+.-]*:\/\//i.test(value);
  if (hasAuthority && parsed.host.toLowerCase() !== context.targetHost.toLowerCase() &&
      parsed.host.toLowerCase() !== context.sourceHost.toLowerCase()) return value;
  if (hasAuthority && !/^(?:[a-z][a-z\d+.-]*:)?\/\/[^/?#]*\//i.test(value)) return value;
  const prefix = pathPrepend(context);
  const path = parsed.pathname;
  const joined = posix.join(prefix, path).replace(/\/+$/, "") || "/";
  const rewritten = path.startsWith(prefix) ? path : joined + (path.endsWith("/") && joined !== "/" ? "/" : "");
  return rewritten + parsed.search + parsed.hash;
}

function escapeAttribute(value: string): string {
  return value.replace(/&/g, "&amp;").replace(/"/g, "&#34;").replace(/'/g, "&#39;")
    .replace(/</g, "&lt;").replace(/>/g, "&gt;");
}

class ProxyHTMLRewriter extends Transform {
  private readonly parser = new SAXParser({ sourceCodeLocationInfo: true });
  private readonly decoder = new StringDecoder("utf8");
  private readonly edits: Array<{ start: number; end: number; value: string }> = [];
  private pending = "";
  private offset = 0;
  private complete = 0;

  constructor(private readonly context: ProxyRewriteContext) {
    super();
    const mark = (token: { sourceCodeLocation?: { endOffset: number } | null }): void => {
      this.complete = Math.max(this.complete, token.sourceCodeLocation?.endOffset ?? 0);
    };
    this.parser.on("startTag", (tag) => {
      const attributes = Object.hasOwn(urlAttributes, tag.tagName) ? urlAttributes[tag.tagName] : undefined;
      const source = tag.sourceCodeLocation;
      if (attributes !== undefined && source != null && "attrs" in source) {
        const locations = source.attrs as Record<string, { startOffset: number; endOffset: number }> | undefined;
        for (const attribute of tag.attrs) {
          const location = locations?.[attribute.name];
          if (!attributes.includes(attribute.name) || location === undefined) continue;
          const value = rewriteProxyURL(attribute.value, this.context);
          if (value === attribute.value) continue;
          const name = /^[^\s=/>]+/.exec(this.pending.slice(location.startOffset - this.offset, location.endOffset - this.offset))?.[0];
          if (name !== undefined) this.edits.push({ start: location.startOffset, end: location.endOffset,
            value: name + '="' + escapeAttribute(value) + '"' });
        }
      }
      mark(tag);
    });
    this.parser.on("endTag", mark).on("text", mark).on("comment", mark).on("doctype", mark);
    this.parser.on("error", (error) => this.destroy(error));
    this.parser.resume();
    this.once("close", () => this.parser.destroy());
  }

  private flushComplete(final = false): void {
    const end = final ? this.offset + this.pending.length : Math.min(this.complete, this.offset + this.pending.length);
    if (end <= this.offset) return;
    let output = "", cursor = this.offset, count = 0;
    for (const edit of this.edits) {
      if (edit.end > end) break;
      output += this.pending.slice(cursor - this.offset, edit.start - this.offset) + edit.value;
      cursor = edit.end;
      count++;
    }
    output += this.pending.slice(cursor - this.offset, end - this.offset);
    this.pending = this.pending.slice(end - this.offset);
    this.offset = end;
    this.edits.splice(0, count);
    if (output.length) this.push(output);
  }

  override _transform(chunk: Buffer, _encoding: BufferEncoding, callback: TransformCallback): void {
    const text = this.decoder.write(chunk);
    this.pending += text;
    this.parser.write(text, (error?: Error | null) => {
      if (error) { callback(error); return; }
      this.flushComplete();
      callback();
    });
  }

  override _flush(callback: TransformCallback): void {
    const tail = this.decoder.end();
    this.pending += tail;
    this.parser.end(tail, (error?: Error | null) => {
      if (error) { callback(error); return; }
      this.flushComplete(true);
      callback();
    });
  }
}

export function proxyHTMLTransforms(encoding: string, context: ProxyRewriteContext): Transform[] {
  const rewrite = new ProxyHTMLRewriter(context);
  if (encoding === "gzip") return [createGunzip(), rewrite, createGzip()];
  if (encoding === "deflate") return [createInflateRaw(), rewrite, createDeflateRaw()];
  return [rewrite];
}
