import { Composer, isAlias, isCollection, isMap, isPair, isScalar, Lexer, LineCounter, Parser, Scalar } from "yaml";
import type { CST, Node, ScalarTag } from "yaml";
import { goQuote } from "./go-string.js";

const prefix = "tag:yaml.org,2002:";
const integer = /^[-+]?(?:0[xX][\da-fA-F]+|0[bB][01]+|0[oO]?[0-7]+|0|[1-9]\d*)$/;
const float = /^[-+]?(?:\.\d+|\d+(?:\.\d*)?)(?:[eE][-+]?\d+)?$/;

function parseInteger(text: string): number {
  const digits = text.replace(/^[-+]/, ""), octal = /^0[oO]?([0-7]+)$/.exec(digits);
  const value = octal === null ? Number(digits) : Number.parseInt(octal[1]!, 8);
  return text.startsWith("-") && value !== 0 ? -value : value;
}

function parseNumber(source: string): Scalar {
  const text = source.replaceAll("_", "");
  const value = integer.test(text) ? parseInteger(text) : Number(text);
  // Go keeps numbers that are too large for a float as text.
  return new Scalar(Number.isFinite(value) ? value : source);
}

/** The scalars of YAML 1.1 as the Go library reads them. It has no base 60 numbers, and it returns timestamps as text. */
const scalarTags: ScalarTag[] = [
  { tag: prefix + "null", default: true, test: /^(?:~|null|Null|NULL)?$/, resolve: () => new Scalar(null) },
  {
    tag: prefix + "bool", default: true, test: /^(?:[yYnN]|[yY]es|YES|[nN]o|NO|[tT]rue|TRUE|[fF]alse|FALSE|[oO]n|ON|[oO]ff|OFF)$/,
    resolve: (text) => new Scalar(/^(?:y|t|on)/i.test(text)),
  },
  { tag: prefix + "int", default: true, test: /^[-+]?\d[\da-fA-FxXoO_]*$/, resolve: (text) => {
    const plain = text.replaceAll("_", "");
    return integer.test(plain) || float.test(plain) ? parseNumber(text) : new Scalar(text);
  } },
  { tag: prefix + "float", default: true, test: /^[-+]?(?:\.\d+|\d[\d_]*(?:\.[\d_]*)?)(?:[eE][-+]?[\d_]+)?$/, resolve: parseNumber },
  { tag: prefix + "float", default: true, test: /^(?:[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))$/, resolve: (text, onError) => {
    onError("unsupported value: " + text);
    return new Scalar(null);
  } },
  { tag: prefix + "binary", default: false, resolve: (text) => new Scalar(Buffer.from(text, "base64").toString("utf8")) },
];

export interface GoYamlDocument {
  value: unknown;
  /** Repeated keys, in the words of the Go library. The last value of a key counts. */
  duplicateKeys: string[];
}

function formatKey(key: unknown): string {
  return typeof key === "string" ? goQuote(key) : String(key);
}

/** Finds repeated keys in linear time. The library compares each key with all others of its map. */
function duplicateKeys(root: unknown, lineOf: (offset: number) => number): string[] {
  const found: string[] = [];
  const visit = (node: unknown): void => {
    if (!isCollection(node)) return;
    if (!isMap(node)) {
      for (const item of node.items) visit(isPair(item) ? item.value : item);
      return;
    }
    const keys = new Set<unknown>();
    for (const { key, value } of node.items) {
      visit(value);
      const name: unknown = isScalar(key) ? key.value : key;
      if (name === null || typeof name === "object" && !isAlias(name)) throw new Error("unsupported map key");
      if (keys.has(name) && name !== "<<") {
        const offset = (value as Node | null)?.range?.[0] ?? (key as Node | null)?.range?.[0] ?? 0;
        found.push(`line ${lineOf(offset)}: key ${formatKey(name)} already set in map`);
      }
      keys.add(name);
    }
  };
  visit(root);
  return found;
}

const maximumDepth = 256;

/** Parses a text, but gives up as soon as it nests too deeply, because the library spends much longer on such texts. */
function* parseTokens(text: string, lines: LineCounter): Generator<CST.Token, void> {
  const parser = new Parser(lines.addNewLine);
  let brackets = 0, indicators = 0;
  lines.addNewLine(0);
  for (const token of new Lexer().lex(text)) {
    if (token === "[" || token === "{") brackets++;
    else if (token === "]" || token === "}") brackets--;
    else if (token.includes("\n")) indicators = 0;
    else if (brackets === 0 && (token === "-" || token === "?" || token === ":")) indicators++;
    if (brackets > maximumDepth || indicators > maximumDepth) throw new Error("exceeded max depth of " + maximumDepth);
    yield* parser.next(token);
  }
  yield* parser.end();
}

/** Check document boundaries without materializing manifest values or resolving their tags. */
export function hasMultipleYamlDocuments(text: string): boolean {
  let seen = false;
  for (const token of parseTokens(text, new LineCounter())) {
    if (token.type !== "document") continue;
    if (seen) return true;
    seen = true;
  }
  return false;
}

/** Reads the first document of a YAML text like sigs.k8s.io/yaml, which the Go components of Kubernetes use. */
export function parseGoYaml(text: string): GoYamlDocument {
  const lines = new LineCounter();
  const composer = new Composer({
    schema: "failsafe", customTags: (tags) => [...tags, ...scalarTags, "merge"], merge: true, uniqueKeys: false, logLevel: "error",
  });
  const first = composer.compose(parseTokens(text, lines), true, text.length).next();
  if (first.done) return { value: null, duplicateKeys: [] };
  const document = first.value;
  if (document.errors.length > 0) throw document.errors[0]!;
  return { value: document.toJS() as unknown, duplicateKeys: duplicateKeys(document.contents, (offset) => lines.linePos(offset).line) };
}

/** Reads a configuration file like the Go components of Kubernetes do, which refuse a file that repeats a key. */
export function parseGoYamlConfiguration(text: string): unknown {
  const { value, duplicateKeys } = parseGoYaml(text);
  if (duplicateKeys.length > 0) throw new Error(duplicateKeys.join(", "));
  return value;
}

/** Reads every document of a manifest file. */
export function parseGoYamlDocuments(text: string): unknown[] {
  return text.split(/^(?=---(?:\s|$))/m).map(parseGoYamlConfiguration);
}
