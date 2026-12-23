const escapes: Record<string, string> = { "\x07": "\\a", "\b": "\\b", "\f": "\\f", "\n": "\\n", "\r": "\\r", "\t": "\\t", "\v": "\\v", "\\": "\\\\", '"': '\\"' };
const unescaped = /^[ !#-[\]-~]*$/;

export function goQuote(value: string): string {
  if (unescaped.test(value)) return '"' + value + '"';
  let result = '"';
  for (const character of value) {
    const code = character.codePointAt(0)!;
    const escape = escapes[character];
    if (escape !== undefined) result += escape;
    else if (character === " " || /[\p{L}\p{M}\p{N}\p{P}\p{S}]/u.test(character)) result += character;
    else if (code < 128) result += "\\x" + code.toString(16).padStart(2, "0");
    else if (code <= 0xffff) result += "\\u" + code.toString(16).padStart(4, "0");
    else result += "\\U" + code.toString(16).padStart(8, "0");
  }
  return result + '"';
}
