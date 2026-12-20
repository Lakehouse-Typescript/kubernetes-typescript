import { format } from "node:util";

type LogLevel = "debug" | "info" | "warn" | "error";

function safeValue(value: unknown, seen = new WeakSet<object>()): unknown {
  if (typeof value === "bigint") return value.toString();
  if (typeof value !== "object" || value === null) {
    return typeof value === "function" ? `[Function ${value.name || "anonymous"}]` : value;
  }
  if (seen.has(value)) return "[Circular]";
  seen.add(value);
  if (value instanceof Error) {
    return {
      name: value.name,
      message: value.message,
      ...(value.stack === undefined ? {} : { stack: value.stack }),
      ...(value.cause === undefined ? {} : { cause: safeValue(value.cause, seen) }),
    };
  }
  if (Array.isArray(value)) return value.map((entry) => safeValue(entry, seen));
  return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, safeValue(entry, seen)]));
}

function emit(level: LogLevel, args: unknown[]): void {
  const error = args.find((value): value is Error => value instanceof Error);
  const record = {
    timestamp: new Date().toISOString(),
    level,
    message: format(...args),
    ...(error === undefined ? {} : { error: safeValue(error) }),
    ...(args.length < 2 ? {} : { context: safeValue(args.slice(1).filter((value) => value !== error)) }),
  };
  (level === "error" ? process.stderr : process.stdout).write(JSON.stringify(record) + "\n");
}

let installed = false;

export function installStructuredLogging(): void {
  if (installed) return;
  installed = true;
  console.debug = (...args: unknown[]) => emit("debug", args);
  console.info = (...args: unknown[]) => emit("info", args);
  console.log = (...args: unknown[]) => emit("info", args);
  console.warn = (...args: unknown[]) => emit("warn", args);
  console.error = (...args: unknown[]) => emit("error", args);
}
