import type { ASTNode, Environment } from "@marcbachmann/cel-js";
import { Duration } from "@marcbachmann/cel-js/evaluator";
import { parseGoDuration } from "../api/cron-schedule.js";

const getters = new Set(["getFullYear", "getMonth", "getDayOfYear", "getDayOfMonth", "getDate", "getDayOfWeek", "getHours",
  "getMinutes", "getSeconds", "getMilliseconds"]);

function renamed(getter: string): string {
  return "kubernetes" + getter[0]!.toUpperCase() + getter.slice(1);
}

export function durationFromNanoseconds(nanoseconds: bigint): Duration {
  return new Duration(nanoseconds / 1_000_000_000n, Number(nanoseconds % 1_000_000_000n));
}

/** Offsets do not need a sign or two digits in cel-go, as in 01:00 or -8:00. */
function timeZone(zone: string): string {
  const offset = /^([+-]?)([0-9]{1,2}):([0-9]{1,2})$/.exec(zone);
  if (offset === null) return zone === "" ? "UTC" : zone;
  return `${offset[1] === "-" ? "-" : "+"}${offset[2]!.padStart(2, "0")}:${offset[3]!.padStart(2, "0")}`;
}

/** Uses Go's syntax for durations and time zone offsets. */
export function adaptTime(node: ASTNode): void {
  if (node.op === "call" && node.args[0] === "duration") node.args[0] = "kubernetesDuration";
  if (node.op === "rcall" && getters.has(node.args[0]) && node.args[2].length === 1) node.args[0] = renamed(node.args[0]);
}

export function registerKubernetesTimeCel(environment: Environment): void {
  environment.registerFunction("kubernetesDuration(string): google.protobuf.Duration", (value: string) => durationFromNanoseconds(parseGoDuration(value)))
    .registerFunction("kubernetesDuration(int): google.protobuf.Duration", durationFromNanoseconds)
    .registerFunction("kubernetesDuration(google.protobuf.Duration): google.protobuf.Duration", (value: Duration) => value)
    .registerFunction("string(google.protobuf.Duration): string", (duration: Duration) => {
      const total = duration.seconds * 1_000_000_000n + BigInt(duration.nanos), size = total < 0n ? -total : total;
      const fraction = String(size % 1_000_000_000n).padStart(9, "0").replace(/0+$/, "");
      return `${total < 0n ? "-" : ""}${size / 1_000_000_000n}${fraction === "" ? "" : "." + fraction}s`;
    })
    .registerFunction("string(google.protobuf.Timestamp): string", (time: Date) => time.toISOString().replace(/\.?0+Z$/, "Z"));
  for (const getter of getters) {
    const get = environment.parse(`time.${getter}(zone)`);
    environment.registerFunction(`google.protobuf.Timestamp.${renamed(getter)}(string): int`, (time: Date, zone: string) =>
      get({ time, zone: timeZone(zone) }) as bigint);
  }
}
