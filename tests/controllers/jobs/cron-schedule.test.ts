import assert from "node:assert/strict";
import test from "node:test";
import { nextCronOccurrence, parseCronSchedule, previousCronOccurrence, validateTimeZone } from "../../../src/api/cron-schedule.js";

test("cron fields support names, ranges, steps, Sunday aliases and macros", () => {
  const schedule = parseCronSchedule("5-15/5,45 8-10 ? jan,Mar FRI-MON");
  assert.deepEqual([...schedule.minute], [5, 10, 15, 45]);
  assert.deepEqual([...schedule.hour], [8, 9, 10]);
  assert.deepEqual([...schedule.month], [1, 3]);
  assert.deepEqual([...schedule.dayOfWeek].sort(), [0, 1, 5, 6]);
  assert.equal(schedule.dayOfMonthWildcard, true);
  assert.deepEqual([...parseCronSchedule("0 0 * * 7").dayOfWeek], [0]);
  for (const [macro, equivalent] of [
    ["@yearly", "0 0 1 1 *"], ["@annually", "0 0 1 1 *"], ["@monthly", "0 0 1 * *"],
    ["@weekly", "0 0 * * 0"], ["@daily", "0 0 * * *"], ["@midnight", "0 0 * * *"], ["@hourly", "0 * * * *"],
  ]) assert.deepEqual(parseCronSchedule(macro as string), parseCronSchedule(equivalent as string));
});

test("cron rejects malformed fields and embedded time zones", () => {
  for (const value of [
    "", "* * * *", "TZ=UTC 0 0 * * *", "CRON_TZ=UTC 0 0 * * *", "0,,1 * * * *",
    "*/0 * * * *", "*/2/3 * * * *", "60 * * * *", "5-2 * * * *", "* * * FOO *", "* * * * 8",
  ]) assert.throws(() => parseCronSchedule(value), () => true, value);
  for (const value of ["UTC", "Europe/Berlin", "America/New_York"]) assert.equal(validateTimeZone(value), true, value);
  for (const value of ["", "/UTC", "UTC/", "Europe//Berlin", "../UTC", "-UTC", "Not/AZone", "UTC invalid"]) {
    assert.equal(validateTimeZone(value), false, value);
  }
});

test("@every schedules follow Go durations and robfig/cron constant delays", () => {
  const every = (value: string) => parseCronSchedule("@every " + value).everyMilliseconds;
  // Results checked against robfig/cron v3 ParseStandard: at least one second, rounded down to whole seconds.
  for (const [value, milliseconds] of [["1h30m", 5_400_000], ["1.5h", 5_400_000], ["90s", 90_000], ["1500ms", 1_000], ["999ms", 1_000],
    ["0", 1_000], ["-1h", 1_000], ["+2m", 120_000], ["1.9s", 1_000], [".5m", 30_000], ["5.m", 300_000], ["1\u00b5s", 1_000],
    ["2562047h47m16.854775807s", 9_223_372_036_000], ["9223372036854775808ns9223372036854775808ns", 1_000]] as const) {
    assert.equal(every(value), milliseconds, value);
  }
  for (const value of ["", "1", "1d", "1h ", "1 h", ".s", "-", "1e3s", "2562048h", "9223372036854775808ns", "99999999999999999999s"]) {
    assert.throws(() => parseCronSchedule("@every " + value), /^Error: failed to parse duration @every .*: time: /, value);
  }
  assert.throws(() => parseCronSchedule("@every 1d"), (error: unknown) => error instanceof Error &&
    error.cause instanceof Error && error.cause.message.includes("unknown unit"));
  assert.throws(() => parseCronSchedule("@every"), /five cron fields/);
  const schedule = parseCronSchedule("@every 7m");
  const start = Date.parse("2026-12-22T10:00:00.750Z");
  assert.equal(nextCronOccurrence(schedule, start, "Europe/Berlin"), Date.parse("2026-12-22T10:07:00.000Z"));
  assert.equal(previousCronOccurrence(schedule, Date.parse("2026-12-22T10:20:00Z"), "UTC"), undefined);
  assert.equal(previousCronOccurrence(schedule, Date.parse("2026-12-22T10:06:59Z"), "UTC", start), undefined);
  assert.equal(previousCronOccurrence(schedule, Date.parse("2026-12-22T10:20:59Z"), "UTC", start), Date.parse("2026-12-22T10:14:00Z"));
});

test("cron steps extend single values and weekday ranges can cross Sunday", () => {
  assert.deepEqual([...parseCronSchedule("5/10 * * * *").minute], [5, 15, 25, 35, 45, 55]);
  assert.deepEqual([...parseCronSchedule("0 0 * * 6-1").dayOfWeek], [6, 0, 1]);
  // Implicit weekday ranges end at Saturday, so the Sunday alias never adds a day.
  assert.deepEqual([...parseCronSchedule("0 0 * * 1/3").dayOfWeek], [1, 4]);
  assert.deepEqual([...parseCronSchedule("0 0 * * */1").dayOfWeek], [0, 1, 2, 3, 4, 5, 6]);
  assert.deepEqual([...parseCronSchedule("0 0 * * 7/2").dayOfWeek], [0]);
});

test("cron day matching follows robfig/cron wildcard rules", () => {
  // Expected times come from robfig/cron v3 ParseStandard, which Kubernetes uses.
  const runs = (value: string, after: string, count = 3): string[] => {
    const schedule = parseCronSchedule(value);
    const times: string[] = [];
    let cursor = Date.parse(after);
    for (let index = 0; index < count; index++) {
      cursor = nextCronOccurrence(schedule, cursor, "UTC")!;
      times.push(new Date(cursor).toISOString());
    }
    return times;
  };
  assert.deepEqual(runs("56 0 28 5 1/3", "2026-03-11T03:08:08Z"),
    ["2026-05-04T00:56:00.000Z", "2026-05-07T00:56:00.000Z", "2026-05-11T00:56:00.000Z"]);
  assert.deepEqual(runs("0 3 5/7 * */1", "2026-07-17T09:42:55Z"),
    ["2026-07-19T03:00:00.000Z", "2026-07-26T03:00:00.000Z", "2026-08-05T03:00:00.000Z"]);
  assert.deepEqual(runs("11 0 16,? * 3-4", "2026-11-01T01:20:36Z"),
    ["2026-11-04T00:11:00.000Z", "2026-11-05T00:11:00.000Z", "2026-11-11T00:11:00.000Z"]);
  assert.equal(parseCronSchedule("0 0 */2 * *").dayOfMonthWildcard, false);
  assert.equal(parseCronSchedule("0 0 1,*/1 * *").dayOfMonthWildcard, true);
});

test("cron occurrences follow calendar days and the local time zone", () => {
  const weekdays = parseCronSchedule("30 9 * * MON-FRI");
  const friday = Date.parse("2024-03-29T08:30:00Z");
  const monday = Date.parse("2024-04-01T07:30:00Z");
  assert.equal(nextCronOccurrence(weekdays, friday, "Europe/Berlin"), monday);
  assert.equal(previousCronOccurrence(weekdays, monday - 1, "Europe/Berlin"), friday);
  assert.equal(previousCronOccurrence(weekdays, monday, "Europe/Berlin"), monday);
  const eitherDay = parseCronSchedule("0 0 1 * MON");
  assert.equal(nextCronOccurrence(eitherDay, Date.parse("2024-01-01T00:00:00Z"), "UTC"), Date.parse("2024-01-08T00:00:00Z"));
  const repeatedHour = parseCronSchedule("30 1 * * *");
  const first = Date.parse("2024-11-03T05:30:00Z");
  const second = Date.parse("2024-11-03T06:30:00Z");
  assert.equal(nextCronOccurrence(repeatedHour, first, "America/New_York"), second);
  assert.equal(previousCronOccurrence(repeatedHour, second - 1, "America/New_York"), first);
});

test("monthly cron schedules skip nonmatching months and dates", () => {
  const firstOfFebruary = parseCronSchedule("0 0 1 2 *");
  assert.equal(nextCronOccurrence(firstOfFebruary, Date.parse("2024-01-02T00:00:00Z"), "UTC"),
    Date.parse("2024-02-01T00:00:00Z"));
});

test("impossible calendar dates have no next cron occurrence", () => {
  const februaryThirtieth = parseCronSchedule("0 0 30 2 *");
  assert.equal(nextCronOccurrence(februaryThirtieth, Date.parse("2025-01-01T00:00:00Z"), "UTC"), undefined);
  assert.throws(() => nextCronOccurrence(februaryThirtieth, Date.parse("2025-01-01T00:00:00Z"), "Not/AZone"), RangeError);
});

test("cron occurrence search crosses a historically skipped local date", () => {
  const schedule = parseCronSchedule("0 0 1 * *");
  const previous = previousCronOccurrence(schedule, Date.parse("2011-12-30T10:30:00Z"), "Pacific/Apia");
  assert.equal(previous, Date.parse("2011-12-01T10:00:00Z"));
});
