import assert from "node:assert/strict";
import test from "node:test";
import { nextCronOccurrence, parseCronSchedule, previousCronOccurrence, validateTimeZone } from "../src/api/cron-schedule.js";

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
  ]) assert.throws(() => parseCronSchedule(value), undefined, value);
  for (const value of ["UTC", "Europe/Berlin", "America/New_York"]) assert.equal(validateTimeZone(value), true, value);
  for (const value of ["", "/UTC", "UTC/", "Europe//Berlin", "../UTC", "-UTC", "Not/AZone", "UTC invalid"]) {
    assert.equal(validateTimeZone(value), false, value);
  }
});

test("cron steps extend single values and weekday ranges can cross Sunday", () => {
  assert.deepEqual([...parseCronSchedule("5/10 * * * *").minute], [5, 15, 25, 35, 45, 55]);
  assert.deepEqual([...parseCronSchedule("0 0 * * 6-1").dayOfWeek], [6, 0, 1]);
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
