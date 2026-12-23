export interface CronSchedule {
  minute: Set<number>;
  hour: Set<number>;
  dayOfMonth: Set<number>;
  month: Set<number>;
  dayOfWeek: Set<number>;
  dayOfMonthWildcard: boolean;
  dayOfWeekWildcard: boolean;
  /** Whole-second interval of an `@every` schedule, in milliseconds; the calendar fields are empty when it is set. */
  everyMilliseconds?: number;
}

const monthNames = new Map([
  ["JAN", 1], ["FEB", 2], ["MAR", 3], ["APR", 4], ["MAY", 5], ["JUN", 6],
  ["JUL", 7], ["AUG", 8], ["SEP", 9], ["OCT", 10], ["NOV", 11], ["DEC", 12],
]);
const dayNames = new Map([["SUN", 0], ["MON", 1], ["TUE", 2], ["WED", 3], ["THU", 4], ["FRI", 5], ["SAT", 6]]);
const macros = new Map([
  ["@YEARLY", "0 0 1 1 *"],
  ["@ANNUALLY", "0 0 1 1 *"],
  ["@MONTHLY", "0 0 1 * *"],
  ["@WEEKLY", "0 0 * * 0"],
  ["@DAILY", "0 0 * * *"],
  ["@MIDNIGHT", "0 0 * * *"],
  ["@HOURLY", "0 * * * *"],
]);

function parseField(
  field: string,
  minimum: number,
  maximum: number,
  names?: Map<string, number>,
  sundayAlias = false,
): { values: Set<number>; wildcard: boolean } {
  // Like robfig/cron, a field counts as a wildcard when any entry is an unstepped (or step 1) "*" or "?".
  let wildcard = false;
  // Explicit Sunday aliases (7) are accepted, but implicit ranges end at Saturday like upstream.
  const implicitMaximum = sundayAlias ? maximum - 1 : maximum;
  const values = new Set<number>();
  const parseValue = (value: string): number => {
    const named = names?.get(value.toUpperCase());
    const parsed = named ?? (/^\d+$/.test(value) ? Number(value) : Number.NaN);
    if (!Number.isSafeInteger(parsed) || parsed < minimum || parsed > maximum) {
      throw new Error("cron field value " + value + " must be between " + minimum + " and " + maximum);
    }
    return parsed;
  };

  for (const entry of field.split(",")) {
    if (entry === "") throw new Error("cron fields cannot contain empty list entries");
    const stepParts = entry.split("/");
    if (stepParts.length > 2) throw new Error("cron field has more than one step separator");
    const step = stepParts[1] === undefined ? 1 : Number(stepParts[1]);
    if (!Number.isSafeInteger(step) || step < 1) throw new Error("cron field steps must be positive integers");
    const base = stepParts[0] as string;
    let first: number;
    let last: number;
    if (base === "*" || base === "?") {
      first = minimum;
      last = implicitMaximum;
      if (step === 1) wildcard = true;
    } else {
      const range = /^([^-]+)-([^-]+)$/.exec(base);
      if (range !== null) {
        first = parseValue(range[1] as string);
        last = parseValue(range[2] as string);
        if (last < first && !sundayAlias) throw new Error("cron ranges cannot run backwards");
      } else {
        first = parseValue(base);
        last = stepParts[1] === undefined ? first : Math.max(first, implicitMaximum);
      }
    }
    if (last >= first) {
      for (let value = first; value <= last; value += step) values.add(sundayAlias && value === 7 ? 0 : value);
    } else {
      for (let value = first; value <= maximum; value += step) values.add(sundayAlias && value === 7 ? 0 : value);
      for (let value = minimum; value <= last; value += step) values.add(sundayAlias && value === 7 ? 0 : value);
    }
  }
  if (values.size === 0) throw new Error("cron fields must select at least one value");
  return { values, wildcard };
}

const durationUnits = new Map<string, bigint>([
  ["ns", 1n], ["us", 1_000n], ["\u00b5s", 1_000n], ["\u03bcs", 1_000n], ["ms", 1_000_000n],
  ["s", 1_000_000_000n], ["m", 60_000_000_000n], ["h", 3_600_000_000_000n],
]);
const maxDuration = 1n << 63n;

function leadingInteger(value: string): { integer: bigint; rest: string } | undefined {
  let integer = 0n;
  let index = 0;
  for (; index < value.length && value[index]! >= "0" && value[index]! <= "9"; index += 1) {
    if (integer > maxDuration / 10n) return undefined;
    integer = integer * 10n + BigInt(value[index]!);
    if (integer > maxDuration) return undefined;
  }
  return { integer, rest: value.slice(index) };
}

function leadingFraction(value: string): { fraction: bigint; scale: number; rest: string } {
  let fraction = 0n;
  let scale = 1;
  let overflow = false;
  let index = 0;
  for (; index < value.length && value[index]! >= "0" && value[index]! <= "9"; index += 1) {
    if (overflow) continue;
    const next = fraction * 10n + BigInt(value[index]!);
    if (fraction > (maxDuration - 1n) / 10n || next > maxDuration) {
      overflow = true;
      continue;
    }
    fraction = next;
    scale *= 10;
  }
  return { fraction, scale, rest: value.slice(index) };
}

// A port of Go's time.ParseDuration, returning nanoseconds.
export function parseGoDuration(original: string): bigint {
  const invalid = () => new Error("time: invalid duration " + JSON.stringify(original));
  let value = original;
  let negative = false;
  if (value.startsWith("-") || value.startsWith("+")) {
    negative = value.startsWith("-");
    value = value.slice(1);
  }
  if (value === "0") return 0n;
  if (value === "") throw invalid();
  let total = 0n;
  while (value !== "") {
    if (!/^[.0-9]/.test(value)) throw invalid();
    const before = value.length;
    const leading = leadingInteger(value);
    if (leading === undefined) throw invalid();
    let amount = leading.integer;
    value = leading.rest;
    const digitsBefore = before !== value.length;
    let fraction = 0n;
    let scale = 1;
    let digitsAfter = false;
    if (value.startsWith(".")) {
      value = value.slice(1);
      const length = value.length;
      ({ fraction, scale, rest: value } = leadingFraction(value));
      digitsAfter = length !== value.length;
    }
    if (!digitsBefore && !digitsAfter) throw invalid();
    const unitLength = value.search(/[.0-9]/);
    const unitName = unitLength < 0 ? value : value.slice(0, unitLength);
    if (unitName === "") throw new Error("time: missing unit in duration " + JSON.stringify(original));
    value = value.slice(unitName.length);
    const unit = durationUnits.get(unitName);
    if (unit === undefined) {
      throw new Error("time: unknown unit " + JSON.stringify(unitName) + " in duration " + JSON.stringify(original));
    }
    if (amount > maxDuration / unit) throw invalid();
    amount *= unit;
    if (fraction > 0n) {
      amount += BigInt(Math.trunc(Number(fraction) * (Number(unit) / scale)));
      if (amount > maxDuration) throw invalid();
    }
    // Go adds in uint64, so two segments of exactly 2^63ns wrap around to zero.
    total = BigInt.asUintN(64, total + amount);
    if (total > maxDuration) throw invalid();
  }
  if (!negative && total > maxDuration - 1n) throw invalid();
  return negative ? -total : total;
}

function everySchedule(descriptor: string): CronSchedule {
  let nanoseconds: bigint;
  try {
    nanoseconds = parseGoDuration(descriptor.slice("@every ".length));
  } catch (error) {
    throw new Error("failed to parse duration " + descriptor + ": " + (error as Error).message, { cause: error });
  }
  // Like robfig/cron's Every: at least one second, rounded down to whole seconds.
  const seconds = nanoseconds < 1_000_000_000n ? 1n : nanoseconds / 1_000_000_000n;
  return {
    minute: new Set(), hour: new Set(), dayOfMonth: new Set(), month: new Set(), dayOfWeek: new Set(),
    dayOfMonthWildcard: false, dayOfWeekWildcard: false, everyMilliseconds: Number(seconds) * 1000,
  };
}

export function parseCronSchedule(value: string): CronSchedule {
  if (value.startsWith("@every ")) return everySchedule(value);
  let normalized = value.trim();
  const macro = macros.get(normalized.toUpperCase());
  if (macro !== undefined) normalized = macro;
  if (/^(?:TZ|CRON_TZ)=/i.test(normalized)) {
    throw new Error("time zones must be configured with spec.timeZone");
  }
  const fields = normalized.split(/\s+/);
  if (fields.length !== 5) throw new Error("schedule must contain five cron fields");
  const minute = parseField(fields[0] as string, 0, 59);
  const hour = parseField(fields[1] as string, 0, 23);
  const dayOfMonth = parseField(fields[2] as string, 1, 31);
  const month = parseField(fields[3] as string, 1, 12, monthNames);
  const dayOfWeek = parseField(fields[4] as string, 0, 7, dayNames, true);
  return {
    minute: minute.values,
    hour: hour.values,
    dayOfMonth: dayOfMonth.values,
    month: month.values,
    dayOfWeek: dayOfWeek.values,
    dayOfMonthWildcard: dayOfMonth.wildcard,
    dayOfWeekWildcard: dayOfWeek.wildcard,
  };
}

export function validateTimeZone(value: string): boolean {
  if (value.length === 0 || value.startsWith("/") || value.endsWith("/") || value.includes("//")) return false;
  const components = value.split("/");
  if (components.some((component) => component === "." || component === ".." ||
      component.startsWith("-") || !/^[A-Za-z._+0-9-]{1,14}$/.test(component))) return false;
  try {
    new Intl.DateTimeFormat("en-US", { timeZone: value }).format(0);
    return true;
  } catch {
    return false;
  }
}

interface ZonedMinute {
  year: number;
  month: number;
  day: number;
  hour: number;
  minute: number;
}

function zonedMinute(formatter: Intl.DateTimeFormat, timestamp: number): ZonedMinute {
  const values = new Map(formatter.formatToParts(timestamp).map((part) => [part.type, part.value]));
  return {
    year: Number(values.get("year")),
    month: Number(values.get("month")),
    day: Number(values.get("day")),
    hour: Number(values.get("hour")) % 24,
    minute: Number(values.get("minute")),
  };
}

function sameDate(left: ZonedMinute, right: ZonedMinute): boolean {
  return left.year === right.year && left.month === right.month && left.day === right.day;
}

function dayMatches(schedule: CronSchedule, local: ZonedMinute): boolean {
  if (!schedule.month.has(local.month)) return false;
  const dayOfWeek = new Date(Date.UTC(local.year, local.month - 1, local.day)).getUTCDay();
  const dateMatches = schedule.dayOfMonth.has(local.day);
  const weekdayMatches = schedule.dayOfWeek.has(dayOfWeek);
  if (schedule.dayOfMonthWildcard && schedule.dayOfWeekWildcard) return true;
  if (schedule.dayOfMonthWildcard) return weekdayMatches;
  if (schedule.dayOfWeekWildcard) return dateMatches;
  return dateMatches || weekdayMatches;
}

function hasCalendarDate(schedule: CronSchedule): boolean {
  if (schedule.dayOfMonthWildcard || !schedule.dayOfWeekWildcard) return true;
  for (const month of schedule.month) {
    const maximumDay = month === 2 ? 29 : month === 4 || month === 6 || month === 9 || month === 11 ? 30 : 31;
    if ([...schedule.dayOfMonth].some((day) => day <= maximumDay)) return true;
  }
  return false;
}

function localDateStart(
  year: number,
  month: number,
  day: number,
  timeZone: string,
  formatter: Intl.DateTimeFormat,
): number | undefined {
  const target = Date.UTC(year, month - 1, day, 0, 0);
  let estimate = target;
  for (let attempt = 0; attempt < 5; attempt += 1) {
    const parts = zonedMinute(formatter, estimate);
    const represented = Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour, parts.minute);
    estimate += target - represented;
  }
  const center = Math.floor(estimate / 60_000) * 60_000;
  const centered = zonedMinute(formatter, center);
  if (centered.year === year && centered.month === month && centered.day === day) {
    let start = center;
    for (let offset = 0; offset < 180; offset += 1) {
      const previous = zonedMinute(formatter, start - 60_000);
      if (previous.year !== year || previous.month !== month || previous.day !== day) return start;
      start -= 60_000;
    }
  }
  for (let offset = -180; offset <= 180; offset += 1) {
    const candidate = center + offset * 60_000;
    const parts = zonedMinute(formatter, candidate);
    if (parts.year === year && parts.month === month && parts.day === day) {
      const previous = zonedMinute(formatter, candidate - 60_000);
      if (previous.year !== year || previous.month !== month || previous.day !== day) return candidate;
    }
  }
  // A few historical time zones skipped a complete local calendar day.
  void timeZone;
  return undefined;
}

/** For an `@every` schedule, `anchor` is the time the schedule counts from, such as the last run or creation. */
export function previousCronOccurrence(
  schedule: CronSchedule,
  beforeOrAt: number,
  timeZone: string,
  anchor?: number,
): number | undefined {
  if (schedule.everyMilliseconds !== undefined) {
    if (anchor === undefined) return undefined;
    const start = Math.floor(anchor / 1000) * 1000;
    const steps = Math.floor((beforeOrAt - start) / schedule.everyMilliseconds);
    return steps >= 1 ? start + steps * schedule.everyMilliseconds : undefined;
  }
  const formatter = new Intl.DateTimeFormat("en-US", {
    timeZone,
    calendar: "gregory",
    numberingSystem: "latn",
    hourCycle: "h23",
    year: "numeric",
    month: "numeric",
    day: "numeric",
    hour: "numeric",
    minute: "numeric",
  });
  let cursor = Math.floor(beforeOrAt / 60_000) * 60_000;
  const maximumDays = 146_097;
  for (let scannedDays = 0; scannedDays < maximumDays; scannedDays += 1) {
    const local = zonedMinute(formatter, cursor);
    if (!dayMatches(schedule, local)) {
      const previousDate = new Date(Date.UTC(local.year, local.month - 1, local.day - 1));
      const start = localDateStart(previousDate.getUTCFullYear(), previousDate.getUTCMonth() + 1, previousDate.getUTCDate(), timeZone, formatter);
      const currentDateStart = localDateStart(local.year, local.month, local.day, timeZone, formatter);
      if (start === undefined || currentDateStart === undefined || currentDateStart <= start) {
        cursor -= 24 * 60 * 60_000;
      } else {
        cursor = currentDateStart - 60_000;
      }
      continue;
    }
    const localDay = local;
    while (true) {
      const current = zonedMinute(formatter, cursor);
      if (!sameDate(localDay, current)) break;
      if (dayMatches(schedule, current) && schedule.hour.has(current.hour) && schedule.minute.has(current.minute)) return cursor;
      cursor -= 60_000;
    }
  }
  return undefined;
}

export function nextCronOccurrence(
  schedule: CronSchedule,
  afterExclusive: number,
  timeZone: string,
): number | undefined {
  // robfig/cron's ConstantDelaySchedule drops the sub-second part and adds the delay.
  if (schedule.everyMilliseconds !== undefined) return Math.floor(afterExclusive / 1000) * 1000 + schedule.everyMilliseconds;
  const formatter = new Intl.DateTimeFormat("en-US", {
    timeZone,
    calendar: "gregory",
    numberingSystem: "latn",
    hourCycle: "h23",
    year: "numeric",
    month: "numeric",
    day: "numeric",
    hour: "numeric",
    minute: "numeric",
  });
  if (!hasCalendarDate(schedule)) return undefined;
  let cursor = Math.floor(afterExclusive / 60_000) * 60_000 + 60_000;
  const maximumDays = 146_097;
  for (let scannedDays = 0; scannedDays < maximumDays; scannedDays += 1) {
    const local = zonedMinute(formatter, cursor);
    if (!dayMatches(schedule, local)) {
      const nextDate = new Date(Date.UTC(local.year, local.month - 1, local.day + 1));
      const start = localDateStart(nextDate.getUTCFullYear(), nextDate.getUTCMonth() + 1, nextDate.getUTCDate(), timeZone, formatter);
      if (start === undefined || start <= cursor) {
        cursor += 24 * 60 * 60_000;
      } else {
        cursor = start;
      }
      continue;
    }
    const localDay = local;
    while (true) {
      const current = zonedMinute(formatter, cursor);
      if (!sameDate(localDay, current)) break;
      if (
        dayMatches(schedule, current) &&
        schedule.hour.has(current.hour) &&
        schedule.minute.has(current.minute)
      ) return cursor;
      cursor += 60_000;
    }
  }
  return undefined;
}
