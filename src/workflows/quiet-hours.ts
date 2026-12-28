/**
 * Deterministic fixed-offset quiet-hours calculator.
 *
 * Pure over `(nowMs, utcOffsetMinutes, window)` — zero dependency on host timezone
 * or `Date.now()`, making it 100% reproducible inside Deterministic Simulation Testing.
 */

export interface QuietHoursCheckInput {
  readonly nowMs: number;
  /** `"respect_window"` enforces quiet hours; `"bypass_24x7"` never defers (e.g. operator alerts). */
  readonly audience: "respect_window" | "bypass_24x7";
  /** Fixed UTC offset in minutes (e.g. `0` for UTC, `180` for UTC+3, `-300` for UTC-5). Default: `0`. */
  readonly utcOffsetMinutes?: number;
  /** Local hour [0..23] when quiet hours begin (default: 22). */
  readonly quietStartHour?: number;
  /** Local hour [0..23] when quiet hours end (default: 9). */
  readonly quietEndHour?: number;
  /** Preferred local release time `"HH:MM"` outside the quiet window (default: `"09:00"`). */
  readonly releaseTimeHHMM?: string;
}

export interface QuietHoursDecision {
  readonly inQuietHours: boolean;
  readonly localHour: number;
  readonly localMinute: number;
  readonly deferUntilMs: number | null;
  readonly deferUntilIso: string | null;
}

export function getOffsetDateParts(
  nowMs: number,
  utcOffsetMinutes = 0,
): {
  year: number;
  month: number;
  day: number;
  hour: number;
  minute: number;
  second: number;
} {
  const offsetMs = Math.trunc(utcOffsetMinutes) * 60_000;
  const d = new Date(nowMs + offsetMs);
  return {
    year: d.getUTCFullYear(),
    month: d.getUTCMonth(),
    day: d.getUTCDate(),
    hour: d.getUTCHours(),
    minute: d.getUTCMinutes(),
    second: d.getUTCSeconds(),
  };
}

export function isHourInQuietWindow(hour: number, startHour: number, endHour: number): boolean {
  const h = ((Math.trunc(hour) % 24) + 24) % 24;
  const s = ((Math.trunc(startHour) % 24) + 24) % 24;
  const e = ((Math.trunc(endHour) % 24) + 24) % 24;
  if (s === e) return false;
  if (s > e) {
    // Wraps midnight (e.g. 22:00 -> 09:00)
    return h >= s || h < e;
  }
  return h >= s && h < e;
}

export function parseReleaseHHMM(hhmm: string | undefined): { hour: number; minute: number } {
  const raw = String(hhmm ?? "09:00").trim();
  const m = raw.match(/^(\d{1,2}):(\d{2})$/);
  if (!m) return { hour: 9, minute: 0 };
  const hour = Number(m[1]);
  const minute = Number(m[2]);
  if (
    !Number.isInteger(hour) ||
    !Number.isInteger(minute) ||
    hour < 0 ||
    hour > 23 ||
    minute < 0 ||
    minute > 59
  ) {
    return { hour: 9, minute: 0 };
  }
  return { hour, minute };
}

/**
 * Evaluates whether `nowMs` falls in quiet hours for the target offset and computes
 * the exact strictly-future UTC timestamp of the next legal release slot.
 */
export function evaluateQuietHours(input: QuietHoursCheckInput): QuietHoursDecision {
  const offsetMin = input.utcOffsetMinutes ?? 0;
  const offsetMs = Math.trunc(offsetMin) * 60_000;
  const parts = getOffsetDateParts(input.nowMs, offsetMin);

  if (input.audience === "bypass_24x7") {
    return {
      inQuietHours: false,
      localHour: parts.hour,
      localMinute: parts.minute,
      deferUntilMs: null,
      deferUntilIso: null,
    };
  }

  const startHour = ((Math.trunc(input.quietStartHour ?? 22) % 24) + 24) % 24;
  const endHour = ((Math.trunc(input.quietEndHour ?? 9) % 24) + 24) % 24;
  const inQuiet = isHourInQuietWindow(parts.hour, startHour, endHour);
  if (!inQuiet) {
    return {
      inQuietHours: false,
      localHour: parts.hour,
      localMinute: parts.minute,
      deferUntilMs: null,
      deferUntilIso: null,
    };
  }

  const release = parseReleaseHHMM(input.releaseTimeHHMM);
  const safeHour = isHourInQuietWindow(release.hour, startHour, endHour) ? endHour : release.hour;
  const safeMinute = isHourInQuietWindow(release.hour, startHour, endHour) ? 0 : release.minute;

  // If the quiet window wraps midnight and we are in the evening segment (>= startHour),
  // the release time falls on the next local calendar day.
  const dayShift = startHour > endHour && parts.hour >= startHour ? 1 : 0;
  let targetUtcMs =
    Date.UTC(parts.year, parts.month, parts.day + dayShift, safeHour, safeMinute, 0, 0) - offsetMs;

  // Guarantee strict forward progress (never schedule in the past or at the exact current ms).
  if (targetUtcMs <= input.nowMs) {
    targetUtcMs += 24 * 60 * 60 * 1000;
  }

  return {
    inQuietHours: true,
    localHour: parts.hour,
    localMinute: parts.minute,
    deferUntilMs: targetUtcMs,
    deferUntilIso: new Date(targetUtcMs).toISOString(),
  };
}
