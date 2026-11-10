export interface MarketClosure {
  start: number;
  end: number;
  reason: string;
}

export interface MarketSession {
  closed: boolean;
  reason: string;
  nextOpenAt: number | null;
}

const TIME_ZONE = "America/New_York";
const INVALID_CLOSURES = "Invalid SOLARIS_MARKET_CLOSURES";
const formatter = new Intl.DateTimeFormat("en-US", {
  timeZone: TIME_ZONE,
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
  hourCycle: "h23",
});

function partsAt(timestamp: number): Record<string, number> {
  return Object.fromEntries(formatter.formatToParts(timestamp).map(({ type, value }) => [type, Number(value)]));
}

function localDate(timestamp: number): { year: number; month: number; day: number } {
  const parts = partsAt(timestamp);
  return { year: parts.year!, month: parts.month!, day: parts.day! };
}

function addDays(date: { year: number; month: number; day: number }, days: number) {
  const shifted = new Date(Date.UTC(date.year, date.month - 1, date.day + days));
  return { year: shifted.getUTCFullYear(), month: shifted.getUTCMonth() + 1, day: shifted.getUTCDate() };
}

function newYorkTime(date: { year: number; month: number; day: number }, hour: number, minute: number): number {
  const target = Date.UTC(date.year, date.month - 1, date.day, hour, minute);
  let result = target;
  for (let i = 0; i < 3; i++) {
    const parts = partsAt(result);
    const represented = Date.UTC(parts.year!, parts.month! - 1, parts.day!, parts.hour!, parts.minute!, parts.second!);
    result += target - represented;
  }
  return result;
}

function weekendContaining(timestamp: number): { start: number; end: number } | null {
  const date = localDate(timestamp);
  const weekday = new Date(Date.UTC(date.year, date.month - 1, date.day)).getUTCDay();
  const friday = addDays(date, (5 - weekday + 7) % 7);
  const start = newYorkTime(friday, 17, 0);
  const sunday = addDays(friday, 2);
  const end = newYorkTime(sunday, 17, 5);
  if (timestamp >= start && timestamp < end) return { start, end };
  const previousFriday = addDays(friday, -7);
  const previousStart = newYorkTime(previousFriday, 17, 0);
  if (timestamp >= previousStart && timestamp < start) {
    const previousSunday = addDays(previousFriday, 2);
    const previousEnd = newYorkTime(previousSunday, 17, 5);
    if (timestamp < previousEnd) return { start: previousStart, end: previousEnd };
  }
  return null;
}

function nextWeekend(timestamp: number): { start: number; end: number } {
  const date = localDate(timestamp);
  const weekday = new Date(Date.UTC(date.year, date.month - 1, date.day)).getUTCDay();
  let friday = addDays(date, (5 - weekday + 7) % 7);
  let start = newYorkTime(friday, 17, 0);
  if (start <= timestamp) {
    friday = addDays(friday, 7);
    start = newYorkTime(friday, 17, 0);
  }
  return { start, end: newYorkTime(addDays(friday, 2), 17, 5) };
}

function closureAt(timestamp: number, closures: MarketClosure[]): MarketClosure | undefined {
  return closures.find(({ start, end }) => timestamp >= start && timestamp < end);
}

export function marketSession(at: number, closures: MarketClosure[] = []): MarketSession {
  const weekend = weekendContaining(at);
  const extra = closureAt(at, closures);
  if (!weekend && !extra) return { closed: false, reason: "全球交易周内", nextOpenAt: null };

  let end = Math.max(weekend?.end ?? -Infinity, extra?.end ?? -Infinity);
  let changed = true;
  while (changed) {
    changed = false;
    const next = weekendContaining(end) ?? nextWeekend(end);
    if (next.start <= end) {
      end = Math.max(end, next.end);
      changed = true;
    }
    for (const closure of closures) {
      if (closure.start <= end && closure.end > end) {
        end = closure.end;
        changed = true;
      }
    }
  }

  return {
    closed: true,
    reason: extra?.reason ?? "全球周末休市",
    nextOpenAt: end,
  };
}

export function crossedMarketClosure(from: number, to: number, closures: MarketClosure[] = []): boolean {
  if (from > to) return true;
  if (weekendContaining(from) || closureAt(from, closures) || weekendContaining(to) || closureAt(to, closures)) return true;
  if (closures.some(({ start, end }) => start <= to && end > from)) return true;

  // The longest uninterrupted global open stretch is shorter than five days.
  if (to - from >= 5 * 24 * 60 * 60_000) return true;
  let weekend = nextWeekend(from - 1);
  while (weekend.start <= to) {
    if (weekend.end > from) return true;
    weekend = nextWeekend(weekend.start + 1);
  }
  return false;
}

export function parseMarketClosures(text: string | undefined): MarketClosure[] {
  if (text === undefined || text === "") return [];
  try {
    const value: unknown = JSON.parse(text);
    if (!Array.isArray(value) || value.length > 100) throw new Error();
    return value.map((entry): MarketClosure => {
      if (entry === null || typeof entry !== "object") throw new Error();
      const { start, end, reason } = entry as Record<string, unknown>;
      const isoWithZone = /^(\d{4})-(\d\d)-(\d\d)T\d\d:\d\d(?::\d\d(?:\.\d+)?)?(?:Z|[+-]\d\d:\d\d)$/i;
      const validTimestamp = (value: unknown): value is string => {
        if (typeof value !== "string") return false;
        const match = isoWithZone.exec(value);
        if (!match) return false;
        const [, year, month, day] = match;
        const date = new Date(Date.UTC(Number(year), Number(month) - 1, Number(day)));
        return date.getUTCFullYear() === Number(year) && date.getUTCMonth() + 1 === Number(month) && date.getUTCDate() === Number(day);
      };
      if (!validTimestamp(start) || !validTimestamp(end) || typeof reason !== "string" || !reason.trim() || reason.trim().length > 200) throw new Error();
      const startAt = Date.parse(start);
      const endAt = Date.parse(end);
      if (!Number.isFinite(startAt) || !Number.isFinite(endAt) || endAt <= startAt) throw new Error();
      return { start: startAt, end: endAt, reason: reason.trim() };
    });
  } catch {
    throw new Error(INVALID_CLOSURES);
  }
}
