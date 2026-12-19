// Display formatting. Money arrives as integer micro-dollars (exact); it's
// only turned into a float for display.

const integer = new Intl.NumberFormat("en-US");

export function formatInt(n: number) {
  return integer.format(n);
}

/** `$0.000417`, `$1.23`, `$1,234.56`. Small amounts keep 3 significant digits. */
export function formatUsd(micros: number) {
  const usd = micros / 1_000_000;
  if (usd === 0) return "$0";
  if (usd < 0.01) return `$${Number(usd.toPrecision(3))}`;
  return usd.toLocaleString("en-US", { style: "currency", currency: "USD", maximumFractionDigits: 2 });
}

/** A per-million-token price: `$3 / MTok`. */
export function formatPrice(microsPerMTok: number) {
  const usd = microsPerMTok / 1_000_000;
  return usd === 0 ? "free" : `$${Number(usd.toFixed(4))} / MTok`;
}

/**
 * An error kind for people: `rate_limited` -> "rate limited". A dead-lettered
 * task is one whose every attempt was lost (crashed or hung Workers).
 */
const ERROR_KINDS: Record<string, string> = {
  dead_lettered: "gave up after 3 attempts",
  refused: "model declined",
  no_answer: "ran out of tokens before answering",
};

export function errorKindLabel(kind: string) {
  return ERROR_KINDS[kind] ?? kind.replaceAll("_", " ");
}

export function formatPercent(ratio: number | null | undefined, digits = 1) {
  if (ratio === null || ratio === undefined) return "—";
  return `${Number((ratio * 100).toFixed(digits))}%`;
}

export function formatMs(ms: number | null | undefined) {
  if (ms === null || ms === undefined) return "—";
  return ms < 1000 ? `${ms} ms` : `${Number((ms / 1000).toFixed(2))} s`;
}

/** `45s`, `3m 05s`, `2h 10m`. */
export function formatDuration(seconds: number) {
  if (seconds < 0.5) return "<1s";
  const s = Math.round(seconds);
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ${String(s % 60).padStart(2, "0")}s`;
  return `${Math.floor(m / 60)}h ${m % 60}m`;
}

/** Round axis ticks from 0 past `max`, about `count` of them, on 1/2/2.5/5 steps: 0, 100, 200, 300, 400. */
export function niceTicks(max: number, count = 4): number[] {
  if (!(max > 0)) return [0];
  const raw = max / count;
  const pow = 10 ** Math.floor(Math.log10(raw));
  const step = ([1, 2, 2.5, 5, 10].find((m) => m * pow >= raw) ?? 10) * pow;
  return Array.from({ length: Math.ceil(max / step) + 1 }, (_, i) => i * step);
}

const relative = new Intl.RelativeTimeFormat("en", { numeric: "auto" });

/** `3 minutes ago`; dates older than a week as a date. */
export function formatRelative(iso: string, now = Date.now()) {
  const seconds = (new Date(iso).getTime() - now) / 1000;
  const abs = Math.abs(seconds);
  if (abs < 45) return "just now";
  if (abs < 3600) return relative.format(Math.round(seconds / 60), "minute");
  if (abs < 86400) return relative.format(Math.round(seconds / 3600), "hour");
  if (abs < 7 * 86400) return relative.format(Math.round(seconds / 86400), "day");
  return formatDate(iso);
}

export function formatDate(iso: string) {
  return new Date(iso).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });
}

export function formatBytes(n: number) {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / 1024 / 1024).toFixed(1)} MB`;
}

/** Run time from start to finish (or to now, while running). */
export function elapsed(startIso: string | null, endIso: string | null, now = Date.now()) {
  if (!startIso) return null;
  const end = endIso ? new Date(endIso).getTime() : now;
  return (end - new Date(startIso).getTime()) / 1000;
}
