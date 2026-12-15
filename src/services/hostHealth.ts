import type { Env } from "../config/env.ts";
import type { HostHealthRecord, ProbeOutcome } from "../domain/types.ts";

export const HOST_COOLDOWN_MS = 180_000;
export const HOST_WRITE_THROTTLE_MS = 600_000;
export const CONSECUTIVE_FAILURE_LIMIT = 3;

const recentFailureStreak = new Map<string, number>();
const recentHosts = new Map<string, HostHealthRecord>();

const EMPTY: HostHealthRecord = {
  okCount: 0, failCount: 0, consecutiveFails: 0,
  emaTtfbMs: null, emaSpeedMbps: null, cooldownUntil: 0, updatedAt: 0
};

function key(host: string): string { return `host:${host.trim().toLowerCase()}`; }

function valid(value: unknown): value is HostHealthRecord {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const v = value as Record<string, unknown>;
  return ["okCount", "failCount", "consecutiveFails", "cooldownUntil", "updatedAt"]
    .every(k => typeof v[k] === "number" && Number.isFinite(v[k])) &&
    (v.emaTtfbMs === null || (typeof v.emaTtfbMs === "number" && Number.isFinite(v.emaTtfbMs))) &&
    (v.emaSpeedMbps === undefined || v.emaSpeedMbps === null ||
      (typeof v.emaSpeedMbps === "number" && Number.isFinite(v.emaSpeedMbps)));
}

export async function getHostHealth(env: Env, hostname: string): Promise<HostHealthRecord> {
  if (!hostname.trim()) return { ...EMPTY };
  if (!env.HOST_HEALTH) return { ...EMPTY };
  try {
    const value: unknown = await env.HOST_HEALTH.get(key(hostname), "json");
    if (!valid(value)) return { ...EMPTY };
    const memory = recentHosts.get(hostname.trim().toLowerCase());
    const persisted = { ...EMPTY, ...value };
    const result = memory && memory.updatedAt > persisted.updatedAt ? { ...memory } : persisted;
    recentHosts.set(hostname.trim().toLowerCase(), result);
    return result;
  } catch { return { ...EMPTY }; }
}

export async function recordHostProbe(
  env: Env, hostname: string, outcome: ProbeOutcome, ttfbMs?: number,
  now = Date.now(), speedMbps?: number
): Promise<HostHealthRecord> {
  if (!hostname.trim()) return { ...EMPTY };
  const hostKey = key(hostname);
  const previous = await getHostHealth(env, hostname);
  if (env.HOST_HEALTH && previous.updatedAt === 0) recentFailureStreak.delete(hostKey);
  const wasInCooldown = previous.cooldownUntil > now;
  const expiredCooldown = previous.cooldownUntil > 0 && !wasInCooldown;
  if (outcome === "UNKNOWN") return previous;

  const next: HostHealthRecord = { ...previous, cooldownUntil: expiredCooldown ? 0 : previous.cooldownUntil };
  if (outcome === "PASS") {
    recentFailureStreak.delete(hostKey);
    next.okCount += 1;
    next.consecutiveFails = 0;
    if (typeof ttfbMs === "number" && Number.isFinite(ttfbMs)) {
      next.emaTtfbMs = previous.emaTtfbMs === null ? ttfbMs : previous.emaTtfbMs * 0.8 + ttfbMs * 0.2;
    }
    if (typeof speedMbps === "number" && Number.isFinite(speedMbps) && speedMbps > 0) {
      next.emaSpeedMbps = previous.emaSpeedMbps == null ? speedMbps : previous.emaSpeedMbps * 0.8 + speedMbps * 0.2;
    }
  } else {
    next.failCount += 1;
    const streak = Math.max(previous.consecutiveFails, recentFailureStreak.get(hostKey) ?? 0) + 1;
    recentFailureStreak.set(hostKey, streak);
    next.consecutiveFails = streak;
    if (!wasInCooldown && next.consecutiveFails >= CONSECUTIVE_FAILURE_LIMIT) next.cooldownUntil = now + HOST_COOLDOWN_MS;
  }

  const entered = !wasInCooldown && next.cooldownUntil > now;
  const exited = expiredCooldown && next.cooldownUntil === 0;
  const shouldWrite = entered || exited || previous.updatedAt === 0 || now - previous.updatedAt >= HOST_WRITE_THROTTLE_MS;
  next.updatedAt = now;
  recentHosts.set(hostname.trim().toLowerCase(), next);
  while (recentHosts.size > 64) recentHosts.delete(recentHosts.keys().next().value!);
  if (env.HOST_HEALTH && shouldWrite) {
    try { await env.HOST_HEALTH.put(key(hostname), JSON.stringify(next)); }
    catch { /* health persistence is best effort */ }
  }
  return next;
}

/** Redacted summary deliberately omits hostnames, URLs, paths and credentials. */
export function getHostHealthSummary(now = Date.now()): Array<{
  host: string; state: "healthy" | "cooldown"; avgTtfbMs: number | null;
  avgSpeedMbps: number | null; consecutiveFailures: number; cooldownRemainingMs: number;
}> {
  return [...recentHosts.values()].slice(-12).map((record, index) => ({
    host: `host-${index + 1}`,
    state: record.cooldownUntil > now ? "cooldown" : "healthy",
    avgTtfbMs: record.emaTtfbMs === null ? null : Math.round(record.emaTtfbMs),
    avgSpeedMbps: record.emaSpeedMbps == null ? null : Math.round(record.emaSpeedMbps * 10) / 10,
    consecutiveFailures: record.consecutiveFails,
    cooldownRemainingMs: Math.max(0, record.cooldownUntil - now)
  }));
}
