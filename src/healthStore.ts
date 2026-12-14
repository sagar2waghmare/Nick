import type { Env, HostHealthRecord, ProbeOutcome } from "./types";

export const HOST_COOLDOWN_MS = 900_000;
export const HOST_WRITE_THROTTLE_MS = 600_000;
export const CONSECUTIVE_FAILURE_LIMIT = 3;

const recentFailureStreak = new Map<string, number>();

const EMPTY: HostHealthRecord = {
  okCount: 0,
  failCount: 0,
  consecutiveFails: 0,
  emaTtfbMs: null,
  cooldownUntil: 0,
  updatedAt: 0
};

function key(host: string): string {
  return `host:${host.trim().toLowerCase()}`;
}

function valid(value: unknown): value is HostHealthRecord {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const v = value as Record<string, unknown>;
  return ["okCount", "failCount", "consecutiveFails", "cooldownUntil", "updatedAt"]
    .every(k => typeof v[k] === "number" && Number.isFinite(v[k])) &&
    (v.emaTtfbMs === null ||
      (typeof v.emaTtfbMs === "number" && Number.isFinite(v.emaTtfbMs)));
}

export async function getHostHealth(env: Env, hostname: string): Promise<HostHealthRecord> {
  if (!env.HOST_HEALTH || !hostname.trim()) return { ...EMPTY };
  try {
    const value: unknown = await env.HOST_HEALTH.get(key(hostname), "json");
    return valid(value) ? { ...value } : { ...EMPTY };
  } catch {
    return { ...EMPTY };
  }
}

export async function isHostInCooldown(
  env: Env,
  hostname: string,
  now = Date.now()
): Promise<boolean> {
  return (await getHostHealth(env, hostname)).cooldownUntil > now;
}

export async function recordHostProbe(
  env: Env,
  hostname: string,
  outcome: ProbeOutcome,
  ttfbMs?: number,
  now = Date.now()
): Promise<HostHealthRecord> {
  if (!hostname.trim()) return { ...EMPTY };
  const hostKey = key(hostname);
  const previous = await getHostHealth(env, hostname);
  const wasInCooldown = previous.cooldownUntil > now;
  const expiredCooldown = previous.cooldownUntil > 0 && !wasInCooldown;

  if (outcome === "UNKNOWN") return previous;

  const next: HostHealthRecord = {
    ...previous,
    cooldownUntil: expiredCooldown ? 0 : previous.cooldownUntil
  };

  if (outcome === "PASS") {
    recentFailureStreak.delete(hostKey);
    next.okCount += 1;
    next.consecutiveFails = 0;
    if (typeof ttfbMs === "number" && Number.isFinite(ttfbMs)) {
      next.emaTtfbMs = previous.emaTtfbMs === null
        ? ttfbMs
        : previous.emaTtfbMs * 0.8 + ttfbMs * 0.2;
    }
  } else {
    next.failCount += 1;
    const streak = Math.max(previous.consecutiveFails, recentFailureStreak.get(hostKey) ?? 0) + 1;
    recentFailureStreak.set(hostKey, streak);
    next.consecutiveFails = streak;
    if (!wasInCooldown && next.consecutiveFails >= CONSECUTIVE_FAILURE_LIMIT) {
      next.cooldownUntil = now + HOST_COOLDOWN_MS;
    }
  }

  const entered = !wasInCooldown && next.cooldownUntil > now;
  const exited = expiredCooldown && next.cooldownUntil === 0;
  const transition = entered || exited;
  const shouldWrite = transition || previous.updatedAt === 0 ||
    now - previous.updatedAt >= HOST_WRITE_THROTTLE_MS;

  if (!env.HOST_HEALTH || !shouldWrite) return next;

  next.updatedAt = now;
  try {
    await env.HOST_HEALTH.put(key(hostname), JSON.stringify(next));
  } catch {
    // KV outages are non-fatal to stream playback.
  }
  return next;
}
