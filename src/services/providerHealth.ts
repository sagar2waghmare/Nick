import type { Env } from "../config/env.ts";

export const PROVIDER_FAILURE_LIMIT = 3;
export const PROVIDER_COOLDOWN_MS = 4 * 60 * 1000;
const HALF_OPEN_LEASE_MS = 12_000;

export interface ProviderHealthRecord {
  providerId: string;
  okCount: number;
  failCount: number;
  consecutiveFails: number;
  emaLatencyMs: number | null;
  emaDeliveredMbps: number | null;
  cooldownUntil: number;
  halfOpenLeaseUntil: number;
  updatedAt: number;
}

const memory = new Map<string, ProviderHealthRecord>();
const mutationQueues = new Map<string, Promise<void>>();
async function serializeProviderMutation<T>(providerId: string, operation: () => Promise<T>): Promise<T> {
  const previous = mutationQueues.get(providerId) ?? Promise.resolve();
  let release!: () => void;
  const current = new Promise<void>(resolve => { release = resolve; });
  const tail = previous.then(() => current);
  mutationQueues.set(providerId, tail);
  await previous;
  try { return await operation(); }
  finally { release(); if (mutationQueues.get(providerId) === tail) mutationQueues.delete(providerId); }
}
const EMPTY = (providerId: string): ProviderHealthRecord => ({ providerId, okCount: 0, failCount: 0, consecutiveFails: 0, emaLatencyMs: null, emaDeliveredMbps: null, cooldownUntil: 0, halfOpenLeaseUntil: 0, updatedAt: 0 });
const key = (id: string) => `provider:v1:${id}`;
function valid(value: unknown, id: string): value is ProviderHealthRecord {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const v = value as Record<string, unknown>;
  return v.providerId === id && ["okCount", "failCount", "consecutiveFails", "cooldownUntil", "halfOpenLeaseUntil", "updatedAt"].every(k => typeof v[k] === "number" && Number.isFinite(v[k])) &&
    (v.emaLatencyMs === null || (typeof v.emaLatencyMs === "number" && Number.isFinite(v.emaLatencyMs))) &&
    (v.emaDeliveredMbps === null || (typeof v.emaDeliveredMbps === "number" && Number.isFinite(v.emaDeliveredMbps)));
}

export async function getProviderHealth(env: Env, providerId: string): Promise<ProviderHealthRecord> {
  const cached = memory.get(providerId);
  const store = env.PROVIDER_HEALTH ?? env.HOST_HEALTH;
  if (!store) return cached ? { ...cached } : EMPTY(providerId);
  try {
    const raw = await store.get(key(providerId), "json");
    const persisted = valid(raw, providerId) ? raw : EMPTY(providerId);
    const result = cached && cached.updatedAt >= persisted.updatedAt ? cached : persisted;
    memory.set(providerId, result);
    return { ...result };
  } catch { return cached ? { ...cached } : EMPTY(providerId); }
}

export async function acquireProviderPermit(env: Env, providerId: string, now = Date.now()): Promise<{ allowed: boolean; halfOpen: boolean; reason?: string }> {
  return serializeProviderMutation(providerId, async () => {
    const record = await getProviderHealth(env, providerId);
    if (record.cooldownUntil > now) return { allowed: false, halfOpen: false, reason: "Provider circuit is open" };
    if (record.consecutiveFails < PROVIDER_FAILURE_LIMIT) return { allowed: true, halfOpen: false };
    if (record.halfOpenLeaseUntil > now) return { allowed: false, halfOpen: false, reason: "Provider half-open probe already in flight" };
    record.halfOpenLeaseUntil = now + HALF_OPEN_LEASE_MS;
    record.updatedAt = now;
    memory.set(providerId, record);
    try { await (env.PROVIDER_HEALTH ?? env.HOST_HEALTH)?.put(key(providerId), JSON.stringify(record), { expirationTtl: 30 * 24 * 60 * 60 }); } catch { /* local breaker remains active */ }
    return { allowed: true, halfOpen: true };
  });
}
export async function releaseProviderPermit(env: Env, providerId: string, now = Date.now()): Promise<void> {
  return serializeProviderMutation(providerId, async () => {
  const record = await getProviderHealth(env, providerId);
  if (!record.halfOpenLeaseUntil) return;
  record.halfOpenLeaseUntil = 0;
  record.updatedAt = now;
  memory.set(providerId, record);
  try { await (env.PROVIDER_HEALTH ?? env.HOST_HEALTH)?.put(key(providerId), JSON.stringify(record), { expirationTtl: 30 * 24 * 60 * 60 }); } catch { /* best effort */ }
  });
}

export async function recordProviderResult(env: Env, providerId: string, ok: boolean, latencyMs?: number, deliveredMbps?: number, now = Date.now()): Promise<ProviderHealthRecord> {
  return serializeProviderMutation(providerId, async () => {
  const previous = await getProviderHealth(env, providerId);
  const next = { ...previous, updatedAt: now, halfOpenLeaseUntil: 0 };
  if (typeof latencyMs === "number" && Number.isFinite(latencyMs) && latencyMs >= 0) next.emaLatencyMs = next.emaLatencyMs === null ? latencyMs : next.emaLatencyMs * 0.8 + latencyMs * 0.2;
  if (typeof deliveredMbps === "number" && Number.isFinite(deliveredMbps) && deliveredMbps > 0) next.emaDeliveredMbps = next.emaDeliveredMbps === null ? deliveredMbps : next.emaDeliveredMbps * 0.8 + deliveredMbps * 0.2;
  if (ok) {
    next.okCount += 1;
    next.consecutiveFails = 0;
    next.cooldownUntil = 0;
  } else {
    next.failCount += 1;
    next.consecutiveFails += 1;
    if (next.consecutiveFails >= PROVIDER_FAILURE_LIMIT) next.cooldownUntil = now + PROVIDER_COOLDOWN_MS;
  }
  memory.set(providerId, next);
  try { await (env.PROVIDER_HEALTH ?? env.HOST_HEALTH)?.put(key(providerId), JSON.stringify(next), { expirationTtl: 30 * 24 * 60 * 60 }); } catch { /* health telemetry is best effort */ }
  return { ...next };
  });
}

export async function recordProviderPerformance(env: Env, providerId: string, latencyMs?: number, deliveredMbps?: number, now = Date.now()): Promise<ProviderHealthRecord> {
  return serializeProviderMutation(providerId, async () => {
  const previous = await getProviderHealth(env, providerId);
  const next = { ...previous, updatedAt: now };
  if (typeof latencyMs === "number" && Number.isFinite(latencyMs) && latencyMs >= 0) next.emaLatencyMs = next.emaLatencyMs === null ? latencyMs : next.emaLatencyMs * 0.8 + latencyMs * 0.2;
  if (typeof deliveredMbps === "number" && Number.isFinite(deliveredMbps) && deliveredMbps > 0) next.emaDeliveredMbps = next.emaDeliveredMbps === null ? deliveredMbps : next.emaDeliveredMbps * 0.8 + deliveredMbps * 0.2;
  memory.set(providerId, next);
  try { await (env.PROVIDER_HEALTH ?? env.HOST_HEALTH)?.put(key(providerId), JSON.stringify(next), { expirationTtl: 30 * 24 * 60 * 60 }); } catch { /* performance telemetry is best effort */ }
  return { ...next };
  });
}

export async function getProviderHealthSummary(env: Env, providerIds: string[], now = Date.now()) {
  const unique = [...new Set(providerIds)].slice(0, 8);
  return Promise.all(unique.map(async providerId => {
    const record = await getProviderHealth(env, providerId);
    return { providerId, state: record.cooldownUntil > now ? "open" as const : record.consecutiveFails >= PROVIDER_FAILURE_LIMIT ? "half-open" as const : "closed" as const,
      okCount: record.okCount, failCount: record.failCount, consecutiveFails: record.consecutiveFails,
      emaLatencyMs: record.emaLatencyMs === null ? null : Math.round(record.emaLatencyMs),
      emaDeliveredMbps: record.emaDeliveredMbps === null ? null : Math.round(record.emaDeliveredMbps * 10) / 10,
      cooldownRemainingMs: Math.max(0, record.cooldownUntil - now) };
  }));
}

export function clearProviderHealthForTests(): void { memory.clear(); mutationQueues.clear(); }
