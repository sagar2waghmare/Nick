import type { PersistentKvLike } from "../config/env.ts";
import { signResolverTarget, verifyResolverSignature } from "./resolver.ts";

const DEFAULT_TTL_SECONDS = 21_600;
const MAX_TTL_SECONDS = 86_400;
const MAX_SETS = 1_000;
const MIRROR_KEY_PREFIX = "mirror:v1:";
const MIRROR_INDEX_KEY = "mirror:v1:index";
interface MirrorSet {
  id: string;
  urls: string[];
  createdAt: number;
  expiresAt: number;
  lastUsedAt: number;
  failureTimestamps: Record<string, number>;
}
interface MirrorIndexEntry { id: string; createdAt: number; expiresAt: number; }
const mirrorSets = new Map<string, MirrorSet>();
let persistenceQueue: Promise<void> = Promise.resolve();

function safeMirror(raw: string): boolean {
  try {
    const url = new URL(raw);
    const host = url.hostname.toLowerCase().replace(/\.$/, "");
    const isIpLiteral = host.includes(":") || /^\d{1,3}(?:\.\d{1,3}){3}$/.test(host);
    return url.protocol === "https:" && !url.username && !url.password && !isIpLiteral &&
      host !== "localhost" && !host.endsWith(".localhost") && !host.endsWith(".local");
  } catch { return false; }
}

function validMirrorSet(value: unknown, id: string): value is MirrorSet {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const set = value as Partial<MirrorSet>;
  return set.id === id && Array.isArray(set.urls) && set.urls.length > 0 && set.urls.every(x => typeof x === "string" && safeMirror(x)) &&
    typeof set.createdAt === "number" && typeof set.expiresAt === "number" && typeof set.lastUsedAt === "number" &&
    !!set.failureTimestamps && typeof set.failureTimestamps === "object" && !Array.isArray(set.failureTimestamps);
}

async function persistSet(set: MirrorSet, store?: PersistentKvLike): Promise<void> {
  const now = Date.now();
  for (const [key, value] of mirrorSets) if (value.expiresAt <= now) mirrorSets.delete(key);
  mirrorSets.set(set.id, set);
  while (mirrorSets.size > MAX_SETS) {
    const oldest = [...mirrorSets.values()].sort((a, b) => a.createdAt - b.createdAt)[0];
    if (!oldest) break;
    mirrorSets.delete(oldest.id);
  }
  if (!store) return;
  persistenceQueue = persistenceQueue.catch(() => {}).then(async () => {
    const now = Date.now();
    const rawIndex = await store.get(MIRROR_INDEX_KEY, "json").catch(() => null);
    const index: MirrorIndexEntry[] = Array.isArray(rawIndex)
      ? rawIndex.filter((x): x is MirrorIndexEntry => !!x && typeof x === "object" && typeof (x as MirrorIndexEntry).id === "string" && typeof (x as MirrorIndexEntry).expiresAt === "number" && typeof (x as MirrorIndexEntry).createdAt === "number")
      : [];
    const live = index.filter(x => x.expiresAt > now && x.id !== set.id);
    live.push({ id: set.id, createdAt: set.createdAt, expiresAt: set.expiresAt });
    live.sort((a, b) => a.createdAt - b.createdAt);
    while (live.length > MAX_SETS) {
      const evicted = live.shift()!;
      mirrorSets.delete(evicted.id);
      await store.delete?.(MIRROR_KEY_PREFIX + evicted.id);
    }
    const indexTtl = Math.max(60, Math.ceil((Math.max(...live.map(x => x.expiresAt), now + 60_000) - now) / 1000));
    await store.put(MIRROR_KEY_PREFIX + set.id, JSON.stringify(set), { expirationTtl: Math.max(1, Math.ceil((set.expiresAt - now) / 1000)) });
    await store.put(MIRROR_INDEX_KEY, JSON.stringify(live), { expirationTtl: Math.min(MAX_TTL_SECONDS, indexTtl) });
    await store.flush?.();
  });
  await persistenceQueue;
}

async function loadSet(id: string, store?: PersistentKvLike): Promise<MirrorSet | null> {
  const cached = mirrorSets.get(id);
  if (cached) return cached;
  if (!store) return null;
  try {
    const raw = await store.get(MIRROR_KEY_PREFIX + id, "json");
    if (!validMirrorSet(raw, id) || raw.expiresAt <= Date.now()) return null;
    mirrorSets.set(id, raw);
    return raw;
  } catch { return null; }
}

export async function createMirrorPlayUrl(
  urls: string[], secret: string, publicBase: string, ttlSeconds = DEFAULT_TTL_SECONDS,
  store?: PersistentKvLike
): Promise<string> {
  const safe = [...new Set(urls.filter(safeMirror))];
  if (!safe.length) throw new Error("No valid mirror URLs");
  const id = crypto.randomUUID().replace(/-/g, "");
  const ttl = Math.min(MAX_TTL_SECONDS, Math.max(300, Math.floor(Number.isFinite(ttlSeconds) ? ttlSeconds : DEFAULT_TTL_SECONDS)));
  const now = Date.now();
  const expiresAt = now + ttl * 1_000;
  const set: MirrorSet = { id, urls: safe, createdAt: now, expiresAt, lastUsedAt: now, failureTimestamps: {} };
  await persistSet(set, store);
  const signature = await signResolverTarget(`${id}.${expiresAt}`, secret);
  const base = new URL(publicBase);
  const path = base.pathname.replace(/\/+$/, "");
  const result = new URL(`${path}/play/${id}`, base.origin);
  result.searchParams.set("e", String(expiresAt));
  result.searchParams.set("s", signature);
  return result.toString();
}

async function checkMirror(raw: string, fetcher: typeof fetch): Promise<string | null> {
  let target = raw;
  for (let hop = 0; hop <= 2; hop += 1) {
    if (!safeMirror(target)) return null;
    try {
      const response = await fetcher(target, {
        method: "GET",
        headers: { Range: "bytes=0-0", "Accept-Encoding": "identity" },
        redirect: "manual",
        signal: AbortSignal.timeout(1200)
      });
      const status = response.status;
      const location = response.headers.get("location");
      await response.body?.cancel().catch(() => {});
      if ([403, 404, 429].includes(status) || status >= 500) return null;
      if (status >= 300 && status < 400 && location && hop < 2) {
        target = new URL(location, target).toString();
        continue;
      }
      return status >= 200 && status < 300 ? target : null;
    } catch { return null; }
  }
  return null;
}

export async function resolveMirrorPlay(
  id: string, expires: string, signature: string, secret: string,
  fetcher: typeof fetch = fetch, ttlSeconds = DEFAULT_TTL_SECONDS,
  store?: PersistentKvLike
): Promise<string | null> {
  if (!/^[a-f0-9]{32}$/.test(id) || !/^\d{13}$/.test(expires) || !signature || !secret) return null;
  const expiry = Number(expires);
  const ttl = Math.min(MAX_TTL_SECONDS, Math.max(300, Math.floor(Number.isFinite(ttlSeconds) ? ttlSeconds : DEFAULT_TTL_SECONDS)));
  const now = Date.now();
  if (expiry <= now || expiry > now + ttl * 1_000 + 5_000) return null;
  if (!await verifyResolverSignature(`${id}.${expiry}`, signature, secret)) return null;
  const set = await loadSet(id, store);
  if (!set || set.expiresAt !== expiry || set.expiresAt <= Date.now()) { mirrorSets.delete(id); return null; }
  for (const url of set.urls) {
    const available = await checkMirror(url, fetcher);
    if (available) {
      set.lastUsedAt = Date.now();
      await persistSet(set, store);
      return available;
    }
    set.failureTimestamps[url] = Date.now();
  }
  set.lastUsedAt = Date.now();
  await persistSet(set, store);
  return null;
}

export function clearMirrorSetsForTests(): void { mirrorSets.clear(); persistenceQueue = Promise.resolve(); }
