import { signResolverTarget, verifyResolverSignature } from "./resolver.ts";

const DEFAULT_TTL_SECONDS = 21_600;
const MAX_TTL_SECONDS = 86_400;
const MAX_SETS = 1_000;
interface MirrorSet { urls: string[]; expiresAt: number }
const mirrorSets = new Map<string, MirrorSet>();

function safeMirror(raw: string): boolean {
  try {
    const url = new URL(raw);
    const host = url.hostname.toLowerCase().replace(/\.$/, "");
    const isIpLiteral = host.includes(":") || /^\d{1,3}(?:\.\d{1,3}){3}$/.test(host);
    return url.protocol === "https:" && !url.username && !url.password && !isIpLiteral &&
      host !== "localhost" && !host.endsWith(".localhost") && !host.endsWith(".local");
  } catch { return false; }
}

export async function createMirrorPlayUrl(urls: string[], secret: string, publicBase: string, ttlSeconds = DEFAULT_TTL_SECONDS): Promise<string> {
  const safe = [...new Set(urls.filter(safeMirror))];
  if (!safe.length) throw new Error("No valid mirror URLs");
  const id = crypto.randomUUID().replace(/-/g, "");
  const ttl = Math.min(MAX_TTL_SECONDS, Math.max(300, Math.floor(Number.isFinite(ttlSeconds) ? ttlSeconds : DEFAULT_TTL_SECONDS)));
  const now = Date.now();
  for (const [key, set] of mirrorSets) if (set.expiresAt <= now) mirrorSets.delete(key);
  const expiresAt = now + ttl * 1_000;
  mirrorSets.set(id, { urls: safe, expiresAt });
  while (mirrorSets.size > MAX_SETS) mirrorSets.delete(mirrorSets.keys().next().value!);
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
      return status >= 200 && status < 300 ? target : raw;
    } catch { return null; }
  }
  return null;
}

export async function resolveMirrorPlay(
  id: string, expires: string, signature: string, secret: string,
  fetcher: typeof fetch = fetch, ttlSeconds = DEFAULT_TTL_SECONDS
): Promise<string | null> {
  if (!/^[a-f0-9]{32}$/.test(id) || !/^\d{13}$/.test(expires) || !signature || !secret) return null;
  const expiry = Number(expires);
  const ttl = Math.min(MAX_TTL_SECONDS, Math.max(300, Math.floor(Number.isFinite(ttlSeconds) ? ttlSeconds : DEFAULT_TTL_SECONDS)));
  const now = Date.now();
  if (expiry <= now || expiry > now + ttl * 1_000 + 5_000) return null;
  if (!await verifyResolverSignature(`${id}.${expiry}`, signature, secret)) return null;
  const set = mirrorSets.get(id);
  if (!set || set.expiresAt !== expiry || set.expiresAt <= Date.now()) { mirrorSets.delete(id); return null; }
  for (const url of set.urls) {
    const available = await checkMirror(url, fetcher);
    if (available) return available;
  }
  return null;
}

export function clearMirrorSetsForTests(): void { mirrorSets.clear(); }
