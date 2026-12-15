import { runWithConcurrency } from "../infra/concurrency.ts";
import { getHostHealth, recordHostProbe } from "./hostHealth.ts";
import { INITIAL_PROBE_RANGE_BYTES, MAX_CONCURRENT_PROBES, MAX_PROBES_PER_REQUEST, PROBE_TIMEOUT_MS, SECONDARY_PROBE_OFFSET, SECONDARY_PROBE_RANGE_BYTES, SECONDARY_PROBE_TIMEOUT_MS } from "../config/constants.ts";
import type { Env } from "../config/env.ts";
import type { NormalizedStream, ProbeResult } from "../domain/types.ts";

const MAX_RANGE_BYTES = SECONDARY_PROBE_RANGE_BYTES;
const INITIAL_RANGE_BYTES = INITIAL_PROBE_RANGE_BYTES;
const DEFAULT_PROBE_CACHE_TTL_SECONDS = 15 * 60;
const MAX_REDIRECT_HOPS = 2;
const PROBE_CACHE_NAMESPACE = "v3:";
const BLOCKED_HEADERS = new Set([
  "host", "connection", "content-length", "transfer-encoding",
  "range", "accept-encoding", "upgrade", "proxy-authorization",
  "proxy-connection", "te", "trailer"
]);

function hostnameOf(item: NormalizedStream): string | null {
  if (!item.stream.url) return null;
  try {
    const url = new URL(item.stream.url);
    return url.protocol === "http:" || url.protocol === "https:"
      ? url.hostname.toLowerCase()
      : null;
  } catch {
    return null;
  }
}

function requestHeaders(item: NormalizedStream): Headers {
  const headers = new Headers();
  const supplied = item.stream.behaviorHints?.proxyHeaders?.request;
  let count = 0;

  if (supplied && typeof supplied === "object") {
    for (const [rawName, value] of Object.entries(supplied)) {
      const name = rawName.trim().toLowerCase();
      if (
        count >= 32 || !name || BLOCKED_HEADERS.has(name) ||
        typeof value !== "string" || value.length > 4096
      ) continue;
      try {
        headers.set(name, value);
        count += 1;
      } catch {
        // Ignore invalid header names or values.
      }
    }
  }

  if (!headers.has("user-agent")) headers.set("User-Agent", "Mozilla/5.0 StreamOptimizer/0.4");
  headers.set("Range", `bytes=0-${INITIAL_RANGE_BYTES - 1}`);
  headers.set("Accept", "*/*");
  headers.set("Accept-Encoding", "identity");
  return headers;
}

function qualityOf(item: NormalizedStream): "2160p" | "1080p" | "720p" | "other" {
  const text = [item.stream.title, item.stream.behaviorHints?.filename, item.stream.description,
    item.stream.name, item.stream.resolution, item.stream.quality].filter((v): v is string => typeof v === "string").join(" ");
  const match = text.match(/\b(2160|1080|720)p\b/i)?.[1];
  if (match === "2160") return "2160p";
  if (match === "1080") return "1080p";
  if (match === "720") return "720p";
  return /\b(?:4k|uhd)\b/i.test(text) ? "2160p" : "other";
}

function selectProbeCandidates<T extends { item: NormalizedStream }>(candidates: T[], limit: number): T[] {
  const selected: T[] = [];
  const selectedSet = new Set<T>();
  const tiers = ["2160p", "1080p", "720p"] as const;
  // Reserve one slot for each available tier before filling the remaining budget.
  for (const tier of tiers) {
    const candidate = candidates.find(x => qualityOf(x.item) === tier && x.item.sourceKind === "direct");
    if (candidate && selected.length < limit) { selected.push(candidate); selectedSet.add(candidate); }
  }
  // Round-robin remaining candidates by tier so dense 4K results cannot starve HD tiers.
  const queues = tiers.map(tier => candidates.filter(x => qualityOf(x.item) === tier && !selectedSet.has(x)));
  const other = candidates.filter(x => qualityOf(x.item) === "other" && !selectedSet.has(x));
  while (selected.length < limit) {
    let added = false;
    for (const queue of [...queues, other]) {
      const next = queue.shift();
      if (next) { selected.push(next); added = true; if (selected.length >= limit) break; }
    }
    if (!added) break;
  }
  return selected;
}

function isVideoExtension(value: string): boolean {
  try { return /\.(?:mkv|mp4|m4v|mov|webm|avi|ts|m2ts|mpg|mpeg|flv|ogv|3gp)(?:$|\?)/i.test(new URL(value).pathname); }
  catch { return false; }
}

function hasMediaMagic(bytes: Uint8Array): boolean {
  if (bytes.length >= 4 && bytes[0] === 0x1a && bytes[1] === 0x45 && bytes[2] === 0xdf && bytes[3] === 0xa3) return true;
  if (bytes.length >= 8 && String.fromCharCode(...bytes.slice(4, 8)) === "ftyp") return true;
  if (bytes.length >= 12 && String.fromCharCode(...bytes.slice(0, 4)) === "RIFF" && String.fromCharCode(...bytes.slice(8, 12)) === "AVI ") return true;
  if (bytes.length >= 4 && bytes[0] === 0x00 && bytes[1] === 0x00 && bytes[2] === 0x01 && (bytes[3] === 0xba || bytes[3] === 0xb3)) return true;
  if (bytes.length >= 3 && String.fromCharCode(...bytes.slice(0, 3)) === "FLV") return true;
  if (bytes.length >= 4 && String.fromCharCode(...bytes.slice(0, 4)) === "OggS") return true;
  if (bytes.length >= 3 && String.fromCharCode(...bytes.slice(0, 3)) === "ID3") return true;
  if (bytes.length >= 1 && bytes[0] === 0x47 && (bytes.length < 189 || bytes[188] === 0x47)) return true;
  return false;
}

function looksLikeTextPayload(bytes: Uint8Array): boolean {
  const sample = new TextDecoder("utf-8", { fatal: false }).decode(bytes.slice(0, 512)).replace(/^\uFEFF/, "").trimStart().toLowerCase();
  if (/^(?:<!doctype\s+html|<html|<head|<body|<\?xml|\{[\s\S]*[}:,]|\[[\s\S]*[\]}])/.test(sample)) return true;
  const printable = bytes.slice(0, Math.min(bytes.length, 256)).filter(b => b === 9 || b === 10 || b === 13 || (b >= 32 && b < 127)).length;
  return bytes.length > 0 && printable / Math.min(bytes.length, 256) > 0.92 && !hasMediaMagic(bytes);
}

function makeResult(
  outcome: ProbeResult["outcome"],
  host: string,
  extras: Partial<ProbeResult> = {}
): ProbeResult {
  return { outcome, host, checkedAt: Date.now(), ...extras };
}

function isAllowedHttpUrl(value: URL): boolean {
  return (value.protocol === "http:" || value.protocol === "https:") &&
    !value.username && !value.password;
}

async function secondaryRangeProbe(
  url: URL,
  baseHeaders: Headers,
  totalBytes: number,
  globalSignal: AbortSignal
): Promise<{ speedMbps?: number; outcome?: "FAIL" | "UNKNOWN"; reason?: string }> {
  const offset = Math.floor(totalBytes * SECONDARY_PROBE_OFFSET);
  const expected = Math.min(MAX_RANGE_BYTES, totalBytes - offset);
  if (offset <= 0 || expected < 1024) return {};
  const controller = new AbortController();
  const abort = () => controller.abort("Global request aborted");
  globalSignal.addEventListener("abort", abort, { once: true });
  const timeout = setTimeout(() => controller.abort("Secondary range timeout"), SECONDARY_PROBE_TIMEOUT_MS);
  const headers = new Headers(baseHeaders);
  headers.set("Range", `bytes=${offset}-${offset + expected - 1}`);
  const started = Date.now();
  let response: Response | undefined;
  try {
    response = await fetch(url.toString(), { method: "GET", headers, redirect: "follow", signal: controller.signal });
    if (response.status === 404 || response.status === 416) {
      return { outcome: "FAIL", reason: `Secondary range HTTP ${response.status}` };
    }
    if (response.status !== 206 || !response.body) {
      return { outcome: "UNKNOWN", reason: `Secondary range inconclusive HTTP ${response.status}` };
    }
    const contentRange = response.headers.get("content-range");
    const match = contentRange?.match(/^bytes\s+(\d+)-(\d+)\/(\d+)$/i);
    if (!match || Number(match[1]) !== offset || Number(match[2]) !== offset + expected - 1 || Number(match[3]) !== totalBytes) {
      return { outcome: "FAIL", reason: "Secondary Content-Range missing or mismatched" };
    }
    const reader = response.body.getReader();
    let received = 0;
    try {
      while (received < expected) {
        const part = await reader.read();
        if (part.done) break;
        received += part.value?.byteLength ?? 0;
      }
    } finally { reader.releaseLock(); }
    if (received < expected) return { outcome: "FAIL", reason: "Truncated secondary range response" };
    const elapsed = Math.max(1, Date.now() - started);
    return { speedMbps: received * 8 / elapsed / 1000 };
  } catch {
    // The initial 206 + media signature already established playability. A
    // secondary sample is advisory, so timeout/abort/network errors must not
    // discard an otherwise playable stream.
    return { outcome: "UNKNOWN", reason: "Secondary range timeout, abort, or network failure" };
  } finally {
    clearTimeout(timeout);
    globalSignal.removeEventListener("abort", abort);
    await response?.body?.cancel().catch(() => {});
  }
}

async function probeOne(
  item: NormalizedStream,
  originalHost: string,
  signal: AbortSignal
): Promise<ProbeResult> {
  const originalUrl = item.stream.url;
  if (!originalUrl || signal.aborted) {
    return makeResult("UNKNOWN", originalHost, { reason: "Aborted or missing URL" });
  }

  const controller = new AbortController();
  const abortGlobal = () => controller.abort("Global request aborted");
  signal.addEventListener("abort", abortGlobal, { once: true });
  const timeout = setTimeout(() => controller.abort("Probe timeout"), PROBE_TIMEOUT_MS);
  const started = Date.now();
  let response: Response | undefined;
  let magicByteCheck: ProbeResult["magicByteCheck"] = "NOT_APPLICABLE";

  try {
    let currentUrl = new URL(originalUrl);
    if (!isAllowedHttpUrl(currentUrl)) {
      return makeResult("UNKNOWN", originalHost, { reason: "Unsupported URL scheme" });
    }

    const headers = requestHeaders(item);

    for (let hop = 0; hop <= MAX_REDIRECT_HOPS; hop += 1) {
      response = await fetch(currentUrl.toString(), {
        method: "GET",
        headers,
        redirect: "manual",
        signal: controller.signal
      });

      const status = response.status;
      const ttfbMs = Date.now() - started;
      const contentType = (response.headers.get("content-type") ?? "").toLowerCase();
      const initialContentRange = response.headers.get("content-range");
      const initialRange = initialContentRange?.match(/^bytes\s+0-(\d+)\/(\d+)$/i);
      // Only the server's actual 206 Content-Range total is authoritative.
      // Upstream size metadata may be rounded or stale and must never set offsets.
      const actualTotal = status === 206 && initialRange && Number.isSafeInteger(Number(initialRange[2]))
        && Number(initialRange[2]) > Number(initialRange[1])
        ? Number(initialRange[2]) : undefined;

      if ([403, 404, 410].includes(status) || status >= 500) {
        return makeResult("FAIL", originalHost, {
          status, ttfbMs, contentType, probeState: "PROBED", reason: `HTTP ${status}`
        });
      }

      if ([301, 302, 303, 307, 308].includes(status)) {
        const location = response.headers.get("location");
        await response.body?.cancel().catch(() => {});
        response = undefined;

        if (!location || hop === MAX_REDIRECT_HOPS) {
          return makeResult("UNKNOWN", originalHost, {
            status, ttfbMs, reason: "Redirect limit or missing Location"
          });
        }

        let nextUrl: URL;
        try {
          nextUrl = new URL(location, currentUrl);
        } catch {
          return makeResult("UNKNOWN", originalHost, {
            status, ttfbMs, reason: "Invalid redirect Location"
          });
        }

        if (!isAllowedHttpUrl(nextUrl)) {
          return makeResult("UNKNOWN", originalHost, {
            status, ttfbMs, reason: "Redirect to disallowed URL scheme"
          });
        }

        if (nextUrl.hostname !== currentUrl.hostname) {
          headers.delete("authorization");
          headers.delete("cookie");
          headers.delete("proxy-authorization");
        }

        currentUrl = nextUrl;
        continue;
      }

      if (contentType.includes("text/html") || contentType.includes("text/plain")) {
        return makeResult("FAIL", originalHost, {
          status, ttfbMs, contentType, probeState: "PROBED", magicByteCheck: "NOT_APPLICABLE", reason: "Text error response"
        });
      }

      if (contentType.includes("application/json")) {
        return makeResult("UNKNOWN", originalHost, {
          status, ttfbMs, contentType, probeState: "PROBED", magicByteCheck: "NOT_APPLICABLE", reason: "JSON response is not a media stream"
        });
      }

      if (status !== 206 && status !== 200) {
        return makeResult("UNKNOWN", originalHost, {
          status, ttfbMs, contentType, probeState: "PROBED", reason: `Inconclusive HTTP ${status}`
        });
      }

      const binaryType = contentType.includes("application/octet-stream") || contentType.includes("binary/octet-stream");
      const mediaType = contentType.startsWith("video/") || contentType.startsWith("audio/") ||
        contentType.includes("application/x-matroska") || contentType.includes("application/mp4");
      if (!mediaType && !binaryType) {
        return makeResult("UNKNOWN", originalHost, {
          status, ttfbMs, contentType, probeState: "PROBED", reason: "Unrecognized media Content-Type"
        });
      }

      if (!response.body) {
        return makeResult("UNKNOWN", originalHost, {
          status, ttfbMs, contentType, probeState: "PROBED", reason: "Empty response body"
        });
      }

      const reader = response.body.getReader();
      let received = 0;
      const transferStarted = Date.now();
      try {
        const part = await reader.read();
        const firstBytes = part.done ? new Uint8Array() : (part.value ?? new Uint8Array());
        received = Math.min(firstBytes.byteLength, INITIAL_RANGE_BYTES);
        magicByteCheck = hasMediaMagic(firstBytes) ? "PASS" : "NOT_APPLICABLE";
        if (looksLikeTextPayload(firstBytes)) {
          await response.body?.cancel().catch(() => {});
          response = undefined;
          return makeResult("FAIL", originalHost, { status, ttfbMs, contentType, probeState: "PROBED", magicByteCheck: "FAIL", reason: "Text/HTML payload masquerading as media" });
        }
        if (binaryType && !hasMediaMagic(firstBytes) && !isVideoExtension(currentUrl.toString())) {
          await response.body?.cancel().catch(() => {});
          response = undefined;
          return makeResult("UNKNOWN", originalHost, { status, ttfbMs, contentType, probeState: "PROBED", magicByteCheck: "FAIL", reason: "Binary response lacks media signature and video URL extension" });
        }
      } finally {
        reader.releaseLock();
      }
      const transferMs = Math.max(1, Date.now() - transferStarted);
      const speedMbps = received > 0 ? received * 8 / transferMs / 1000 : undefined;
      await response.body?.cancel().catch(() => {});
      response = undefined;

      if (received <= 0) {
        return makeResult("UNKNOWN", originalHost, {
          status, ttfbMs, reason: "Empty first media chunk"
        });
      }

      let sustainedSpeedMbps = speedMbps;
      if (actualTotal && actualTotal > INITIAL_RANGE_BYTES + 1024) {
        const secondary = await secondaryRangeProbe(currentUrl, headers, actualTotal, controller.signal);
        if (secondary.outcome === "FAIL") {
          return makeResult("FAIL", originalHost, { status, ttfbMs, contentType, probeState: "PROBED", magicByteCheck, reason: secondary.reason });
        }
        if (secondary.speedMbps && speedMbps) sustainedSpeedMbps = Math.min(speedMbps, secondary.speedMbps);
      }
      return makeResult("PASS", originalHost, { status, ttfbMs, speedMbps, sustainedSpeedMbps, contentType, probeState: "PROBED", magicByteCheck });
    }

    return makeResult("UNKNOWN", originalHost, { reason: "Redirect limit reached" });
  } catch (error) {
    return makeResult("UNKNOWN", originalHost, { probeState: "PROBED",
      reason: controller.signal.aborted
        ? "Probe timeout or global abort"
        : error instanceof Error ? error.message : "Probe failed"
    });
  } finally {
    clearTimeout(timeout);
    signal.removeEventListener("abort", abortGlobal);
    if (response?.body) await response.body.cancel().catch(() => {});
  }
}

export async function probeCacheKeyForUrl(url: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(url));
  return "probe:" + PROBE_CACHE_NAMESPACE + Array.from(new Uint8Array(digest), b => b.toString(16).padStart(2, "0")).join("");
}

async function readProbeCache(env: Env, url: string, now: number): Promise<ProbeResult | null> {
  if (!env.RESOLVE_CACHE) return null;
  try {
    const raw = await env.RESOLVE_CACHE.get(await probeCacheKeyForUrl(url), "json");
    if (!raw || typeof raw !== "object") return null;
    const value = raw as ProbeResult;
    if ((value.outcome !== "PASS" && value.outcome !== "FAIL") || typeof value.checkedAt !== "number" ||
        now - value.checkedAt > Number(env.PROBE_CACHE_TTL_SECONDS ?? DEFAULT_PROBE_CACHE_TTL_SECONDS) * 1000) return null;
    return value;
  } catch { return null; }
}

async function writeProbeCache(env: Env, url: string, value: ProbeResult): Promise<void> {
  if (!env.RESOLVE_CACHE || value.outcome === "UNKNOWN") return;
  try {
    const configured = Math.max(60, Number(env.PROBE_CACHE_TTL_SECONDS ?? DEFAULT_PROBE_CACHE_TTL_SECONDS) || DEFAULT_PROBE_CACHE_TTL_SECONDS);
    const ttl = value.outcome === "FAIL" ? Math.min(120, configured) : configured;
    await env.RESOLVE_CACHE.put(await probeCacheKeyForUrl(url), JSON.stringify(value), { expirationTtl: ttl });
  } catch { /* cache is best effort */ }
}

export async function probeStreams(
  items: NormalizedStream[],
  env: Env,
  globalSignal: AbortSignal
): Promise<Map<number, ProbeResult>> {
  const results = new Map<number, ProbeResult>();
  const candidates: Array<{ item: NormalizedStream; index: number; host: string }> = [];
  const hostHealth = new Map<string, Promise<Awaited<ReturnType<typeof getHostHealth>>>>();
  const now = Date.now();

  for (let index = 0; index < items.length; index += 1) {
    const item = items[index]!;
    if (item.probePolicy === "skip" || item.sourceKind === "p2p" || item.stream.infoHash) continue;
    // HubCloud signed resolver URLs are application endpoints, not media bytes;
    // the resolver performs its own Range validation immediately before redirect.
    if (item.probePolicy === "trustedDirect" && item.stream.url) {
      try { if (/\/resolve\/?$/i.test(new URL(item.stream.url).pathname)) continue; } catch { /* handled below */ }
    }

    const host = hostnameOf(item);
    if (!host) {
      results.set(index, makeResult("UNKNOWN", "", { reason: "Invalid HTTP URL" }));
      continue;
    }

    const cached = await readProbeCache(env, item.stream.url!, now);
    if (cached) { results.set(index, { ...cached, probeState: "CACHED" }); continue; }

    if (!hostHealth.has(host)) hostHealth.set(host, getHostHealth(env, host));
    const health = await hostHealth.get(host)!;
    if (health.cooldownUntil > now) {
      results.set(index, makeResult("FAIL", host, { reason: "Host is in cooldown" }));
      continue;
    }
    candidates.push({ item, index, host });
  }

  const selected = selectProbeCandidates(candidates, MAX_PROBES_PER_REQUEST);
  const selectedSet = new Set(selected);
  for (const candidate of candidates.filter(x => !selectedSet.has(x))) {
    results.set(candidate.index, makeResult("UNKNOWN", candidate.host, {
      reason: "Per-request probe limit reached"
    }));
  }

  const completed = await runWithConcurrency(
    selected,
    MAX_CONCURRENT_PROBES,
    async candidate => {
      if (globalSignal.aborted) {
        return {
          index: candidate.index,
          probe: makeResult("UNKNOWN", candidate.host, { reason: "Global abort" })
        };
      }
      const probe = await probeOne(candidate.item, candidate.host, globalSignal);
      await recordHostProbe(env, candidate.host, probe.outcome, probe.ttfbMs, Date.now(), probe.sustainedSpeedMbps ?? probe.speedMbps);
      if (candidate.item.stream.url) await writeProbeCache(env, candidate.item.stream.url, probe);
      return { index: candidate.index, probe };
    }
  );

  for (const entry of completed) results.set(entry.index, entry.probe);
  return results;
}