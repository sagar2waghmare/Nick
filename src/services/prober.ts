import { runWithConcurrency } from "../infra/concurrency.ts";
import { getHostHealth, recordHostProbe } from "./hostHealth.ts";
import { INITIAL_PROBE_RANGE_BYTES, INITIAL_SAMPLE_TIME_CAP_MS, MAX_CONCURRENT_PROBES, MAX_PROBES_PER_REQUEST, PROBE_TIMEOUT_MS, SECONDARY_PROBE_OFFSET, SECONDARY_PROBE_RANGE_BYTES, SECONDARY_PROBE_TIMEOUT_MS } from "../config/constants.ts";
import type { Env } from "../config/env.ts";
import type { NormalizedStream, ProbeResult } from "../domain/types.ts";

const MAX_RANGE_BYTES = SECONDARY_PROBE_RANGE_BYTES;
const INITIAL_RANGE_BYTES = INITIAL_PROBE_RANGE_BYTES;
const DEFAULT_PROBE_CACHE_TTL_SECONDS = 15 * 60;
const MAX_REDIRECT_HOPS = 2;
const PROBE_CACHE_NAMESPACE = "v4:"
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

export function selectProbeCandidates<T extends { item: NormalizedStream }>(candidates: T[], limit: number): T[] {
  const tiers = ["2160p", "1080p", "720p", "other"] as const;
  const providers = new Map<string, T[]>();
  for (const candidate of candidates) {
    const queue = providers.get(candidate.item.sourceId) ?? [];
    queue.push(candidate);
    providers.set(candidate.item.sourceId, queue);
  }
  // Preserve provider/source order, but sort each provider's own queue by quality.
  // Taking one from every provider before a second pass prevents a large first
  // provider from consuming the entire shared probe budget.
  const queues = [...providers.values()].map(queue => queue.sort((a, b) =>
    tiers.indexOf(qualityOf(a.item)) - tiers.indexOf(qualityOf(b.item)) ||
    a.item.streamOrder - b.item.streamOrder));
  const selected: T[] = [];
  while (selected.length < Math.max(0, limit)) {
    let added = false;
    for (const queue of queues) {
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
  if ((value.protocol !== "http:" && value.protocol !== "https:") || value.username || value.password) return false;
  const host = value.hostname.toLowerCase().replace(/^\[|\]$/g, "");
  if (!host || host === "localhost" || host.endsWith(".localhost") || host.endsWith(".local") || host.endsWith(".internal")) return false;
  const octets = host.split(".").map(Number);
  if (octets.length === 4 && octets.every(n => Number.isInteger(n) && n >= 0 && n <= 255)) {
    const [a, b] = octets;
    if (a === 0 || a === 10 || a === 127 || a >= 224 || (a === 169 && b === 254) || (a === 172 && b! >= 16 && b! <= 31) || (a === 192 && b === 168) || (a === 100 && b! >= 64 && b! <= 127)) return false;
  }
  if (host === "::" || host === "::1" || host.startsWith("fc") || host.startsWith("fd") || /^fe[89ab]/i.test(host) || host.startsWith("::ffff:127.") || host.startsWith("::ffff:10.") || host.startsWith("::ffff:172.") || host.startsWith("::ffff:192.168.")) return false;
  return true;
}

async function fetchWithSafeRedirects(url: URL, headers: Headers, signal: AbortSignal): Promise<{ response: Response; finalUrl: URL }> {
  let current = new URL(url);
  for (let hop = 0; hop <= MAX_REDIRECT_HOPS; hop += 1) {
    if (!isAllowedHttpUrl(current)) throw new Error("Probe target or redirect rejected by SSRF policy");
    const response = await fetch(current.toString(), { method: "GET", headers, redirect: "manual", signal });
    if (![301, 302, 303, 307, 308].includes(response.status)) return { response, finalUrl: current };
    const location = response.headers.get("location");
    await response.body?.cancel().catch(() => {});
    if (!location || hop === MAX_REDIRECT_HOPS) throw new Error("Probe redirect limit or missing Location");
    let next: URL;
    try { next = new URL(location, current); } catch { throw new Error("Invalid probe redirect Location"); }
    if (!isAllowedHttpUrl(next)) throw new Error("Probe redirect rejected by SSRF policy");
    if (next.origin !== current.origin) {
      headers.delete("authorization"); headers.delete("cookie"); headers.delete("proxy-authorization");
    }
    current = next;
  }
  throw new Error("Probe redirect limit reached");
}

interface SampleResult { received: number; elapsedMs: number; firstByteMs?: number; firstBytes: Uint8Array; timedOut: boolean; }
async function readBoundedSample(body: ReadableStream<Uint8Array>, maxBytes: number, timeCapMs: number, requestStarted: number): Promise<SampleResult> {
  const reader = body.getReader();
  const started = Date.now();
  let received = 0;
  let firstByteMs: number | undefined;
  let firstBytes = new Uint8Array();
  let timedOut = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<{ timeout: true }>(resolve => { timer = setTimeout(() => resolve({ timeout: true }), timeCapMs); });
  try {
    while (received < maxBytes) {
      const next = await Promise.race([reader.read(), timeout]);
      if ("timeout" in next) { timedOut = true; break; }
      if (next.done) break;
      const chunk = next.value ?? new Uint8Array();
      if (!chunk.length) continue;
      if (firstByteMs === undefined) firstByteMs = Date.now() - requestStarted;
      const take = chunk.subarray(0, Math.min(chunk.byteLength, maxBytes - received));
      if (firstBytes.length < 512) {
        const merged = new Uint8Array(Math.min(512, firstBytes.length + take.length));
        merged.set(firstBytes); merged.set(take.subarray(0, merged.length - firstBytes.length), firstBytes.length); firstBytes = merged;
      }
      received += take.byteLength;
    }
  } finally {
    if (timer) clearTimeout(timer);
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
  return { received, elapsedMs: Math.max(1, Date.now() - started), firstByteMs, firstBytes, timedOut };
}

function flattenableFinalUrl(url: URL, original: URL): boolean {
  if (url.protocol !== "https:" || !isAllowedHttpUrl(url) || url.toString() === original.toString()) return false;
  const volatile = /^(?:exp|expires|expiry|token|sig|signature|auth|key|policy|credential|x-amz-.+|awsaccesskeyid|googleaccessid)$/i;
  for (const key of url.searchParams.keys()) if (volatile.test(key)) return false;
  return true;
}

async function secondaryRangeProbe(
  url: URL, baseHeaders: Headers, totalBytes: number, globalSignal: AbortSignal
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
    const fetched = await fetchWithSafeRedirects(url, headers, controller.signal);
    response = fetched.response;
    if (response.status === 404 || response.status === 416) return { outcome: "FAIL", reason: `Secondary range HTTP ${response.status}` };
    if ([429, 500, 502, 503, 504].includes(response.status)) return { outcome: "UNKNOWN", reason: `Secondary range temporarily throttled HTTP ${response.status}` };
    if (response.status !== 206 || !response.body) return { outcome: "FAIL", reason: `Secondary range requires HTTP 206, received ${response.status}` };
    const contentRange = response.headers.get("content-range");
    const match = contentRange?.match(/^bytes\s+(\d+)-(\d+)\/(\d+)$/i);
    if (!match || Number(match[1]) !== offset || Number(match[2]) !== offset + expected - 1 || Number(match[3]) !== totalBytes) return { outcome: "FAIL", reason: "Secondary Content-Range missing or mismatched" };
    const sample = await readBoundedSample(response.body, expected, SECONDARY_PROBE_TIMEOUT_MS, started);
    if (sample.received !== expected) return { outcome: "FAIL", reason: "Truncated secondary range response" };
    return { speedMbps: sample.received * 8 / sample.elapsedMs / 1000 };
  } catch (error) {
    if (error instanceof Error && /SSRF policy/.test(error.message)) return { outcome: "FAIL", reason: "Secondary redirect rejected by SSRF policy" };
    return { outcome: "UNKNOWN", reason: "Secondary range timeout, abort, or network failure" };
  } finally {
    clearTimeout(timeout);
    globalSignal.removeEventListener("abort", abort);
    await response?.body?.cancel().catch(() => {});
  }
}

interface BoundedTextSample { text: string; received: number; timedOut: boolean; }
async function readBoundedText(body: ReadableStream<Uint8Array>, maxBytes: number, timeCapMs: number): Promise<BoundedTextSample> {
  const reader = body.getReader();
  const chunks: Uint8Array[] = [];
  let received = 0;
  let timedOut = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<{ timeout: true }>(resolve => { timer = setTimeout(() => resolve({ timeout: true }), timeCapMs); });
  try {
    while (received < maxBytes) {
      const next = await Promise.race([reader.read(), timeout]);
      if ("timeout" in next) { timedOut = true; break; }
      if (next.done) break;
      const chunk = next.value ?? new Uint8Array();
      if (!chunk.length) continue;
      const take = chunk.subarray(0, Math.min(chunk.byteLength, maxBytes - received));
      chunks.push(take);
      received += take.byteLength;
    }
  } finally {
    if (timer) clearTimeout(timer);
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
  const bytes = new Uint8Array(received);
  let offset = 0;
  for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.byteLength; }
  return { text: new TextDecoder("utf-8", { fatal: false }).decode(bytes), received, timedOut };
}

function hlsReference(text: string): { uri: string; master: boolean } | null {
  const lines = text.replace(/^\uFEFF/, "").split(/\r?\n/).map(line => line.trim());
  if (lines[0] !== "#EXTM3U") return null;
  let variant = false;
  let segment = false;
  for (const line of lines.slice(1)) {
    if (!line) continue;
    if (line.startsWith("#EXT-X-STREAM-INF:")) { variant = true; continue; }
    if (variant && !line.startsWith("#")) return { uri: line, master: true };
    if (line.startsWith("#EXTINF:")) { segment = true; continue; }
    if (segment && !line.startsWith("#")) return { uri: line, master: false };
    const part = line.match(/^#EXT-X-PART:.*?URI="([^"]+)"/i);
    if (part?.[1]) return { uri: part[1], master: false };
  }
  return null;
}

async function probeHlsPlaylist(
  response: Response,
  playlistUrl: URL,
  headers: Headers,
  host: string,
  signal: AbortSignal,
  requestStarted: number,
  headerMs: number
): Promise<ProbeResult> {
  let currentResponse: Response | undefined = response;
  let currentUrl = playlistUrl;
  try {
    for (let depth = 0; depth < 2; depth += 1) {
      if (!currentResponse?.body) return makeResult("UNKNOWN", host, { status: currentResponse?.status, headerMs, reason: "HLS playlist has no body" });
      const status = currentResponse.status;
      const contentType = (currentResponse.headers.get("content-type") ?? "").toLowerCase();
      if ([403, 404, 410].includes(status) || status >= 500) return makeResult("FAIL", host, { status, headerMs, contentType, reason: `HLS playlist HTTP ${status}` });
      if (status !== 200 && status !== 206) return makeResult("UNKNOWN", host, { status, headerMs, contentType, reason: `Inconclusive HLS playlist HTTP ${status}` });
      const sample = await readBoundedText(currentResponse.body, 64 * 1024, 600);
      currentResponse = undefined;
      if (sample.timedOut) return makeResult("UNKNOWN", host, { status, headerMs, contentType, reason: "HLS playlist read timed out" });
      const reference = hlsReference(sample.text);
      if (!reference) return makeResult("UNKNOWN", host, { status, headerMs, contentType, reason: "Invalid or unsupported HLS playlist" });
      let nextUrl: URL;
      try { nextUrl = new URL(reference.uri, currentUrl); }
      catch { return makeResult("UNKNOWN", host, { status, headerMs, contentType, reason: "Invalid HLS media URI" }); }
      if (!isAllowedHttpUrl(nextUrl)) return makeResult("FAIL", host, { status, headerMs, contentType, reason: "HLS media URI rejected by SSRF policy" });
      if (!reference.master) {
        const segmentHeaders = new Headers(headers);
        segmentHeaders.set("Range", "bytes=0-65535");
        const segmentFetch = await fetchWithSafeRedirects(nextUrl, segmentHeaders, signal);
        currentResponse = segmentFetch.response;
        const segmentStatus = currentResponse.status;
        const segmentType = (currentResponse.headers.get("content-type") ?? "").toLowerCase();
        if ([403, 404, 410].includes(segmentStatus) || segmentStatus >= 500) return makeResult("FAIL", host, { status: segmentStatus, headerMs, contentType: segmentType, reason: `HLS media segment HTTP ${segmentStatus}` });
        if (segmentStatus !== 200 && segmentStatus !== 206) return makeResult("UNKNOWN", host, { status: segmentStatus, headerMs, contentType: segmentType, reason: `Inconclusive HLS media segment HTTP ${segmentStatus}` });
        if (segmentType.includes("text/html") || segmentType.includes("text/plain") || segmentType.includes("application/json")) return makeResult("FAIL", host, { status: segmentStatus, headerMs, contentType: segmentType, reason: "HLS media segment returned a text error response" });
        if (!currentResponse.body) return makeResult("UNKNOWN", host, { status: segmentStatus, headerMs, contentType: segmentType, reason: "HLS media segment has no body" });
        const segment = await readBoundedSample(currentResponse.body, 64 * 1024, 600, requestStarted);
        currentResponse = undefined;
        if (segment.received <= 0 || segment.firstByteMs === undefined) return makeResult("UNKNOWN", host, { status: segmentStatus, headerMs, contentType: segmentType, reason: "HLS media segment returned no bytes" });
        if (looksLikeTextPayload(segment.firstBytes)) return makeResult("FAIL", host, { status: segmentStatus, headerMs, contentType: segmentType, reason: "HLS media segment contains text instead of media" });
        const magic = hasMediaMagic(segment.firstBytes);
        const mediaType = segmentType.startsWith("video/") || segmentType.startsWith("audio/") || segmentType.includes("application/mp4");
        const binaryType = segmentType.includes("application/octet-stream") || segmentType.includes("binary/octet-stream");
        if (!mediaType && !(binaryType && (magic || isVideoExtension(segmentFetch.finalUrl.toString()))) && !magic) return makeResult("UNKNOWN", host, { status: segmentStatus, headerMs, contentType: segmentType, reason: "Unrecognized HLS media segment Content-Type" });
        return makeResult("PASS", host, {
          status: segmentStatus, headerMs, ttfbMs: segment.firstByteMs, firstByteMs: segment.firstByteMs,
          contentType: segmentType, supportsRanges: segmentStatus === 206, rangeDegraded: false,
          confidence: "low", magicByteCheck: magic ? "PASS" : "NOT_APPLICABLE",
          reason: "HLS playlist and first media segment verified"
        });
      }
      const playlistHeaders = new Headers(headers);
      playlistHeaders.delete("range");
      const nextFetch = await fetchWithSafeRedirects(nextUrl, playlistHeaders, signal);
      currentResponse = nextFetch.response;
      currentUrl = nextFetch.finalUrl;
    }
    return makeResult("UNKNOWN", host, { headerMs, reason: "Nested HLS master playlists are unsupported" });
  } finally {
    await currentResponse?.body?.cancel().catch(() => {});
  }
}

async function probeOne(item: NormalizedStream, originalHost: string, signal: AbortSignal): Promise<ProbeResult> {
  const originalUrl = item.stream.url;
  if (!originalUrl || signal.aborted) return makeResult("UNKNOWN", originalHost, { reason: "Aborted or missing URL" });
  const controller = new AbortController();
  const abortGlobal = () => controller.abort("Global request aborted");
  signal.addEventListener("abort", abortGlobal, { once: true });
  const timeout = setTimeout(() => controller.abort("Probe timeout"), PROBE_TIMEOUT_MS);
  const started = Date.now();
  let response: Response | undefined;
  let magicByteCheck: ProbeResult["magicByteCheck"] = "NOT_APPLICABLE";
  try {
    const original = new URL(originalUrl);
    if (!isAllowedHttpUrl(original)) return makeResult("UNKNOWN", originalHost, { reason: "Unsupported or private URL target" });
    const headers = requestHeaders(item);
    const fetched = await fetchWithSafeRedirects(original, headers, controller.signal);
    response = fetched.response;
    const headerMs = Date.now() - started;
    const status = response.status;
    const contentType = (response.headers.get("content-type") ?? "").toLowerCase();
    if (contentType.includes("mpegurl") || /\.m3u8(?:$|\?)/i.test(original.pathname)) {
      const hlsResult = await probeHlsPlaylist(response, fetched.finalUrl, headers, originalHost, controller.signal, started, headerMs);
      response = undefined;
      return hlsResult;
    }
    if ([403, 404, 410].includes(status) || status >= 500) return makeResult("FAIL", originalHost, { status, headerMs, ttfbMs: headerMs, contentType, probeState: "PROBED", reason: `HTTP ${status}` });
    if (contentType.includes("text/html") || contentType.includes("text/plain")) return makeResult("FAIL", originalHost, { status, headerMs, ttfbMs: headerMs, contentType, probeState: "PROBED", reason: "Text error response" });
    if (contentType.includes("application/json")) return makeResult("UNKNOWN", originalHost, { status, headerMs, ttfbMs: headerMs, contentType, probeState: "PROBED", reason: "JSON response is not a media stream" });
    if (status !== 206 && status !== 200) return makeResult("UNKNOWN", originalHost, { status, headerMs, ttfbMs: headerMs, contentType, probeState: "PROBED", reason: `Inconclusive HTTP ${status}` });
    const contentRange = response.headers.get("content-range");
    const rangeMatch = contentRange?.match(/^bytes\s+0-(\d+)\/(\d+)$/i);
    const validContentRange = status === 206 && Boolean(rangeMatch) && Number(rangeMatch![2]) > Number(rangeMatch![1]);
    const acceptsRanges = /\bbytes\b/i.test(response.headers.get("accept-ranges") ?? "");
    const supportsRanges = status === 206 && (validContentRange || acceptsRanges);
    const rangeDegraded = !supportsRanges;
    const actualTotal = validContentRange && Number.isSafeInteger(Number(rangeMatch![2])) ? Number(rangeMatch![2]) : undefined;
    const binaryType = contentType.includes("application/octet-stream") || contentType.includes("binary/octet-stream");
    const mediaType = contentType.startsWith("video/") || contentType.startsWith("audio/") || contentType.includes("application/x-matroska") || contentType.includes("application/mp4");
    if (!mediaType && !binaryType) return makeResult("UNKNOWN", originalHost, { status, headerMs, ttfbMs: headerMs, contentType, supportsRanges, rangeDegraded, probeState: "PROBED", reason: "Unrecognized media Content-Type" });
    if (!response.body) return makeResult("UNKNOWN", originalHost, { status, headerMs, ttfbMs: headerMs, contentType, supportsRanges, rangeDegraded, probeState: "PROBED", reason: "Empty response body" });
    const sample = await readBoundedSample(response.body, INITIAL_RANGE_BYTES, INITIAL_SAMPLE_TIME_CAP_MS, started);
    response = undefined;
    magicByteCheck = hasMediaMagic(sample.firstBytes) ? "PASS" : "NOT_APPLICABLE";
    if (looksLikeTextPayload(sample.firstBytes)) return makeResult("FAIL", originalHost, { status, headerMs, ttfbMs: sample.firstByteMs ?? headerMs, firstByteMs: sample.firstByteMs, contentType, supportsRanges, rangeDegraded, probeState: "PROBED", magicByteCheck: "FAIL", reason: "Text/HTML payload masquerading as media" });
    if (binaryType && !hasMediaMagic(sample.firstBytes) && !isVideoExtension(fetched.finalUrl.toString())) return makeResult("UNKNOWN", originalHost, { status, headerMs, ttfbMs: sample.firstByteMs ?? headerMs, firstByteMs: sample.firstByteMs, contentType, supportsRanges, rangeDegraded, probeState: "PROBED", magicByteCheck: "FAIL", reason: "Binary response lacks media signature and video URL extension" });
    if (sample.received <= 0 || sample.firstByteMs === undefined) return makeResult("UNKNOWN", originalHost, { status, headerMs, ttfbMs: headerMs, contentType, supportsRanges, rangeDegraded, probeState: "PROBED", reason: "No media body byte received" });
    const sustainedMbps = sample.received * 8 / sample.elapsedMs / 1000;
    let effectiveMbps = sustainedMbps;
    let confidence: ProbeResult["confidence"] = sample.received >= INITIAL_RANGE_BYTES ? "medium" : "low";
    let reason: string | undefined;
    if (actualTotal && actualTotal > INITIAL_RANGE_BYTES + 1024 && !rangeDegraded) {
      const secondary = await secondaryRangeProbe(fetched.finalUrl, headers, actualTotal, controller.signal);
      if (secondary.outcome === "FAIL") return makeResult("FAIL", originalHost, { status, headerMs, ttfbMs: sample.firstByteMs, firstByteMs: sample.firstByteMs, contentType, supportsRanges, rangeDegraded, probeState: "PROBED", magicByteCheck, reason: secondary.reason });
      if (secondary.speedMbps && secondary.speedMbps > 0) {
        effectiveMbps = Math.min(sustainedMbps, secondary.speedMbps);
        confidence = sample.received >= INITIAL_RANGE_BYTES ? "high" : "medium";
      } else { confidence = "low"; reason = secondary.reason; }
    }
    const finalUrl = flattenableFinalUrl(fetched.finalUrl, original) ? fetched.finalUrl.toString() : undefined;
    return makeResult("PASS", originalHost, { status, headerMs, ttfbMs: sample.firstByteMs, firstByteMs: sample.firstByteMs,
      speedMbps: sustainedMbps, sustainedSpeedMbps: sustainedMbps, effectiveMbps, supportsRanges, rangeDegraded,
      confidence, finalUrl, contentType, probeState: "PROBED", magicByteCheck, reason });
  } catch (error) {
    return makeResult("UNKNOWN", originalHost, { probeState: "PROBED", reason: controller.signal.aborted ? "Probe timeout or global abort" : error instanceof Error ? error.message : "Probe failed" });
  } finally {
    clearTimeout(timeout);
    signal.removeEventListener("abort", abortGlobal);
    await response?.body?.cancel().catch(() => {});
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