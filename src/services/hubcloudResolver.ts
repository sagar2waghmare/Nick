import type { Env } from "../config/env.ts";
import { safeResolverTarget } from "./resolver.ts";

const BROWSER_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
const RESOLVE_TTL_SECONDS = 10 * 60;
const RESOLVE_CACHE_NAMESPACE = "v2:";
const MAX_MIRROR_PAGES = 4;
const MAX_MIRROR_DEPTH = 2;
const RESOLVE_DEADLINE_MS = 5_000;
const RESOLVE_FETCH_TIMEOUT_MS = 1_500;
const MAX_PARALLEL_MEDIA_CHECKS = 3;
const MAX_PAGE_BYTES = 512 * 1024;
const VIDEO_EXTENSION = /\.(?:mkv|mp4|m4v|mov|webm|avi|ts|m2ts|mpg|mpeg|flv|ogv|3gp)(?:$|\?)/i;

export function isHubCloudLanding(value: string): boolean {
  try {
    const url = new URL(value);
    return url.protocol === "https:" &&
      /(^|\.)hubcloud\.(?:mov|dad|lol|one|club|ink|art)$/.test(url.hostname.toLowerCase()) &&
      /^\/drive\/[a-z0-9_-]+\/?$/i.test(url.pathname);
  } catch { return false; }
}

function decodeHtml(value: string): string {
  return value.replace(/&amp;/gi, "&")
    .replace(/&#x([0-9a-f]+);/gi, (_, h: string) => String.fromCharCode(parseInt(h, 16)))
    .replace(/&#(\d+);/g, (_, n: string) => String.fromCharCode(Number(n)))
    .replace(/\\\//g, "/").replace(/\\u0026/gi, "&").replace(/\\x3a/gi, ":").replace(/\\x2f/gi, "/");
}

function safeCandidateUrl(raw: string, base?: string): URL | null {
  try {
    const url = new URL(raw.replace(/[),;]+$/, ""), base);
    if (url.protocol !== "https:" || url.username || url.password || url.port) return null;
    const host = url.hostname.toLowerCase().replace(/\.$/, "");
    if (host === "localhost" || host.endsWith(".localhost") || host.endsWith(".local") ||
        host.includes(":") || /^\d{1,3}(?:\.\d{1,3}){3}$/.test(host)) return null;
    return url;
  } catch { return null; }
}

function isSignedR2(url: URL): boolean {
  return /(^|\.)r2\.cloudflarestorage\.com$/.test(url.hostname.toLowerCase()) &&
    (url.searchParams.has("X-Amz-Signature") || url.searchParams.has("x-amz-signature"));
}

function isDirectMirror(url: URL): boolean {
  const host = url.hostname.toLowerCase();
  if (isSignedR2(url) || /(^|\.)r2\.dev$/.test(host)) return true;
  if (/(^|\.)pixeldrain\.(?:com|dev|net)$/.test(host) && /\/(?:api\/file|u)\/[a-zA-Z0-9_-]+/.test(url.pathname)) return true;
  if (/(^|\.)(?:fsl(?:v2)?|pixelserver|hubcdn)[a-z0-9.-]*\./i.test(host)) return true;
  if (/(^|\.)(?:workers\.dev|pages\.dev)$/.test(host)) return true;
  const trustedFileHost = /(^|\.)(?:cdn|media|files)\.[a-z0-9.-]+$/.test(host) ||
    /(^|\.)googleapis\.com$/.test(host) || /(^|\.)googleusercontent\.com$/.test(host);
  return trustedFileHost && VIDEO_EXTENSION.test(url.pathname);
}

function isMirrorLanding(url: URL): boolean {
  const host = url.hostname.toLowerCase();
  return isHubCloudLanding(url.toString()) || /(^|\.)gamerxyt\.com$/.test(host) ||
    /(^|\.)gpdl\.hubcloud\.(?:mov|dad|lol|one|club|ink|art)$/.test(host) ||
    /(^|\.)hbplay\.pages\.dev$/.test(host) || /(^|\.)hubcdn\.[a-z0-9.-]+$/.test(host) ||
    /(^|\.)workers\.dev$/.test(host) || /(^|\.)pages\.dev$/.test(host) ||
    /(^|\.)pixelserver\.[a-z0-9.-]+$/.test(host) || /(^|\.)fsl(?:v2)?\.[a-z0-9.-]+$/.test(host) ||
    /(^|\.)snvhost\.com$/.test(host);
}

function extractMirrorUrls(html: string, base: string): URL[] {
  const decoded = decodeHtml(html);
  const candidates = new Set<string>();
  const patterns = [
    /https?:\/\/[^\s"'<>\\]+/gi,
    /(?:href|src|data-url|data-link|data-href)\s*=\s*["']([^"']+)["']/gi,
    /(?:window\.open|location\.href|url)\s*\(?\s*["']([^"']+)["']/gi
  ];
  for (const pattern of patterns) {
    for (const match of decoded.matchAll(pattern)) {
      const value = match[1] ?? match[0];
      if (value) candidates.add(value.replace(/[),;]+$/, ""));
    }
  }
  // Some providers embed a URL as a percent-encoded string inside JavaScript.
  for (const value of [...candidates]) {
    try {
      const decodedValue = decodeURIComponent(value);
      if (decodedValue !== value && /^https?:\/\//i.test(decodedValue)) candidates.add(decodedValue);
    } catch { /* malformed percent encoding */ }
  }
  const result: URL[] = [];
  const seen = new Set<string>();
  for (const raw of candidates) {
    const url = safeCandidateUrl(raw, base);
    if (!url || seen.has(url.toString())) continue;
    const host = url.hostname.toLowerCase();
    const known = isDirectMirror(url) || isMirrorLanding(url) || /(^|\.)gamerxyt\.com$/.test(host);
    if (known) { seen.add(url.toString()); result.push(url); }
  }
  return result;
}

export function extractDirectR2Url(html: string): string | null {
  return extractMirrorUrls(html, "https://gamerxyt.com/").find(isSignedR2)?.toString() ?? null;
}

async function fetchWithSafeRedirects(
  raw: string,
  init: RequestInit,
  allowed: (url: URL) => boolean,
  maxHops = 3
): Promise<Response> {
  let current = safeCandidateUrl(raw);
  if (!current || !allowed(current)) throw new Error("Mirror URL is outside the resolver allowlist");
  for (let hop = 0; hop <= maxHops; hop += 1) {
    const response = await fetch(current.toString(), { ...init, redirect: "manual" });
    if (![301, 302, 303, 307, 308].includes(response.status)) return response;
    const location = response.headers.get("location");
    await response.body?.cancel().catch(() => {});
    if (!location || hop === maxHops) throw new Error("Mirror redirect limit reached");
    const next = safeCandidateUrl(location, current.toString());
    if (!next || !allowed(next)) throw new Error("Mirror redirected outside the resolver allowlist");
    current = next;
  }
  throw new Error("Mirror redirect limit reached");
}

async function readTextLimited(response: Response, maxBytes: number): Promise<string> {
  if (!response.body) return "";
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let total = 0;
  let text = "";
  try {
    while (true) {
      const part = await reader.read();
      if (part.done) break;
      total += part.value.byteLength;
      if (total > maxBytes) throw new Error("Mirror page exceeded the size limit");
      text += decoder.decode(part.value, { stream: true });
    }
    return text + decoder.decode();
  } catch (error) {
    await reader.cancel().catch(() => {});
    throw error;
  } finally { reader.releaseLock(); }
}

function boundedSignal(signal: AbortSignal): AbortSignal {
  return AbortSignal.any([signal, AbortSignal.timeout(RESOLVE_FETCH_TIMEOUT_MS)]);
}

async function fetchText(url: string, referer: string | undefined, signal: AbortSignal): Promise<string> {
  const response = await fetchWithSafeRedirects(url, {
    headers: {
      "User-Agent": BROWSER_UA,
      "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
      "Accept-Language": "en-US,en;q=0.9,hi;q=0.7",
      ...(referer ? { Referer: referer } : {})
    },
    signal: boundedSignal(signal)
  }, candidate => isMirrorLanding(candidate) || /(^|\.)gamerxyt\.com$/.test(candidate.hostname.toLowerCase()));
  if (!response.ok) {
    await response.body?.cancel().catch(() => {});
    throw new Error("Mirror page returned HTTP " + response.status);
  }
  const type = response.headers.get("content-type")?.toLowerCase() ?? "";
  if (type.includes("application/json") || type.includes("text/plain") || (type && !type.includes("text/html") && !type.includes("xhtml"))) {
    await response.body?.cancel().catch(() => {});
    throw new Error("Mirror target did not return an HTML page");
  }
  return readTextLimited(response, MAX_PAGE_BYTES);
}

function isVideoExtension(value: string): boolean {
  try { return VIDEO_EXTENSION.test(new URL(value).pathname); } catch { return false; }
}

function hasMediaMagic(bytes: Uint8Array): boolean {
  if (bytes.length >= 4 && bytes[0] === 0x1a && bytes[1] === 0x45 && bytes[2] === 0xdf && bytes[3] === 0xa3) return true;
  if (bytes.length >= 8 && String.fromCharCode(...bytes.slice(4, 8)) === "ftyp") return true;
  if (bytes.length >= 12 && String.fromCharCode(...bytes.slice(0, 4)) === "RIFF" && String.fromCharCode(...bytes.slice(8, 12)) === "AVI ") return true;
  if (bytes.length >= 4 && bytes[0] === 0 && bytes[1] === 0 && bytes[2] === 1 && (bytes[3] === 0xba || bytes[3] === 0xb3)) return true;
  if (bytes.length >= 3 && String.fromCharCode(...bytes.slice(0, 3)) === "FLV") return true;
  if (bytes.length >= 4 && String.fromCharCode(...bytes.slice(0, 4)) === "OggS") return true;
  if (bytes.length >= 3 && String.fromCharCode(...bytes.slice(0, 3)) === "ID3") return true;
  if (bytes.length >= 1 && bytes[0] === 0x47 && (bytes.length < 189 || bytes[188] === 0x47)) return true;
  return false;
}

function looksLikeText(bytes: Uint8Array): boolean {
  const sample = new TextDecoder("utf-8", { fatal: false }).decode(bytes.slice(0, 512)).replace(/^\uFEFF/, "").trimStart().toLowerCase();
  if (/^(?:<!doctype\s+html|<html|<head|<body|<\?xml|\{|\[)/.test(sample)) return true;
  const printable = bytes.slice(0, Math.min(bytes.length, 256)).filter(b => b === 9 || b === 10 || b === 13 || (b >= 32 && b < 127)).length;
  return bytes.length > 0 && printable / Math.min(bytes.length, 256) > 0.92 && !hasMediaMagic(bytes);
}

async function verifyMediaUrl(value: string, signal: AbortSignal): Promise<void> {
  const response = await fetchWithSafeRedirects(value, {
    headers: { "User-Agent": BROWSER_UA, Range: "bytes=0-4095", Accept: "*/*", "Accept-Encoding": "identity" },
    signal: boundedSignal(signal)
  }, isDirectMirror);
  const contentType = (response.headers.get("content-type") ?? "").toLowerCase();
  if (response.status !== 200 && response.status !== 206) {
    await response.body?.cancel().catch(() => {});
    throw new Error("Mirror returned HTTP " + response.status);
  }
  if (contentType.includes("text/html") || contentType.includes("application/json") || contentType.includes("text/plain")) {
    await response.body?.cancel().catch(() => {});
    throw new Error("Mirror returned HTML/JSON/text instead of media");
  }
  const mediaType = contentType.startsWith("video/") || contentType.startsWith("audio/") ||
    contentType.includes("application/octet-stream") || contentType.includes("binary/octet-stream") ||
    contentType.includes("application/x-matroska") || contentType.includes("application/mp4");
  if (!mediaType || !response.body) {
    await response.body?.cancel().catch(() => {});
    throw new Error("Mirror returned an unsupported media Content-Type");
  }
  const reader = response.body.getReader();
  let first = new Uint8Array();
  try { const part = await reader.read(); if (!part.done) first = part.value ?? first; }
  finally { reader.releaseLock(); }
  await response.body.cancel().catch(() => {});
  if (!first.byteLength || looksLikeText(first)) throw new Error("Mirror returned an empty or textual payload");
  const binaryType = contentType.includes("octet-stream");
  if (binaryType && !hasMediaMagic(first) && !isVideoExtension(value)) {
    throw new Error("Binary mirror lacks a video signature or media extension");
  }
  if (!binaryType && !hasMediaMagic(first) && !isVideoExtension(value) && !contentType.startsWith("video/") && !contentType.startsWith("audio/")) {
    throw new Error("Mirror lacks recognizable media bytes");
  }
}

async function resolveFromPage(
  pageUrl: URL, referer: string | undefined, depth: number,
  budget: { pages: number }, attempts: string[], signal: AbortSignal
): Promise<string | null> {
  if (signal.aborted || depth > MAX_MIRROR_DEPTH || budget.pages >= MAX_MIRROR_PAGES) return null;
  budget.pages += 1;
  let html: string;
  try { html = await fetchText(pageUrl.toString(), referer, signal); }
  catch (error) { attempts.push(`${pageUrl.hostname}: ${error instanceof Error ? error.message : "page fetch failed"}`); return null; }
  const links = extractMirrorUrls(html, pageUrl.toString());
  const direct = links.filter(isDirectMirror);
  for (let offset = 0; offset < direct.length && !signal.aborted; offset += MAX_PARALLEL_MEDIA_CHECKS) {
    const batch = direct.slice(offset, offset + MAX_PARALLEL_MEDIA_CHECKS);
    const checked = await Promise.all(batch.map(async candidate => {
      try { await verifyMediaUrl(candidate.toString(), signal); return candidate.toString(); }
      catch (error) {
        attempts.push(`${candidate.hostname}: ${error instanceof Error ? error.message : "media check failed"}`);
        return null;
      }
    }));
    const found = checked.find((value): value is string => value !== null);
    if (found) return found;
  }
  for (const candidate of links.filter(url => isMirrorLanding(url))) {
    if (signal.aborted || budget.pages >= MAX_MIRROR_PAGES) break;
    const resolved = await resolveFromPage(candidate, pageUrl.toString(), depth + 1, budget, attempts, signal);
    if (resolved) return resolved;
  }
  return null;
}

export async function resolveHubCloudDirect(raw: string, env: Env): Promise<string> {
  const landing = safeResolverTarget(raw);
  if (!landing || !isHubCloudLanding(landing.toString())) throw new Error("Resolver target is not an allowed HubCloud landing page");
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(landing.toString()));
  const cacheHash = Array.from(new Uint8Array(digest), byte => byte.toString(16).padStart(2, "0")).join("");
  const cacheKey = "resolve:" + RESOLVE_CACHE_NAMESPACE + cacheHash;
  const signal = AbortSignal.timeout(RESOLVE_DEADLINE_MS);
  if (env.RESOLVE_CACHE) {
    try {
      const cached = await env.RESOLVE_CACHE.get(cacheKey, "text");
      if (typeof cached === "string" && cached.startsWith("https://")) {
        try { await verifyMediaUrl(cached, signal); return cached; }
        catch { /* expired or broken mirror: resolve a fresh target */ }
      }
    } catch { /* cache is best-effort */ }
  }

  const attempts: string[] = [];
  const resolved = await resolveFromPage(landing, undefined, 0, { pages: 0 }, attempts, signal);
  if (!resolved) throw new Error("No HubCloud mirror passed media validation" + (attempts.length ? `: ${attempts.slice(0, 5).join("; ")}` : ""));
  if (env.RESOLVE_CACHE) {
    try { await env.RESOLVE_CACHE.put(cacheKey, resolved, { expirationTtl: RESOLVE_TTL_SECONDS }); }
    catch { /* cache is best-effort */ }
  }
  return resolved;
}
