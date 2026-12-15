import { getHostHealth } from "../services/hostHealth.ts";
import { getProviderHealth } from "../services/providerHealth.ts";
import { mirrorBucket, releaseFingerprint } from "./deduplication.ts";
import type { Env } from "../config/env.ts";
import type { HostHealthRecord, NormalizedStream, ProbeResult, RankedStream } from "./types.ts";

function finiteNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : null;
}
function isP2P(item: NormalizedStream): boolean {
  return Boolean(item.stream.infoHash) || item.sourceKind === "p2p";
}
function textOf(item: NormalizedStream): string {
  const s = item.stream;
  return [s.name, s.title, s.description, s.quality, s.resolution, s.codec, s.size,
    s.fileSize, s.sizeBytes, s.container, s.filename, s.fileName, s.behaviorHints?.filename]
    .filter((v): v is string | number => typeof v === "string" || typeof v === "number")
    .join(" ").toLowerCase();
}
function normalizedTokens(text: string): string {
  return text.toLowerCase().replace(/[._-]+/g, " ").replace(/\s+/g, " ").trim();
}
function hasHindiIndicator(item: NormalizedStream): boolean {
  const text = textOf(item);
  const explicitHindi = /\bhindi\b|\bhin\b|\bhi\b|हिन्दी|हिंदी/iu.test(text);
  const flag = /🇮🇳/u.test(text);
  const other = /\b(?:tamil|tam|telugu|malayalam|mal|kannada|kan|marathi|bengali|bangla|punjabi|gujarati|odia)\b/iu.test(text);
  const multi = /\bmulti[ ._-]?audio\b|\bdual[ ._-]?audio\b|\bmulti\b/iu.test(text);
  if (multi && !explicitHindi && !flag) return false;
  if (explicitHindi) return true;
  return flag && !other;
}
function hasPreferredLanguage(item: NormalizedStream, language: string): boolean {
  if (language === "hindi" || language === "hi" || language === "hin") return hasHindiIndicator(item);
  if (!language || language === "off" || language === "none" || language === "false") return true;
  const text = textOf(item);
  const escaped = language.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  return new RegExp(`(?:^|[^a-z0-9])${escaped}(?:$|[^a-z0-9])`, "i").test(text);
}
function excludedByKeyword(item: NormalizedStream, env: Env): boolean {
  const text = normalizedTokens(textOf(item));
  const defaults = "cam,hdcam,ts,telesync,hdts,tc,scr,dvdscr,predvd,r5,hdrip";
  const keywords = (env.EXCLUDE_KEYWORDS ?? defaults).split(",").map(x => normalizedTokens(x)).filter(Boolean);
  const builtIn = [
    /\b(?:hd rip|hdrip|web hdrip|webhdrip|cam|hd cam|hd ts|hdts|telesync|tele sync|telecine|dvd scr|dvdscr|pre dvd|r5|screener|workprint)\b/i,
    /\b(?:ts|tc|scr)\b/i
  ];
  return keywords.some(keyword => new RegExp(`(?:^|[^a-z0-9])${keyword.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}(?:$|[^a-z0-9])`, "i").test(text)) || builtIn.some(re => re.test(text));
}
function hasAllowedReleaseTag(item: NormalizedStream): boolean {
  const text = normalizedTokens(textOf(item));
  const allowed = /\b(?:web(?: dl| rip)?|webrip|blu ray|bluray|bdrip|remux|amzn|amazon|nf|netflix|dsnp|disney(?: plus)?|hulu|atvp|apple tv|hbo|max|paramount(?: plus)?|peacock|hotstar|jio|zee5)\b/i;
  const disallowed = /\b(?:dvdrip|brrip|bdrip cam|hdrip|hdtv|tvrip|pdtv|sdtv|screener)\b/i;
  if (disallowed.test(text)) return false;
  if (allowed.test(text)) return true;
  // Direct adapters sometimes expose only a clean resolution/codec label. Permit
  // those links when no hard-blocked source family was detected above.
  return item.sourceKind === "direct" && Boolean(item.stream.url);
}
export function isDeferredTrustedResolver(item: NormalizedStream): boolean {
  if (item.probePolicy !== "trustedDirect" || !item.stream.url) return false;
  try { return /(?:^|\/)resolve\/?$/i.test(new URL(item.stream.url).pathname); }
  catch { return false; }
}

function validDirectUrl(item: NormalizedStream): boolean {
  if (!item.stream.url) return false;
  try { const u = new URL(item.stream.url); return (u.protocol === "http:" || u.protocol === "https:") && !u.username && !u.password; }
  catch { return false; }
}
function validInfoHash(value: unknown): boolean { return typeof value === "string" && /^[a-zA-Z0-9]{20,128}$/.test(value.trim()); }
function seedersOf(item: NormalizedStream): number | null {
  const explicit = finiteNumber(item.stream.seeders) ?? finiteNumber(item.stream.seederCount) ?? finiteNumber(item.stream.peers);
  if (explicit !== null) return explicit;
  const m = textOf(item).match(/👤\s*(\d+)/u) ?? textOf(item).match(/(\d+)\s*(?:seeders?|seeds?)\b/i);
  return m ? Number(m[1]) : null;
}
function confirmedFailure(probe?: ProbeResult): boolean {
  return Boolean(probe?.outcome === "FAIL" || (probe?.status !== undefined && (probe.status >= 400)));
}
export function qualityBucket(item: NormalizedStream): "2160p" | "1080p" | "720p" | "480p" | "other" {
  const text = [item.stream.title, item.stream.behaviorHints?.filename, item.stream.description,
    item.stream.name, item.stream.resolution, item.stream.quality].filter((v): v is string => typeof v === "string").join(" ");
  const numeric = text.match(/\b(2160|1080|720|480|576|540|360|240)p\b/i)?.[1];
  if (numeric === "2160") return "2160p";
  if (numeric === "1080") return "1080p";
  if (numeric === "720") return "720p";
  if (numeric) return "480p";
  if (/\b(?:4k|uhd)\b/i.test(text)) return "2160p";
  if (/\bfhd\b/i.test(text)) return "1080p";
  if (/\bhd\b/i.test(text)) return "720p";
  return "other";
}
function isLandingPageHost(item: NormalizedStream): boolean {
  if (!item.stream.url || isP2P(item)) return false;
  try { const h = new URL(item.stream.url).hostname.toLowerCase(); return /(^|\.)(?:hubcloud|hubcdn|gdflix|filepress|gdtot|vcloud)\./.test(h); }
  catch { return false; }
}
function sizeBytes(item: NormalizedStream): number | null {
  const s = item.stream;
  const direct = finiteNumber(s.sizeBytes) ?? finiteNumber(s.fileSize) ?? finiteNumber(s.size) ?? finiteNumber(s.behaviorHints?.videoSize);
  if (direct !== null && direct > 0) return direct;
  const m = textOf(item).match(/(?:💾\s*)?(\d+(?:\.\d+)?)\s*(gib|gb|g|mib|mb|m)\b/i);
  if (!m) return null;
  return Number(m[1]) * (/^(?:gib|gb|g)$/i.test(m[2]!) ? 1024 ** 3 : 1024 ** 2);
}
function runtimeSeconds(item: NormalizedStream): number | null {
  const s = item.stream;
  for (const key of ["runtimeSeconds", "durationSeconds", "runtime"] as const) {
    const n = finiteNumber(s[key]);
    if (n && n > 0) return n > 1000 ? n / 1000 : n;
  }
  const m = textOf(item).match(/\b(\d{2,3})\s*min\b/i);
  return m ? Number(m[1]) * 60 : null;
}
function bitrateMbps(item: NormalizedStream): number | null {
  const bytes = sizeBytes(item), runtime = runtimeSeconds(item);
  return bytes && runtime ? bytes * 8 / runtime / 1_000_000 : null;
}
export function bufferAssessment(item: NormalizedStream, speedMbps?: number, supportsRanges?: boolean, rangeDegraded?: boolean): { ratio: number | null; label?: string; tier: "smooth" | "playable" | "risky" | "unknown"; adjustment: number; requiredMbps: number | null } {
  const bytes = sizeBytes(item);
  if (!bytes || !Number.isFinite(speedMbps) || !speedMbps || speedMbps <= 0) {
    const tier = rangeDegraded ? "risky" : "unknown";
    return { ratio: null, tier, ...(tier === "risky" ? { label: "⚠️ Risky" } : {}), adjustment: tier === "risky" ? -8 : 0, requiredMbps: null };
  }
  const runtime = runtimeSeconds(item) ?? ((item.mediaType === "series" ? 45 : 120) * 60);
  const requiredMbps = bytes * 8 / runtime / 1_000_000;
  if (!Number.isFinite(requiredMbps) || requiredMbps <= 0) return { ratio: null, tier: "unknown", adjustment: 0, requiredMbps: null };
  const ratio = speedMbps / requiredMbps;
  if (rangeDegraded || ratio < 1.5) return { ratio, tier: "risky", label: "⚠️ Risky", adjustment: -Math.min(24, 8 + Math.max(0, 1.5 - ratio) * 16), requiredMbps };
  if (ratio >= 2.5 && supportsRanges) return { ratio, tier: "smooth", label: "⚡ Smooth", adjustment: 14, requiredMbps };
  return { ratio, tier: "playable", label: "✓ Playable", adjustment: 6, requiredMbps };
}

function mediaFit(item: NormalizedStream, env: Env): number {
  const text = textOf(item), gb = (sizeBytes(item) ?? 0) / 1024 ** 3, q = qualityBucket(item);
  const configured = Number(env.MAX_4K_GB ?? "28");
  const max4k = Number.isFinite(configured) && configured > 0 ? configured : 28;
  let score = /\b(?:hevc|h\.265|x265|av1)\b/i.test(text) ? 12 : /\b(?:h\.264|x264|avc)\b/i.test(text) ? 8 : 3;
  if (/\b(?:web dl|web rip|blu ray|bdrip)\b/i.test(normalizedTokens(text))) score += 8;
  if (/\bremux\b/i.test(text)) score -= gb > max4k && q === "2160p" ? 22 : 3;
  if (gb > 0) {
    const max = q === "2160p" ? max4k : q === "1080p" ? Number(env.MAX_1080P_GB ?? "18") : Number(env.MAX_720P_GB ?? "8");
    if (Number.isFinite(max) && max > 0 && gb > max) score -= Math.min(35, (gb - max) * 2);
    if (gb < 0.25) score -= 8;
  }
  const bitrate = bitrateMbps(item);
  const maxBitrate = q === "2160p" ? Number(env.MAX_4K_BITRATE_MBPS ?? "65") : q === "1080p" ? Number(env.MAX_1080P_BITRATE_MBPS ?? "24") : Number(env.MAX_720P_BITRATE_MBPS ?? "12");
  if (bitrate !== null && Number.isFinite(maxBitrate) && maxBitrate > 0 && bitrate > maxBitrate) score -= Math.min(25, (bitrate - maxBitrate) * 0.4);
  if (/\batmos\b|\btruehd\b|\bdts[ ._-]?hd\b/i.test(text)) score += 5;
  else if (/\bddp?\b|\bac3\b|\b5\.1\b/i.test(text)) score += 3;
  if (/\bmulti[ ._-]?audio\b|\bdual[ ._-]?audio\b/i.test(text)) score += 3;
  if (hasHindiIndicator(item)) score += 8;
  return score;
}
function normalizedSpeed(value: number | null | undefined): number {
  return value && value > 0 ? 100 * (1 - Math.exp(-value / 35)) : 0;
}
function reliabilityRatio(ok: number, fail: number): number {
  const total = Math.max(0, ok) + Math.max(0, fail);
  return total ? (ok + 2) / (total + 4) * 100 : 50;
}
function directScore(item: NormalizedStream, probe: ProbeResult | undefined, host: HostHealthRecord,
  provider: Awaited<ReturnType<typeof getProviderHealth>>, env: Env): number {
  const measured = probe?.effectiveMbps ?? probe?.sustainedSpeedMbps ?? probe?.speedMbps ?? null;
  const headroom = probe?.headroom ?? bufferAssessment(item, measured ?? undefined, probe?.supportsRanges, probe?.rangeDegraded).tier;
  const confidence = probe?.confidence === "high" ? 100 : probe?.confidence === "medium" ? 78 : probe?.confidence === "low" ? 55 : probe?.outcome === "PASS" ? 70 : 42;
  const headroomScore = headroom === "smooth" ? 100 : headroom === "playable" ? 72 : headroom === "risky" ? 0 : 42;
  const live = (normalizedSpeed(measured) * 0.65 + confidence * 0.15 + headroomScore * 0.20) * 0.40;
  const hostSpeed = normalizedSpeed(host.emaSpeedMbps);
  const providerSpeed = normalizedSpeed(provider.emaDeliveredMbps);
  const hostReliability = reliabilityRatio(host.okCount, host.failCount);
  const providerReliability = reliabilityRatio(provider.okCount, provider.failCount);
  const persisted = ((hostSpeed * 0.5 + hostReliability * 0.5) * 0.5 +
    (providerSpeed * 0.5 + providerReliability * 0.5) * 0.5) * 0.25;
  const firstByte = probe?.firstByteMs ?? probe?.ttfbMs ?? host.emaTtfbMs ?? provider.emaLatencyMs ?? probe?.headerMs ?? null;
  const latencyScore = firstByte === null ? 45 : 100 * Math.exp(-Math.max(0, firstByte) / 1200);
  const latency = latencyScore * 0.20;
  const rangeScore = probe?.supportsRanges ? 100 : probe?.rangeDegraded || probe?.status === 200 ? 15 : 55;
  const routeScore = rangeScore * 0.85 + (item.stream.url?.startsWith("https://") ? 15 : 0);
  const route = routeScore * 0.15;
  // Quality/codec/language is deliberately a small tie-breaker, never a speed substitute.
  const tieBreak = headroom === "smooth" ? Math.max(0, Math.min(4, mediaFit(item, env) * 0.08)) : 0;
  return Math.max(0, Math.min(100, live + persisted + latency + route + tieBreak));
}
function p2pScore(item: NormalizedStream, env: Env): number {
  const seeds = seedersOf(item) ?? 0;
  const seedScore = seeds <= 0 ? 0 : Math.min(65, Math.round(Math.log10(seeds + 1) / Math.log10(1001) * 65));
  return Math.min(100, seedScore + mediaFit(item, env) + (seeds >= Number(env.MIN_SEEDERS ?? "5") ? 10 : 0));
}
function classOf(item: NormalizedStream, probe: ProbeResult | undefined, health: HostHealthRecord,
  provider: Awaited<ReturnType<typeof getProviderHealth>>, bufferTier: string, env: Env): RankedStream["streamClass"] {
  if (!isP2P(item)) {
    // Resolver URLs defer media validation until playback; never promote them to
    // verified Direct even if a stale or synthetic probe result is present.
    if (isDeferredTrustedResolver(item)) return "direct-unknown";
    if (health.cooldownUntil > Date.now() || provider.cooldownUntil > Date.now() || probe?.outcome === "FAIL" ||
      probe?.rangeDegraded || bufferTier === "risky") return "degraded";
    if (probe?.outcome === "PASS") return "direct-primary";
    return "direct-unknown";
  }
  return p2pScore(item, env) >= 55 ? "p2p" : "p2p-weak";
}
function badgeOf(item: NormalizedStream, probe: ProbeResult | undefined): string {
  if (probe?.outcome === "PASS") {
    const headroom = bufferAssessment(item, probe.effectiveMbps ?? probe.sustainedSpeedMbps ?? probe.speedMbps, probe.supportsRanges, probe.rangeDegraded);
    if (headroom.tier === "smooth") return "⚡ Smooth";
    if (headroom.tier === "playable") return "✓ Playable";
    if (headroom.tier === "risky") return "⚠️ Risky";
  }
  if (isP2P(item)) return `[P2P • ${Math.round(seedersOf(item) ?? 0)} seeds]`;
  if (probe?.outcome === "PASS") return `[HTTP ${probe.status ?? "OK"} • ${Math.round(probe.ttfbMs ?? 0)}ms${probe.speedMbps ? ` • ${probe.speedMbps.toFixed(1)}Mbps` : ""}]`;
  return item.probePolicy === "trustedDirect" ? "[Direct • resolver-verified]" : "[Direct • unverified]";
}
function compareRanked(a: RankedStream, b: RankedStream): number {
  const order: Record<RankedStream["streamClass"], number> = {
    "direct-primary": 0, "direct-unknown": 1, p2p: 2, degraded: 3, "p2p-weak": 4
  };
  return order[a.streamClass] - order[b.streamClass] || b.score - a.score ||
    a.item.sourceOrder - b.item.sourceOrder || a.item.streamOrder - b.item.streamOrder || a.originalIndex - b.originalIndex;
}
function compareRankedWithLanguage(a: RankedStream, b: RankedStream, language: string): number {
  const classOrder: Record<RankedStream["streamClass"], number> = {
    "direct-primary": 0, "direct-unknown": 1, p2p: 2, degraded: 3, "p2p-weak": 4
  };
  const tierOrder: Record<string, number> = { "2160p": 0, "1080p": 1, "720p": 2, "480p": 3, other: 4 };
  const tier = tierOrder[qualityBucket(a.item)] - tierOrder[qualityBucket(b.item)];
  const preferred = Number(hasPreferredLanguage(b.item, language)) - Number(hasPreferredLanguage(a.item, language));
  return classOrder[a.streamClass] - classOrder[b.streamClass] || tier || preferred ||
    b.score - a.score || a.item.sourceOrder - b.item.sourceOrder ||
    a.item.streamOrder - b.item.streamOrder || a.originalIndex - b.originalIndex;
}

export function filterEligibleStreams(items: NormalizedStream[], probes: Map<number, ProbeResult>, env: Env): NormalizedStream[] {
  const base = items.filter((item, index) => {
    const p2p = isP2P(item);
    if (p2p ? !validInfoHash(item.stream.infoHash) : !validDirectUrl(item)) return false;
    if (excludedByKeyword(item, env) || !hasAllowedReleaseTag(item) || confirmedFailure(probes.get(index))) return false;
    if (!["2160p", "1080p", "720p"].includes(qualityBucket(item))) return false;
    if (item.stream.behaviorHints?.notWebReady === true && probes.get(index)?.outcome !== "PASS") return false;
    if (/\[web page\]/i.test(textOf(item)) || isLandingPageHost(item)) return false;
    return true;
  });
  // Language is a ranking preference, never an eligibility filter. This keeps
  // non-Hindi alternatives available as fallbacks in every quality tier.
  const p2p = base.filter(isP2P);
  const min = Math.max(1, Math.floor(Number(env.MIN_SEEDERS ?? "5") || 5));
  const qualifying = p2p.filter(x => (seedersOf(x) ?? -1) >= min);
  const floor = qualifying.length ? min : 1;
  return base.filter(x => !isP2P(x) || (seedersOf(x) ?? -1) >= floor);
}
export async function scoreStreams(items: NormalizedStream[], probes: Map<number, ProbeResult>, env: Env): Promise<RankedStream[]> {
  const eligible = filterEligibleStreams(items, probes, env);
  const hostPromises = new Map<string, Promise<HostHealthRecord>>();
  const providerPromises = new Map<string, Promise<Awaited<ReturnType<typeof getProviderHealth>>>>();
  for (const item of eligible) {
    if (isP2P(item)) continue;
    if (item.stream.url) {
      try {
        const host = new URL(item.stream.url).hostname.toLowerCase();
        if (!hostPromises.has(host) && hostPromises.size < 32) hostPromises.set(host, getHostHealth(env, host));
      } catch { /* validated above */ }
    }
    if (!providerPromises.has(item.sourceId) && providerPromises.size < 32) providerPromises.set(item.sourceId, getProviderHealth(env, item.sourceId));
  }
  const neutralHost: HostHealthRecord = { okCount: 0, failCount: 0, consecutiveFails: 0, emaTtfbMs: null, emaSpeedMbps: null, cooldownUntil: 0, updatedAt: 0 };
  const hostHealth = new Map<string, HostHealthRecord>();
  const providerHealth = new Map<string, Awaited<ReturnType<typeof getProviderHealth>>>();
  await Promise.all([
    ...[...hostPromises].map(async ([key, value]) => hostHealth.set(key, await value)),
    ...[...providerPromises].map(async ([key, value]) => providerHealth.set(key, await value))
  ]);
  const ranked = eligible.map(item => {
    const originalIndex = items.indexOf(item), probe = probes.get(originalIndex);
    let host = neutralHost;
    if (!isP2P(item) && item.stream.url) {
      try { host = hostHealth.get(new URL(item.stream.url).hostname.toLowerCase()) ?? neutralHost; } catch { /* validated */ }
    }
    const provider = providerHealth.get(item.sourceId) ?? {
      providerId: item.sourceId, okCount: 0, failCount: 0, consecutiveFails: 0,
      emaLatencyMs: null, emaDeliveredMbps: null, cooldownUntil: 0, halfOpenLeaseUntil: 0, updatedAt: 0
    };
    const measured = probe?.effectiveMbps ?? probe?.sustainedSpeedMbps ?? probe?.speedMbps;
    const buffer = bufferAssessment(item, measured, probe?.supportsRanges, probe?.rangeDegraded);
    const streamClass = classOf(item, probe, host, provider, buffer.tier, env);
    const score = isP2P(item) ? p2pScore(item, env) : directScore(item, probe, host, provider, env);
    return { item, probe, score: Math.round(score * 10) / 10, streamClass,
      badge: badgeOf(item, probe), originalIndex } satisfies RankedStream;
  });
  const preferredLanguage = (env.LANGUAGE_FILTER ?? "hindi").trim().toLowerCase();
  const languagePreference = ["off", "none", "false"].includes(preferredLanguage) ? "" : preferredLanguage;
  ranked.sort((a, b) => compareRankedWithLanguage(a, b, languagePreference));

  // Edge-proxy penalty is applied only when an unproxied Direct is at least as fast.
  for (const candidate of ranked) {
    if (candidate.streamClass !== "direct-primary" || !candidate.item.stream.url) continue;
    const url = candidate.item.stream.url.toLowerCase();
    if (!/(?:edge[-.]proxy|workers\.dev|mediaflow|stremthru)/.test(url)) continue;
    const speed = candidate.probe?.effectiveMbps ?? candidate.probe?.sustainedSpeedMbps ?? candidate.probe?.speedMbps ?? 0;
    const hasEqualDirect = ranked.some(other => other !== candidate && other.streamClass === "direct-primary" &&
      other.item.stream.url && !/(?:edge[-.]proxy|workers\.dev|mediaflow|stremthru)/.test(other.item.stream.url.toLowerCase()) &&
      (other.probe?.effectiveMbps ?? other.probe?.sustainedSpeedMbps ?? other.probe?.speedMbps ?? 0) >= speed * 0.95);
    if (hasEqualDirect) candidate.score = Math.max(0, Math.round((candidate.score - 3) * 10) / 10);
  }
  ranked.sort((a, b) => compareRankedWithLanguage(a, b, languagePreference));

  const configuredPerBucket = Number(env.MAX_PER_PROVIDER_QUALITY ?? "1");
  const perBucket = Number.isFinite(configuredPerBucket) ? Math.max(1, Math.min(6, Math.floor(configuredPerBucket))) : 1;
  const selected = new Map<string, RankedStream>();
  const counts = new Map<string, number>();
  for (const candidate of ranked) {
    const mode = isP2P(candidate.item) ? "p2p" : "direct";
    const key = `${mode}|${candidate.item.sourceId}|${qualityBucket(candidate.item)}`;
    const count = counts.get(key) ?? 0;
    if (count < perBucket) { selected.set(`${key}|${count}`, candidate); counts.set(key, count + 1); }
  }
  const output = [...selected.values()].sort((a, b) => compareRankedWithLanguage(a, b, languagePreference));
  for (const primary of output) {
    if (isP2P(primary.item)) continue;
    const key = releaseFingerprint(primary);
    if (!key) continue;
    primary.mirrorUrls = ranked.filter(candidate => candidate !== primary && !isP2P(candidate.item) &&
      releaseFingerprint(candidate) === key && mirrorBucket(candidate) === mirrorBucket(primary) &&
      candidate.item.stream.url && candidate.item.stream.url !== primary.item.stream.url)
      .map(candidate => candidate.item.stream.url!);
  }
  const max = Math.max(1, Math.min(12, Math.floor(Number(env.MAX_STREAMS ?? "6") || 6)));
  return env.GLOBAL_BEST_ONLY?.trim().toLowerCase() === "true" ? output.slice(0, 1) : output.slice(0, max);
}
