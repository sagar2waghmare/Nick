import type { RankedStream, StreamObject } from "./types.ts";
import { isDeferredTrustedResolver } from "./ranking.ts";

function sourceText(stream: StreamObject): string {
  return [stream.title, stream.description, stream.behaviorHints?.filename,
    stream.name, stream.filename, stream.fileName]
    .filter((value): value is string => typeof value === "string")
    .join("\n");
}

function resolutionOf(text: string): string {
  const numeric = text.match(/\b(2160|1080|720|480)p\b/i);
  if (numeric) return numeric[1] === "2160" ? "4K" : `${numeric[1]}p`;
  if (/\b(?:4k|uhd)\b/i.test(text)) return "4K";
  if (/\bfhd\b/i.test(text)) return "1080p";
  if (/\bhd\b/i.test(text)) return "720p";
  return "HD";
}

function sizeBytes(stream: StreamObject, text: string): number | undefined {
  const existing = stream.behaviorHints?.videoSize;
  if (typeof existing === "number" && Number.isFinite(existing) && existing > 0) return Math.round(existing);
  for (const candidate of [stream.sizeBytes, stream.fileSize, stream.size]) {
    if (typeof candidate === "number" && Number.isFinite(candidate) && candidate > 0) return Math.round(candidate);
    if (typeof candidate === "string") text += ` ${candidate}`;
  }
  const match = text.match(/(?:💾\s*)?(\d+(?:\.\d+)?)\s*(GiB|GB|G|MiB|MB|M)\b/i);
  if (!match) return undefined;
  const amount = Number(match[1]);
  const unit = match[2]!.toUpperCase();
  const multiplier = unit.startsWith("G") ? 1024 ** 3 : 1024 ** 2;
  return Math.round(amount * multiplier);
}

function sizeLabel(bytes?: number): string | undefined {
  if (!bytes || !Number.isFinite(bytes) || bytes <= 0) return undefined;
  return `${(bytes / 1024 ** 3).toFixed(2).replace(/0+$/, "").replace(/\.$/, "")} GB`;
}

function hostLabel(stream: StreamObject, direct: boolean): string | undefined {
  const text = sourceText(stream);
  const marker = text.match(/⚙️?\s*([^\n]+)/u);
  if (marker) {
    const value = marker[1]!.replace(/\s+/g, " ").trim();
    const first = value.split(/[|·]/)[0]?.trim();
    if (first) return first;
  }
  if (!direct || !stream.url) return undefined;
  try {
    const host = new URL(stream.url).hostname.toLowerCase();
    if (host.includes("pixeldrain")) return "PixelDrain";
    if (host.includes("workers.dev")) return "FSLv2";
    if (host.includes("r2.dev") || host.includes("r2.cloudflarestorage.com")) return "R2";
    if (host.includes("googleapis")) return "Google CDN";
    return host.replace(/^www\./, "").split(".")[0]!.replace(/[-_]/g, " ");
  } catch { return undefined; }
}

function isP2P(entry: RankedStream): boolean {
  return Boolean(entry.item.stream.infoHash) || entry.item.sourceKind === "p2p";
}

function codecOf(text: string): string | undefined {
  return /\b(?:hevc|h\.?265|x265)\b/i.test(text) ? "HEVC"
    : /\b(?:avc|h\.?264|x264)\b/i.test(text) ? "H.264"
    : /\bav1\b/i.test(text) ? "AV1" : undefined;
}

function languageOf(text: string): string | undefined {
  if (/\b(?:hindi|hin)\b|हिन्दी|हिंदी|🇮🇳/iu.test(text)) return "Hindi";
  if (/\b(?:tamil|tam)\b/iu.test(text)) return "Tamil";
  if (/\b(?:telugu|tel)\b/iu.test(text)) return "Telugu";
  if (/\bmalayalam\b|\bmal\b/iu.test(text)) return "Malayalam";
  if (/\benglish\b|\beng\b|🇬🇧|🇺🇸/iu.test(text)) return "English";
  return undefined;
}

export function starRating(entry: RankedStream): number {
  const p2p = isP2P(entry);
  const direct = !p2p;
  const rangeDegraded = entry.probe?.rangeDegraded === true || entry.probe?.status === 200 && entry.probe?.supportsRanges !== true;
  const headroom = entry.probe?.headroom ?? (entry.badge === "⚡ Smooth" ? "smooth" : entry.badge === "✓ Playable" ? "playable" : entry.badge === "⚠️ Risky" ? "risky" : "unknown");
  if (isDeferredTrustedResolver(entry.item)) return 3;
  if (direct && (entry.streamClass === "degraded" || headroom === "risky")) return 1;
  let rating = entry.score >= 85 ? 5 : entry.score >= 70 ? 4 : entry.score >= 55 ? 3 : entry.score >= 35 ? 2 : 1;
  if (p2p) return Math.min(3, Math.max(1, rating));
  if (rangeDegraded) return Math.min(2, Math.max(1, rating));
  if (rating >= 5 && !(headroom === "smooth" && entry.probe?.supportsRanges === true && entry.streamClass === "direct-primary")) rating = 4;
  if (rating === 4 && !(["smooth", "playable"].includes(headroom) && entry.probe?.supportsRanges === true)) rating = 3;
  if (rating === 3 && headroom === "risky") rating = 1;
  // Avoid accidentally awarding a top tier to a degraded/unverified route.
  if (entry.streamClass !== "direct-primary" && rating > 3) rating = 3;
  return rating;
}

export function starString(rating: number): string {
  const safe = Math.max(1, Math.min(5, Math.floor(rating)));
  return "★".repeat(safe) + "☆".repeat(5 - safe);
}

function formatDescription(entry: RankedStream, direct: boolean): string {
  const stream = entry.item.stream;
  const text = sourceText(stream);
  const lines: string[] = [];
  const bytes = sizeBytes(stream, text);
  const size = sizeLabel(bytes);
  if (!direct) {
    const peers = typeof stream.seeders === "number" ? stream.seeders
      : typeof stream.seederCount === "number" ? stream.seederCount
      : Number(text.match(/👤\s*(\d+)/u)?.[1] ?? text.match(/\b(\d+)\s*(?:seeds?|seeders?)\b/i)?.[1] ?? 0);
    lines.push(`👤 ${Math.max(0, peers)} seeders`);
  } else if (entry.probe?.outcome === "PASS") {
    const speed = entry.probe.effectiveMbps ?? entry.probe.sustainedSpeedMbps ?? entry.probe.speedMbps;
    const firstByte = entry.probe.firstByteMs ?? entry.probe.ttfbMs ?? entry.probe.headerMs;
    const headroom = entry.probe.headroom ?? (entry.badge === "⚡ Smooth" ? "smooth" : entry.badge === "✓ Playable" ? "playable" : entry.badge === "⚠️ Risky" ? "risky" : "unknown");
    const status = entry.probe.rangeDegraded || entry.probe.status === 200 && !entry.probe.supportsRanges ? "No Seek" :
      headroom === "smooth" ? "Smooth" : headroom === "playable" ? "Playable" : headroom === "risky" ? "Buffer Risk" : "Unrated";
    lines.push(`${headroom === "risky" || status === "No Seek" ? "⚠️" : "⚡"} ${speed && speed > 0 ? `${speed.toFixed(1)} Mbps` : "Speed unmeasured"} · ${firstByte !== undefined ? `${Math.round(firstByte)}ms` : "TTFB n/a"} · ${status}`);
  } else if (isDeferredTrustedResolver(entry.item)) {
    lines.push("Direct Resolver · Verified on play");
  } else {
    lines.push("Unprobed · Speed/TTFB unavailable");
  }

  const provider = entry.item.sourceName || entry.item.sourceId;
  const route = direct
    ? ((/(?:edge[ .-]?proxy|workers\.dev|mediaflow|stremthru)/i.test(`${stream.url ?? ""} ${text}`)) ? "Edge Proxy"
      : hostLabel(stream, true) === "R2" ? "R2 Direct" : `${hostLabel(stream, true) ?? "CDN"} Direct`)
    : "P2P";
  const mirrors = direct && (entry.mirrorUrls?.length ?? 0) > 0 ? ` · +${entry.mirrorUrls!.length} mirrors` : "";
  lines.push(`🎬 ${provider} · ${route}${mirrors}`);

  const codec = codecOf(text);
  const language = languageOf(text);
  const details = [codec, language, size].filter(Boolean);
  lines.push(`🎞️ ${details.length ? details.join(" · ") : "Media details unavailable"}`);
  return lines.join("\n");
}

export function formatRankedStream(entry: RankedStream): StreamObject {
  const stream = entry.item.stream;
  const direct = !isP2P(entry);
  const resolution = resolutionOf(sourceText(stream));
  const rating = starRating(entry);
  const stars = starString(rating);
  const name = direct
    ? `${rating === 5 ? "⚡ " : ""}${resolution} • ${stars}`
    : `P2P ${resolution} • ${stars}`;
  const behaviorHints = { ...(stream.behaviorHints ?? {}) };
  const bytes = sizeBytes(stream, sourceText(stream));
  if (bytes !== undefined) behaviorHints.videoSize = bytes;
  if (direct && !behaviorHints.proxyHeaders &&
      (entry.item.probePolicy === "trustedDirect" || entry.probe?.outcome === "PASS")) {
    behaviorHints.notWebReady = false;
  }
  return {
    ...stream,
    name,
    description: formatDescription(entry, direct),
    ...(Object.keys(behaviorHints).length ? { behaviorHints } : {})
  };
}
