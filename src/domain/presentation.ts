import type { RankedStream, StreamObject } from "./types.ts";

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

function sourceTypeOf(text: string): string | undefined {
  const patterns: Array<[RegExp, string]> = [
    [/\bremux\b/i, "Remux"], [/\bblu[ ._-]?ray\b|\bbluray\b/i, "BluRay"],
    [/\bbdrip\b/i, "BDRip"], [/\bweb[ ._-]?dl\b/i, "WEB-DL"], [/\bweb[ ._-]?rip\b/i, "WEBRip"]
  ];
  return patterns.find(([pattern]) => pattern.test(text))?.[1];
}

function cleanTitle(text: string): string | undefined {
  const first = text.split(/\r?\n/).map(line => line.trim())
    .map(line => line.replace(/^(?:\[[^\]]+\]\s*)+/g, "").trim())
    .find(line => line && !/^\[|^(?:multi audio|dual audio|dv\s*[|·]|hdr\s*[|·])/i.test(line));
  if (!first) return undefined;
  let value = first
    .replace(/^(?:\[[^\]]+\]\s*)+/g, "")
    .replace(/\.(?:mkv|mp4|m4v|avi|mov|webm|ts)$/i, "")
    .replace(/[._]+/g, " ")
    .replace(/\s+/g, " ")
    .trim();
  const cut = value.search(/\b(?:2160p|1080p|720p|480p|4k|uhd|remux|blu[ -]?ray|bluray|web[ ._-]?dl|web[ ._-]?rip|hdrip|brrip|x26[45]|h\.?26[45]|hevc|av1|10bit|8bit|hindi|hin|multi[ ._-]?audio|dual[ ._-]?audio|true)\b/i);
  if (cut > 0) value = value.slice(0, cut).trim();
  value = value.replace(/[\[({]+\s*$/, "").replace(/[\s._-]+$/, "").trim();
  const year = first.match(/\b(19\d{2}|20\d{2})\b/);
  if (year && !new RegExp(`\\(\\s*${year[1]}\\s*\\)`).test(value)) {
    value = value.replace(new RegExp(`\\b${year[1]}\\b`), `(${year[1]})`);
  }
  return value || undefined;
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

function languageCodes(text: string): string[] {
  const codes: string[] = [];
  const add = (code: string) => { if (!codes.includes(code)) codes.push(code); };
  if (/\b(?:hindi|hin|hi)\b|हिन्दी|हिंदी|🇮🇳/iu.test(text)) add("HI");
  if (/\benglish\b|\beng\b|\ben\b|🇬🇧|🇺🇸/iu.test(text)) add("EN");
  if (/\btamil\b|\btam\b|\bta\b/iu.test(text)) add("TA");
  if (/\btelugu\b|\btel\b|\bte\b/iu.test(text)) add("TE");
  if (/\bmalayalam\b|\bmal\b|\bmalay\b/iu.test(text)) add("ML");
  return codes;
}

function formatDescription(entry: RankedStream, direct: boolean): { description: string; videoSize?: number } {
  const stream = entry.item.stream;
  const text = sourceText(stream);
  const lines: string[] = [];
  const title = cleanTitle(text);
  if (title) lines.push(`🎬 ${title}`);

  const codec = /\b(?:hevc|h\.265|x265)\b/i.test(text) ? "HEVC"
    : /\b(?:avc|h\.264|x264)\b/i.test(text) ? "H.264"
    : /\bav1\b/i.test(text) ? "AV1" : undefined;
  const bitDepth = text.match(/\b(10|12|8)\s*bit\b/i)?.[1];
  const hdr: string[] = [];
  if (/\bdolby vision\b|\bDV(?:\s|[.|+-]|$)/i.test(text)) hdr.push("DV");
  if (/\bHDR10\+/i.test(text)) hdr.push("HDR10+");
  else if (/\bHDR10\b/i.test(text)) hdr.push("HDR10");
  else if (/\bHDR\b/i.test(text) && !hdr.includes("HDR10")) hdr.push("HDR");
  const video = [codec, bitDepth ? `${bitDepth}bit` : undefined, ...hdr].filter(Boolean);
  if (video.length) {
    const [first, ...rest] = video;
    lines.push(`🎞️ ${first}${rest.length ? ` ✦ ${rest.join(" ‧ ")}` : ""}`);
  }

  const audioCodec = /\batmos\b/i.test(text) ? "Atmos"
    : /\btruehd\b/i.test(text) ? "TrueHD"
    : /\bdts(?:[ ._-]?hd)?(?:[ ._-]?ma)?\b/i.test(text) ? "DTS"
    : /\bdd\s*\+|\bddp\b|\beac3\b/i.test(text) ? "DD+"
    : /\bac3\b|\bdd\b/i.test(text) ? "AC3"
    : /\baac\b/i.test(text) ? "AAC"
    : /\bflac\b/i.test(text) ? "FLAC" : undefined;
  const channels = text.match(/\b(7\.1|5\.1|2\.0|stereo|mono)\b/i)?.[1];
  const audio = [audioCodec, channels].filter(Boolean);
  if (audio.length) lines.push(`🔊 ${audio.join(" ♫ ")}`);

  const bytes = sizeBytes(stream, text);
  const size = sizeLabel(bytes);
  const peers = text.match(/👤\s*(\d+)/u)?.[1] ?? text.match(/\b(\d+)\s*(?:seeds?|seeders?)\b/i)?.[1];
  const speed = direct ? "⚡ Direct" : peers ? `👤 ${peers} seeds` : undefined;
  const transfer = [size, speed].filter(Boolean);
  if (transfer.length) lines.push(`📦 ${transfer.join(" ‧ ")}`);
  if (direct && entry.probe?.outcome === "PASS") {
    const measuredSpeed = entry.probe.effectiveMbps ?? entry.probe.sustainedSpeedMbps ?? entry.probe.speedMbps;
    const measured = measuredSpeed ? ` • ${measuredSpeed.toFixed(1)} Mbps sustained` : "";
    lines.push(`🩺 HTTP ${entry.probe.status ?? "OK"} • ${Math.round(entry.probe.ttfbMs ?? 0)} ms TTFB${measured}`);
    if (entry.badge === "⚡ Smooth") lines.push("⚡ Smooth buffer headroom");
    else if (entry.badge === "✓ Playable") lines.push("✓ Playable buffer headroom");
    else if (entry.badge === "⚠️ Risky") lines.push("⚠️ Risky buffer headroom");
  }
  const rawRuntime = stream.runtimeSeconds ?? stream.durationSeconds ?? stream.runtime;
  let runtime = typeof rawRuntime === "number" && rawRuntime > 0 ? (rawRuntime > 1000 ? rawRuntime / 1000 : rawRuntime) : undefined;
  const runtimeMatch = text.match(/\b(\d{2,3})\s*min\b/i);
  if (!runtime && runtimeMatch) runtime = Number(runtimeMatch[1]) * 60;
  if (bytes && runtime && runtime > 0) lines.push(`📈 ${(bytes * 8 / runtime / 1_000_000).toFixed(1)} Mbps avg bitrate`);

  const provider = entry.item.sourceName;
  const host = hostLabel(stream, direct);
  const source = [provider, host].filter(Boolean);
  if (source.length) lines.push(`⚙️ ${source.join(" ‧ ")}`);

  const languages = languageCodes(text);
  if (languages.length) lines.push(`🌐 ${languages.join(" ‧ ")}`);

  return { description: lines.join("\n"), videoSize: bytes };
}

export function formatRankedStream(entry: RankedStream): StreamObject {
  const stream = entry.item.stream;
  const direct = !stream.infoHash && entry.item.sourceKind !== "p2p";
  const text = sourceText(stream);
  const resolution = resolutionOf(text);
  const mode = direct ? "Direct" : "P2P";
  const sourceType = sourceTypeOf(text);
  const stars = entry.score >= 85 ? "★★★★★" : entry.score >= 70 ? "★★★★☆" : "★★★☆☆";
  const name = [`${resolution} (${mode})`, sourceType ? `(${sourceType})` : undefined, stars]
    .filter(Boolean).join("\n");
  const formatted = formatDescription(entry, direct);
  const behaviorHints = { ...(stream.behaviorHints ?? {}) };
  if (formatted.videoSize !== undefined) behaviorHints.videoSize = formatted.videoSize;
  if (direct && !behaviorHints.proxyHeaders &&
      (entry.item.probePolicy === "trustedDirect" || entry.probe?.outcome === "PASS")) {
    behaviorHints.notWebReady = false;
  }
  return {
    ...stream,
    name,
    description: formatted.description,
    ...(Object.keys(behaviorHints).length ? { behaviorHints } : {})
  };
}
