import type { NormalizedStream, RankedStream } from "./types.ts";

export function canonicalizeMediaUrl(raw: string): string | null {
  try {
    const url = new URL(raw);
    if (url.protocol !== "https:" && url.protocol !== "http:") return null;
    if (url.username || url.password) return null;
    url.hash = "";
    url.hostname = url.hostname.toLowerCase();
    if ((url.protocol === "https:" && url.port === "443") || (url.protocol === "http:" && url.port === "80")) url.port = "";
    url.searchParams.sort();
    return url.toString();
  } catch { return null; }
}

function keyOf(item: NormalizedStream): string | null {
  const stream = item.stream;
  if (typeof stream.infoHash === "string" && stream.infoHash.trim()) {
    const hash = stream.infoHash.trim().toLowerCase().replace(/^0x/, "");
    return `p2p:${hash}`;
  }
  if (typeof stream.url === "string" && stream.url.trim()) {
    try {
      const canonical = canonicalizeMediaUrl(stream.url);
      return canonical ? `http:${canonical}` : null;
    } catch { return null; }
  }
  return null;
}

export function deduplicateStreams(items: NormalizedStream[]): NormalizedStream[] {
  const seen = new Set<string>();
  const result: NormalizedStream[] = [];
  for (const item of items) {
    const key = keyOf(item);
    if (key === null || seen.has(key)) continue;
    seen.add(key);
    result.push(item);
  }
  return result;
}

export function releaseFingerprint(entry: RankedStream): string | null {
  const stream = entry.item.stream;
  const raw = [stream.behaviorHints?.filename, stream.filename, stream.fileName]
    .find((value): value is string => typeof value === "string" && value.trim().length > 0);
  if (!raw) return null;
  const normalized = raw.toLowerCase()
    .replace(/\.(?:mkv|mp4|m4v|mov|avi|webm|ts)$/i, "")
    .replace(/\b(?:2160p?|1080p?|720p?|480p?|4k|uhd|hevc|h\.?265|x265|av1|avc|h\.?264|x264|web[ ._-]?dl|web[ ._-]?rip|bluray|blu[ ._-]?ray|remux|hindi|english|multi[ ._-]?audio|dual[ ._-]?audio)\b/gi, " ")
    .replace(/\b\d+(?:\.\d+)?\s*(?:gb|gib|mb|mib)\b/gi, " ")
    .replace(/[._-]+/g, " ").replace(/\s+/g, " ").trim();
  if (normalized.length < 8) return null;
  const mode = stream.infoHash || entry.item.sourceKind === "p2p" ? "p2p" : "direct";
  return `${mode}:${normalized}`;
}

export function mirrorBucket(entry: RankedStream): string {
  const stream = entry.item.stream;
  const text = [stream.name, stream.title, stream.description, stream.codec, stream.behaviorHints?.filename].filter(x => typeof x === "string").join(" ").toLowerCase();
  const quality = /2160p|4k|uhd/.test(text) ? "2160p" : /1080p/.test(text) ? "1080p" : /720p/.test(text) ? "720p" : "other";
  const codec = /\b(?:hevc|h\.?265|x265)\b/.test(text) ? "hevc" : /\bav1\b/.test(text) ? "av1" : /\b(?:avc|h\.?264|x264)\b/.test(text) ? "avc" : "unknown";
  const size = Number(stream.sizeBytes ?? stream.fileSize ?? stream.size ?? stream.behaviorHints?.videoSize);
  const sizeBucket = !Number.isFinite(size) || size <= 0 ? "unknown" : size < 1024 ** 3 ? "lt1g" : size < 3 * 1024 ** 3 ? "1to3g" : size < 8 * 1024 ** 3 ? "3to8g" : size < 15 * 1024 ** 3 ? "8to15g" : "15gplus";
  return `${quality}|${codec}|${sizeBucket}`;
}

/** Retain the best-ranked release while preserving its remaining Direct mirrors as backups. */
export function deduplicateRankedStreams(items: RankedStream[]): RankedStream[] {
  const byRelease = new Map<string, RankedStream>();
  const result: RankedStream[] = [];
  for (const entry of items) {
    const releaseKey = releaseFingerprint(entry);
    if (!releaseKey) { result.push(entry); continue; }
    const key = `${releaseKey}|${mirrorBucket(entry)}`;
    const primary = byRelease.get(key);
    if (!primary) { byRelease.set(key, entry); result.push(entry); continue; }
    const direct = !entry.item.stream.infoHash && entry.item.sourceKind !== "p2p";
    if (direct && entry.item.stream.url && entry.item.stream.url !== primary.item.stream.url) {
      const mirrors = new Set((primary.mirrorUrls ?? []).filter(url => url !== primary.item.stream.url));
      mirrors.add(entry.item.stream.url);
      primary.mirrorUrls = [...mirrors];
    }
  }
  return result;
}
