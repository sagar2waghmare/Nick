import type { NormalizedStream } from "./types";

function headerSignature(value: unknown): string {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return "";
  }

  const entries = Object.entries(value as Record<string, unknown>)
    .filter((entry): entry is [string, string] => typeof entry[1] === "string")
    .map(([key, val]) => [key.toLowerCase(), val] as const)
    .sort(([ak, av], [bk, bv]) => ak.localeCompare(bk) || av.localeCompare(bv));

  return JSON.stringify(entries);
}

function keyOf(item: NormalizedStream): string | null {
  const stream = item.stream;
  if (typeof stream.infoHash === "string" && stream.infoHash.trim()) {
    const hash = stream.infoHash.trim().toLowerCase().replace(/^0x/, "");
    const fileIdx = Number.isInteger(stream.fileIdx) && (stream.fileIdx ?? -1) >= 0
      ? stream.fileIdx
      : 0;
    return `p2p:${hash}:${fileIdx}`;
  }
  if (typeof stream.url === "string" && stream.url.trim()) {
    return `http:${stream.url}:${headerSignature(stream.behaviorHints?.proxyHeaders?.request)}`;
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
