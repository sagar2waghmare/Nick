import { getHostHealth } from "./healthStore";
import type {
  Env,
  HostHealthRecord,
  NormalizedStream,
  ProbeResult,
  RankedStream
} from "./types";

function finiteNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) && value >= 0
    ? value
    : null;
}

function isP2P(item: NormalizedStream): boolean {
  return Boolean(item.stream.infoHash) || item.sourceKind === "p2p";
}

function isLandingPageHost(item: NormalizedStream): boolean {
  if (!item.stream.url || isP2P(item)) return false;
  try {
    const host = new URL(item.stream.url).hostname.toLowerCase();
    return /(^|\\.)hubcloud\\./.test(host) ||
      /(^|\\.)gdflix\\./.test(host) ||
      /(^|\\.)filepress\\./.test(host) ||
      /(^|\\.)gdtot\\./.test(host) ||
      /(^|\\.)vcloud\\./.test(host);
  } catch {
    return false;
  }
}

function validDirectUrl(item: NormalizedStream): boolean {
  if (!item.stream.url) return false;
  try {
    const url = new URL(item.stream.url);
    return (url.protocol === "http:" || url.protocol === "https:") &&
      !url.username && !url.password;
  } catch {
    return false;
  }
}

function validInfoHash(value: unknown): boolean {
  return typeof value === "string" &&
    /^[a-zA-Z0-9]{20,128}$/.test(value.trim());
}

function textOf(item: NormalizedStream): string {
  const stream = item.stream;
  return [
    stream.name, stream.title, stream.description, stream.quality,
    stream.resolution, stream.codec, stream.size, stream.fileSize,
    stream.sizeBytes, stream.container
  ]
    .filter((value): value is string | number =>
      typeof value === "string" || typeof value === "number")
    .join(" ")
    .toLowerCase();
}

function excludedByKeyword(item: NormalizedStream, env: Env): boolean {
  const keywords = (env.EXCLUDE_KEYWORDS ?? "")
    .split(",")
    .map(value => value.trim().toLowerCase())
    .filter(Boolean);
  if (!keywords.length) return false;
  const text = textOf(item);
  return keywords.some(keyword => text.includes(keyword));
}

function confirmedFailure(probe?: ProbeResult): boolean {
  if (!probe || probe.outcome !== "FAIL") return false;
  return (
    probe.status === 403 ||
    probe.status === 404 ||
    probe.status === 410 ||
    (typeof probe.status === "number" && probe.status >= 500) ||
    /html|text error/i.test(probe.reason ?? "")
  );
}

export function filterEligibleStreams(
  items: NormalizedStream[],
  probes: Map<number, ProbeResult>,
  env: Env
): NormalizedStream[] {
  return items.filter((item, index) => {
    const p2p = isP2P(item);
    if (p2p) {
      if (!validInfoHash(item.stream.infoHash)) return false;
    } else if (!validDirectUrl(item)) {
      return false;
    }

    if (excludedByKeyword(item, env)) return false;
    if (confirmedFailure(probes.get(index))) return false;
    return true;
  });
}

function resolutionOf(item: NormalizedStream): string {
  const text = textOf(item);
  if (/2160p|4k|uhd/.test(text)) return "2160p";
  if (/1080p|fhd/.test(text)) return "1080p";
  if (/720p|hd/.test(text)) return "720p";
  if (/480p/.test(text)) return "480p";
  return "unknown";
}

function mediaFit(item: NormalizedStream): number {
  const resolution = resolutionOf(item);
  const sizeBytes = finiteNumber(item.stream.size) ??
    finiteNumber(item.stream.fileSize) ??
    finiteNumber(item.stream.sizeBytes);
  const sizeText = textOf(item);
  const oversizedRemux =
    (sizeBytes !== null && sizeBytes > 25 * 1024 ** 3) ||
    (/remux/.test(sizeText) && /(?:26|[3-9]\d|\d{3,})\s?gb/.test(sizeText));

  if (resolution === "1080p") return 20;
  if (resolution === "720p") return 16;
  if (resolution === "2160p") return oversizedRemux ? 8 : 15;
  return 12;
}

function reliabilityScore(record: HostHealthRecord): number {
  if (record.cooldownUntil > Date.now()) return 0;
  if (record.okCount === 0 && record.failCount === 0) return 20;
  const total = record.okCount + record.failCount;
  if (total <= 0) return 20;
  const ratio = record.okCount / total;
  const confidence = Math.min(1, total / 5);
  const observedScore = ratio * 35;
  return Math.round((20 * (1 - confidence) + observedScore * confidence) * 10) / 10;
}

function probeScore(item: NormalizedStream, probe?: ProbeResult): number {
  if (item.probePolicy === "trustedDirect") return 28;
  if (!probe || probe.outcome === "UNKNOWN") return 14;
  if (probe.outcome === "FAIL") return 0;
  if (probe.status === 200) return 20;
  if (probe.status === 206) {
    const ttfb = probe.ttfbMs ?? 1200;
    const bounded = Math.max(300, Math.min(1200, ttfb));
    return Math.round((30 - ((bounded - 300) / 900) * 5) * 10) / 10;
  }
  return 14;
}

function stabilityScore(item: NormalizedStream): number {
  let score = item.stream.url?.startsWith("https://") ? 10 : 6;
  const proxyHeaders = item.stream.behaviorHints?.proxyHeaders;
  score += proxyHeaders ? 2 : 5;
  return score;
}

function directScore(
  item: NormalizedStream,
  probe: ProbeResult | undefined,
  health: HostHealthRecord
): number {
  return Math.min(100,
    reliabilityScore(health) +
    probeScore(item, probe) +
    mediaFit(item) +
    stabilityScore(item)
  );
}

function seedersOf(item: NormalizedStream): number | null {
  const stream = item.stream;
  return finiteNumber(stream.seeders) ??
    finiteNumber(stream.seederCount) ??
    finiteNumber(stream.peers);
}

function p2pSeederScore(item: NormalizedStream): number {
  const seeders = seedersOf(item);
  if (seeders === null) return 18;
  if (seeders <= 0) return 0;
  return Math.min(45, Math.round((Math.log10(seeders + 1) / Math.log10(1001)) * 45));
}

function p2pMediaScore(item: NormalizedStream): number {
  const text = textOf(item);
  const resolution = resolutionOf(item);
  let score = resolution === "1080p" ? 27
    : resolution === "720p" ? 23
    : resolution === "2160p" ? 25
    : resolution === "480p" ? 17
    : 20;

  if (/hevc|h\.265|x265/.test(text)) score += 4;
  else if (/h\.264|avc|x264/.test(text)) score += 3;
  else if (/av1/.test(text)) score += 5;
  return Math.min(35, score);
}

function p2pMetadataScore(item: NormalizedStream): number {
  const stream = item.stream;
  let score = 8;
  if (typeof stream.infoHash === "string" && stream.infoHash.length >= 32) score += 4;
  if (Array.isArray(stream.sources) && stream.sources.length > 0) {
    score += Math.min(4, stream.sources.length);
  }
  if (typeof stream.tracker === "string" && stream.tracker.length > 0) score += 2;
  if (typeof stream.fileIdx === "number") score += 2;
  return Math.min(20, score);
}

function p2pScore(item: NormalizedStream): number {
  return Math.min(100,
    p2pSeederScore(item) +
    p2pMediaScore(item) +
    p2pMetadataScore(item)
  );
}

function getClass(
  item: NormalizedStream,
  probe: ProbeResult | undefined,
  health: HostHealthRecord
): RankedStream["streamClass"] {
  const cooling = health.cooldownUntil > Date.now() ||
    probe?.reason === "Host is in cooldown";
  if (cooling || probe?.outcome === "FAIL" || isLandingPageHost(item)) return "degraded";
  if (isP2P(item)) return "p2p";
  if (
    item.probePolicy === "trustedDirect" ||
    probe?.outcome === "PASS"
  ) return "direct-primary";
  return "direct-unknown";
}

function makeBadge(
  item: NormalizedStream,
  probe: ProbeResult | undefined,
  health: HostHealthRecord
): string {
  const resolution = resolutionOf(item);
  const suffix = resolution === "unknown" ? "" : ` • ${resolution}`;

  if (isLandingPageHost(item)) return `[Web Page${suffix}]`;
  if (health.cooldownUntil > Date.now() ||
      probe?.reason === "Host is in cooldown") return "[Cooldown]";
  if (isP2P(item)) {
    const seeds = seedersOf(item);
    return seeds === null
      ? `[P2P${suffix}]`
      : `[P2P • ${Math.round(seeds)} seeds${suffix}]`;
  }
  if (item.probePolicy === "trustedDirect") return `[⚡ Trusted${suffix}]`;
  if (probe?.outcome === "PASS") {
    const time = typeof probe.ttfbMs === "number"
      ? ` • ${Math.round(probe.ttfbMs)}ms`
      : "";
    const statusLabel = probe.status === 206
      ? "206"
      : probe.status === 200
        ? "HTTP 200"
        : `HTTP ${probe.status ?? "OK"}`;
    return `[${statusLabel}${time}${suffix}]`;
  }
  if (probe?.outcome === "FAIL") return `[HTTP ${probe.status ?? "FAIL"}]`;
  if (item.probePolicy === "skip" || !probe) return `[Probe Skipped${suffix}]`;
  return `[Probe Skipped${suffix}]`;
}

export async function scoreStreams(
  items: NormalizedStream[],
  probes: Map<number, ProbeResult>,
  env: Env
): Promise<RankedStream[]> {
  const eligible = filterEligibleStreams(items, probes, env);
  const healthByHost = new Map<string, Promise<HostHealthRecord>>();
  const maxHealthLookups = 16;

  for (const item of eligible) {
    if (isP2P(item) || !item.stream.url) continue;
    try {
      const host = new URL(item.stream.url).hostname.toLowerCase();
      if (!healthByHost.has(host) && healthByHost.size < maxHealthLookups) {
        healthByHost.set(host, getHostHealth(env, host));
      }
    } catch {
      // Eligibility already validates URLs.
    }
  }

  const neutralHealth: HostHealthRecord = {
    okCount: 0, failCount: 0, consecutiveFails: 0,
    emaTtfbMs: null, cooldownUntil: 0, updatedAt: 0
  };
  const resolvedHealth = new Map<string, HostHealthRecord>();
  await Promise.all([...healthByHost.entries()].map(async ([host, promise]) => {
    resolvedHealth.set(host, await promise);
  }));

  return eligible.map(item => {
    const originalIndex = items.indexOf(item);
    const probe = probes.get(originalIndex);
    let health: HostHealthRecord = neutralHealth;

    if (!isP2P(item) && item.stream.url) {
      try {
        health = resolvedHealth.get(new URL(item.stream.url).hostname.toLowerCase()) ?? neutralHealth;
      } catch {
        // No host health record.
      }
    }

    let score = isP2P(item)
      ? p2pScore(item)
      : directScore(item, probe, health);
    if (isLandingPageHost(item)) score -= 70;
    const notWebReady = item.stream.behaviorHints?.notWebReady === true;
    const probeStatus = probe?.outcome === "PASS" || item.stream.probeStatus === "PASS";
    if (!isP2P(item) && notWebReady && !probeStatus) score -= 35;

    return {
      item,
      probe,
      score: Math.round(score * 10) / 10,
      streamClass: getClass(item, probe, health),
      badge: makeBadge(item, probe, health),
      originalIndex
    };
  }).sort((a, b) => {
    const classOrder: Record<RankedStream["streamClass"], number> = {
      "direct-primary": 0,
      "direct-unknown": 1,
      "p2p": 2,
      "degraded": 3
    };
    return classOrder[a.streamClass] - classOrder[b.streamClass] ||
      b.score - a.score ||
      a.item.sourceOrder - b.item.sourceOrder ||
      a.item.streamOrder - b.item.streamOrder ||
      a.originalIndex - b.originalIndex;
  });
}