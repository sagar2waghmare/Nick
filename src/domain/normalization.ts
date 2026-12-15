import {
  type BehaviorHints,
  type NormalizedStream,
  type ProbePolicy,
  type SourceKind,
  type StreamObject,
  type UpstreamConfig,
  type UpstreamFetchResult
} from "./types.ts";
import type { Env } from "../config/env.ts";

const POLICIES = new Set<ProbePolicy>(["trustedDirect", "probe", "skip"]);
const KINDS = new Set<SourceKind>(["direct", "p2p", "auto"]);
const MAX_UPSTREAMS = 8;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function nonEmpty(value: unknown): value is string {
  return typeof value === "string" && value.trim().length > 0;
}

function parseSource(value: unknown): UpstreamConfig | null {
  if (!isRecord(value)) return null;
  const { id, name, baseUrl, kind, probePolicy, enabled, timeoutMs } = value;

  if (
    !nonEmpty(id) || !nonEmpty(name) || !nonEmpty(baseUrl) ||
    typeof kind !== "string" || !KINDS.has(kind as SourceKind) ||
    typeof probePolicy !== "string" || !POLICIES.has(probePolicy as ProbePolicy)
  ) return null;

  let parsed: URL;
  try {
    parsed = new URL(baseUrl);
  } catch {
    return null;
  }

  if (parsed.protocol !== "https:" || parsed.username || parsed.password) {
    return null;
  }

  return {
    id: id.trim(),
    name: name.trim(),
    baseUrl: parsed.toString(),
    kind: kind as SourceKind,
    probePolicy: probePolicy as ProbePolicy,
    enabled: enabled !== false,
    timeoutMs: typeof timeoutMs === "number" && Number.isFinite(timeoutMs) && timeoutMs > 0
      ? Math.min(4000, Math.max(1000, Math.round(timeoutMs)))
      : 2200
  };
}

export function getUpstreams(env: Env): UpstreamConfig[] {
  if (!env.UPSTREAMS_JSON) return [];
  try {
    const parsed: unknown = JSON.parse(env.UPSTREAMS_JSON);
    if (!Array.isArray(parsed)) return [];
    const result: UpstreamConfig[] = [];
    const ids = new Set<string>();

    for (const item of parsed) {
      if (result.length >= MAX_UPSTREAMS) break;
      const source = parseSource(item);
      if (!source || !source.enabled || ids.has(source.id)) continue;
      ids.add(source.id);
      result.push(source);
    }
    return result;
  } catch {
    return [];
  }
}


function isTrustedHdHubDirectUrl(value: string): boolean {
  try {
    const parsed = new URL(value);
    const host = parsed.hostname.toLowerCase();
    if (/(^|\.)pixeldrain\.(?:com|dev|net)$/.test(host) &&
        /^\/api\/file\/[a-zA-Z0-9_-]+\/?$/.test(parsed.pathname)) return true;
    const trustedR2Object = /(^|\.)r2\.cloudflarestorage\.com$/.test(host) &&
      /^\/(?:hub|hax)\//i.test(parsed.pathname) &&
      (parsed.searchParams.has("X-Amz-Signature") || parsed.searchParams.has("x-amz-signature"));
    if (trustedR2Object) return true;
    const trustedCdnHost =
      /(^|\.)workers\.dev$/.test(host) ||
      /(^|\.)r2\.dev$/.test(host) ||
      /(^|\.)googleapis\.com$/.test(host) ||
      /(^|\.)fsl(?:v2)?\.[a-z0-9.-]+$/.test(host) ||
      /(^|\.)cdn\.[a-z0-9.-]+$/.test(host);
    const directMediaPath = /\.(?:mkv|mp4|m4v|mov|webm|avi|ts)(?:$|\?)/i.test(parsed.pathname + parsed.search);
    return trustedCdnHost && directMediaPath;
  } catch { return false; }
}

function normalizeProxyHeaders(value: unknown): BehaviorHints["proxyHeaders"] | undefined {
  if (!isRecord(value)) return undefined;
  const result: NonNullable<BehaviorHints["proxyHeaders"]> = {};

  for (const kind of ["request", "response"] as const) {
    const headers = value[kind];
    if (!isRecord(headers)) continue;
    const clean: Record<string, string> = {};
    for (const [key, val] of Object.entries(headers)) {
      if (typeof val === "string") clean[key] = val;
    }
    if (Object.keys(clean).length) result[kind] = clean;
  }
  return result;
}

function normalizeHints(value: unknown): BehaviorHints | undefined {
  if (!isRecord(value)) return undefined;
  const hints: BehaviorHints = { ...value };
  if (isRecord(value.proxyHeaders)) {
    const proxyHeaders = normalizeProxyHeaders(value.proxyHeaders);
    const hasProxyHeaders = Boolean(
      proxyHeaders && (Object.keys(proxyHeaders.request ?? {}).length || Object.keys(proxyHeaders.response ?? {}).length)
    );
    if (hasProxyHeaders) {
      hints.proxyHeaders = proxyHeaders;
      hints.notWebReady = true;
    } else {
      delete hints.proxyHeaders;
    }
  }
  return hints;
}

function validStreamUrl(value: unknown): value is string {
  if (!nonEmpty(value)) return false;
  try {
    const url = new URL(value);
    return (url.protocol === "https:" || url.protocol === "http:") &&
      !url.username && !url.password;
  } catch {
    return false;
  }
}

function normalizeStream(value: unknown): StreamObject | null {
  if (!isRecord(value)) return null;
  const url = validStreamUrl(value.url) ? value.url : undefined;
  const infoHash = nonEmpty(value.infoHash) ? value.infoHash.trim() : undefined;
  if (!url && !infoHash) return null;

  const stream: StreamObject = { ...value };
  if (url) stream.url = url;
  else delete stream.url;
  if (infoHash) stream.infoHash = infoHash;

  const hints = normalizeHints(value.behaviorHints);
  if (hints) stream.behaviorHints = hints;
  else delete stream.behaviorHints;

  if (
    typeof value.fileIdx === "number" &&
    Number.isInteger(value.fileIdx) &&
    value.fileIdx >= 0
  ) stream.fileIdx = value.fileIdx;

  return stream;
}

export function extractStreams(payload: unknown): StreamObject[] {
  if (!isRecord(payload) || !Array.isArray(payload.streams)) return [];
  return payload.streams
    .map(normalizeStream)
    .filter((stream): stream is StreamObject => stream !== null);
}

export function normalizeUpstreamResults(
  results: UpstreamFetchResult[]
): NormalizedStream[] {
  const normalized: NormalizedStream[] = [];

  for (const result of results) {
    result.streams.forEach((stream, streamOrder) => {
      const streamUrl = stream.url;
      const trustedDirect = result.source.id.toLowerCase() === "hdhub" &&
        Boolean(streamUrl && isTrustedHdHubDirectUrl(streamUrl));
      const normalizedStream: StreamObject = { ...stream,
        ...(nonEmpty(stream.name) ? {} : { name: result.source.name })
      };
      if (trustedDirect && normalizedStream.behaviorHints && !normalizedStream.behaviorHints.proxyHeaders) {
        normalizedStream.behaviorHints = { ...normalizedStream.behaviorHints, notWebReady: false };
      }
      normalized.push({
        stream: normalizedStream,
        sourceId: result.source.id,
        sourceName: result.source.name,
        sourceKind: result.source.kind,
        probePolicy: trustedDirect ? "trustedDirect" : result.source.probePolicy,
        sourceOrder: result.sourceOrder,
        streamOrder
      });
    });
  }

  return normalized.sort((a, b) =>
    a.sourceOrder - b.sourceOrder || a.streamOrder - b.streamOrder
  );
}
