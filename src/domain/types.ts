export type ProbePolicy = "trustedDirect" | "probe" | "skip";
export type SourceKind = "direct" | "p2p" | "auto";
export type ProbeOutcome = "PASS" | "UNKNOWN" | "FAIL";

export interface UpstreamConfig {
  id: string;
  name: string;
  baseUrl: string;
  kind: SourceKind;
  probePolicy: ProbePolicy;
  enabled: boolean;
  timeoutMs: number;
}

export interface ProxyHeaders {
  request?: Record<string, string>;
  response?: Record<string, string>;
}

export interface BehaviorHints {
  notWebReady?: boolean;
  proxyHeaders?: ProxyHeaders;
  [key: string]: unknown;
}

export interface StreamObject {
  url?: string;
  infoHash?: string;
  fileIdx?: number;
  name?: string;
  title?: string;
  description?: string;
  behaviorHints?: BehaviorHints;
  sources?: string[];
  [key: string]: unknown;
}

export interface NormalizedStream {
  stream: StreamObject;
  sourceId: string;
  sourceName: string;
  sourceKind: SourceKind;
  probePolicy: ProbePolicy;
  sourceOrder: number;
  streamOrder: number;
  mediaType?: "movie" | "series";
}

export interface UpstreamFetchResult {
  source: UpstreamConfig;
  streams: StreamObject[];
  sourceOrder: number;
  error?: string;
}

export interface ProbeResult {
  outcome: ProbeOutcome;
  host: string;
  status?: number;
  ttfbMs?: number;
  headerMs?: number;
  firstByteMs?: number;
  speedMbps?: number;
  sustainedSpeedMbps?: number;
  effectiveMbps?: number;
  supportsRanges?: boolean;
  rangeDegraded?: boolean;
  confidence?: "high" | "medium" | "low";
  finalUrl?: string;
  headroom?: "smooth" | "playable" | "risky" | "unknown";
  reason?: string;
  checkedAt: number;
  contentType?: string;
  magicByteCheck?: "PASS" | "FAIL" | "NOT_APPLICABLE";
  probeState?: "PROBED" | "CACHED";
}

export interface HostHealthRecord {
  okCount: number;
  failCount: number;
  consecutiveFails: number;
  emaTtfbMs: number | null;
  emaSpeedMbps?: number | null;
  cooldownUntil: number;
  updatedAt: number;
}

export interface RankedStream {
  item: NormalizedStream;
  probe?: ProbeResult;
  score: number;
  streamClass: "direct-primary" | "direct-unknown" | "p2p" | "degraded" | "p2p-weak";
  badge: string;
  originalIndex: number;
  mirrorUrls?: string[];
}

export interface AddonManifest {
  id: string;
  version: string;
  name: string;
  description: string;
  resources: string[];
  types: string[];
  idPrefixes: string[];
  catalogs: Array<{ type: string; id: string; name: string }>;
  behaviorHints: {
    configurable: boolean;
    configurationRequired: boolean;
  };
}
