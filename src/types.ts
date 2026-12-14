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
}

export interface Env {
  ADDON_NAME?: string;
  ADDON_VERSION?: string;
  UPSTREAMS_JSON?: string;
  EXCLUDE_KEYWORDS?: string;
  HOST_HEALTH?: KVNamespace;
  NUVIO_GDRIVE?: Fetcher;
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
  reason?: string;
  checkedAt: number;
}

export interface HostHealthRecord {
  okCount: number;
  failCount: number;
  consecutiveFails: number;
  emaTtfbMs: number | null;
  cooldownUntil: number;
  updatedAt: number;
}

export interface RankedStream {
  item: NormalizedStream;
  probe?: ProbeResult;
  score: number;
  streamClass: "direct-primary" | "direct-unknown" | "p2p" | "degraded";
  badge: string;
  originalIndex: number;
}

export interface AddonManifest {
  id: string;
  version: string;
  name: string;
  description: string;
  resources: string[];
  types: string[];
  catalogs: Array<{ type: string; id: string; name: string }>;
  behaviorHints: {
    configurable: boolean;
    configurationRequired: boolean;
  };
}

export const GLOBAL_DEADLINE_MS = 4500;
export const UPSTREAM_TIMEOUT_MS = 2800;
export const PROBE_TIMEOUT_MS = 1200;
export const MAX_CONCURRENT_FETCHES = 4;
export const MAX_PROBES_PER_REQUEST = 3;

export const DEFAULT_UPSTREAMS: UpstreamConfig[] = [
  {
    id: "nuviogdrive",
    name: "Nuvio GDrive",
    baseUrl: "https://nuviogdrive.smart-upload-stream.workers.dev/manifest.json",
    kind: "direct",
    probePolicy: "trustedDirect",
    enabled: true
  }
];