export interface PersistentKvLike {
  get(key: string, type?: "json" | "text"): Promise<unknown>;
  put(key: string, value: string, options?: { expirationTtl?: number }): Promise<void>;
  delete?(key: string): Promise<void>;
  flush?(): Promise<void>;
}

export interface Env {
  ADDON_NAME?: string;
  ADDON_VERSION?: string;
  UPSTREAMS_JSON?: string;
  EXCLUDE_KEYWORDS?: string;
  LANGUAGE_FILTER?: string;
  MIN_SEEDERS?: string;
  MAX_STREAMS?: string;
  MAX_4K_GB?: string;
  MAX_1080P_GB?: string;
  MAX_720P_GB?: string;
  MAX_4K_BITRATE_MBPS?: string;
  MAX_1080P_BITRATE_MBPS?: string;
  MAX_720P_BITRATE_MBPS?: string;
  PROBE_CACHE_TTL_SECONDS?: string;
  MAX_PER_PROVIDER_QUALITY?: string;
  GLOBAL_BEST_ONLY?: string;
  RESOLVE_HMAC_SECRET?: string;
  HOST_HEALTH?: PersistentKvLike;
  PROVIDER_HEALTH?: PersistentKvLike;
  RESOLVE_CACHE?: PersistentKvLike;
  PUBLIC_BASE_URL?: string;
  DIRECT_RESOLVER_ENABLED?: string;
  DIAG_TRACE?: string;
  ENABLE_MIRROR_FAILOVER?: string;
  FAILOVER_TOKEN_TTL_SECONDS?: string;
  EDGE_PROXY_URL?: string;
  EDGE_PROXY_SECRET?: string;
  EDGE_PROXY_HOSTS?: string;
  EDGE_PROXY_MODE?: "cloudflare" | "mediaflow" | "stremthru" | string;
}

/** Failover URLs default to six hours; malformed values use the safe default and numeric values are bounded. */
export function getFailoverTokenTtlSeconds(env: Pick<Env, "FAILOVER_TOKEN_TTL_SECONDS">): number {
  const raw = env.FAILOVER_TOKEN_TTL_SECONDS?.trim();
  if (!raw || !/^\d+$/.test(raw)) return 21_600;
  return Math.min(86_400, Math.max(300, Number(raw)));
}
