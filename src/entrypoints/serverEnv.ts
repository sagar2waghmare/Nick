import type { Env, PersistentKvLike } from "../config/env.ts";

/** Map every application-configured .env key into the Hono bindings. */
export function createServerEnv(source: NodeJS.ProcessEnv, store: PersistentKvLike): Env {
  return {
    ADDON_NAME: source.ADDON_NAME || "Stream Optimizer",
    ADDON_VERSION: source.ADDON_VERSION || "0.5.2",
    UPSTREAMS_JSON: source.UPSTREAMS_JSON,
    EXCLUDE_KEYWORDS: source.EXCLUDE_KEYWORDS || "cam,hdcam,ts,telesync,hdts,tc,scr,dvdscr,predvd,r5,hdrip",
    LANGUAGE_FILTER: source.LANGUAGE_FILTER || "hindi",
    MIN_SEEDERS: source.MIN_SEEDERS || "5",
    MAX_STREAMS: source.MAX_STREAMS || "6",
    MAX_4K_GB: source.MAX_4K_GB || "28",
    MAX_1080P_GB: source.MAX_1080P_GB || "18",
    MAX_720P_GB: source.MAX_720P_GB || "8",
    MAX_4K_BITRATE_MBPS: source.MAX_4K_BITRATE_MBPS || "65",
    MAX_1080P_BITRATE_MBPS: source.MAX_1080P_BITRATE_MBPS || "24",
    MAX_720P_BITRATE_MBPS: source.MAX_720P_BITRATE_MBPS || "12",
    PROBE_CACHE_TTL_SECONDS: source.PROBE_CACHE_TTL_SECONDS || "900",
    MAX_PER_PROVIDER_QUALITY: source.MAX_PER_PROVIDER_QUALITY || "1",
    GLOBAL_BEST_ONLY: source.GLOBAL_BEST_ONLY || "false",
    RESOLVE_HMAC_SECRET: source.RESOLVE_HMAC_SECRET,
    PUBLIC_BASE_URL: source.PUBLIC_BASE_URL,
    DIRECT_RESOLVER_ENABLED: source.DIRECT_RESOLVER_ENABLED || "true",
    DIAG_TRACE: source.DIAG_TRACE || "0",
    ENABLE_MIRROR_FAILOVER: source.ENABLE_MIRROR_FAILOVER || "false",
    FAILOVER_TOKEN_TTL_SECONDS: source.FAILOVER_TOKEN_TTL_SECONDS,
    EDGE_PROXY_URL: source.EDGE_PROXY_URL,
    EDGE_PROXY_SECRET: source.EDGE_PROXY_SECRET,
    EDGE_PROXY_HOSTS: source.EDGE_PROXY_HOSTS,
    EDGE_PROXY_MODE: source.EDGE_PROXY_MODE,
    HOST_HEALTH: store,
    PROVIDER_HEALTH: store,
    RESOLVE_CACHE: store
  };
}
