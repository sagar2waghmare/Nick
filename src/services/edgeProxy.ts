import type { Env } from "../config/env.ts";
import { getFailoverTokenTtlSeconds } from "../config/env.ts";
import { signResolverTarget } from "./resolver.ts";

export interface EdgeProxyConfig {
  enabled: boolean;
  mode: "cloudflare" | "mediaflow" | "stremthru";
  hosts: string[];
  urlTemplate?: string;
}

function safeHttpsUrl(raw: string): URL | null {
  try {
    const url = new URL(raw);
    const host = url.hostname.toLowerCase().replace(/^\[|\]$/g, "").replace(/\.$/, "");
    const ipLiteral = host.includes(":") || /^\d{1,3}(?:\.\d{1,3}){3}$/.test(host);
    if (url.protocol !== "https:" || url.username || url.password || (url.port && url.port !== "443") ||
        ipLiteral || host === "localhost" || host.endsWith(".localhost") || host.endsWith(".local")) return null;
    return url;
  } catch { return null; }
}

export function getEdgeProxyConfig(env: Env): EdgeProxyConfig {
  const mode = env.EDGE_PROXY_MODE === "mediaflow" || env.EDGE_PROXY_MODE === "stremthru"
    ? env.EDGE_PROXY_MODE : "cloudflare";
  const urlTemplate = env.EDGE_PROXY_URL?.trim();
  const hosts = (env.EDGE_PROXY_HOSTS ?? (mode === "cloudflare" ? "pixeldrain.dev" : ""))
    .split(",").map(x => x.trim().toLowerCase().replace(/\.$/, "")).filter(Boolean);
  const enabled = Boolean(urlTemplate && hosts.length && (mode !== "cloudflare" || env.EDGE_PROXY_SECRET?.trim()));
  return { enabled, mode, hosts, ...(urlTemplate ? { urlTemplate } : {}) };
}

export async function applyEdgeProxy(rawUrl: string, env: Env, ttlSeconds = getFailoverTokenTtlSeconds(env)): Promise<string> {
  const config = getEdgeProxyConfig(env);
  if (!config.enabled || !config.urlTemplate) return rawUrl;
  try {
    const target = safeHttpsUrl(rawUrl);
    if (!target || !config.hosts.some(host => target.hostname.toLowerCase() === host || target.hostname.toLowerCase().endsWith("." + host))) return rawUrl;
    if (config.mode === "cloudflare") {
      const secret = env.EDGE_PROXY_SECRET?.trim();
      if (!secret) return rawUrl;
      const endpoint = safeHttpsUrl(config.urlTemplate);
      if (!endpoint) return rawUrl;
      const basePath = endpoint.pathname.replace(/\/+$/, "");
      endpoint.pathname = basePath.endsWith("/proxy") ? basePath : basePath + "/proxy";
      const exp = String(Math.floor(Date.now() / 1_000) + Math.min(86_400, Math.max(300, Math.floor(ttlSeconds))));
      const sig = await signResolverTarget(exp + "." + rawUrl, secret);
      endpoint.searchParams.set("url", rawUrl);
      endpoint.searchParams.set("exp", exp);
      endpoint.searchParams.set("sig", sig);
      return endpoint.toString();
    }
    if (!config.urlTemplate.includes("{url}")) return rawUrl;
    const proxied = new URL(config.urlTemplate.replaceAll("{mode}", config.mode).replaceAll("{url}", encodeURIComponent(rawUrl)));
    return proxied.protocol === "https:" && !proxied.username && !proxied.password ? proxied.toString() : rawUrl;
  } catch { return rawUrl; }
}
