export interface EdgeProxyEnv {
  EDGE_PROXY_SECRET: string;
  ALLOWED_HOSTS?: string;
}
const MAX_TARGET_LENGTH = 8_192;
const MAX_TOKEN_LIFETIME_SECONDS = 86_400;
const MAX_REDIRECTS = 3;

function jsonError(status: number, message: string): Response {
  return new Response(JSON.stringify({ error: message }), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" }
  });
}
function allowedHosts(env: EdgeProxyEnv): string[] {
  return (env.ALLOWED_HOSTS || "pixeldrain.dev").split(",")
    .map(host => host.trim().toLowerCase().replace(/\.$/, "")).filter(Boolean);
}
function isPrivateIpv4(host: string): boolean {
  const parts = host.split(".");
  if (parts.length !== 4 || parts.some(part => !/^\d+$/.test(part))) return false;
  const octets = parts.map(Number);
  if (octets.some(n => n < 0 || n > 255)) return true;
  const [a, b, c] = octets as [number, number, number, number];
  return a === 0 || a === 10 || a === 127 || a >= 224 ||
    (a === 100 && b >= 64 && b <= 127) || (a === 169 && b === 254) ||
    (a === 172 && b >= 16 && b <= 31) || (a === 192 && (b === 0 || b === 168)) ||
    (a === 198 && (b === 18 || b === 19 || b === 51)) || (a === 203 && b === 0 && c === 113);
}
function safeTarget(raw: string, env: EdgeProxyEnv): URL | null {
  if (!raw || raw.length > MAX_TARGET_LENGTH) return null;
  try {
    const url = new URL(raw);
    const host = url.hostname.toLowerCase().replace(/^\[|\]$/g, "").replace(/\.$/, "");
    const isIp = host.includes(":") || /^\d{1,3}(?:\.\d{1,3}){3}$/.test(host);
    const hostAllowed = allowedHosts(env).some(allowed => host === allowed || host.endsWith("." + allowed));
    if (url.protocol !== "https:" || url.username || url.password || (url.port && url.port !== "443") ||
        isIp || isPrivateIpv4(host) || host === "localhost" || host.endsWith(".localhost") ||
        host.endsWith(".local") || !hostAllowed) return null;
    return url;
  } catch { return null; }
}
function decodeSignature(value: string): Uint8Array | null {
  if (!/^[A-Za-z0-9_-]{43}$/.test(value)) return null;
  try {
    const base64 = value.replace(/-/g, "+").replace(/_/g, "/") + "=";
    const binary = atob(base64);
    return Uint8Array.from(binary, character => character.charCodeAt(0));
  } catch { return null; }
}
async function verifySignature(payload: string, signature: string, secret: string): Promise<boolean> {
  const bytes = decodeSignature(signature);
  if (!bytes || !secret) return false;
  try {
    const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(secret),
      { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
    return await crypto.subtle.verify("HMAC", key, new Uint8Array(bytes).buffer as ArrayBuffer, new TextEncoder().encode(payload));
  } catch { return false; }
}
function corsHeaders(): Headers {
  return new Headers({
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
    "Access-Control-Allow-Headers": "Range, If-Range",
    "Access-Control-Expose-Headers": "Accept-Ranges, Content-Range, Content-Length, Content-Type, ETag, Last-Modified",
    "Cache-Control": "no-store"
  });
}
function forwardHeaders(request: Request): Headers {
  const headers = new Headers({ "Accept-Encoding": "identity" });
  for (const name of ["Range", "If-Range"]) {
    const value = request.headers.get(name);
    if (value) headers.set(name, value);
  }
  return headers;
}
async function streamUpstream(request: Request, start: URL, env: EdgeProxyEnv, fetcher: typeof fetch): Promise<Response> {
  let target = start;
  let upstream: Response | null = null;
  for (let hop = 0; hop <= MAX_REDIRECTS; hop += 1) {
    upstream = await fetcher(target.toString(), {
      method: request.method, headers: forwardHeaders(request), redirect: "manual"
    });
    if (![301, 302, 303, 307, 308].includes(upstream.status)) break;
    const location = upstream.headers.get("Location");
    await upstream.body?.cancel().catch(() => {});
    if (!location || hop === MAX_REDIRECTS) return jsonError(502, "Upstream redirect limit exceeded");
    const next = safeTarget(new URL(location, target).toString(), env);
    if (!next) return jsonError(403, "Upstream redirect target is not allowlisted");
    target = next;
  }
  if (!upstream) return jsonError(502, "Upstream request failed");
  const headers = corsHeaders();
  for (const name of ["Accept-Ranges", "Content-Range", "Content-Length", "Content-Type", "ETag", "Last-Modified"]) {
    const value = upstream.headers.get(name);
    if (value !== null) headers.set(name, value);
  }
  const body = request.method === "HEAD" || upstream.status === 204 || upstream.status === 304 ? null : upstream.body;
  return new Response(body, { status: upstream.status, statusText: upstream.statusText, headers });
}
export async function handleEdgeProxyRequest(request: Request, env: EdgeProxyEnv, fetcher: typeof fetch = fetch): Promise<Response> {
  if (request.method === "OPTIONS") {
    const headers = corsHeaders();
    headers.set("Access-Control-Max-Age", "600");
    return new Response(null, { status: 204, headers });
  }
  if (request.method !== "GET" && request.method !== "HEAD") {
    return new Response("Method Not Allowed", { status: 405, headers: { Allow: "GET, HEAD, OPTIONS" } });
  }
  if (!env.EDGE_PROXY_SECRET) return jsonError(503, "Proxy authentication is not configured");
  const requestUrl = new URL(request.url);
  if (requestUrl.pathname !== "/proxy") return jsonError(404, "Not found");
  const rawTarget = requestUrl.searchParams.get("url") ?? "";
  const exp = requestUrl.searchParams.get("exp") ?? "";
  const signature = requestUrl.searchParams.get("sig") ?? "";
  if (!/^\d{10}$/.test(exp) || !signature || !rawTarget) return jsonError(403, "Invalid proxy token");
  const now = Math.floor(Date.now() / 1_000);
  const expiresAt = Number(exp);
  if (expiresAt <= now || expiresAt > now + MAX_TOKEN_LIFETIME_SECONDS) return jsonError(403, "Expired or invalid proxy token");
  if (!await verifySignature(exp + "." + rawTarget, signature, env.EDGE_PROXY_SECRET)) return jsonError(403, "Invalid proxy token");
  const target = safeTarget(rawTarget, env);
  if (!target) return jsonError(403, "Target is not allowlisted");
  try { return await streamUpstream(request, target, env, fetcher); }
  catch { return jsonError(502, "Upstream request failed"); }
}
export default {
  fetch(request: Request, env: EdgeProxyEnv): Promise<Response> {
    return handleEdgeProxyRequest(request, env);
  }
};
