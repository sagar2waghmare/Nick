const HUBCLOUD_HOSTS = new Set([
  "hubcloud.mov", "hubcloud.dad", "hubcloud.lol", "hubcloud.one",
  "hubcloud.club", "hubcloud.ink", "hubcloud.art"
]);
const VERIFIED_CDN_HOSTS = new Set(["filescdn.kitox49059.workers.dev"]);
const GENERATOR_HOSTS = new Set(["gamerxyt.com"]);

function isIpLiteral(host: string): boolean {
  return host.includes(":") || /^\d{1,3}(?:\.\d{1,3}){3}$/.test(host);
}

export function safeResolverTarget(raw: string): URL | null {
  let url: URL;
  try { url = new URL(raw); } catch { return null; }
  const host = url.hostname.toLowerCase().replace(/\.$/, "");
  if (url.protocol !== "https:" || url.username || url.password || (url.port && url.port !== "443")) return null;
  if (isIpLiteral(host) || host === "localhost" || host.endsWith(".localhost") || host.endsWith(".local")) return null;
  if (HUBCLOUD_HOSTS.has(host) && url.pathname.startsWith("/drive/")) return url;
  if (VERIFIED_CDN_HOSTS.has(host)) return url;
  if (GENERATOR_HOSTS.has(host) && url.pathname === "/hubcloud.php") return url;
  return null;
}

function fromBase64Url(value: string): Uint8Array | null {
  if (!/^[A-Za-z0-9_-]{43}$/.test(value)) return null;
  try {
    const base64 = value.replace(/-/g, "+").replace(/_/g, "/") + "=";
    const binary = atob(base64);
    return Uint8Array.from(binary, c => c.charCodeAt(0));
  } catch { return null; }
}

export function toBase64Url(value: ArrayBuffer): string {
  const bytes = new Uint8Array(value);
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

export async function signResolverTarget(raw: string, secret: string): Promise<string> {
  const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  return toBase64Url(await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(raw)));
}

export async function verifyResolverSignature(raw: string, signature: string, secret: string): Promise<boolean> {
  const bytes = fromBase64Url(signature);
  if (!bytes || !secret) return false;
  try {
    const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
    return await crypto.subtle.verify("HMAC", key, new Uint8Array(bytes).buffer as ArrayBuffer, new TextEncoder().encode(raw));
  } catch { return false; }
}
