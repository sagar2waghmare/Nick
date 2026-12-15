/** Strip the reverse-proxy mount prefix before dispatching to the root Hono app. */
export function stripPublicBasePath(request: Request, publicBaseUrl?: string): Request {
  if (!publicBaseUrl) return request;
  let basePath: string;
  try { basePath = new URL(publicBaseUrl).pathname.replace(/\/+$/, ""); }
  catch { return request; }
  if (!basePath || basePath === "/") return request;
  const url = new URL(request.url);
  if (url.pathname !== basePath && !url.pathname.startsWith(basePath + "/")) return request;
  const stripped = url.pathname.slice(basePath.length) || "/";
  url.pathname = stripped.startsWith("/") ? stripped : "/" + stripped;
  return new Request(url, request);
}

export function publicBasePath(publicBaseUrl?: string): string {
  if (!publicBaseUrl) return "";
  try {
    const path = new URL(publicBaseUrl).pathname.replace(/\/+$/, "");
    return path === "/" ? "" : path;
  } catch { return ""; }
}
