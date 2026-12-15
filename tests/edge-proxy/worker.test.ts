import test from "node:test";
import assert from "node:assert/strict";
import { handleEdgeProxyRequest } from "../../edge-proxy/src/index.ts";
import { signResolverTarget } from "../../src/services/resolver.ts";

const secret = "worker-edge-proxy-test-secret";
const env = { EDGE_PROXY_SECRET: secret, ALLOWED_HOSTS: "pixeldrain.dev" };
async function signedRequest(target: string, options: { method?: string; range?: string; ifRange?: string; exp?: number } = {}): Promise<Request> {
  const exp = String(options.exp ?? Math.floor(Date.now() / 1_000) + 3600);
  const sig = await signResolverTarget(exp + "." + target, secret);
  const url = new URL("https://stream-edge-proxy.example.workers.dev/proxy");
  url.searchParams.set("url", target);
  url.searchParams.set("exp", exp);
  url.searchParams.set("sig", sig);
  const headers = new Headers();
  if (options.range) headers.set("Range", options.range);
  if (options.ifRange) headers.set("If-Range", options.ifRange);
  return new Request(url, { method: options.method ?? "GET", headers });
}
test("Worker rejects missing, expired, and invalid HMAC tokens before fetching", async () => {
  let calls = 0;
  const fetcher: typeof fetch = async () => { calls += 1; return new Response("unexpected"); };
  const target = "https://pixeldrain.dev/api/file/abc";
  const missing = await handleEdgeProxyRequest(new Request("https://worker.example/proxy?url=" + encodeURIComponent(target)), env, fetcher);
  assert.equal(missing.status, 403);
  const expired = await signedRequest(target, { exp: Math.floor(Date.now() / 1000) - 1 });
  assert.equal((await handleEdgeProxyRequest(expired, env, fetcher)).status, 403);
  const invalid = new URL((await signedRequest(target)).url);
  invalid.searchParams.set("sig", "A".repeat(43));
  assert.equal((await handleEdgeProxyRequest(new Request(invalid), env, fetcher)).status, 403);
  assert.equal(calls, 0);
});
test("Worker rejects non-HTTPS, private IP literals, and hosts outside the allowlist", async () => {
  let calls = 0;
  const fetcher: typeof fetch = async () => { calls += 1; return new Response("unexpected"); };
  for (const target of [
    "http://pixeldrain.dev/file", "https://127.0.0.1/admin", "https://10.1.2.3/private",
    "https://169.254.169.254/latest/meta-data", "https://evil.example/file", "https://pixeldrain.dev.local/file"
  ]) {
    const response = await handleEdgeProxyRequest(await signedRequest(target), env, fetcher);
    assert.equal(response.status, 403, target);
  }
  assert.equal(calls, 0);
});
test("Worker forwards Range and If-Range and streams a faithful 206 response", async () => {
  let captured: Request | undefined;
  const body = new ReadableStream<Uint8Array>({
    start(controller) { controller.enqueue(new TextEncoder().encode("bytes-100-199")); controller.close(); }
  });
  const fetcher: typeof fetch = async (input, init) => {
    captured = new Request(input, init);
    return new Response(body, { status: 206, headers: {
      "Accept-Ranges": "bytes", "Content-Range": "bytes 100-199/1000", "Content-Length": "13",
      "Content-Type": "video/mp4", "ETag": "\"abc\""
    } });
  };
  const request = await signedRequest("https://pixeldrain.dev/api/file/abc", { range: "bytes=100-199", ifRange: "\"abc\"" });
  const response = await handleEdgeProxyRequest(request, env, fetcher);
  assert.equal(captured?.headers.get("Range"), "bytes=100-199");
  assert.equal(captured?.headers.get("If-Range"), "\"abc\"");
  assert.equal(captured?.headers.get("Accept-Encoding"), "identity");
  assert.equal(response.status, 206);
  assert.equal(response.headers.get("Content-Range"), "bytes 100-199/1000");
  assert.equal(response.headers.get("Content-Length"), "13");
  assert.equal(response.headers.get("Accept-Ranges"), "bytes");
  assert.equal(response.headers.get("Content-Type"), "video/mp4");
  assert.equal(await response.text(), "bytes-100-199");
});
test("Worker handles HEAD and OPTIONS without reading upstream bodies", async () => {
  let method = "";
  const fetcher: typeof fetch = async (_input, init) => {
    method = String(init?.method);
    return new Response(null, { status: 200, headers: { "Accept-Ranges": "bytes", "Content-Length": "1000" } });
  };
  const head = await handleEdgeProxyRequest(await signedRequest("https://pixeldrain.dev/file", { method: "HEAD" }), env, fetcher);
  assert.equal(method, "HEAD");
  assert.equal(head.status, 200);
  assert.equal(head.headers.get("Content-Length"), "1000");
  const options = await handleEdgeProxyRequest(new Request("https://worker.example/proxy", { method: "OPTIONS" }), env, fetcher);
  assert.equal(options.status, 204);
  assert.match(options.headers.get("Access-Control-Allow-Headers") ?? "", /Range/);
});

test("Worker rejects redirects that escape the hostname allowlist", async () => {
  let calls = 0;
  const fetcher: typeof fetch = async () => {
    calls += 1;
    return new Response(null, { status: 302, headers: { Location: "https://evil.example/steal" } });
  };
  const response = await handleEdgeProxyRequest(await signedRequest("https://pixeldrain.dev/redirect"), env, fetcher);
  assert.equal(response.status, 403);
  assert.equal(calls, 1);
});

test("Worker passes through full 200 GET responses as a stream", async () => {
  const stream = new ReadableStream<Uint8Array>({
    start(controller) { controller.enqueue(new TextEncoder().encode("full-file")); controller.close(); }
  });
  const response = await handleEdgeProxyRequest(
    await signedRequest("https://pixeldrain.dev/download"),
    env,
    async () => new Response(stream, { status: 200, headers: { "Content-Type": "video/mp4", "Accept-Ranges": "bytes" } })
  );
  assert.equal(response.status, 200);
  assert.equal(response.headers.get("Accept-Ranges"), "bytes");
  assert.equal(await response.text(), "full-file");
});
