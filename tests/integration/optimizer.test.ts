import test from "node:test";
import { access, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import assert from "node:assert/strict";
import app from "../../src/http/app.ts";
import { canonicalizeMediaUrl, deduplicateRankedStreams, deduplicateStreams } from "../../src/domain/deduplication.ts";
import { extractStreams, getUpstreams, normalizeUpstreamResults } from "../../src/domain/normalization.ts";
import { probeCacheKeyForUrl, probeStreams, selectProbeCandidates } from "../../src/services/prober.ts";
import { scoreStreams, filterEligibleStreams, qualityBucket, bufferAssessment } from "../../src/domain/ranking.ts";
import { formatRankedStream, starRating, starString } from "../../src/domain/presentation.ts";
import { createMirrorPlayUrl, resolveMirrorPlay, clearMirrorSetsForTests } from "../../src/services/mirrorFailover.ts";
import { applyEdgeProxy, getEdgeProxyConfig } from "../../src/services/edgeProxy.ts";
import { getFailoverTokenTtlSeconds } from "../../src/config/env.ts";
import { createServerEnv } from "../../src/entrypoints/serverEnv.ts";

import { installKeepAlivePool } from "../../src/infra/keepAlive.ts";
import { AdaptiveRequestBudget } from "../../src/infra/requestBudget.ts";
import { acquireProviderPermit, clearProviderHealthForTests, getProviderHealth, PROVIDER_COOLDOWN_MS, recordProviderPerformance, recordProviderResult } from "../../src/services/providerHealth.ts";
import { safeResolverTarget, signResolverTarget } from "../../src/services/resolver.ts";
import { extractDirectR2Url, isHubCloudLanding, resolveHubCloudDirect } from "../../src/services/hubcloudResolver.ts";
import { JsonTtlStore } from "../../src/infra/persistentStore.ts";
import { publicBasePath, stripPublicBasePath } from "../../src/http/middleware/basePath.ts";
import { recordHostProbe, getHostHealth, getHostHealthSummary, HOST_COOLDOWN_MS, HOST_WRITE_THROTTLE_MS } from "../../src/services/hostHealth.ts";
import type { Env } from "../../src/config/env.ts";
import type { NormalizedStream, StreamObject, UpstreamConfig } from "../../src/domain/types.ts";

function source(overrides: Partial<UpstreamConfig> = {}): UpstreamConfig {
  return { id: "test", name: "Test Adapter", baseUrl: "https://adapter.example/manifest.json", kind: "direct", probePolicy: "skip", enabled: true, timeoutMs: 2200, ...overrides };
}
function item(url: string, overrides: Partial<NormalizedStream> = {}): NormalizedStream {
  const stream: StreamObject = { url, name: "Test 1080p WEB-DL", ...(overrides.stream ?? {}) };
  const metadata = [stream.name, stream.title, stream.description, stream.filename, stream.fileName, stream.behaviorHints?.filename]
    .filter((v): v is string => typeof v === "string").join(" ");
  if (!/\b(?:web[ ._-]?dl|webrip|web[ ._-]?rip|blu[ ._-]?ray|bluray|bdrip|remux)\b/i.test(metadata)) {
    stream.name = `${stream.name ?? "Test 1080p"} WEB-DL`;
  }
  return { sourceId: "test", sourceName: "Test", sourceKind: "direct", probePolicy: "skip", sourceOrder: 0, streamOrder: 0, ...overrides, stream };
}
function kvMock(initial: Record<string, unknown> = {}) {
  const data = new Map(Object.entries(initial));
  const writes: Array<{ key: string; value: string }> = [];
  const reads: string[] = [];
  const kv = {
    async get(key: string) { reads.push(key); const value = data.get(key); return typeof value === "string" ? JSON.parse(value) : value ?? null; },
    async put(key: string, value: string) { writes.push({ key, value }); data.set(key, value); },
    async delete(key: string) { data.delete(key); }
  };
  return { kv, writes, reads, data };
}


test("upstream timeoutMs defaults to 2200, clamps valid numbers, and ignores invalid values", () => {
  const base = { id: "provider", name: "Provider", baseUrl: "https://provider.example/manifest.json", kind: "direct", probePolicy: "skip", enabled: true };
  const parse = (timeoutMs?: unknown) => getUpstreams({ UPSTREAMS_JSON: JSON.stringify([{ ...base, ...(timeoutMs === undefined ? {} : { timeoutMs }) }]) })[0]?.timeoutMs;
  assert.equal(parse(), 2200);
  assert.equal(parse(3500), 3500);
  assert.equal(parse(1), 1000);
  assert.equal(parse(999), 1000);
  assert.equal(parse(4500), 4000);
  assert.equal(parse(40000), 4000);
  assert.equal(parse("3500"), 2200);
  assert.equal(parse("invalid"), 2200);
  assert.equal(parse(0), 2200);
  assert.equal(parse(-50), 2200);
});

test("3500ms provider timeout does not extend fast provider's 2200ms timeout", async () => {
  const env: Env = { UPSTREAMS_JSON: JSON.stringify([
    source({ id: "fast", baseUrl: "https://fast.example/manifest.json", timeoutMs: 2200 }),
    source({ id: "slow", baseUrl: "https://slow.example/manifest.json", timeoutMs: 3500 })
  ]), LANGUAGE_FILTER: "off" };
  const originalFetch = globalThis.fetch;
  const outcomes = new Map<string, string>();
  globalThis.fetch = async (input, init) => {
    const key = String(input).includes("fast.example") ? "fast" : "slow";
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        clearTimeout(timer);
        outcomes.set(key, "completed");
        resolve(Response.json({ streams: [] }));
      }, 2600);
      (init?.signal as AbortSignal).addEventListener("abort", () => {
        clearTimeout(timer);
        outcomes.set(key, "aborted");
        reject(new DOMException("Aborted", "AbortError"));
      }, { once: true });
    });
  };
  try {
    const response = await app.fetch(new Request("https://addon.example/stream/movie/tt123.json"), env);
    assert.equal(response.status, 200);
    assert.equal(outcomes.get("fast"), "aborted");
    assert.equal(outcomes.get("slow"), "completed");
  } finally { globalThis.fetch = originalFetch; }
});

test("manifest schema, CORS and supported types", async () => {
  const response = await app.fetch(new Request("https://addon.example/manifest.json"), { UPSTREAMS_JSON: "[]" });
  assert.equal(response.status, 200);
  assert.equal(response.headers.get("Access-Control-Allow-Origin"), "*");
  const body = await response.json() as Record<string, unknown>;
  assert.equal(body.id, "org.streamoptimizer.addon");
  assert.deepEqual(body.resources, ["stream"]);
  assert.deepEqual(body.types, ["movie", "series"]);
  assert.deepEqual(body.idPrefixes, ["tt"]);
});

test("Alwaysdata mount prefix is stripped before Hono routing while local root remains valid", async () => {
  const request = new Request("https://nick20k.alwaysdata.net/optimizer/health?probe=1");
  const stripped = stripPublicBasePath(request, "https://nick20k.alwaysdata.net/optimizer");
  assert.equal(new URL(stripped.url).pathname, "/health");
  assert.equal(new URL(stripped.url).search, "?probe=1");
  assert.equal(new URL(stripPublicBasePath(new Request("http://localhost/health"), undefined).url).pathname, "/health");
  assert.equal(new URL(stripPublicBasePath(new Request("https://host/other/health"), "https://host/optimizer").url).pathname, "/other/health");
  assert.equal(publicBasePath("https://host/optimizer/"), "/optimizer");
  assert.equal(publicBasePath("https://host/"), "");
});

test("signed resolver URL retains Alwaysdata mount prefix", async () => {
  const publicBase = "https://nick20k.alwaysdata.net/optimizer";
  const target = "https://hubcloud.mov/drive/abc123";
  const signature = await signResolverTarget(target, "secret");
  const resolveUrl = new URL(publicBasePath(publicBase) + "/resolve", new URL(publicBase).origin);
  resolveUrl.searchParams.set("u", target);
  resolveUrl.searchParams.set("sig", signature);
  assert.equal(resolveUrl.origin + resolveUrl.pathname, "https://nick20k.alwaysdata.net/optimizer/resolve");
  assert.equal(resolveUrl.searchParams.get("u"), target);
  assert.equal(resolveUrl.searchParams.get("sig"), signature);
});

test("health endpoint responds with no-store and CORS headers", async () => {
  const response = await app.fetch(new Request("https://addon.example/health"), {});
  assert.equal(response.status, 200);
  assert.equal(response.headers.get("Access-Control-Allow-Origin"), "*");
  assert.equal(response.headers.get("Cache-Control"), "no-store");
  assert.deepEqual(await response.json(), { status: "ok", service: "stream-optimizer", version: "0.5.2", hosts: [], providers: [] });
});

test("encoded episode ID routes and unsupported types reject", async () => {
  const env: Env = { UPSTREAMS_JSON: JSON.stringify([source()]) };
  const originalFetch = globalThis.fetch;
  let requested = "";
  let upstreamUserAgent = "";
  globalThis.fetch = async (input, init) => {
    requested = String(input);
    upstreamUserAgent = new Headers(init?.headers).get("User-Agent") ?? "";
    return Response.json({ streams: [{ url: "https://media.example/e.mp4" }] });
  };
  try {
    const ok = await app.fetch(new Request("https://addon.example/stream/series/tt0903747%3A1%3A1.json"), env);
    assert.equal(ok.status, 200);
    assert.match(requested, /tt0903747%3A1%3A1\.json$/i);
    const encodedRequest = requested;
    await app.fetch(new Request("https://addon.example/stream/series/tt0903747:1:1.json"), env);
    assert.equal(requested, encodedRequest);
    assert.equal(upstreamUserAgent, "Mozilla/5.0");
    const nestedEnv: Env = { UPSTREAMS_JSON: JSON.stringify([source({ baseUrl: "https://hdhub.example/encoded-config/manifest.json" })]), LANGUAGE_FILTER: "off" };
    await app.fetch(new Request("https://addon.example/stream/movie/tt8178634.json"), nestedEnv);
    assert.equal(requested, "https://hdhub.example/encoded-config/stream/movie/tt8178634.json");
    const bad = await app.fetch(new Request("https://addon.example/stream/book/123.json"), env);
    assert.equal(bad.status, 400);
  } finally { globalThis.fetch = originalFetch; }
});

test("Torrentio encoded provider config path is preserved in stream URL construction", async () => {
  const baseUrl = "https://torrentio.strem.fun/providers=yts,eztv,rarbg,1337x,ext,thepiratebay,torrentgalaxy,uindex,knaben,magnetdl,kickasstorrents%7Clanguage=hindi%7Cqualityfilter=480p,other,scr,cam,unknown%7Climit=5/manifest.json";
  const env: Env = { UPSTREAMS_JSON: JSON.stringify([source({ id: "torrentio", name: "Torrentio", kind: "p2p", baseUrl })]), LANGUAGE_FILTER: "off" };
  const originalFetch = globalThis.fetch;
  let requested = "";
  globalThis.fetch = async input => { requested = String(input); return Response.json({ streams: [] }); };
  try {
    await app.fetch(new Request("https://addon.example/stream/movie/tt5074352.json"), env);
    assert.equal(requested, baseUrl.replace(/\/manifest\.json$/, "/stream/movie/tt5074352.json"));
  } finally { globalThis.fetch = originalFetch; }
});

test("deduplicates canonical HTTP URLs and P2P by infoHash regardless of fileIdx", () => {
  const a = item("https://m.example/a", { stream: { url: "https://m.example/a", behaviorHints: { proxyHeaders: { request: { Z: "2", A: "1" } } } } });
  const b = item("https://m.example/a", { stream: { url: "https://m.example/a", behaviorHints: { proxyHeaders: { request: { A: "1", Z: "2" } } } } });
  const c = item("https://m.example/a", { stream: { url: "https://m.example/a", behaviorHints: { proxyHeaders: { request: { A: "different" } } } } });
  const p1 = item("", { sourceKind: "p2p", stream: { infoHash: "a".repeat(40), fileIdx: 1 } });
  const p2 = item("", { sourceKind: "p2p", stream: { infoHash: "A".repeat(40), fileIdx: 1 } });
  const p3 = item("", { sourceKind: "p2p", stream: { infoHash: "a".repeat(40), fileIdx: 2 } });
  assert.equal(deduplicateStreams([a,b,c,p1,p2,p3]).length, 2);
  const normalized = extractStreams({ streams: [{ url: "https://m.example/a", behaviorHints: { proxyHeaders: { request: { Authorization: "x" } }, custom: true } }] });
  assert.equal(normalized[0]?.behaviorHints?.notWebReady, true);
  assert.equal(normalized[0]?.behaviorHints?.custom, true);
  const emptyHeaders = normalizeUpstreamResults([{ source: source({ id: "hdhub", probePolicy: "probe" }), sourceOrder: 0,
    streams: extractStreams({ streams: [{ url: "https://abc.r2.cloudflarestorage.com/hax/file?X-Amz-Signature=abc", name: "Hindi 1080p WEB-DL", behaviorHints: { notWebReady: true, proxyHeaders: {} } }] })
  }]);
  assert.equal(emptyHeaders[0]?.probePolicy, "trustedDirect");
  assert.equal(emptyHeaders[0]?.stream.behaviorHints?.notWebReady, false);
});

test("prober returns PASS for 206 and 200; FAIL for 403 and text/html; UNKNOWN on timeout", async () => {
  const originalFetch = globalThis.fetch;
  const env: Env = {};
  const controller = new AbortController();
  try {
    for (const status of [206, 200]) {
      globalThis.fetch = async () => new Response(new Uint8Array([1,2]), { status, headers: { "content-type": "video/mp4" } });
      const result = await probeStreams([item("https://media.example/v.mp4", { probePolicy: "probe" })], env, controller.signal);
      assert.equal(result.get(0)?.outcome, "PASS");
    }
    globalThis.fetch = async () => new Response("denied", { status: 403, headers: { "content-type": "text/plain" } });
    let result = await probeStreams([item("https://media.example/v.mp4", { probePolicy: "probe" })], env, controller.signal);
    assert.equal(result.get(0)?.outcome, "FAIL");
    for (const status of [404, 410, 500, 502, 503]) {
      globalThis.fetch = async () => new Response("upstream failure", { status, headers: { "content-type": "text/plain" } });
      result = await probeStreams([item(`https://media.example/${status}.mp4`, { probePolicy: "probe" })], env, controller.signal);
      assert.equal(result.get(0)?.outcome, "FAIL");
    }
    globalThis.fetch = async () => new Response("<html>blocked</html>", { status: 200, headers: { "content-type": "text/html" } });
    result = await probeStreams([item("https://media.example/v.mp4", { probePolicy: "probe" })], env, controller.signal);
    assert.equal(result.get(0)?.outcome, "FAIL");
    globalThis.fetch = async (_input, init) => new Promise((_resolve, reject) => {
      (init?.signal as AbortSignal).addEventListener("abort", () => reject(new Error("aborted")), { once: true });
    });
    result = await probeStreams([item("https://media.example/v.mp4", { probePolicy: "probe" })], env, controller.signal);
    assert.equal(result.get(0)?.outcome, "UNKNOWN");
  } finally { globalThis.fetch = originalFetch; }
});

test("prober accepts binary octet-stream video signatures/extensions and rejects HTML masquerading as 206", async () => {
  const originalFetch = globalThis.fetch;
  try {
    globalThis.fetch = async () => new Response(new Uint8Array([0x1a, 0x45, 0xdf, 0xa3, 0xa3, 0x42]), { status: 206, headers: { "content-type": "application/octet-stream" } });
    let result = await probeStreams([item("https://media.example/signed-object", { probePolicy: "probe" })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "PASS");
    globalThis.fetch = async () => new Response(new Uint8Array([0x00, 0x00, 0x00, 0x18, 0x66, 0x74, 0x79, 0x70]), { status: 206, headers: { "content-type": "binary/octet-stream" } });
    result = await probeStreams([item("https://media.example/file.mp4", { probePolicy: "probe" })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "PASS");
    globalThis.fetch = async () => new Response("<html>not a video</html>", { status: 206, headers: { "content-type": "application/octet-stream" } });
    result = await probeStreams([item("https://media.example/fake.mp4", { probePolicy: "probe" })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "FAIL");
    assert.match(result.get(0)?.reason ?? "", /text\/html payload/i);
  } finally { globalThis.fetch = originalFetch; }
});

test("HDHub 1080p candidate pipeline keeps every verified mirror and drops only the 403 mirror", async () => {
  const originalFetch = globalThis.fetch;
  const sourceConfig = source({ id: "hdhub", name: "HdHub", probePolicy: "probe" });
  const cases = [
    { id: "odyssey", streams: [
      { url: "https://bad.r2.cloudflarestorage.com/hub/odyssey-a?X-Amz-Signature=x", name: "HdHub 1080p", description: "[FSLv2] The Odyssey 2026 IMAX 1080p BluRay Hindi-Tamil-Telugu AMZN x264", behaviorHints: { notWebReady: true } },
      { url: "https://good.r2.cloudflarestorage.com/hub/odyssey-b?X-Amz-Signature=x", name: "HdHub 1080p", description: "[FSL] The Odyssey 2026 IMAX 1080p BluRay Hindi-Tamil-Telugu AMZN x264", behaviorHints: { notWebReady: true } }
    ] },
    { id: "resident-evil", streams: [
      { url: "https://pixeldrain.dev/api/file/GdbsJpw1", name: "HdHub 1080p", description: "[PixelDrain] Resident Evil 2026 1080p AMZN WEB-DL x264 Hindi-Tamil-Telugu", behaviorHints: { notWebReady: true } },
      { url: "https://good.r2.cloudflarestorage.com/hub/resident?X-Amz-Signature=x", name: "HdHub 1080p", description: "[FSL] Resident Evil 2026 1080p AMZN WEB-DL x264 Hindi-Tamil-Telugu", behaviorHints: { notWebReady: true } }
    ] }
  ];
  globalThis.fetch = async input => String(input).includes("bad.r2.cloudflarestorage.com")
    ? new Response("<Error>expired</Error>", { status: 403, headers: { "content-type": "application/xml" } })
    : new Response(new Uint8Array([0x1a, 0x45, 0xdf, 0xa3, 0xa3, 0x42, 0x86]), { status: 206, headers: { "content-type": String(input).includes("pixeldrain.dev") ? "video/matroska" : "application/octet-stream" } });
  try {
    for (const entry of cases) {
      const normalized = normalizeUpstreamResults([{ source: sourceConfig, streams: extractStreams({ streams: entry.streams }), sourceOrder: 0 }]);
      assert.equal(normalized.every(x => x.probePolicy === "trustedDirect" && x.stream.behaviorHints?.notWebReady === false), true);
      const probes = await probeStreams(normalized, {}, new AbortController().signal);
      if (entry.id === "odyssey") {
        assert.equal(probes.get(0)?.outcome, "FAIL");
        assert.equal(probes.get(1)?.outcome, "PASS");
      } else {
        assert.equal(probes.get(0)?.outcome, "PASS");
        assert.equal(probes.get(1)?.outcome, "PASS");
      }
      const ranked = await scoreStreams(normalized, probes, { LANGUAGE_FILTER: "hindi" });
      assert.equal(ranked.length, 1);
      assert.equal(ranked[0]?.item.sourceId, "hdhub");
    }
  } finally { globalThis.fetch = originalFetch; }
});

test("direct media probes forward normalized behaviorHints proxy request headers", async () => {
  const originalFetch = globalThis.fetch;
  let captured: Headers | undefined;
  globalThis.fetch = async (_input, init) => {
    captured = new Headers(init?.headers);
    return new Response(new Uint8Array([0x1a, 0x45, 0xdf, 0xa3]), { status: 206, headers: { "content-type": "application/octet-stream" } });
  };
  try {
    const candidate = item("https://media.example/protected.mkv", {
      sourceId: "pengu", sourceKind: "direct", probePolicy: "probe",
      stream: { url: "https://media.example/protected.mkv", name: "Hindi 1080p WEB-DL",
        behaviorHints: { notWebReady: true, proxyHeaders: { request: { Referer: "https://adapter.example/", "X-Playback-Session": "test-session" } } } }
    });
    const result = await probeStreams([candidate], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "PASS");
    assert.equal(captured?.get("referer"), "https://adapter.example/");
    assert.equal(captured?.get("x-playback-session"), "test-session");
  } finally { globalThis.fetch = originalFetch; }
});

test("HLS Direct candidates pass only after a media playlist and first segment verify with proxy headers", async () => {
  const originalFetch = globalThis.fetch;
  const calls: string[] = [];
  let segmentReferer = "";
  globalThis.fetch = async (input, init) => {
    const url = String(input);
    calls.push(url.endsWith("master.m3u8") ? "master" : url.endsWith("variant.m3u8") ? "variant" : "segment");
    const headers = new Headers(init?.headers);
    if (url.endsWith("segment.ts")) {
      segmentReferer = headers.get("referer") ?? "";
      const bytes = new Uint8Array(512); bytes[0] = 0x47; bytes[188] = 0x47;
      return new Response(bytes, { status: 206, headers: { "content-type": "video/mp2t" } });
    }
    const body = url.endsWith("master.m3u8")
      ? "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000000\nvariant.m3u8\n"
      : "#EXTM3U\n#EXTINF:10,\nsegment.ts\n";
    return new Response(body, { status: 200, headers: { "content-type": "application/vnd.apple.mpegurl" } });
  };
  try {
    const candidate = item("https://media.example/master.m3u8", {
      sourceId: "pengu", sourceKind: "direct", probePolicy: "probe",
      stream: { url: "https://media.example/master.m3u8", name: "Hindi 1080p WEB-DL",
        behaviorHints: { notWebReady: true, proxyHeaders: { request: { Referer: "https://adapter.example/" } } } }
    });
    const result = await probeStreams([candidate], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "PASS");
    assert.equal(result.get(0)?.reason, "HLS playlist and first media segment verified");
    assert.deepEqual(calls, ["master", "variant", "segment"]);
    assert.equal(segmentReferer, "https://adapter.example/");
  } finally { globalThis.fetch = originalFetch; }
});

test("HLS candidate with a forbidden first segment fails and cannot clear notWebReady", async () => {
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async input => String(input).endsWith("segment.ts")
    ? new Response("forbidden", { status: 403, headers: { "content-type": "text/plain" } })
    : new Response("#EXTM3U\n#EXTINF:10,\nsegment.ts\n", { status: 200, headers: { "content-type": "application/vnd.apple.mpegurl" } });
  try {
    const candidate = item("https://media.example/list.m3u8", {
      sourceId: "pengu", sourceKind: "direct", probePolicy: "probe",
      stream: { url: "https://media.example/list.m3u8", name: "Hindi 1080p WEB-DL", behaviorHints: { notWebReady: true } }
    });
    const result = await probeStreams([candidate], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "FAIL");
    assert.equal(result.get(0)?.reason, "HLS media segment HTTP 403");
  } finally { globalThis.fetch = originalFetch; }
});

test("probe cache avoids repeat fetches and records a bounded transfer estimate", async () => {
  const mock = kvMock();
  const env = { RESOLVE_CACHE: mock.kv } as unknown as Env;
  const originalFetch = globalThis.fetch;
  let calls = 0;
  globalThis.fetch = async () => {
    calls++;
    return new Response(new Uint8Array(4096), { status: 206, headers: { "content-type": "video/mp4" } });
  };
  try {
    const target = item("https://media.example/cache-test.mp4", { probePolicy: "probe" });
    const first = await probeStreams([target], env, new AbortController().signal);
    const second = await probeStreams([target], env, new AbortController().signal);
    assert.equal(first.get(0)?.outcome, "PASS");
    assert.ok((first.get(0)?.speedMbps ?? 0) > 0);
    assert.equal(second.get(0)?.outcome, "PASS");
    assert.equal(calls, 1);
    assert.ok(mock.writes[0]?.key.startsWith("probe:v4:"));
  } finally { globalThis.fetch = originalFetch; }
});

test("probe checks distinct media URLs even when several tiers share one CDN host", async () => {
  const originalFetch = globalThis.fetch;
  const seen: string[] = [];
  globalThis.fetch = async input => {
    seen.push(String(input));
    return new Response(new Uint8Array([1, 2]), { status: 206, headers: { "content-type": "video/mp4" } });
  };
  try {
    const values = ["2160p", "1080p", "720p"].map((q, i) => item(`https://cdn.example/${q}.mp4`, {
      sourceId: "hdhub", probePolicy: "trustedDirect", stream: { url: `https://cdn.example/${q}.mp4`, name: `Hindi ${q} WEB-DL` }, streamOrder: i
    }));
    const result = await probeStreams(values, {}, new AbortController().signal);
    assert.equal(result.size, 3);
    assert.equal([...result.values()].every(x => x.outcome === "PASS"), true);
    assert.equal(seen.length, 3);
  } finally { globalThis.fetch = originalFetch; }
});

test("six probe slots are allocated fairly across eligible direct providers", () => {
  const candidates = [
    ...Array.from({ length: 8 }, (_, i) => ({ item: item(`https://h.example/${i}.mkv`, { sourceId: "hdhub", sourceKind: "direct", streamOrder: i, stream: { url: `https://h.example/${i}.mkv`, name: `Hindi 2160p WEB-DL ${i}` } }) })),
    ...Array.from({ length: 2 }, (_, i) => ({ item: item(`https://t.example/${i}.mkv`, { sourceId: "torrentio-direct", sourceKind: "direct", streamOrder: i, stream: { url: `https://t.example/${i}.mkv`, name: `Hindi 1080p WEB-DL ${i}` } }) })),
    ...Array.from({ length: 2 }, (_, i) => ({ item: item(`https://p.example/${i}.mkv`, { sourceId: "pengu", sourceKind: "direct", streamOrder: i, stream: { url: `https://p.example/${i}.mkv`, name: `Hindi 1080p WEB-DL ${i}` } }) })),
    ...Array.from({ length: 2 }, (_, i) => ({ item: item(`https://d.example/${i}.mkv`, { sourceId: "torrentsdb", sourceKind: "direct", streamOrder: i, stream: { url: `https://d.example/${i}.mkv`, name: `Hindi 720p WEB-DL ${i}` } }) }))
  ];
  const selected = selectProbeCandidates(candidates, 6);
  assert.equal(selected.length, 6);
  assert.deepEqual(selected.slice(0, 4).map(x => x.item.sourceId), ["hdhub", "torrentio-direct", "pengu", "torrentsdb"]);
  assert.equal(selected.filter(x => x.item.sourceId === "pengu").length, 1);
  assert.equal(selected.filter(x => x.item.sourceId === "hdhub").length, 2);
});

test("probe releases reader lock, cancels body, limits redirects to two and preserves source URL", async () => {
  const originalFetch = globalThis.fetch;
  let calls = 0;
  let cancelled = false;
  globalThis.fetch = async () => {
    calls++;
    if (calls <= 2) return new Response(null, { status: 302, headers: { location: "/next" } });
    return new Response(new ReadableStream<Uint8Array>({
      start(controller) { controller.enqueue(new Uint8Array([7])); },
      cancel() { cancelled = true; }
    }), { status: 206, headers: { "content-type": "video/mp4" } });
  };
  try {
    const stream = item("https://media.example/original.mp4", { probePolicy: "probe" });
    const result = await probeStreams([stream], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "PASS");
    assert.equal(calls, 3);
    assert.equal(stream.stream.url, "https://media.example/original.mp4");
    assert.equal(cancelled, true);
    calls = 0;
    globalThis.fetch = async () => { calls++; return new Response(null, { status: 302, headers: { location: "/again" } }); };
    const failed = await probeStreams([item("https://media.example/start", { probePolicy: "probe" })], {}, new AbortController().signal);
    assert.equal(failed.get(0)?.outcome, "UNKNOWN");
    assert.equal(calls, 3);
  } finally { globalThis.fetch = originalFetch; }
});

test("KV cooldown after three failures and write throttle except transitions", async () => {
  const mock = kvMock();
  const env = { HOST_HEALTH: mock.kv } as unknown as Env;
  const t = 1_000_000;
  await recordHostProbe(env, "media.example", "FAIL", undefined, t);
  await recordHostProbe(env, "media.example", "FAIL", undefined, t + 1);
  const entered = await recordHostProbe(env, "media.example", "FAIL", undefined, t + 2);
  assert.equal(entered.cooldownUntil, t + 2 + HOST_COOLDOWN_MS);
  assert.equal(mock.writes.length, 2); // initial record + cooldown transition
  await recordHostProbe(env, "media.example", "FAIL", undefined, t + 3);
  assert.equal(mock.writes.length, 2);
  await recordHostProbe(env, "media.example", "PASS", 100, t + HOST_COOLDOWN_MS + 3, 40);
  assert.equal(mock.writes.length, 3); // cooldown exit bypasses throttle
  assert.equal((await getHostHealth(env, "media.example")).consecutiveFails, 0);
  await recordHostProbe(env, "media.example", "PASS", 80, t + HOST_COOLDOWN_MS + 4, 20);
  const ewma = await getHostHealth(env, "media.example");
  assert.equal(ewma.emaTtfbMs, 96);
  assert.equal(ewma.emaSpeedMbps, 36);
  assert.equal(HOST_WRITE_THROTTLE_MS, 600_000);
});

test("ranker applies exclusions, 100-point bounds, class order and fallback candidates", async () => {
  const env: Env = { EXCLUDE_KEYWORDS: "cam, sample", LANGUAGE_FILTER: "off" };
  const direct = item("https://media.example/direct.mp4", { probePolicy: "trustedDirect", stream: { url: "https://media.example/direct.mp4", name: "Clean 1080p" } });
  const direct720 = item("https://media.example/direct720.mp4", { probePolicy: "trustedDirect", stream: { url: "https://media.example/direct720.mp4", name: "Clean 720p" }, streamOrder: 1 });
  const unknown = item("https://media.example/unknown.mp4", { stream: { url: "https://media.example/unknown.mp4", name: "Clean 720p" } });
  const p2p = item("", { sourceKind: "p2p", stream: { infoHash: "b".repeat(40), name: "Clean 1080p", seeders: 100 } });
  const excluded = item("https://media.example/cam.mp4", { stream: { url: "https://media.example/cam.mp4", name: "CAM 1080p" } });
  const items = [unknown, p2p, excluded, direct720, direct];
  const ranked = await scoreStreams(items, new Map(), env);
  assert.deepEqual(ranked.map(x => x.streamClass), ["direct-unknown", "direct-unknown", "p2p"]);
  assert.ok(ranked[0]!.score >= ranked[1]!.score); // descending within class
  assert.ok(ranked.every(x => x.score >= 0 && x.score <= 100));
  const allFail = new Map([[0, { outcome: "FAIL", host: "media.example", status: 403, checkedAt: Date.now() } as const]]);
  const filtered = await scoreStreams([unknown], allFail, {});
  assert.equal(filtered.length, 0);
  const fallback = await scoreStreams([unknown], new Map(), { LANGUAGE_FILTER: "off" });
  assert.equal(fallback.length, 1);
  const directUnknown = item("https://media.example/direct-unknown.mp4", { stream: { url: "https://media.example/direct-unknown.mp4", name: "Clean 1080p" } });
  const torrent = item("", { sourceKind: "p2p", stream: { infoHash: "c".repeat(40), name: "Clean 2160p", seeders: 100 } });
  const directFirst = await scoreStreams([torrent, directUnknown], new Map(), { LANGUAGE_FILTER: "off" });
  assert.equal(directFirst[0]?.streamClass, "direct-unknown");
});

test("verified media overrides notWebReady while unverified landing pages are excluded", async () => {
  const env: Env = { LANGUAGE_FILTER: "off" };
  const direct = item("https://media.example/video.mp4", {
    probePolicy: "probe",
    stream: { url: "https://media.example/video.mp4", name: "Verified 1080p Hindi", description: "Hindi", behaviorHints: { notWebReady: true } }
  });
  const landing = item("https://hubcloud.mov/drive/abc123", {
    probePolicy: "skip",
    streamOrder: 1,
    stream: { url: "https://hubcloud.mov/drive/abc123", name: "4K 2160p", behaviorHints: { notWebReady: true } }
  });
  const probes = new Map([[1, { outcome: "PASS", host: "media.example", status: 206, checkedAt: Date.now() } as const]]);
  const ranked = await scoreStreams([landing, direct], probes, env);
  assert.equal(ranked.length, 1);
  assert.equal(ranked[0]!.item, direct);
  assert.equal(ranked[0]!.item.stream.behaviorHints?.notWebReady, true);
});

test("HdHub PixelDrain direct files are probed and clear notWebReady only after a media response", async () => {
  const health = kvMock({ "host:pixeldrain.dev": {
    okCount: 0, failCount: 3, consecutiveFails: 3, emaTtfbMs: null,
    cooldownUntil: Date.now() + 900_000, updatedAt: Date.now()
  } });
  const env: Env = {
    UPSTREAMS_JSON: JSON.stringify([source({ id: "hdhub", name: "HdHub", probePolicy: "probe" })]),
    LANGUAGE_FILTER: "hindi", EXCLUDE_KEYWORDS: "cam,hdcam,ts,telesync,predvd",
    MAX_PER_PROVIDER_QUALITY: "1", GLOBAL_BEST_ONLY: "false", HOST_HEALTH: health.kv as any
  };
  const originalFetch = globalThis.fetch;
  let calls = 0;
  globalThis.fetch = async input => {
    calls++;
    if (String(input).includes("/stream/movie/")) return Response.json({ streams: [{
      url: "https://pixeldrain.com/api/file/AbCdEf123",
      name: "Hindi 1080p WEB-DL",
      behaviorHints: { notWebReady: true }
    }] });
    return new Response(new Uint8Array([1, 2, 3]), { status: 206, headers: { "content-type": "video/mp4" } });
  };
  try {
    const response = await app.fetch(new Request("https://addon.example/stream/movie/tt5074352.json"), env);
    assert.equal(response.status, 200);
    const body = await response.json() as { streams: Array<{ url: string; name: string; description?: string; behaviorHints?: { notWebReady?: boolean } }> };
    assert.equal(calls, 2, "upstream and bounded PixelDrain probe should run");
    assert.equal(body.streams.length, 1);
    assert.equal(body.streams[0]!.url, "https://pixeldrain.com/api/file/AbCdEf123");
    assert.equal(body.streams[0]!.behaviorHints?.notWebReady, false);
    assert.match(body.streams[0]!.name, /^1080p • [★☆]{5}$/);
    assert.match(body.streams[0]!.description ?? "", /HdHub · PixelDrain Direct/);
  } finally { globalThis.fetch = originalFetch; }
});

test("PixelDrain direct API URLs on com, dev and net are all trusted direct files", () => {
  const sourceConfig = source({ id: "hdhub", name: "HdHub", probePolicy: "probe" });
  const urls = ["https://pixeldrain.com/api/file/AbCdEf1", "https://pixeldrain.dev/api/file/AbCdEf2?download", "https://pixeldrain.net/api/file/AbCdEf3"];
  const normalized = normalizeUpstreamResults([{ source: sourceConfig, sourceOrder: 0, streams: urls.map(url => ({ url, name: "Hindi 1080p" })) }]);
  assert.deepEqual(normalized.map(x => x.probePolicy), ["trustedDirect", "trustedDirect", "trustedDirect"]);
});

test("HdHub verified direct CDN file endpoints are probed while landing-page hosts remain excluded", async () => {
  const env: Env = {
    UPSTREAMS_JSON: JSON.stringify([source({ id: "hdhub", name: "HdHub", probePolicy: "probe" })]),
    LANGUAGE_FILTER: "hindi", EXCLUDE_KEYWORDS: "cam,hdcam,ts,telesync,predvd"
  };
  const originalFetch = globalThis.fetch;
  let calls = 0;
  globalThis.fetch = async input => {
    calls++;
    if (String(input).includes("/stream/movie/")) return Response.json({ streams: [{
      url: "https://fslv2.workers.dev/files/dangal-1080p.mkv",
      name: "HdHub 1080p",
      description: "Dangal 2016 Hindi WEB-DL",
      behaviorHints: { notWebReady: true }
    }] });
    return new Response(new Uint8Array([1, 2, 3]), { status: 206, headers: { "content-type": "video/mp4" } });
  };
  try {
    const response = await app.fetch(new Request("https://addon.example/stream/movie/tt5074352.json"), env);
    const body = await response.json() as { streams: Array<{ url: string; behaviorHints?: { notWebReady?: boolean } }> };
    assert.equal(calls, 2, "upstream and bounded CDN probe should run");
    assert.equal(body.streams.length, 1);
    assert.equal(body.streams[0]!.url, "https://fslv2.workers.dev/files/dangal-1080p.mkv");
    assert.equal(body.streams[0]!.behaviorHints?.notWebReady, false);
  } finally { globalThis.fetch = originalFetch; }
});


test("signed R2 object URLs are trusted direct HTTPS media", () => {
  const url = "https://abc123.r2.cloudflarestorage.com/hub/movie?X-Amz-Signature=abc";
  const normalized = normalizeUpstreamResults([{
    source: source({ id: "hdhub" }), streams: [{ url, name: "Hindi 1080p WEB-DL" }], sourceOrder: 0
  }]);
  assert.equal(normalized[0]!.probePolicy, "trustedDirect");
  assert.equal(filterEligibleStreams(normalized, new Map(), { LANGUAGE_FILTER: "hindi" }).length, 1);
});

test("local JSON TTL store prunes expired probe and provider entries before an atomic write", async () => {
  const directory = await mkdtemp(join(tmpdir(), "stream-optimizer-prune-"));
  try {
    const file = join(directory, "cache.json");
    const now = Date.now();
    const seed = {
      "probe:v4:expired": { value: { outcome: "PASS" }, expiresAt: now - 1 },
      "probe:v4:active": { value: { outcome: "PASS", checkedAt: now }, expiresAt: now + 60_000 },
      "provider:v1:expired": { value: { providerId: "expired" }, expiresAt: now - 1 },
      "provider:v1:active": { value: { providerId: "active" }, expiresAt: now + 60_000 }
    };
    await writeFile(file, JSON.stringify(seed), { mode: 0o600 });
    const store = new JsonTtlStore(file, 60_000, 200);
    await store.put("probe:v4:new", JSON.stringify({ outcome: "PASS" }));
    await store.flush();

    const persisted = JSON.parse(await readFile(file, "utf8")) as Record<string, { value: unknown; expiresAt: number }>;
    assert.equal(Object.hasOwn(persisted, "probe:v4:expired"), false);
    assert.equal(Object.hasOwn(persisted, "provider:v1:expired"), false);
    assert.deepEqual(persisted["probe:v4:active"]?.value, { outcome: "PASS", checkedAt: now });
    assert.deepEqual(persisted["provider:v1:active"]?.value, { providerId: "active" });
    assert.deepEqual(persisted["probe:v4:new"]?.value, { outcome: "PASS" });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("stream endpoint reports MISS for a cold probe and HIT for a fresh cached probe", async () => {
  clearProviderHealthForTests();
  const mock = kvMock();
  const env: Env = {
    UPSTREAMS_JSON: JSON.stringify([source({ id: "x-cache-test", probePolicy: "probe" })]),
    LANGUAGE_FILTER: "off",
    RESOLVE_CACHE: mock.kv
  };
  const originalFetch = globalThis.fetch;
  let upstreamCalls = 0;
  let mediaProbeCalls = 0;
  globalThis.fetch = async input => {
    if (String(input).includes("/stream/movie/")) {
      upstreamCalls += 1;
      return Response.json({ streams: [{ url: "https://media.example/x-cache-test.mkv", name: "Hindi 1080p WEB-DL" }] });
    }
    mediaProbeCalls += 1;
    return new Response(new Uint8Array([0x1a, 0x45, 0xdf, 0xa3, 0x42]), {
      status: 206, headers: { "content-type": "video/mp4", "accept-ranges": "bytes" }
    });
  };
  try {
    const request = () => new Request("https://addon.example/stream/movie/tt9876543.json");
    const cold = await app.fetch(request(), env);
    assert.equal(cold.status, 200);
    assert.equal(cold.headers.get("X-Cache"), "MISS");

    const warm = await app.fetch(request(), env);
    assert.equal(warm.status, 200);
    assert.equal(warm.headers.get("X-Cache"), "HIT");
    assert.equal(upstreamCalls, 2);
    assert.equal(mediaProbeCalls, 1);
  } finally {
    globalThis.fetch = originalFetch;
    clearProviderHealthForTests();
  }
});

test("local JSON TTL store persists entries and expires them", async () => {
  const directory = await mkdtemp(join(tmpdir(), "stream-optimizer-store-"));
  try {
    const file = join(directory, "cache.json");
    const store = new JsonTtlStore(file, 50, 200);
    await store.put("host:test", JSON.stringify({ okCount: 1 }));
    for (let index = 0; index < 10; index += 1) await store.put(`burst:${index}`, JSON.stringify({ index }));
    await assert.rejects(access(file), "writes should remain coalesced until the flush window or explicit flush");
    await store.flush();
    const restarted = new JsonTtlStore(file, 50);
    assert.deepEqual(await restarted.get("host:test", "json"), { okCount: 1 });
    assert.deepEqual(await restarted.get("burst:9", "json"), { index: 9 });
    await new Promise(resolve => setTimeout(resolve, 70));
    assert.equal(await restarted.get("host:test", "json"), null);
    await restarted.flush();
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("signed HubCloud resolver returns a validated R2 redirect without proxying media", async () => {
  const secret = "local-test-secret-which-is-long-enough-123456";
  const target = "https://hubcloud.mov/drive/abc123";
  const signature = await signResolverTarget(target, secret);
  const direct = "https://abc123.r2.cloudflarestorage.com/hub/movie?X-Amz-Signature=abc";
  const originalFetch = globalThis.fetch;
  let calls = 0;
  globalThis.fetch = async input => {
    calls++;
    const url = String(input);
    if (url.includes("hubcloud.mov/drive/")) {
      return new Response('<a href="https://gamerxyt.com/hubcloud.php?host=hubcloud&id=abc123&token=abc">go</a>', { status: 200, headers: { "content-type": "text/html" } });
    }
    if (url.includes("gamerxyt.com/hubcloud.php")) {
      return new Response('<a href="' + direct + '">download</a>', { status: 200, headers: { "content-type": "text/html" } });
    }
    return new Response(new Uint8Array([0x1a, 0x45, 0xdf, 0xa3, 0xa3, 0x42, 0x86, 0x81]), { status: 206, headers: { "content-type": "application/octet-stream", "content-range": "bytes 0-7/8" } });
  };
  try {
    const response = await app.fetch(new Request("https://addon.example/resolve?u=" + encodeURIComponent(target) + "&sig=" + signature), {
      RESOLVE_HMAC_SECRET: secret, DIRECT_RESOLVER_ENABLED: "true"
    });
    assert.equal(response.status, 302);
    assert.equal(response.headers.get("location"), direct);
    assert.equal(calls, 3);
  } finally { globalThis.fetch = originalFetch; }
});

test("HubCloud resolver falls back from broken R2 and HTML mirror to a verified PixelDrain media URL", async () => {
  const secret = "local-test-secret-which-is-long-enough-123456";
  const target = "https://hubcloud.mov/drive/multimirror";
  const signature = await signResolverTarget(target, secret);
  const good = "https://pixeldrain.com/api/file/AbCdEf123";
  const originalFetch = globalThis.fetch;
  const requested: string[] = [];
  globalThis.fetch = async input => {
    const url = String(input); requested.push(url);
    if (url.includes("hubcloud.mov/drive/")) return new Response('<a href="https://gamerxyt.com/hubcloud.php?id=x">go</a>', { status: 200, headers: { "content-type": "text/html" } });
    if (url.includes("gamerxyt.com/hubcloud.php")) return new Response('<a href="https://bad.r2.cloudflarestorage.com/hax/bad?X-Amz-Signature=bad">R2-403</a><a href="https://redirect.r2.cloudflarestorage.com/hax/redirect?X-Amz-Signature=bad">R2-redirect</a><a href="https://html.r2.cloudflarestorage.com/hax/fake?X-Amz-Signature=bad">R2-HTML</a><a href="https://hbplay.pages.dev/watch?id=x">mirror</a>', { status: 200, headers: { "content-type": "text/html" } });
    if (url.includes("bad.r2.cloudflarestorage.com")) return new Response("forbidden", { status: 403, headers: { "content-type": "text/plain" } });
    if (url.includes("redirect.r2.cloudflarestorage.com")) return new Response(null, { status: 302, headers: { location: "https://evil.example/video.mp4" } });
    if (url.includes("html.r2.cloudflarestorage.com")) return new Response("<html>not a video</html>", { status: 206, headers: { "content-type": "application/octet-stream" } });
    if (url.includes("hbplay.pages.dev")) return new Response('<a href="' + good + '">PixelDrain</a>', { status: 200, headers: { "content-type": "text/html" } });
    if (url.includes("pixeldrain.com/api/file/")) return new Response(new Uint8Array([0x1a, 0x45, 0xdf, 0xa3, 0xa3, 0x42]), { status: 206, headers: { "content-type": "video/matroska" } });
    return new Response("<html>landing page</html>", { status: 206, headers: { "content-type": "text/html" } });
  };
  try {
    const response = await app.fetch(new Request("https://addon.example/resolve?u=" + encodeURIComponent(target) + "&sig=" + signature), { RESOLVE_HMAC_SECRET: secret, DIRECT_RESOLVER_ENABLED: "true" });
    assert.equal(response.status, 302);
    assert.equal(response.headers.get("location"), good);
    assert.ok(requested.some(url => url.includes("bad.r2.cloudflarestorage.com")));
    assert.ok(requested.some(url => url.includes("redirect.r2.cloudflarestorage.com")));
    assert.ok(!requested.some(url => url.includes("evil.example")));
    assert.ok(requested.some(url => url.includes("html.r2.cloudflarestorage.com")));
    assert.ok(requested.some(url => url.includes("hbplay.pages.dev")));
    assert.ok(requested.some(url => url.includes("pixeldrain.com/api/file/")));
  } finally { globalThis.fetch = originalFetch; }
});

test("HubCloud resolver bounds candidate checks to three concurrent requests", async () => {
  const originalFetch = globalThis.fetch;
  let active = 0;
  let maxActive = 0;
  let mediaCalls = 0;
  globalThis.fetch = async input => {
    const url = String(input);
    if (url.includes("hubcloud.mov/drive/")) {
      return new Response([
        '<a href="https://pixeldrain.dev/api/file/first">first</a>',
        '<a href="https://pixeldrain.dev/api/file/second">second</a>',
        '<a href="https://pixeldrain.dev/api/file/third">third</a>',
        '<a href="https://pixeldrain.dev/api/file/fourth">fourth</a>'
      ].join(""), { status: 200, headers: { "content-type": "text/html" } });
    }
    mediaCalls += 1;
    active += 1;
    maxActive = Math.max(maxActive, active);
    await new Promise(resolve => setTimeout(resolve, 20));
    active -= 1;
    return new Response(new Uint8Array([0, 0, 0, 24, 0x66, 0x74, 0x79, 0x70]), { status: 206, headers: { "content-type": "video/mp4" } });
  };
  try {
    const resolved = await resolveHubCloudDirect("https://hubcloud.mov/drive/bounded", {});
    assert.equal(resolved, "https://pixeldrain.dev/api/file/first");
    assert.equal(mediaCalls, 3);
    assert.equal(maxActive, 3);
  } finally { globalThis.fetch = originalFetch; }
});

test("HubCloud resolver enforces a bounded per-fetch timeout and overall deadline", async () => {
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async (_input, init) => await new Promise<Response>((_resolve, reject) => {
    const signal = init?.signal;
    if (signal?.aborted) { reject(new Error("aborted")); return; }
    signal?.addEventListener("abort", () => reject(new Error("aborted")), { once: true });
  });
  const started = Date.now();
  try {
    await assert.rejects(resolveHubCloudDirect("https://hubcloud.mov/drive/slow", {}));
    assert.ok(Date.now() - started < 2_500);
  } finally { globalThis.fetch = originalFetch; }
});

test("HubCloud and HubCDN HTML landing URLs remain excluded", async () => {
  const candidates = [
    item("https://sub.hubcloud.mov/drive/abc", { sourceId: "hdhub", stream: { url: "https://sub.hubcloud.mov/drive/abc", name: "Hindi 1080p" } }),
    item("https://hubcdn.example/watch/xyz", { sourceId: "hdhub", stream: { url: "https://hubcdn.example/watch/xyz", name: "Hindi 720p" } }),
    item("https://cdn.example/watch/xyz", { sourceId: "hdhub", stream: { url: "https://cdn.example/watch/xyz", name: "[Web Page] Hindi 1080p" } })
  ];
  assert.deepEqual(filterEligibleStreams(candidates, new Map(), { LANGUAGE_FILTER: "hindi" }), []);
});

test("root diagnostic exposes adapter policy and safe KV/config status only", async () => {
  const env: Env = { UPSTREAMS_JSON: JSON.stringify([source({ id: "safe-id", probePolicy: "probe" })]), EXCLUDE_KEYWORDS: "cam, sample", LANGUAGE_FILTER: "hindi", MIN_SEEDERS: "5", MAX_PER_PROVIDER_QUALITY: "1", GLOBAL_BEST_ONLY: "false" };
  const response = await app.fetch(new Request("https://addon.example/"), env);
  const body = await response.json() as any;
  assert.equal(body.phase, 2);
  assert.equal(body.probePolicy.secondaryTimeoutMs, 1400);
  assert.equal(body.probePolicy.rangeBytes, 262144);
  assert.equal(body.filters.maxPerProviderQuality, 1);
  assert.equal(body.adapters[0].id, "safe-id");
  assert.equal(body.adapters[0].probePolicy, "probe");
  assert.equal(body.adapters[0].manifestUrl, "https://adapter.example/manifest.json");
  assert.equal(body.storage.HOST_HEALTH.bound, false);
  assert.equal(body.storage.HOST_HEALTH.driver, "local-json-ttl");
  assert.deepEqual(body.excludeKeywords, ["cam", "sample"]);
  assert.deepEqual(body.filters, { language: "hindi", languageFallback: "Other languages fill a tier only when no preferred-language candidate exists", minSeeders: 5, maxPerProviderQuality: 1, maxStreams: 6, allowedResolutions: ["2160p", "1080p", "720p"], max4kGb: 28, max1080pGb: 18, max720pGb: 8, maxBitrateMbps: { "2160p": 65, "1080p": 24, "720p": 12 }, globalBestOnly: false });
  assert.equal(body.resolver.enabled, true);
  assert.equal(JSON.stringify(body).includes("baseUrl"), false);
  assert.equal(JSON.stringify(body).includes("token"), false);
});


test("stream endpoint excludes direct links when every live probe confirms failure", async () => {
  const env: Env = { UPSTREAMS_JSON: JSON.stringify([source({ probePolicy: "probe" })]), LANGUAGE_FILTER: "off" };
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async input => String(input).includes("/stream/movie/")
    ? Response.json({ streams: [{ url: "https://media.example/original.mp4", name: "Original 1080p" }] })
    : new Response("forbidden", { status: 403, headers: { "content-type": "text/plain" } });
  try {
    const response = await app.fetch(new Request("https://addon.example/stream/movie/tt123.json"), env);
    const body = await response.json() as { streams: Array<{ url: string; name: string }> };
    assert.equal(body.streams.length, 0);
  } finally { globalThis.fetch = originalFetch; }
});

test("reserves probe headroom after a longer per-provider upstream fetch", async () => {
  const env: Env = { UPSTREAMS_JSON: JSON.stringify([source({ probePolicy: "probe", timeoutMs: 4000 })]), LANGUAGE_FILTER: "off" };
  const originalFetch = globalThis.fetch;
  let calls = 0;
  globalThis.fetch = async input => {
    calls++;
    if (String(input).includes("/stream/movie/")) {
      await new Promise(resolve => setTimeout(resolve, 3500));
      return Response.json({ streams: [{ url: "https://media.example/late.mp4", name: "Hindi 1080p WEB-DL" }] });
    }
    return new Response(new Uint8Array([0x1a, 0x45, 0xdf, 0xa3]), { status: 206, headers: { "content-type": "application/octet-stream" } });
  };
  try {
    const response = await app.fetch(new Request("https://addon.example/stream/movie/tt456.json"), env);
    const body = await response.json() as { streams: Array<{ name: string }> };
    assert.equal(response.status, 200);
    assert.equal(calls, 2);
    assert.equal(body.streams.length, 1);
    assert.match(body.streams[0]!.name, /^1080p • [★☆]{5}$/);
  } finally { globalThis.fetch = originalFetch; }
});




test("soft Hindi preference retains Russian, Italian and generic multi-audio alternatives", async () => {
  const entries = [
    item("https://m.example/ru", { stream: { url: "https://m.example/ru", name: "1080p Russian Dub" } }),
    item("https://m.example/it", { stream: { url: "https://m.example/it", title: "Italian Audio 1080p" } }),
    item("https://m.example/multi", { stream: { url: "https://m.example/multi", description: "Multi Audio Dual Audio 1080p" } }),
    item("https://m.example/hi", { stream: { url: "https://m.example/hi", name: "Hindi 1080p" } }),
    item("https://m.example/hin", { stream: { url: "https://m.example/hin", title: "Hin Dub 720p" } }),
    item("https://m.example/flag", { stream: { url: "https://m.example/flag", description: "🇮🇳 1080p" } }),
    item("https://m.example/hindi-file", { stream: { url: "https://m.example/hindi-file", behaviorHints: { filename: "फिल्म हिंदी 1080p.mkv" } } }),
    item("https://m.example/hi-tag", { stream: { url: "https://m.example/hi-tag", title: "Release 1080p [HI] BluRay" } }),
    item("https://m.example/multi-flag", { stream: { url: "https://m.example/multi-flag", description: "Multi Audio 1080p / 🇷🇺 / 🇮🇳" } }),
    item("https://m.example/multi-hindi", { stream: { url: "https://m.example/multi-hindi", title: "Dual Audio Hindi-English 1080p" } }),
    item("https://m.example/dts", { stream: { url: "https://m.example/dts", name: "Hindi DTS 1080p" } })
  ];
  const filtered = filterEligibleStreams(entries, new Map(), { LANGUAGE_FILTER: "hindi" });
  assert.equal(filtered.length, entries.length, "soft Hindi preference must retain other language alternatives");
  const ranked = await scoreStreams(entries, new Map(), { LANGUAGE_FILTER: "hindi", MAX_PER_PROVIDER_QUALITY: "6" });
  assert.ok(["https://m.example/hi", "https://m.example/hin", "https://m.example/flag"].includes(ranked[0]!.item.stream.url!), "Hindi candidate should rank ahead of non-Hindi candidates in the same tier");
});

test("best stream selection keeps one per provider-quality, prefers speed and seeders, and drops zero-seeder torrents", async () => {
  const entries = [
    item("https://cdn.example/slow.mkv", { sourceId: "hdhub", sourceKind: "direct", probePolicy: "probe", streamOrder: 0, stream: { url: "https://cdn.example/slow.mkv", name: "Hindi 1080p", size: "7 GB" } }),
    item("https://cdn.example/fast.mkv", { sourceId: "hdhub", sourceKind: "direct", probePolicy: "probe", streamOrder: 1, stream: { url: "https://cdn.example/fast.mkv", name: "Hindi 1080p", size: "6 GB" } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", streamOrder: 2, stream: { infoHash: "a".repeat(40), name: "Hindi 1080p", seeders: 10, size: "7 GB" } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", streamOrder: 3, stream: { infoHash: "b".repeat(40), name: "Hindi 1080p", seeders: 500, size: "8 GB" } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", streamOrder: 4, stream: { infoHash: "c".repeat(40), name: "Hindi 720p", seeders: 0, size: "1 GB" } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", streamOrder: 5, stream: { infoHash: "d".repeat(40), name: "Hindi 720p", title: "Hindi release 👤 8", size: "2 GB" } })
  ];
  const probes = new Map([
    [0, { outcome: "PASS", host: "cdn.example", status: 206, ttfbMs: 900, checkedAt: Date.now() } as const],
    [1, { outcome: "PASS", host: "cdn.example", status: 206, ttfbMs: 300, checkedAt: Date.now() } as const]
  ]);
  const ranked = await scoreStreams(entries, probes, { LANGUAGE_FILTER: "hindi", MIN_SEEDERS: "5", MAX_PER_PROVIDER_QUALITY: "1" });
  assert.deepEqual(ranked.map(x => [x.item.sourceId, qualityBucket(x.item), x.item.stream.infoHash ? (x.item.stream.seeders ?? x.item.stream.title) : x.item.stream.url]), [
    ["hdhub", "1080p", "https://cdn.example/fast.mkv"],
    ["torrentio", "1080p", 500],
    ["torrentio", "720p", "Hindi release 👤 8"]
  ]);
  assert.equal(ranked.length, 3);
});

test("MAX_PER_PROVIDER_QUALITY and LANGUAGE_FILTER control provider-tier caps and preferred audio", async () => {
  const candidates = [
    item("https://a.example/one.mkv", { sourceId: "provider-a", stream: { url: "https://a.example/one.mkv", name: "Hindi 1080p WEB-DL" } }),
    item("https://a.example/two.mkv", { sourceId: "provider-a", stream: { url: "https://a.example/two.mkv", name: "Hindi 1080p WEB-DL x265" } }),
    item("https://b.example/three.mkv", { sourceId: "provider-b", stream: { url: "https://b.example/three.mkv", name: "Hindi 1080p WEB-DL" } })
  ];
  const capped = await scoreStreams(candidates, new Map(), { LANGUAGE_FILTER: "off", MAX_PER_PROVIDER_QUALITY: "1" });
  assert.equal(capped.length, 2);
  const expanded = await scoreStreams(candidates, new Map(), { LANGUAGE_FILTER: "off", MAX_PER_PROVIDER_QUALITY: "2" });
  assert.equal(expanded.length, 3);
  const audio = [
    item("https://audio.example/hi.mkv", { stream: { url: "https://audio.example/hi.mkv", name: "Hindi 1080p WEB-DL" } }),
    item("https://audio.example/en.mkv", { stream: { url: "https://audio.example/en.mkv", name: "English 1080p WEB-DL" } })
  ];
  assert.equal(filterEligibleStreams(audio, new Map(), { LANGUAGE_FILTER: "english" }).length, 2);
  const audioRanked = await scoreStreams(audio, new Map(), { LANGUAGE_FILTER: "english", MAX_PER_PROVIDER_QUALITY: "2" });
  assert.equal(audioRanked[0]!.item.stream.url, "https://audio.example/en.mkv");
});

test("GLOBAL_BEST_ONLY true returns exactly the single top-ranked stream", async () => {
  const entries = [
    item("https://cdn.example/direct.mkv", { sourceId: "hdhub", probePolicy: "trustedDirect", stream: { url: "https://cdn.example/direct.mkv", name: "Hindi 2160p" } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", stream: { infoHash: "e".repeat(40), name: "Hindi 1080p", seeders: 500 } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", stream: { infoHash: "f".repeat(40), name: "Hindi 720p", seeders: 50 } })
  ];
  const ranked = await scoreStreams(entries, new Map(), { LANGUAGE_FILTER: "hindi", GLOBAL_BEST_ONLY: "true" });
  assert.equal(ranked.length, 1);
  assert.equal(ranked[0]!.item.sourceId, "hdhub");
  assert.equal(ranked[0]!.item.stream.url, "https://cdn.example/direct.mkv");
});


test("P2P seeders fall back to one minimum only when no torrent reaches MIN_SEEDERS", async () => {
  const entries = [
    item("", { sourceId: "torrentio", sourceKind: "p2p", stream: { infoHash: "1".repeat(40), name: "Hindi 1080p", seeders: 1 } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", stream: { infoHash: "2".repeat(40), name: "Hindi 1080p", seeders: 4 } })
  ];
  const ranked = await scoreStreams(entries, new Map(), { LANGUAGE_FILTER: "hindi", MIN_SEEDERS: "5" });
  assert.equal(ranked.length, 1);
  assert.equal(ranked[0]!.item.stream.seeders, 4);
});

test("SELection-style cards format HdHub and Torrentio metadata and set native videoSize", async () => {
  const hdhubSource = source({ id: "hdhub", name: "HdHub", probePolicy: "probe" });
  const hdhub = normalizeUpstreamResults([{
    source: hdhubSource, sourceOrder: 0,
    streams: extractStreams({ streams: [{
      name: "HdHub 1080p",
      description: "[PixelDrain] [💾 3.2GB] Dangal.2016.1080p.Hindi.BluRay.5.1.ESub.x264-HDHub4u.mkv\nHindi\npixeldrain | HdHub",
      url: "https://pixeldrain.dev/api/file/kWcjJTgN?download",
      behaviorHints: { notWebReady: true, videoSize: 3435973837 }
    }] })
  }])[0]!;
  const hdhubRanked = await scoreStreams([hdhub], new Map(), { LANGUAGE_FILTER: "hindi", EXCLUDE_KEYWORDS: "cam,hdcam,ts,telesync,predvd" });
  const hdhubCard = formatRankedStream(hdhubRanked[0]!);
  assert.match(hdhubCard.name!, /^1080p • [★☆]{5}$/);
  assert.match(hdhubCard.description!, /^Unprobed · Speed\/TTFB unavailable\n🎬 HdHub · PixelDrain Direct\n🎞️ H\.264 · Hindi · 3\.2 GB$/);
  assert.equal(hdhubCard.behaviorHints?.videoSize, 3435973837);
  assert.equal(hdhubCard.behaviorHints?.notWebReady, false);

  const torrentio = item("", {
    sourceId: "torrentio", sourceName: "Torrentio", sourceKind: "p2p",
    stream: {
      infoHash: "a".repeat(40), name: "Torrentio\n1080p",
      title: "The Odyssey (2026) 1080p BluRay - x264 - (DD+5.1) [Tel + Tam + Hin + Eng]\n👤 373 💾 3.76 GB ⚙️ EXT\n🇬🇧 / 🇮🇳",
      behaviorHints: { filename: "The Odyssey (2026) 1080p BluRay x264 Hindi.mkv" }
    }
  });
  const torrentioRanked = await scoreStreams([torrentio], new Map(), { LANGUAGE_FILTER: "hindi", MIN_SEEDERS: "5" });
  const torrentioCard = formatRankedStream(torrentioRanked[0]!);
  assert.match(torrentioCard.name!, /^P2P 1080p • [★☆]{5}$/);
  assert.match(torrentioCard.description!, /^👤 373 seeders\n🎬 Torrentio · P2P\n🎞️ H\.264 · Hindi · 3\.76 GB$/);
  assert.equal(torrentioCard.behaviorHints?.videoSize, Math.round(3.76 * 1024 ** 3));
  assert.doesNotMatch(torrentioCard.description!, /undefined|\n\s*\n/);

  const spider = item("", { sourceId: "torrentio", sourceName: "Torrentio", sourceKind: "p2p", stream: {
    infoHash: "b".repeat(40), seeders: 1, title: "Spider Man Brand New Day (2026) TRUE WEB-DL 2160p HEVC Hindi", name: "Torrentio 4K"
  } });
  const spiderRanked = await scoreStreams([spider], new Map(), { LANGUAGE_FILTER: "hindi", MIN_SEEDERS: "1" });
  assert.match(formatRankedStream(spiderRanked[0]!).description!, /🎞️ HEVC · Hindi/);
  assert.doesNotMatch(formatRankedStream(spiderRanked[0]!).description!, /TRUE/);
});


test("HubCloud direct resolver recognizes landing pages and extracts signed R2 media links", () => {
  assert.equal(isHubCloudLanding("https://hubcloud.mov/drive/wpanigml5gfqlir"), true);
  assert.equal(isHubCloudLanding("https://example.com/drive/wpanigml5gfqlir"), false);
  const direct = "https://abc123.r2.cloudflarestorage.com/hub/file123?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=deadbeef";
  assert.equal(extractDirectR2Url("<a href=\"" + direct.replace(/&/g, "&amp;") + "\">Download</a>"), direct);
  const currentR2 = "https://abc123.r2.cloudflarestorage.com/hax/file123?X-Amz-Signature=deadbeef";
  assert.equal(extractDirectR2Url("<a href=\"" + currentR2 + "\">Download</a>"), currentR2);
  assert.equal(extractDirectR2Url("<a href=\"https://evil.example/hub/file.mp4\">x</a>"), null);
});

test("resolver requires HMAC and rejects non-allowlisted and private IP targets", async () => {
  const secret = "test-secret-for-hmac-only";
  const env = { RESOLVE_HMAC_SECRET: secret } as Env;
  const missing = await app.fetch(new Request("https://addon.example/resolve?u=https%3A%2F%2Fhubcloud.mov%2Fdrive%2Fabc"), env);
  assert.equal(missing.status, 401);
  const invalid = await app.fetch(new Request("https://addon.example/resolve?u=https%3A%2F%2Fhubcloud.mov%2Fdrive%2Fabc&sig=invalid"), env);
  assert.equal(invalid.status, 403);
  const nonAllowlisted = "https://example.com/video.mp4";
  const nonAllowlistedSig = await signResolverTarget(nonAllowlisted, secret);
  const deniedHost = await app.fetch(new Request(`https://addon.example/resolve?u=${encodeURIComponent(nonAllowlisted)}&sig=${nonAllowlistedSig}`), env);
  assert.equal(deniedHost.status, 403);
  const privateTarget = "https://127.0.0.1/admin";
  const privateSig = await signResolverTarget(privateTarget, secret);
  const deniedPrivate = await app.fetch(new Request(`https://addon.example/resolve?u=${encodeURIComponent(privateTarget)}&sig=${privateSig}`), env);
  assert.equal(deniedPrivate.status, 403);
  assert.equal(safeResolverTarget("https://hubcloud.mov/drive/abc")?.hostname, "hubcloud.mov");
  assert.equal(safeResolverTarget("http://hubcloud.mov/drive/abc"), null);
  assert.equal(safeResolverTarget("https://10.0.0.1/drive/abc"), null);
});

test("stream endpoint clears notWebReady after a verified media probe", async () => {
  const env: Env = { UPSTREAMS_JSON: JSON.stringify([source({ probePolicy: "probe" })]), LANGUAGE_FILTER: "hindi" };
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async input => String(input).includes("/stream/movie/")
    ? Response.json({ streams: [{ url: "https://media.example/hindi.mp4", name: "Hindi 1080p WEB-DL", description: "Hindi WEB-DL", behaviorHints: { notWebReady: true } }] })
    : new Response(new Uint8Array([1]), { status: 206, headers: { "content-type": "video/mp4" } });
  try {
    const response = await app.fetch(new Request("https://addon.example/stream/movie/tt123.json"), env);
    const body = await response.json() as { streams: Array<{ behaviorHints?: { notWebReady?: boolean } }> };
    assert.equal(body.streams.length, 1);
    assert.equal(body.streams[0]!.behaviorHints?.notWebReady, false);
  } finally { globalThis.fetch = originalFetch; }
});


test("strict quality tiers reject 480p, other, SCR and CAM and keep one fastest per provider tier", async () => {
  const entries = [
    item("https://cdn.example/4k-slow.mkv", { sourceId: "hdhub", probePolicy: "probe", streamOrder: 0, stream: { url: "https://cdn.example/4k-slow.mkv", name: "Hindi 2160p", size: "24 GB" } }),
    item("https://cdn.example/4k-fast.mkv", { sourceId: "hdhub", probePolicy: "probe", streamOrder: 1, stream: { url: "https://cdn.example/4k-fast.mkv", name: "Hindi 2160p", size: "12 GB" } }),
    item("https://cdn.example/1080.mkv", { sourceId: "hdhub", probePolicy: "trustedDirect", stream: { url: "https://cdn.example/1080.mkv", name: "Hindi 1080p" } }),
    item("https://cdn.example/720.mkv", { sourceId: "hdhub", probePolicy: "trustedDirect", stream: { url: "https://cdn.example/720.mkv", name: "Hindi 720p" } }),
    ...["480p", "other", "SCR 1080p", "CAM 720p"].map((label, i) => item(`https://cdn.example/bad${i}.mkv`, { sourceId: "bad", stream: { url: `https://cdn.example/bad${i}.mkv`, name: `Hindi ${label}` } }))
  ];
  const probes = new Map([
    [0, { outcome: "PASS", host: "cdn.example", status: 206, ttfbMs: 1000, checkedAt: Date.now() } as const],
    [1, { outcome: "PASS", host: "cdn.example", status: 206, ttfbMs: 100, checkedAt: Date.now() } as const]
  ]);
  const ranked = await scoreStreams(entries, probes, { LANGUAGE_FILTER: "hindi", EXCLUDE_KEYWORDS: "cam,hdcam,ts,telesync,predvd", MAX_PER_PROVIDER_QUALITY: "1" });
  assert.deepEqual(ranked.map(x => qualityBucket(x.item)), ["2160p", "1080p", "720p"]);
  assert.equal(ranked.some(x => /bad/.test(x.item.stream.url ?? "")), false);
  assert.equal(ranked.find(x => qualityBucket(x.item) === "2160p")?.item.stream.url, "https://cdn.example/4k-fast.mkv");
});

test("explicit 1080p resolution wins over DS4K source metadata", () => {
  const stream = item("", { sourceKind: "p2p", stream: {
    infoHash: "d".repeat(40),
    name: "Torrentio\n1080p",
    title: "Hindi 1080p WEB-DL x265",
    behaviorHints: { filename: "Hindi 1080p WEB-DL DS4K source.mkv" }
  } });
  assert.equal(qualityBucket(stream), "1080p");
});

test("canonical URL and infoHash dedupe ignore query ordering, fragments, and file index", () => {
  const values = [
    item("https://CDN.example:443/a.mp4?b=2&a=1#one"),
    item("https://cdn.example/a.mp4?a=1&b=2#two"),
    item("", { sourceKind: "p2p", stream: { infoHash: "c".repeat(40), fileIdx: 1 } }),
    item("", { sourceKind: "p2p", stream: { infoHash: "C".repeat(40), fileIdx: 2 } })
  ];
  assert.equal(deduplicateStreams(values).length, 2);
});

test("soft Hindi preference retains English-only and generic multi-audio alternatives", () => {
  const values = [
    item("https://m.example/dual", { stream: { url: "https://m.example/dual", name: "Dual Audio English + HI 1080p" } }),
    item("https://m.example/en", { stream: { url: "https://m.example/en", name: "English 1080p" } }),
    item("https://m.example/multi", { stream: { url: "https://m.example/multi", name: "Multi-Audio 1080p" } })
  ];
  assert.equal(filterEligibleStreams(values, new Map(), { LANGUAGE_FILTER: "hindi" }).length, 3);
  return scoreStreams(values, new Map(), { LANGUAGE_FILTER: "hindi", MAX_PER_PROVIDER_QUALITY: "3" }).then(ranked => {
    assert.equal(ranked[0]!.item.stream.url, "https://m.example/dual");
  });
});

test("parallel upstream fanout keeps fast source when another times out", async () => {
  const env: Env = { UPSTREAMS_JSON: JSON.stringify([
    source({ id: "fast", baseUrl: "https://fast.example/manifest.json" }),
    source({ id: "slow", baseUrl: "https://slow.example/manifest.json" })
  ]), LANGUAGE_FILTER: "hindi" };
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async input => {
    if (String(input).startsWith("https://fast.example/")) return Response.json({ streams: [{ url: "https://media.example/fast.mkv", name: "Hindi 1080p WEB-DL" }] });
    return new Promise((_resolve, reject) => setTimeout(() => reject(new Error("simulated timeout")), 50));
  };
  try {
    const response = await app.fetch(new Request("https://addon.example/stream/movie/tt123.json"), env);
    const body = await response.json() as { streams: Array<{ url: string }> };
    assert.equal(response.status, 200);
    assert.deepEqual(body.streams.map(x => x.url), ["https://media.example/fast.mkv"]);
  } finally { globalThis.fetch = originalFetch; }
});


test("Clayface soft Hindi preference retains English-only and other-language backups", () => {
  const entries = [
    item("", { sourceId: "torrentio", sourceKind: "p2p", stream: { infoHash: "a".repeat(40), title: "Clayface.2026.2160p.MULTi.HINDI.DDP5.1.ENGLISH.DDP5.1", name: "Multi Audio / HI · EN", seeders: 363 } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", stream: { infoHash: "b".repeat(40), title: "Clayface.2026.1080p.AMZN.WEB-DL.DUAL", name: "Dual Audio / 🇬🇧 / 🇮🇳", seeders: 33 } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", stream: { infoHash: "c".repeat(40), title: "Clayface.2026.1080p.WEB-DL.ENGLISH", name: "English 1080p", seeders: 1000 } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", stream: { infoHash: "d".repeat(40), title: "Clayface.2026.2160p.MULTi", name: "Multi Audio / 🇬🇧 / 🇵🇱", seeders: 500 } })
  ];
  const eligible = filterEligibleStreams(entries, new Map(), { LANGUAGE_FILTER: "hindi", MIN_SEEDERS: "5" });
  assert.deepEqual(eligible.map(x => x.stream.infoHash), ["a".repeat(40), "b".repeat(40), "c".repeat(40), "d".repeat(40)]);
});

test("Khiladi (1992) native Hindi release with India indicator survives without a Hindi filename token", async () => {
  const khiladi = item("", { sourceId: "torrentio", sourceKind: "p2p", stream: {
    infoHash: "e".repeat(40),
    name: "Torrentio\n1080p",
    title: "Some Old Bollywood Collection UnTouched 1080p AMZN WEB-DL DDP5.1-2.0 HEVC Pack 1-TombDoc\nKhiladi.1992.1080p.AMZN.WEB-DL.DDP2.0.HEVC-TombDoc.mkv\n👤 26 💾 6.97 GB ⚙️ 1337x\n🇮🇳",
    behaviorHints: { filename: "Khiladi.1992.1080p.AMZN.WEB-DL.DDP2.0.HEVC-TombDoc.mkv" }
  } });
  const ranked = await scoreStreams([khiladi], new Map(), { LANGUAGE_FILTER: "hindi", MIN_SEEDERS: "5" });
  assert.equal(ranked.length, 1);
  assert.equal(qualityBucket(ranked[0]!.item), "1080p");
  assert.equal(ranked[0]!.item.stream.infoHash, "e".repeat(40));
});

test("output supports six Direct/P2P tier slots, Direct precedes P2P, and one item survives each provider-quality bucket", async () => {
  const entries = [
    item("", { sourceId: "torrentio", sourceKind: "p2p", streamOrder: 0, stream: { infoHash: "1".repeat(40), name: "Hindi 2160p", seeders: 900 } }),
    item("https://cdn.example/direct-1080.mkv", { sourceId: "hdhub", probePolicy: "trustedDirect", streamOrder: 1, stream: { url: "https://cdn.example/direct-1080.mkv", name: "Hindi 1080p" } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", streamOrder: 2, stream: { infoHash: "2".repeat(40), name: "Hindi 1080p", seeders: 800 } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", streamOrder: 3, stream: { infoHash: "3".repeat(40), name: "Hindi 720p", seeders: 700 } }),
    item("https://cdn.example/direct-720.mkv", { sourceId: "hdhub", probePolicy: "trustedDirect", streamOrder: 4, stream: { url: "https://cdn.example/direct-720.mkv", name: "Hindi 720p" } }),
    item("https://cdn.example/direct-4k.mkv", { sourceId: "hdhub", probePolicy: "trustedDirect", streamOrder: 5, stream: { url: "https://cdn.example/direct-4k.mkv", name: "Hindi 2160p" } })
  ];
  const ranked = await scoreStreams(entries, new Map(), { LANGUAGE_FILTER: "hindi", MIN_SEEDERS: "5", MAX_PER_PROVIDER_QUALITY: "1" });
  assert.equal(ranked.length, 6);
  assert.deepEqual(ranked.map(x => x.streamClass), ["direct-unknown", "direct-unknown", "direct-unknown", "p2p", "p2p", "p2p"]);
  assert.equal(new Set(ranked.map(x => `${x.item.sourceKind}|${x.item.sourceId}|${qualityBucket(x.item)}`)).size, ranked.length);
  assert.equal(ranked.slice(0, 3).every(x => !x.item.stream.infoHash), true);
});


test("Direct mirror merging requires matching release, quality, codec and size buckets", () => {
  const make = (url: string, name: string, sizeBytes: number, score: number): any => ({
    item: item(url, { sourceId: url, probePolicy: "probe", stream: { url, name, filename: "The.Movie.2026.1080p.WEB-DL.Hindi.mkv", sizeBytes } }),
    score, streamClass: "direct-primary", badge: "test", originalIndex: score
  });
  const primary = make("https://mirror-a.example/movie.mkv", "Hindi 1080p WEB-DL x265", 2 * 1024 ** 3, 90);
  const compatible = make("https://mirror-b.example/movie.mkv", "Hindi 1080p WEB-DL HEVC", 2.5 * 1024 ** 3, 80);
  const differentCodec = make("https://mirror-c.example/movie.mkv", "Hindi 1080p WEB-DL x264", 2 * 1024 ** 3, 70);
  const differentSize = make("https://mirror-d.example/movie.mkv", "Hindi 1080p WEB-DL x265", 10 * 1024 ** 3, 60);
  const result = deduplicateRankedStreams([primary, compatible, differentCodec, differentSize]);
  assert.equal(result.length, 3);
  assert.deepEqual(result[0].mirrorUrls, ["https://mirror-b.example/movie.mkv"]);
  assert.equal(result[1].item.stream.url, "https://mirror-c.example/movie.mkv");
  assert.equal(result[2].item.stream.url, "https://mirror-d.example/movie.mkv");
});

test("shared adaptive request budget reserves probe time while releasing unused time immediately", () => {
  const budget = new AdaptiveRequestBudget(1_000, 4_500, 2_200, 1_800);
  assert.equal(budget.deadlineAt, 5_500);
  assert.equal(budget.upstreamTimeoutMs(1_000), 2_200);
  assert.equal(budget.upstreamTimeoutMs(3_000), 700);
  assert.equal(budget.remainingMs(3_000), 2_500);
  assert.equal(budget.canProbe(1_800, 3_000), true);
  assert.equal(budget.canProbe(1_800, 4_000), false);
});

test("ranked dedupe keeps fastest Direct and one P2P backup for identical filenames", async () => {
  const entries = [
    item("https://slow.example/movie.mkv", { sourceId: "hdhub", probePolicy: "probe", stream: { url: "https://slow.example/movie.mkv", name: "Hindi 1080p WEB-DL", filename: "Film.2026.1080p.WEB-DL.Hindi.mkv" } }),
    item("https://fast.example/movie.mkv", { sourceId: "other-direct", probePolicy: "probe", stream: { url: "https://fast.example/movie.mkv", name: "Hindi 1080p WEB-DL", filename: "Film.2026.1080p.WEB-DL.Hindi.mkv" } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", stream: { infoHash: "z".repeat(40), name: "Hindi 1080p WEB-DL", filename: "Film.2026.1080p.WEB-DL.Hindi.mkv", seeders: 100 } })
  ];
  const probes = new Map([[0, { outcome: "PASS", host: "slow.example", status: 206, ttfbMs: 900, speedMbps: 1, checkedAt: Date.now() } as const], [1, { outcome: "PASS", host: "fast.example", status: 206, ttfbMs: 100, speedMbps: 50, checkedAt: Date.now() } as const]]);
  const ranked = await scoreStreams(entries, probes, { LANGUAGE_FILTER: "hindi" });
  const unique = deduplicateRankedStreams(ranked);
  assert.equal(unique.length, 2);
  assert.equal(unique[0]!.item.stream.url, "https://fast.example/movie.mkv");
  assert.deepEqual(unique[0]!.mirrorUrls, ["https://slow.example/movie.mkv"]);
  assert.equal(unique[1]!.item.sourceKind, "p2p");
});

test("unsupported release provenance is rejected while clean Directs are allowed", () => {
  const values = [
    { ...item("https://x.example/unknown.mkv"), stream: { url: "https://x.example/unknown.mkv", name: "Hindi 1080p" } },
    item("https://x.example/brrip.mkv", { stream: { url: "https://x.example/brrip.mkv", name: "Hindi 1080p BRRip" } }),
    item("https://x.example/clean.mkv", { stream: { url: "https://x.example/clean.mkv", name: "Hindi 1080p WEBRip" } })
  ];
  assert.deepEqual(filterEligibleStreams(values, new Map(), { LANGUAGE_FILTER: "off" }).map(x => x.stream.url), ["https://x.example/unknown.mkv", "https://x.example/clean.mkv"]);
});

test("clean Direct streams and OTT-only release tags survive the provenance gate", () => {
  const values = [
    { ...item("https://x.example/untagged.mkv"), stream: { url: "https://x.example/untagged.mkv", name: "Hindi 1080p HEVC" } },
    { ...item("https://x.example/amzn.mkv"), stream: { url: "https://x.example/amzn.mkv", name: "Hindi 1080p AMZN HEVC" } },
    { ...item("https://x.example/netflix.mkv"), stream: { url: "https://x.example/netflix.mkv", name: "Hindi 720p NF x265" } },
    { ...item("https://x.example/dsnp.mkv"), stream: { url: "https://x.example/dsnp.mkv", name: "Hindi 1080p DSNP HEVC" } },
    { ...item("https://x.example/web.mkv"), stream: { url: "https://x.example/web.mkv", name: "Hindi 1080p WEB HEVC" } }
  ];
  assert.deepEqual(filterEligibleStreams(values, new Map(), { LANGUAGE_FILTER: "off" }).map(x => x.stream.url), values.map(x => x.stream.url));
});

test("untagged P2P remains provenance-gated while unsafe Direct titles remain blocked", () => {
  const values: NormalizedStream[] = [
    { ...item(""), sourceKind: "p2p", stream: { infoHash: "a".repeat(40), name: "Hindi 1080p HEVC" } },
    { ...item("https://x.example/bad.mkv"), stream: { url: "https://x.example/bad.mkv", name: "Hindi 1080p HEVC HDRip" } }
  ];
  assert.deepEqual(filterEligibleStreams(values, new Map(), { LANGUAGE_FILTER: "off" }), []);
});

test("strict blacklist rejects HDRip spelling variants and low-grade rip families", () => {
  const labels = ["HDRip", "HD-Rip", "HD.Rip", "WEB-HDRip", "WEBHDRip", "CAM", "HDCAM", "TS", "HDTS", "TELESYNC", "TC", "SCR", "DVDSCR", "PreDVD", "R5"];
  const values = labels.map((label, i) => item(`https://bad.example/${i}.mkv`, {
    stream: { url: `https://bad.example/${i}.mkv`, name: `Hindi 1080p WEB-DL ${label}` }
  }));
  assert.equal(filterEligibleStreams(values, new Map(), { LANGUAGE_FILTER: "off" }).length, 0);
});

test("Hindi is preferred per tier while non-Hindi streams remain available", async () => {
  const values = [
    item("https://a.example/hi4k.mkv", { sourceId: "hdhub", stream: { url: "https://a.example/hi4k.mkv", name: "Hindi 2160p WEB-DL" } }),
    item("https://a.example/en4k.mkv", { sourceId: "hdhub", stream: { url: "https://a.example/en4k.mkv", name: "English 2160p WEB-DL" } }),
    item("https://a.example/en1080.mkv", { sourceId: "hdhub", stream: { url: "https://a.example/en1080.mkv", name: "English 1080p WEB-DL" } })
  ];
  const eligible = filterEligibleStreams(values, new Map(), { LANGUAGE_FILTER: "hindi" });
  assert.deepEqual(eligible.map(x => x.stream.url), ["https://a.example/hi4k.mkv", "https://a.example/en4k.mkv", "https://a.example/en1080.mkv"]);
  const ranked = await scoreStreams(values, new Map(), { LANGUAGE_FILTER: "hindi", MAX_PER_PROVIDER_QUALITY: "3" });
  assert.deepEqual(ranked.slice(0, 2).map(x => x.item.stream.url), ["https://a.example/hi4k.mkv", "https://a.example/en4k.mkv"]);
});

test("India flag is not enough to relabel an explicitly Tamil-only release as Hindi", () => {
  const values = [
    item("", { sourceId: "torrentio", sourceKind: "p2p", stream: { infoHash: "f".repeat(40), title: "O.M.Operation.Mole.2026.TAMiL.1080p.WEB-DL 👤 1 🇮🇳" } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", stream: { infoHash: "g".repeat(40), title: "Operation Mole 720p Dual Audio 👤 27 🇮🇳" } }),
    item("", { sourceId: "torrentio", sourceKind: "p2p", stream: { infoHash: "h".repeat(40), title: "Dangal 720p Tamil Telugu Hindi English 👤 12 🇮🇳" } })
  ];
  assert.deepEqual(filterEligibleStreams(values, new Map(), { LANGUAGE_FILTER: "hindi", MIN_SEEDERS: "5" }).map(x => x.stream.infoHash), ["g".repeat(40), "h".repeat(40)]);
});

test("opt-in diagnostic stdout traces Direct candidates without exposing signed URL tokens", async () => {
  const env: Env = { UPSTREAMS_JSON: JSON.stringify([source({ id: "hdhub", name: "HdHub", probePolicy: "skip" })]), LANGUAGE_FILTER: "off", DIAG_TRACE: "1" };
  const originalFetch = globalThis.fetch; const originalLog = console.log; const lines: string[] = [];
  globalThis.fetch = async () => Response.json({ streams: [{ url: "https://cdn.example/hub/movie.mkv?sig=REDACTED_TEST_VALUE", name: "Hindi 1080p WEB-DL", title: "Diagnostic Movie 2026", description: "Hindi 1080p WEB-DL 2.4 GB", behaviorHints: { notWebReady: false } }] });
  console.log = (...args: unknown[]) => lines.push(args.map(String).join(" "));
  try { const response = await app.fetch(new Request("https://addon.example/stream/movie/ttdiag.json"), env); assert.equal(response.status, 200); const line = lines.find(x => x.includes("stream_optimizer_diag")) ?? ""; assert.ok(line); const trace = JSON.parse(line); assert.equal(trace.imdbId, "ttdiag"); assert.equal(trace.upstreams[0].rawCount, 1); assert.equal(trace.directCandidates[0].normalized.quality, "1080p"); assert.equal(trace.directCandidates[0].raw.url.hostname, "cdn.example"); assert.equal(trace.directCandidates[0].probe.outcome, "PROBED"); assert.ok("verdict" in trace.directCandidates[0].probe); assert.ok("probeReason" in trace.directCandidates[0].probe); assert.equal(trace.directCandidates[0].probe.status, 200); assert.equal(trace.directCandidates[0].gate, "SELECTED"); assert.equal(trace.returned[0].mode, "Direct"); assert.equal(line.includes("REDACTED_TEST_VALUE"), false); assert.equal(line.includes("?sig="), false); } finally { globalThis.fetch = originalFetch; console.log = originalLog; }
});


test("bitrate headroom classifies smooth, playable, risky and unknown with range compliance", () => {
  const movie = item("https://buffer.example/movie.mkv", { mediaType: "movie", stream: { sizeBytes: 1024 ** 3 } });
  assert.equal(bufferAssessment(movie, 4, true, false).tier, "smooth");
  assert.equal(bufferAssessment(movie, 2.4, true, false).tier, "playable");
  assert.equal(bufferAssessment(movie, 1, true, false).tier, "risky");
  assert.equal(bufferAssessment(movie, 10, false, true).tier, "risky");
  assert.equal(bufferAssessment(item("https://buffer.example/unknown.mkv"), 10, true, false).tier, "unknown");
});

test("buffer scoring uses 120-minute movie and 45-minute episode defaults, rewards 1.5x, penalizes below 1x, and skips unknown sizes", () => {
  const movie = item("https://buffer.example/movie.mkv", { mediaType: "movie", stream: { sizeBytes: 1024 ** 3 } });
  const movieFast = bufferAssessment(movie, 4, true, false);
  assert.ok((movieFast.ratio ?? 0) >= 2.5);
  assert.equal(movieFast.tier, "smooth");
  assert.equal(movieFast.label, "⚡ Smooth");
  assert.equal(movieFast.adjustment, 14);
  const movieSlow = bufferAssessment(movie, 0.5, true, false);
  assert.ok((movieSlow.ratio ?? 1) < 1);
  assert.ok(movieSlow.adjustment < 0);
  const episode = item("https://buffer.example/episode.mkv", { mediaType: "series", stream: { sizeBytes: 1024 ** 3 } });
  assert.ok((bufferAssessment(episode, 5, true, false).ratio ?? 0) >= 1.5);
  const unknown = bufferAssessment(item("https://buffer.example/unknown.mkv"), 0.01);
  assert.deepEqual(unknown, { ratio: null, tier: "unknown", adjustment: 0, requiredMbps: null });
});

test("buffer rank boost selects smooth Direct over a slow remux in the same release slot", async () => {
  const filename = "The.Movie.2026.1080p.WEB-DL.Hindi.mkv";
  const slow = item("https://slow.example/movie.mkv", { probePolicy: "probe", stream: { sizeBytes: 1024 ** 3, filename, name: "Hindi 1080p Remux WEB-DL" } });
  const fast = item("https://fast.example/movie.mkv", { probePolicy: "probe", stream: { sizeBytes: 1024 ** 3, filename, name: "Hindi 1080p WEB-DL" } });
  const probes = new Map([
    [0, { outcome: "PASS", host: "slow.example", status: 206, ttfbMs: 100, speedMbps: 0.2, sustainedSpeedMbps: 0.2, effectiveMbps: 0.2, supportsRanges: true, rangeDegraded: false, checkedAt: Date.now() } as const],
    [1, { outcome: "PASS", host: "fast.example", status: 206, ttfbMs: 100, speedMbps: 20, sustainedSpeedMbps: 20, effectiveMbps: 20, supportsRanges: true, rangeDegraded: false, checkedAt: Date.now() } as const]
  ]);
  const ranked = await scoreStreams([slow, fast], probes, { LANGUAGE_FILTER: "hindi" });
  assert.equal(ranked[0]?.item.stream.url, "https://fast.example/movie.mkv");
  assert.equal(ranked[0]?.badge, "⚡ Smooth");
  assert.deepEqual(ranked[0]?.mirrorUrls, ["https://slow.example/movie.mkv"]);
  assert.match(formatRankedStream(ranked[0]!).description ?? "", /· Smooth/);
});

test("dual-offset probe samples bytes 0-256KB and a 64KB range at 40 percent; uses slower sustained speed", async () => {
  const originalFetch = globalThis.fetch;
  const ranges: string[] = [];
  globalThis.fetch = async (_input, init) => {
    const range = new Headers(init?.headers).get("Range") ?? "";
    ranges.push(range);
    if (range === "bytes=0-262143") {
      const bytes = new Uint8Array(262144);
      bytes.set([0x1a, 0x45, 0xdf, 0xa3]);
      return new Response(bytes, { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 0-262143/1000000" } });
    }
    return new Response(new Uint8Array(65536), { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 400000-465535/1000000" } });
  };
  try {
    const result = await probeStreams([item("https://range.example/video.mp4", { probePolicy: "probe", stream: { sizeBytes: 1_000_000 } })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "PASS");
    assert.deepEqual(ranges, ["bytes=0-262143", "bytes=400000-465535"]);
    assert.ok((result.get(0)?.sustainedSpeedMbps ?? Infinity) <= (result.get(0)?.speedMbps ?? 0));
  } finally { globalThis.fetch = originalFetch; }
});

test("dual-offset probe softly falls back on secondary throttling but rejects truncated ranges", async () => {
  const originalFetch = globalThis.fetch;
  try {
    globalThis.fetch = async (_input, init) => {
      const range = new Headers(init?.headers).get("Range");
      if (range === "bytes=0-262143") return new Response(new Uint8Array(262144), { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 0-262143/1000000" } });
      return new Response("throttled", { status: 429 });
    };
    let result = await probeStreams([item("https://range.example/throttle.mp4", { probePolicy: "probe", stream: { sizeBytes: 1_000_000 } })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "PASS");
    assert.equal(result.get(0)?.sustainedSpeedMbps, result.get(0)?.speedMbps);

    globalThis.fetch = async (_input, init) => {
      const range = new Headers(init?.headers).get("Range");
      if (range === "bytes=0-262143") return new Response(new Uint8Array(262144), { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 0-262143/1000000" } });
      return new Response(new Uint8Array(100), { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 400000-465535/1000000" } });
    };
    result = await probeStreams([item("https://range.example/truncated.mp4", { probePolicy: "probe", stream: { sizeBytes: 1_000_000 } })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "FAIL");
    assert.match(result.get(0)?.reason ?? "", /truncated secondary range/i);
  } finally { globalThis.fetch = originalFetch; }
});

test("dual-offset probe derives 40-percent offset from actual Content-Range total, not rounded metadata", async () => {
  const originalFetch = globalThis.fetch;
  const actualTotal = 12_979_158_240;
  const metadataTotal = 12_981_538_652;
  const expectedOffset = Math.floor(actualTotal * 0.4);
  const ranges: string[] = [];
  globalThis.fetch = async (_input, init) => {
    const range = new Headers(init?.headers).get("Range") ?? "";
    ranges.push(range);
    if (range === "bytes=0-262143") {
      const bytes = new Uint8Array(262144);
      bytes.set([0x1a, 0x45, 0xdf, 0xa3]);
      return new Response(bytes, { status: 206, headers: { "content-type": "video/mp4", "content-range": `bytes 0-262143/${actualTotal}` } });
    }
    return new Response(new Uint8Array(65536), { status: 206, headers: { "content-type": "video/mp4", "content-range": `bytes ${expectedOffset}-${expectedOffset + 65535}/${actualTotal}` } });
  };
  try {
    const result = await probeStreams([item("https://range.example/metadata-mismatch.mp4", { probePolicy: "probe", stream: { sizeBytes: metadataTotal } })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "PASS");
    assert.deepEqual(ranges, ["bytes=0-262143", `bytes=${expectedOffset}-${expectedOffset + 65535}`]);
  } finally { globalThis.fetch = originalFetch; }
});

test("dual-offset probe hard-fails mismatched totals, 416 and truncated secondary ranges", async () => {
  const originalFetch = globalThis.fetch;
  const actualTotal = 1_000_000;
  const offset = Math.floor(actualTotal * 0.4);
  const initial = () => {
    const bytes = new Uint8Array(262144);
    bytes.set([0x1a, 0x45, 0xdf, 0xa3]);
    return new Response(bytes, { status: 206, headers: { "content-type": "video/mp4", "content-range": `bytes 0-262143/${actualTotal}` } });
  };
  try {
    globalThis.fetch = async (_input, init) => new Headers(init?.headers).get("Range") === "bytes=0-262143"
      ? initial()
      : new Response(new Uint8Array(65536), { status: 206, headers: { "content-type": "video/mp4", "content-range": `bytes ${offset}-${offset + 65535}/${actualTotal + 1}` } });
    let result = await probeStreams([item("https://range.example/mismatched-total.mp4", { probePolicy: "probe" })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "FAIL");
    assert.match(result.get(0)?.reason ?? "", /content-range.*mismatched/i);

    globalThis.fetch = async (_input, init) => new Headers(init?.headers).get("Range") === "bytes=0-262143"
      ? initial()
      : new Response("range unavailable", { status: 416 });
    result = await probeStreams([item("https://range.example/416.mp4", { probePolicy: "probe" })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "FAIL");
    assert.match(result.get(0)?.reason ?? "", /http 416/i);

    globalThis.fetch = async (_input, init) => new Headers(init?.headers).get("Range") === "bytes=0-262143"
      ? initial()
      : new Response(new Uint8Array(100), { status: 206, headers: { "content-type": "video/mp4", "content-range": `bytes ${offset}-${offset + 65535}/${actualTotal}` } });
    result = await probeStreams([item("https://range.example/truncated.mp4", { probePolicy: "probe" })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "FAIL");
    assert.match(result.get(0)?.reason ?? "", /truncated secondary range/i);
  } finally { globalThis.fetch = originalFetch; }
});

test("dual-offset probe keeps initial passing candidate eligible when secondary range times out", async () => {
  const originalFetch = globalThis.fetch;
  let secondaryAborted = false;
  globalThis.fetch = async (_input, init) => {
    const range = new Headers(init?.headers).get("Range");
    if (range === "bytes=0-262143") {
      const bytes = new Uint8Array(262144);
      bytes.set([0x1a, 0x45, 0xdf, 0xa3]);
      return new Response(bytes, { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 0-262143/1000000" } });
    }
    return new Promise((_resolve, reject) => {
      (init?.signal as AbortSignal).addEventListener("abort", () => { secondaryAborted = true; reject(new Error("aborted")); }, { once: true });
    });
  };
  try {
    const result = await probeStreams([item("https://range.example/secondary-timeout.mp4", { probePolicy: "probe" })], {}, new AbortController().signal);
    assert.equal(secondaryAborted, true);
    assert.equal(result.get(0)?.outcome, "PASS");
    assert.equal(result.get(0)?.sustainedSpeedMbps, result.get(0)?.speedMbps);
  } finally { globalThis.fetch = originalFetch; }
});

test("Node server environment mapping forwards every advanced configured binding", () => {
  const store = kvMock().kv;
  const env = createServerEnv({
    EDGE_PROXY_URL: "https://edge.example.workers.dev",
    EDGE_PROXY_SECRET: "server-env-edge-secret-test-value",
    EDGE_PROXY_HOSTS: "pixeldrain.dev,cdn.example",
    EDGE_PROXY_MODE: "cloudflare",
    FAILOVER_TOKEN_TTL_SECONDS: "3600",
    ENABLE_MIRROR_FAILOVER: "true",
    DIAG_TRACE: "1"
  }, store);
  assert.equal(env.EDGE_PROXY_URL, "https://edge.example.workers.dev");
  assert.equal(env.EDGE_PROXY_SECRET, "server-env-edge-secret-test-value");
  assert.equal(env.EDGE_PROXY_HOSTS, "pixeldrain.dev,cdn.example");
  assert.equal(env.EDGE_PROXY_MODE, "cloudflare");
  assert.equal(env.PROVIDER_HEALTH, store);
  assert.equal(env.FAILOVER_TOKEN_TTL_SECONDS, "3600");
  assert.equal(env.ENABLE_MIRROR_FAILOVER, "true");
  assert.equal(env.DIAG_TRACE, "1");
  assert.equal(getEdgeProxyConfig(env).enabled, true);
  assert.equal(getFailoverTokenTtlSeconds(env), 3600);
});

test("multi-chunk probe measures true first byte and sustained throughput while cancelling at 256 KiB", async () => {
  const originalFetch = globalThis.fetch;
  let delivered = 0;
  let cancelled = false;
  globalThis.fetch = async () => new Response(new ReadableStream<Uint8Array>({
    pull(controller) {
      if (delivered >= 512 * 1024) { controller.close(); return; }
      const chunk = new Uint8Array(64 * 1024);
      if (delivered === 0) chunk.set([0x1a, 0x45, 0xdf, 0xa3]);
      delivered += chunk.byteLength;
      controller.enqueue(chunk);
    },
    cancel() { cancelled = true; }
  }, { highWaterMark: 0 }), { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 0-262143/262144" } });
  try {
    const result = await probeStreams([item("https://chunks.example/video.mkv", { probePolicy: "probe" })], {}, new AbortController().signal);
    const probe = result.get(0)!;
    assert.equal(probe.outcome, "PASS");
    assert.ok((probe.headerMs ?? 0) >= 0);
    assert.ok((probe.firstByteMs ?? 0) >= (probe.headerMs ?? 0));
    assert.ok((probe.sustainedSpeedMbps ?? 0) > 0);
    assert.equal(probe.supportsRanges, true);
    assert.equal(delivered, 262144);
    assert.equal(cancelled, true);
  } finally { globalThis.fetch = originalFetch; }
});

test("HTTP 200 to a Range request is marked range-degraded and never reads a full file", async () => {
  const originalFetch = globalThis.fetch;
  let delivered = 0;
  let cancelled = false;
  globalThis.fetch = async () => new Response(new ReadableStream<Uint8Array>({
    pull(controller) {
      const chunk = new Uint8Array(64 * 1024);
      if (delivered === 0) chunk.set([0x1a, 0x45, 0xdf, 0xa3]);
      delivered += chunk.byteLength;
      controller.enqueue(chunk);
    },
    cancel() { cancelled = true; }
  }, { highWaterMark: 0 }), { status: 200, headers: { "content-type": "video/mp4" } });
  try {
    const result = await probeStreams([item("https://no-range.example/movie.mkv", { probePolicy: "probe" })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "PASS");
    assert.equal(result.get(0)?.supportsRanges, false);
    assert.equal(result.get(0)?.rangeDegraded, true);
    assert.equal(delivered, 262144);
    assert.equal(cancelled, true);
  } finally { globalThis.fetch = originalFetch; }
});

test("secondary range follows only safe redirects and rejects private redirect targets", async () => {
  const originalFetch = globalThis.fetch;
  const calls: string[] = [];
  globalThis.fetch = async (input, init) => {
    const url = String(input); calls.push(url);
    const range = new Headers(init?.headers).get("Range");
    if (range === "bytes=0-262143") return new Response(new Uint8Array(262144), { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 0-262143/1000000" } });
    return new Response(null, { status: 302, headers: { location: "http://127.0.0.1/private" } });
  };
  try {
    const result = await probeStreams([item("https://safe.example/video.mp4", { probePolicy: "probe" })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.outcome, "FAIL");
    assert.match(result.get(0)?.reason ?? "", /secondary redirect rejected by SSRF policy/i);
    assert.equal(calls.some(url => url.includes("127.0.0.1")), false);
  } finally { globalThis.fetch = originalFetch; }
});

test("redirect flattening accepts stable HTTPS media URLs but never signed or expiring targets", async () => {
  const originalFetch = globalThis.fetch;
  try {
    globalThis.fetch = async input => String(input).includes("origin.example")
      ? new Response(null, { status: 302, headers: { location: "https://cdn.example/video.mp4" } })
      : new Response(new Uint8Array(262144), { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 0-262143/262144" } });
    let result = await probeStreams([item("https://origin.example/start", { probePolicy: "probe" })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.finalUrl, "https://cdn.example/video.mp4");
    globalThis.fetch = async input => String(input).includes("origin.example")
      ? new Response(null, { status: 302, headers: { location: "https://cdn.example/video.mp4?X-Amz-Expires=300&X-Amz-Signature=temporary" } })
      : new Response(new Uint8Array(262144), { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 0-262143/262144" } });
    result = await probeStreams([item("https://origin.example/expiring", { probePolicy: "probe" })], {}, new AbortController().signal);
    assert.equal(result.get(0)?.finalUrl, undefined);
  } finally { globalThis.fetch = originalFetch; }
});

test("provider circuit opens after three failures, persists across restart, half-opens once and recovers", async () => {
  clearProviderHealthForTests();
  const directory = await mkdtemp(join(tmpdir(), "stream-optimizer-provider-breaker-"));
  const now = 1_800_000_000_000;
  try {
    const file = join(directory, "cache.json");
    const storeA = new JsonTtlStore(file);
    const envA: Env = { PROVIDER_HEALTH: storeA };
    for (let index = 0; index < 3; index += 1) await recordProviderResult(envA, "provider-a", false, 2200, undefined, now + index);
    const open = await acquireProviderPermit(envA, "provider-a", now + 10);
    assert.equal(open.allowed, false);
    assert.equal(open.reason, "Provider circuit is open");
    await storeA.flush();
    clearProviderHealthForTests();
    const storeB = new JsonTtlStore(file);
    const envB: Env = { PROVIDER_HEALTH: storeB };
    const restored = await getProviderHealth(envB, "provider-a");
    assert.equal(restored.failCount, 3);
    assert.equal(restored.consecutiveFails, 3);
    assert.equal(restored.cooldownUntil, now + 2 + PROVIDER_COOLDOWN_MS);
    const attempts = await Promise.all([
      acquireProviderPermit(envB, "provider-a", now + PROVIDER_COOLDOWN_MS + 10),
      acquireProviderPermit(envB, "provider-a", now + PROVIDER_COOLDOWN_MS + 11)
    ]);
    assert.equal(attempts.filter(attempt => attempt.allowed).length, 1);
    const recovering = attempts.find(attempt => attempt.allowed)!;
    assert.deepEqual(recovering, { allowed: true, halfOpen: true });
    await recordProviderResult(envB, "provider-a", true, 120, 45, now + PROVIDER_COOLDOWN_MS + 12);
    const closed = await getProviderHealth(envB, "provider-a");
    assert.equal(closed.consecutiveFails, 0);
    assert.equal(closed.cooldownUntil, 0);
    assert.equal(closed.okCount, 1);
    await recordProviderPerformance(envB, "provider-a", 90, 40, now + PROVIDER_COOLDOWN_MS + 13);
    const measured = await getProviderHealth(envB, "provider-a");
    assert.equal(measured.emaLatencyMs, 1445.2);
    assert.equal(measured.emaDeliveredMbps, 44);
    await storeB.flush();
  } finally { clearProviderHealthForTests(); await rm(directory, { recursive: true, force: true }); }
});

test("provider health summary reports circuit states without exposing URLs or secrets", async () => {
  clearProviderHealthForTests();
  const store = kvMock();
  const env: Env = { PROVIDER_HEALTH: store.kv };
  const now = Date.now();
  await recordProviderResult(env, "provider-safe-id", true, 85, 32, now);
  const response = await app.fetch(new Request("https://addon.example/health"), { ...env, UPSTREAMS_JSON: JSON.stringify([source({ id: "provider-safe-id" })]) });
  const body = await response.json() as any;
  assert.equal(body.providers[0].providerId, "provider-safe-id");
  assert.equal(body.providers[0].state, "closed");
  assert.equal(body.providers[0].emaLatencyMs, 85);
  assert.equal(JSON.stringify(body).includes("https://"), false);
  clearProviderHealthForTests();
});

test("adaptive request budget fans out concurrently, caps a hanging provider and hands remaining time to probing", async () => {
  const originalFetch = globalThis.fetch;
  const started = Date.now();
  let probeStartedAt = 0;
  globalThis.fetch = async (input, init) => {
    const url = String(input);
    if (url.includes("fast-adapter.example")) {
      await new Promise(resolve => setTimeout(resolve, 40));
      return Response.json({ streams: [{ url: "https://media.example/adaptive.mp4", name: "Hindi 1080p WEB-DL", sizeBytes: 1024 ** 3 }] });
    }
    if (url.includes("slow-adapter.example")) return await new Promise<Response>((_resolve, reject) => {
      const signal = init?.signal as AbortSignal;
      if (signal.aborted) reject(new Error("aborted"));
      else signal.addEventListener("abort", () => reject(new Error("aborted")), { once: true });
    });
    probeStartedAt = Date.now();
    return new Response(new Uint8Array(262144), { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 0-262143/1000000" } });
  };
  try {
    const env: Env = { LANGUAGE_FILTER: "off", UPSTREAMS_JSON: JSON.stringify([
      source({ id: "fast", baseUrl: "https://fast-adapter.example/manifest.json", probePolicy: "probe" }),
      source({ id: "slow", baseUrl: "https://slow-adapter.example/manifest.json", probePolicy: "probe" })
    ]) };
    const response = await app.fetch(new Request("https://addon.example/stream/movie/ttbudget.json"), env);
    assert.equal(response.status, 200);
    assert.ok(probeStartedAt - started >= 1_800, "probe should begin after the slow upstream reaches its soft cap");
    assert.ok(probeStartedAt - started <= 2_500, "upstream cap must preserve probe time inside the global deadline");
    assert.ok(Date.now() - started < 4_500);
  } finally { globalThis.fetch = originalFetch; clearProviderHealthForTests(); }
});

test("signed ephemeral /play redirects fail over after 403 and never embed mirror URLs or tokens", async () => {
  clearMirrorSetsForTests();
  const secret = "test-hmac-secret-never-rendered";
  const primary = "https://primary.example/movie.mkv?token=private-primary";
  const backup = "https://backup.example/movie.mkv?token=private-backup";
  const play = new URL(await createMirrorPlayUrl([primary, backup], secret, "https://addon.example/optimizer"));
  assert.equal(play.pathname.startsWith("/optimizer/play/"), true);
  assert.equal(play.href.includes("primary.example"), false);
  assert.equal(play.href.includes("private-primary"), false);
  assert.equal(play.href.includes(secret), false);
  const seen: string[] = [];
  const selected = await resolveMirrorPlay(play.pathname.split("/").at(-1)!, play.searchParams.get("e")!, play.searchParams.get("s")!, secret, async input => {
    seen.push(String(input));
    return seen.length === 1 ? new Response("forbidden", { status: 403 }) : new Response(new Uint8Array([1]), { status: 206 });
  });
  assert.equal(selected, backup);
  assert.deepEqual(seen, [primary, backup]);
  assert.equal(await resolveMirrorPlay(play.pathname.split("/").at(-1)!, play.searchParams.get("e")!, "invalid", secret, async () => {
    throw new Error("must not fetch invalid signature");
  }), null);
  clearMirrorSetsForTests();
});

test("persisted /play mirror sets survive a fresh JsonTtlStore and fail over after restart", async () => {
  clearMirrorSetsForTests();
  const directory = await mkdtemp(join(tmpdir(), "stream-optimizer-mirror-restart-"));
  try {
    const file = join(directory, "cache.json");
    const storeA = new JsonTtlStore(file);
    const secret = "restart-simulation-secret-long-enough";
    const primary = "https://restart-primary.example/video.mkv";
    const backup = "https://restart-backup.example/video.mkv";
    const play = new URL(await createMirrorPlayUrl([primary, backup], secret, "https://addon.example", 21_600, storeA));
    await storeA.flush();
    const id = play.pathname.split("/").at(-1)!;
    clearMirrorSetsForTests();
    const storeB = new JsonTtlStore(file);
    let calls = 0;
    const selected = await resolveMirrorPlay(id, play.searchParams.get("e")!, play.searchParams.get("s")!, secret, async () => {
      calls += 1;
      return calls === 1 ? new Response("unavailable", { status: 403 }) : new Response(new Uint8Array([1]), { status: 206 });
    }, 21_600, storeB);
    assert.equal(selected, backup);
    assert.equal(calls, 2);
    const restored = await storeB.get(`mirror:v1:${id}`, "json") as any;
    assert.equal(typeof restored.createdAt, "number");
    assert.equal(typeof restored.lastUsedAt, "number");
    assert.equal(typeof restored.failureTimestamps[primary], "number");
    assert.deepEqual(restored.urls, [primary, backup]);
    await storeB.flush();
  } finally {
    clearMirrorSetsForTests();
    await rm(directory, { recursive: true, force: true });
  }
});

test("mirror failover endpoint is gated and health summary redacts hostnames", async () => {
  const disabled = await app.fetch(new Request("https://addon.example/play/0123456789abcdef0123456789abcdef"), { ENABLE_MIRROR_FAILOVER: "false" });
  assert.equal(disabled.status, 404);
  await recordHostProbe({}, "private-origin.example", "PASS", 80, Date.now(), 42);
  const summary = getHostHealthSummary();
  assert.ok(summary.length > 0);
  assert.equal(JSON.stringify(summary).includes("private-origin.example"), false);
  assert.equal(summary.every(x => x.host.startsWith("host-")), true);
});

test("PixelDrain canonical URL is probed and cached before signed edge-proxy playback wrapping", async () => {
  const originalFetch = globalThis.fetch;
  clearProviderHealthForTests();
  const cache = kvMock();
  const rawUrl = "https://PIXELDRAIN.dev:443/api/file/cache-key-test?z=2&a=1#fragment";
  const canonical = canonicalizeMediaUrl(rawUrl)!;
  const cacheKey = await probeCacheKeyForUrl(canonical);
  let mediaHits = 0;
  globalThis.fetch = async (input, init) => {
    const url = String(input);
    if (url.includes("/stream/movie/")) {
      return Response.json({ streams: [{ url: rawUrl, name: "Hindi 1080p WEB-DL", behaviorHints: { filename: "Film.2026.1080p.WEB-DL.Hindi.mkv" } }] });
    }
    mediaHits += 1;
    const range = new Headers(init?.headers).get("Range") ?? "";
    if (range === "bytes=0-262143") {
      const bytes = new Uint8Array(262144);
      bytes.set([0, 0, 0, 24, 0x66, 0x74, 0x79, 0x70]);
      return new Response(bytes, { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 0-262143/1000000" } });
    }
    return new Response(new Uint8Array(65536), { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 400000-465535/1000000" } });
  };
  try {
    const env: Env = {
      UPSTREAMS_JSON: JSON.stringify([source({ id: "hdhub", probePolicy: "probe" })]),
      LANGUAGE_FILTER: "hindi",
      RESOLVE_CACHE: cache.kv as any,
      HOST_HEALTH: cache.kv as any,
      EDGE_PROXY_MODE: "cloudflare",
      EDGE_PROXY_URL: "https://stream-edge-proxy.example.workers.dev",
      EDGE_PROXY_SECRET: "edge-proxy-test-secret-never-output",
      EDGE_PROXY_HOSTS: "pixeldrain.dev"
    };
    const request = () => new Request("https://addon.example/stream/movie/tt9876543.json");
    const first = await app.fetch(request(), env);
    const firstBody = await first.json() as { streams: Array<{ url: string }> };
    assert.equal(firstBody.streams.length, 1);
    const playback = new URL(firstBody.streams[0]!.url);
    assert.equal(playback.origin, "https://stream-edge-proxy.example.workers.dev");
    assert.equal(playback.pathname, "/proxy");
    assert.equal(playback.searchParams.get("url"), canonical);
    assert.ok(playback.searchParams.get("sig"));
    assert.ok(cache.writes.some(x => x.key === cacheKey));
    const firstMediaHits = mediaHits;
    const second = await app.fetch(request(), env);
    const secondBody = await second.json() as { streams: Array<{ url: string }> };
    assert.equal(new URL(secondBody.streams[0]!.url).searchParams.get("url"), canonical);
    assert.equal(mediaHits, firstMediaHits, "second request should reuse the raw canonical probe cache entry");
    const cacheReads = cache.reads.filter(key => key.startsWith("probe:v4:"));
    assert.equal(cacheReads.length, 2);
    assert.deepEqual(new Set(cacheReads), new Set([cacheKey]));
  } finally { globalThis.fetch = originalFetch; clearProviderHealthForTests(); }
});

test("stable redirect flattening emits final PixelDrain URL through the edge proxy after probing origin", async () => {
  const originalFetch = globalThis.fetch;
  const cache = kvMock();
  const rawOrigin = "https://origin.example/redirect-me";
  const finalMedia = "https://pixeldrain.dev/api/file/final-target";
  let originProbeCount = 0;
  globalThis.fetch = async (input, init) => {
    const url = String(input);
    if (url.includes("/stream/movie/")) return Response.json({ streams: [{ url: rawOrigin, name: "Hindi 1080p WEB-DL", behaviorHints: { filename: "Flattened.Movie.2026.1080p.WEB-DL.Hindi.mkv" } }] });
    if (url === rawOrigin) { originProbeCount += 1; return new Response(null, { status: 302, headers: { location: finalMedia } }); }
    return new Response(new Uint8Array(262144), { status: 206, headers: { "content-type": "video/mp4", "content-range": "bytes 0-262143/262144" } });
  };
  try {
    const response = await app.fetch(new Request("https://addon.example/stream/movie/ttflatten.json"), {
      UPSTREAMS_JSON: JSON.stringify([source({ id: "flatten-provider", probePolicy: "probe" })]),
      LANGUAGE_FILTER: "off", RESOLVE_CACHE: cache.kv as any, HOST_HEALTH: cache.kv as any,
      EDGE_PROXY_MODE: "cloudflare", EDGE_PROXY_URL: "https://stream-edge-proxy.example.workers.dev",
      EDGE_PROXY_SECRET: "edge-proxy-flatten-test-secret", EDGE_PROXY_HOSTS: "pixeldrain.dev"
    });
    const body = await response.json() as { streams: Array<{ url: string }> };
    const playback = new URL(body.streams[0]!.url);
    assert.equal(originProbeCount, 1);
    assert.equal(playback.origin, "https://stream-edge-proxy.example.workers.dev");
    assert.equal(playback.searchParams.get("url"), finalMedia);
  } finally { globalThis.fetch = originalFetch; clearProviderHealthForTests(); }
});

test("/play redirect applies the signed edge proxy only after selecting a raw PixelDrain mirror", async () => {
  clearMirrorSetsForTests();
  const originalFetch = globalThis.fetch;
  const edgeSecret = "play-edge-proxy-test-secret-long-enough";
  const raw = "https://pixeldrain.dev/api/file/play-test";
  const play = await createMirrorPlayUrl([raw], "play-route-signing-secret", "https://addon.example");
  globalThis.fetch = async () => new Response(new Uint8Array([1]), { status: 206 });
  try {
    const response = await app.fetch(new Request(play), {
      ENABLE_MIRROR_FAILOVER: "true",
      RESOLVE_HMAC_SECRET: "play-route-signing-secret",
      EDGE_PROXY_MODE: "cloudflare",
      EDGE_PROXY_URL: "https://stream-edge-proxy.example.workers.dev",
      EDGE_PROXY_SECRET: edgeSecret,
      EDGE_PROXY_HOSTS: "pixeldrain.dev"
    });
    assert.equal(response.status, 302);
    const location = new URL(response.headers.get("location")!);
    assert.equal(location.origin, "https://stream-edge-proxy.example.workers.dev");
    assert.equal(location.pathname, "/proxy");
    assert.equal(location.searchParams.get("url"), raw);
    assert.ok(location.searchParams.get("sig"));
  } finally {
    globalThis.fetch = originalFetch;
    clearMirrorSetsForTests();
  }
});

test("edge proxy configuration is a no-op when unset and applies explicit host-scoped URL templates", async () => {
  assert.equal(await applyEdgeProxy("https://cdn.example/file.mkv", {}), "https://cdn.example/file.mkv");
  assert.deepEqual(getEdgeProxyConfig({}), { enabled: false, mode: "cloudflare", hosts: ["pixeldrain.dev"] });
  const env: Env = {
    EDGE_PROXY_URL: "https://proxy.example/{mode}?url={url}",
    EDGE_PROXY_HOSTS: "cdn.example, media.example",
    EDGE_PROXY_MODE: "mediaflow"
  };
  const proxied = await applyEdgeProxy("https://cdn.example/video.mkv?token=private", env);
  assert.equal(proxied.startsWith("https://proxy.example/mediaflow?url="), true);
  assert.equal(await applyEdgeProxy("https://other.example/video.mkv", env), "https://other.example/video.mkv");
});

test("failover token TTL defaults to six hours, accepts custom values, and enforces safe bounds", () => {
  assert.equal(getFailoverTokenTtlSeconds({}), 21_600);
  assert.equal(getFailoverTokenTtlSeconds({ FAILOVER_TOKEN_TTL_SECONDS: "900" }), 900);
  assert.equal(getFailoverTokenTtlSeconds({ FAILOVER_TOKEN_TTL_SECONDS: "1" }), 300);
  assert.equal(getFailoverTokenTtlSeconds({ FAILOVER_TOKEN_TTL_SECONDS: "999999" }), 86_400);
  assert.equal(getFailoverTokenTtlSeconds({ FAILOVER_TOKEN_TTL_SECONDS: "invalid" }), 21_600);
});

test("default mirror play tokens expire after six hours and reject expired tokens", async () => {
  clearMirrorSetsForTests();
  const secret = "six-hour-expiry-test-secret";
  const before = Date.now();
  const play = new URL(await createMirrorPlayUrl(["https://ttl.example/movie.mkv"], secret, "https://addon.example"));
  const expiresAt = Number(play.searchParams.get("e"));
  assert.ok(expiresAt - before >= 21_600_000 && expiresAt - before <= 21_600_100);
  const customPlay = new URL(await createMirrorPlayUrl(["https://ttl-custom.example/movie.mkv"], secret, "https://addon.example", 900));
  assert.ok(Number(customPlay.searchParams.get("e")) - Date.now() >= 899_000);
  assert.equal(await resolveMirrorPlay(
    play.pathname.split("/").at(-1)!, String(Date.now() - 1), play.searchParams.get("s")!, secret,
    async () => { throw new Error("expired token must not fetch"); }
  ), null);
  clearMirrorSetsForTests();
});

test("Cloudflare edge URLs are signed, host-scoped, and use the configured failover TTL", async () => {
  const secret = "edge-proxy-hmac-test-secret";
  const env: Env = {
    EDGE_PROXY_MODE: "cloudflare",
    EDGE_PROXY_URL: "https://stream-edge-proxy.example.workers.dev",
    EDGE_PROXY_SECRET: secret,
    EDGE_PROXY_HOSTS: "pixeldrain.dev",
    FAILOVER_TOKEN_TTL_SECONDS: "3600"
  };
  const original = "https://pixeldrain.dev/api/file/test?download";
  const proxied = new URL(await applyEdgeProxy(original, env));
  assert.equal(proxied.origin, "https://stream-edge-proxy.example.workers.dev");
  assert.equal(proxied.pathname, "/proxy");
  assert.equal(proxied.searchParams.get("url"), original);
  assert.ok(Number(proxied.searchParams.get("exp")) - Math.floor(Date.now() / 1000) >= 3599);
  assert.equal(await applyEdgeProxy("https://r2.cloudflarestorage.com/bucket/object", env), "https://r2.cloudflarestorage.com/bucket/object");
  assert.equal(await applyEdgeProxy("https://pixeldrain.dev/file", { ...env, EDGE_PROXY_SECRET: "" }), "https://pixeldrain.dev/file");
});

test("Node 24 keep-alive pool installs once without affecting Worker entry imports", () => {
  assert.doesNotThrow(() => installKeepAlivePool());
  assert.doesNotThrow(() => installKeepAlivePool());
});


test("mirror redirector fails over on 404, 429, 5xx and network timeouts, then returns a 302", async () => {
  const secret = "test-mirror-route-secret";
  const backup = "https://backup-route.example/movie.mkv";
  for (const status of [404, 429, 500, 503]) {
    const play = new URL(await createMirrorPlayUrl(["https://primary-route.example/" + status + ".mkv", backup], secret, "https://addon.example"));
    let calls = 0;
    const selected = await resolveMirrorPlay(play.pathname.split("/").at(-1)!, play.searchParams.get("e")!, play.searchParams.get("s")!, secret, async () => {
      calls += 1;
      return calls === 1 ? new Response("unavailable", { status }) : new Response(new Uint8Array([1]), { status: 206 });
    });
    assert.equal(selected, backup);
  }
  const timeoutPlay = new URL(await createMirrorPlayUrl(["https://primary-route.example/timeout.mkv", backup], secret, "https://addon.example"));
  let attempts = 0;
  const afterTimeout = await resolveMirrorPlay(timeoutPlay.pathname.split("/").at(-1)!, timeoutPlay.searchParams.get("e")!, timeoutPlay.searchParams.get("s")!, secret, async () => {
    attempts += 1;
    if (attempts === 1) throw new Error("network timeout");
    return new Response(new Uint8Array([1]), { status: 206 });
  });
  assert.equal(afterTimeout, backup);

  const routePlay = await createMirrorPlayUrl(["https://route-primary.example/ok.mkv"], secret, "https://addon.example");
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async () => new Response(new Uint8Array([1]), { status: 206 });
  try {
    const response = await app.fetch(new Request(routePlay), { ENABLE_MIRROR_FAILOVER: "true", RESOLVE_HMAC_SECRET: secret });
    assert.equal(response.status, 302);
    assert.equal(response.headers.get("location"), "https://route-primary.example/ok.mkv");
  } finally { globalThis.fetch = originalFetch; }
  clearMirrorSetsForTests();
});


test("stream response substitutes the signed /play URL for same-release Direct mirrors", async () => {
  const originalFetch = globalThis.fetch;
  const secret = "stream-play-url-test-secret";
  const configs = [
    source({ id: "direct-a", name: "Direct A", baseUrl: "https://adapter-a.example/manifest.json", probePolicy: "probe" }),
    source({ id: "direct-b", name: "Direct B", baseUrl: "https://adapter-b.example/manifest.json", probePolicy: "probe" })
  ];
  globalThis.fetch = async input => {
    const url = String(input);
    if (url.includes("/stream/movie/")) {
      const host = url.includes("adapter-a") ? "primary-stream.example" : "backup-stream.example";
      return Response.json({ streams: [{
        url: "https://" + host + "/film.mkv",
        name: "Hindi 1080p WEB-DL",
        behaviorHints: { filename: "Film.2026.1080p.WEB-DL.Hindi.mkv" }
      }] });
    }
    return new Response(new Uint8Array([0x1a, 0x45, 0xdf, 0xa3]), { status: 206, headers: { "content-type": "video/mp4" } });
  };
  try {
    const response = await app.fetch(new Request("https://addon.example/stream/movie/tt1234567.json"), {
      UPSTREAMS_JSON: JSON.stringify(configs),
      LANGUAGE_FILTER: "hindi",
      ENABLE_MIRROR_FAILOVER: "true",
      RESOLVE_HMAC_SECRET: secret,
      PUBLIC_BASE_URL: "https://addon.example/optimizer"
    });
    assert.equal(response.status, 200);
    const body = await response.json() as { streams: Array<{ url: string }> };
    assert.equal(body.streams.length, 1);
    const play = new URL(body.streams[0]!.url);
    assert.equal(play.pathname.startsWith("/optimizer/play/"), true);
    assert.equal(play.href.includes("primary-stream.example"), false);
    assert.equal(play.href.includes("backup-stream.example"), false);
  } finally { globalThis.fetch = originalFetch; clearMirrorSetsForTests(); }
});

test("composite ranker puts fastest smooth Direct 1080p ahead of slow risky 4K and P2P", async () => {
  const fast = item("https://phase3-fast.example/movie.mkv", { sourceId: "fast-provider", sourceName: "Fast CDN", probePolicy: "probe", stream: { url: "https://phase3-fast.example/movie.mkv", name: "Hindi 1080p WEB-DL HEVC", sizeBytes: 1024 ** 3 } });
  const slow4k = item("https://phase3-slow.example/movie.mkv", { sourceId: "slow-provider", sourceName: "Slow CDN", probePolicy: "probe", stream: { url: "https://phase3-slow.example/movie.mkv", name: "Hindi 2160p WEB-DL HEVC", sizeBytes: 24 * 1024 ** 3 } });
  const p2p = item("", { sourceId: "torrentio", sourceName: "Torrentio", sourceKind: "p2p", stream: { infoHash: "f".repeat(40), name: "Hindi 1080p WEB-DL", seeders: 900 } });
  const probes = new Map([
    [0, { outcome: "PASS", host: "phase3-fast.example", status: 206, firstByteMs: 95, ttfbMs: 95, effectiveMbps: 32, supportsRanges: true, rangeDegraded: false, confidence: "high", checkedAt: Date.now() } as const],
    [1, { outcome: "PASS", host: "phase3-slow.example", status: 206, firstByteMs: 1800, ttfbMs: 1800, effectiveMbps: 0.5, supportsRanges: true, rangeDegraded: false, confidence: "low", checkedAt: Date.now() } as const]
  ]);
  const ranked = await scoreStreams([fast, slow4k, p2p], probes, { LANGUAGE_FILTER: "hindi", MIN_SEEDERS: "5" });
  assert.equal(ranked[0]?.item.stream.url, fast.stream.url);
  assert.equal(ranked[0]?.streamClass, "direct-primary");
  assert.equal(ranked.at(-1)?.item.stream.url, slow4k.stream.url);
  assert.equal(ranked.at(-1)?.streamClass, "degraded");
});

test("unprobed Direct candidates rank by persisted host and provider EWMA speed, TTFB and reliability", async () => {
  clearProviderHealthForTests();
  const store = kvMock({
    "host:phase3-ewma-fast.example": { okCount: 18, failCount: 1, consecutiveFails: 0, emaTtfbMs: 75, emaSpeedMbps: 82, cooldownUntil: 0, updatedAt: 100 },
    "host:phase3-ewma-slow.example": { okCount: 5, failCount: 8, consecutiveFails: 0, emaTtfbMs: 1100, emaSpeedMbps: 2, cooldownUntil: 0, updatedAt: 100 },
    "provider:v1:phase3-fast-provider": { providerId: "phase3-fast-provider", okCount: 20, failCount: 1, consecutiveFails: 0, emaLatencyMs: 65, emaDeliveredMbps: 75, cooldownUntil: 0, halfOpenLeaseUntil: 0, updatedAt: 100 },
    "provider:v1:phase3-slow-provider": { providerId: "phase3-slow-provider", okCount: 4, failCount: 10, consecutiveFails: 0, emaLatencyMs: 1400, emaDeliveredMbps: 1, cooldownUntil: 0, halfOpenLeaseUntil: 0, updatedAt: 100 }
  });
  const fast = item("https://phase3-ewma-fast.example/a.mkv", { sourceId: "phase3-fast-provider", probePolicy: "trustedDirect", stream: { url: "https://phase3-ewma-fast.example/a.mkv", name: "Hindi 1080p WEB-DL" } });
  const slow = item("https://phase3-ewma-slow.example/b.mkv", { sourceId: "phase3-slow-provider", probePolicy: "trustedDirect", stream: { url: "https://phase3-ewma-slow.example/b.mkv", name: "Hindi 1080p WEB-DL" } });
  const ranked = await scoreStreams([slow, fast], new Map(), { LANGUAGE_FILTER: "hindi", HOST_HEALTH: store.kv, PROVIDER_HEALTH: store.kv });
  assert.equal(ranked[0]?.item.sourceId, "phase3-fast-provider");
  assert.equal(ranked[0]?.streamClass, "direct-unknown");
});

test("trusted /resolve Direct cards get neutral three stars and stay below verified smooth Direct", async () => {
  const resolver = item("https://addon.example/optimizer/resolve?u=https%3A%2F%2Fhubcloud.example%2Fdrive%2Ffile&sig=test-only", {
    sourceId: "hdhub-resolver", sourceName: "HdHub", probePolicy: "trustedDirect",
    stream: { url: "https://addon.example/optimizer/resolve?u=https%3A%2F%2Fhubcloud.example%2Fdrive%2Ffile&sig=test-only", name: "Hindi 1080p WEB-DL HEVC", sizeBytes: 3.2 * 1024 ** 3 }
  });
  const verified = item("https://verified.example/movie.mkv", {
    sourceId: "verified-direct", sourceName: "Verified CDN", probePolicy: "probe",
    stream: { url: "https://verified.example/movie.mkv", name: "Hindi 1080p WEB-DL HEVC", sizeBytes: 3.2 * 1024 ** 3 }
  });
  const probes = new Map([[1, {
    outcome: "PASS", host: "verified.example", status: 206, firstByteMs: 110,
    effectiveMbps: 42, supportsRanges: true, rangeDegraded: false,
    confidence: "high", headroom: "smooth", checkedAt: Date.now()
  } as const]]);
  const ranked = await scoreStreams([resolver, verified], probes, { LANGUAGE_FILTER: "hindi" });
  const resolverRank = ranked.find(x => x.item === resolver)!;
  const verifiedRank = ranked.find(x => x.item === verified)!;
  assert.equal(resolverRank.streamClass, "direct-unknown");
  assert.equal(starRating(resolverRank), 3);
  const card = formatRankedStream(resolverRank);
  assert.equal(card.name, "1080p • ★★★☆☆");
  assert.equal(card.description, "Direct Resolver · Verified on play\n🎬 HdHub · addon Direct\n🎞️ HEVC · Hindi · 3.2 GB");
  assert.equal(verifiedRank.streamClass, "direct-primary");
  assert.ok(starRating(verifiedRank) >= 4);
  assert.ok(ranked.indexOf(verifiedRank) < ranked.indexOf(resolverRank));
});

test("risky and HTTP 200 range-degraded Directs fall below healthy Direct and strong P2P with star caps", async () => {
  const healthy = item("https://phase3-healthy.example/ok.mkv", { sourceId: "healthy", probePolicy: "probe", stream: { url: "https://phase3-healthy.example/ok.mkv", name: "Hindi 1080p WEB-DL", sizeBytes: 1024 ** 3 } });
  const risky = item("https://phase3-risky.example/slow.mkv", { sourceId: "risky", probePolicy: "probe", stream: { url: "https://phase3-risky.example/slow.mkv", name: "Hindi 1080p WEB-DL", sizeBytes: 12 * 1024 ** 3 } });
  const noSeek = item("https://phase3-noseek.example/200.mkv", { sourceId: "noseek", probePolicy: "probe", stream: { url: "https://phase3-noseek.example/200.mkv", name: "Hindi 1080p WEB-DL", sizeBytes: 1024 ** 3 } });
  const p2p = item("", { sourceId: "torrentio-phase3", sourceName: "Torrentio", sourceKind: "p2p", stream: { infoHash: "e".repeat(40), name: "Hindi 1080p WEB-DL", seeders: 1000 } });
  const probes = new Map([
    [0, { outcome: "PASS", host: "phase3-risky.example", status: 206, firstByteMs: 1500, effectiveMbps: 0.2, supportsRanges: true, rangeDegraded: false, confidence: "low", checkedAt: Date.now() } as const],
    [2, { outcome: "PASS", host: "phase3-noseek.example", status: 200, firstByteMs: 300, effectiveMbps: 35, supportsRanges: false, rangeDegraded: true, confidence: "high", checkedAt: Date.now() } as const],
    [3, { outcome: "PASS", host: "phase3-healthy.example", status: 206, firstByteMs: 100, effectiveMbps: 35, supportsRanges: true, rangeDegraded: false, confidence: "high", checkedAt: Date.now() } as const]
  ]);
  const ranked = await scoreStreams([risky, p2p, noSeek, healthy], probes, { LANGUAGE_FILTER: "hindi", MIN_SEEDERS: "5" });
  assert.equal(ranked[0]?.item.stream.url, healthy.stream.url);
  assert.equal(ranked.find(x => x.item.stream.infoHash)?.streamClass, "p2p");
  const riskyRank = ranked.find(x => x.item.stream.url === risky.stream.url)!;
  const noSeekRank = ranked.find(x => x.item.stream.url === noSeek.stream.url)!;
  assert.equal(riskyRank.streamClass, "degraded");
  assert.equal(noSeekRank.streamClass, "degraded");
  assert.ok(starRating(riskyRank) <= 2);
  assert.ok(starRating(noSeekRank) <= 2);
});

test("star tiers and Nuvio cards are deterministic, three-line, and include mirror and P2P formatting", () => {
  const make = (score: number, probe: any, streamClass: any = "direct-primary", p2p = false): any => ({
    item: item(p2p ? "" : "https://phase3-card.r2.dev/movie.mkv", {
      sourceId: p2p ? "torrentio-card" : "hdhub-card", sourceName: p2p ? "Torrentio" : "HdHub",
      sourceKind: p2p ? "p2p" : "direct",
      stream: p2p ? { infoHash: "d".repeat(40), name: "Hindi 1080p WEB-DL HEVC", seeders: 373, sizeBytes: 2.4 * 1024 ** 3 }
        : { url: "https://phase3-card.r2.dev/movie.mkv", name: "Hindi 1080p WEB-DL HEVC", sizeBytes: 2.4 * 1024 ** 3 }
    }), score, probe, streamClass, badge: probe?.headroom === "smooth" ? "⚡ Smooth" : probe?.headroom === "playable" ? "✓ Playable" : "⚠️ Risky",
    originalIndex: score, mirrorUrls: p2p ? undefined : ["https://mirror-a.example/movie.mkv", "https://mirror-b.example/movie.mkv"]
  });
  const five = make(91, { outcome: "PASS", status: 206, firstByteMs: 140, effectiveMbps: 48.2, supportsRanges: true, rangeDegraded: false, headroom: "smooth", confidence: "high" });
  const four = make(78, { outcome: "PASS", status: 206, supportsRanges: true, rangeDegraded: false, headroom: "playable" });
  const threeP2P = make(99, undefined, "p2p", true);
  const two = make(80, { outcome: "PASS", status: 200, supportsRanges: false, rangeDegraded: true, headroom: "playable" }, "degraded");
  const one = make(90, { outcome: "PASS", status: 206, supportsRanges: true, rangeDegraded: false, headroom: "risky" }, "degraded");
  assert.deepEqual([five, four, threeP2P, two, one].map(starRating), [5, 4, 3, 1, 1]);
  assert.deepEqual([1, 2, 3, 4, 5].map(starString), ["★☆☆☆☆", "★★☆☆☆", "★★★☆☆", "★★★★☆", "★★★★★"]);
  const directCard = formatRankedStream(five);
  assert.equal(directCard.name, "⚡ 1080p • ★★★★★");
  assert.equal(directCard.description, "⚡ 48.2 Mbps · 140ms · Smooth\n🎬 HdHub · R2 Direct · +2 mirrors\n🎞️ HEVC · Hindi · 2.4 GB");
  const p2pCard = formatRankedStream(threeP2P);
  assert.equal(p2pCard.name, "P2P 1080p • ★★★☆☆");
  assert.equal(p2pCard.description, "👤 373 seeders\n🎬 Torrentio · P2P\n🎞️ HEVC · Hindi · 2.4 GB");
});
