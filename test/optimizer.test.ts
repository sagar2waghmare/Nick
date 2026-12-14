import test from "node:test";
import assert from "node:assert/strict";
import app from "../src/index";
import { deduplicateStreams } from "../src/dedupe";
import { extractStreams, normalizeUpstreamResults } from "../src/normalizer";
import { probeStreams } from "../src/prober";
import { scoreStreams } from "../src/ranker";
import { recordHostProbe, getHostHealth, HOST_COOLDOWN_MS, HOST_WRITE_THROTTLE_MS } from "../src/healthStore";
import type { Env, NormalizedStream, UpstreamConfig } from "../src/types";

function source(overrides: Partial<UpstreamConfig> = {}): UpstreamConfig {
  return { id: "test", name: "Test Adapter", baseUrl: "https://adapter.example/manifest.json", kind: "direct", probePolicy: "skip", enabled: true, ...overrides };
}
function item(url: string, overrides: Partial<NormalizedStream> = {}): NormalizedStream {
  return { stream: { url, name: "Test 1080p" }, sourceId: "test", sourceName: "Test", sourceKind: "direct", probePolicy: "skip", sourceOrder: 0, streamOrder: 0, ...overrides };
}
function kvMock(initial: Record<string, unknown> = {}) {
  const data = new Map(Object.entries(initial));
  const writes: Array<{ key: string; value: string }> = [];
  const kv = {
    async get(key: string) { const value = data.get(key); return typeof value === "string" ? JSON.parse(value) : value ?? null; },
    async put(key: string, value: string) { writes.push({ key, value }); data.set(key, value); }
  };
  return { kv, writes, data };
}

test("manifest schema, CORS and supported types", async () => {
  const response = await app.fetch(new Request("https://addon.example/manifest.json"), { UPSTREAMS_JSON: "[]" });
  assert.equal(response.status, 200);
  assert.equal(response.headers.get("Access-Control-Allow-Origin"), "*");
  const body = await response.json() as Record<string, unknown>;
  assert.equal(body.id, "org.streamoptimizer.addon");
  assert.deepEqual(body.resources, ["stream"]);
  assert.deepEqual(body.types, ["movie", "series", "anime", "tv"]);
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
    assert.equal(upstreamUserAgent, "StreamOptimizer/0.1.0");
    const bad = await app.fetch(new Request("https://addon.example/stream/book/123.json"), env);
    assert.equal(bad.status, 400);
  } finally { globalThis.fetch = originalFetch; }
});

test("deduplicates HTTP by URL + sorted request headers and P2P by hash + fileIdx", () => {
  const a = item("https://m.example/a", { stream: { url: "https://m.example/a", behaviorHints: { proxyHeaders: { request: { Z: "2", A: "1" } } } } });
  const b = item("https://m.example/a", { stream: { url: "https://m.example/a", behaviorHints: { proxyHeaders: { request: { A: "1", Z: "2" } } } } });
  const c = item("https://m.example/a", { stream: { url: "https://m.example/a", behaviorHints: { proxyHeaders: { request: { A: "different" } } } } });
  const p1 = item("", { sourceKind: "p2p", stream: { infoHash: "a".repeat(40), fileIdx: 1 } });
  const p2 = item("", { sourceKind: "p2p", stream: { infoHash: "A".repeat(40), fileIdx: 1 } });
  const p3 = item("", { sourceKind: "p2p", stream: { infoHash: "a".repeat(40), fileIdx: 2 } });
  assert.equal(deduplicateStreams([a,b,c,p1,p2,p3]).length, 4);
  const normalized = extractStreams({ streams: [{ url: "https://m.example/a", behaviorHints: { proxyHeaders: { request: { Authorization: "x" } }, custom: true } }] });
  assert.equal(normalized[0]?.behaviorHints?.notWebReady, true);
  assert.equal(normalized[0]?.behaviorHints?.custom, true);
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
  await recordHostProbe(env, "media.example", "PASS", 100, t + HOST_COOLDOWN_MS + 3);
  assert.equal(mock.writes.length, 3); // cooldown exit bypasses throttle
  assert.equal((await getHostHealth(env, "media.example")).consecutiveFails, 0);
  assert.equal(HOST_WRITE_THROTTLE_MS, 600_000);
});

test("ranker applies exclusions, 100-point bounds, class order and fallback candidates", async () => {
  const env: Env = { EXCLUDE_KEYWORDS: "cam, sample" };
  const direct = item("https://media.example/direct.mp4", { probePolicy: "trustedDirect", stream: { url: "https://media.example/direct.mp4", name: "Clean 1080p" } });
  const direct720 = item("https://media.example/direct720.mp4", { probePolicy: "trustedDirect", stream: { url: "https://media.example/direct720.mp4", name: "Clean 720p" }, streamOrder: 1 });
  const unknown = item("https://media.example/unknown.mp4", { stream: { url: "https://media.example/unknown.mp4", name: "Clean 720p" } });
  const p2p = item("", { sourceKind: "p2p", stream: { infoHash: "b".repeat(40), name: "Clean 1080p", seeders: 100 } });
  const excluded = item("https://media.example/cam.mp4", { stream: { url: "https://media.example/cam.mp4", name: "CAM 1080p" } });
  const items = [unknown, p2p, excluded, direct720, direct];
  const ranked = await scoreStreams(items, new Map(), env);
  assert.deepEqual(ranked.map(x => x.streamClass), ["direct-primary", "direct-primary", "direct-unknown", "p2p"]);
  assert.ok(ranked[0]!.score >= ranked[1]!.score); // descending within class
  assert.ok(ranked.every(x => x.score >= 0 && x.score <= 100));
  const allFail = new Map([[0, { outcome: "FAIL", host: "media.example", status: 403, checkedAt: Date.now() } as const]]);
  const filtered = await scoreStreams([unknown], allFail, {});
  assert.equal(filtered.length, 0);
  const fallback = await scoreStreams([unknown], new Map(), {});
  assert.equal(fallback.length, 1);
});

test("verified 1080p direct stream outranks 2160p HubCloud landing page", async () => {
  const env: Env = {};
  const direct = item("https://media.example/video.mp4", {
    probePolicy: "probe",
    stream: { url: "https://media.example/video.mp4", name: "Verified 1080p", behaviorHints: { notWebReady: false } }
  });
  const landing = item("https://hubcloud.mov/drive/abc123", {
    probePolicy: "skip",
    streamOrder: 1,
    stream: { url: "https://hubcloud.mov/drive/abc123", name: "4K 2160p", behaviorHints: { notWebReady: true } }
  });
  const probes = new Map([[1, { outcome: "PASS", host: "media.example", status: 206, checkedAt: Date.now() } as const]]);
  const ranked = await scoreStreams([landing, direct], probes, env);
  assert.equal(ranked[0]!.item, direct);
  assert.equal(ranked[1]!.item, landing);
  assert.equal(ranked[1]!.badge, "[Web Page • 2160p]");
  assert.equal(ranked[1]!.streamClass, "degraded");
});

test("root diagnostic exposes adapter policy and safe KV/config status only", async () => {
  const env: Env = { UPSTREAMS_JSON: JSON.stringify([source({ id: "safe-id", probePolicy: "probe" })]), EXCLUDE_KEYWORDS: "cam, sample" };
  const response = await app.fetch(new Request("https://addon.example/"), env);
  const body = await response.json() as any;
  assert.equal(body.phase, 5);
  assert.equal(body.adapters[0].id, "safe-id");
  assert.equal(body.adapters[0].probePolicy, "probe");
  assert.equal(body.kv.HOST_HEALTH.bound, false);
  assert.deepEqual(body.excludeKeywords, ["cam", "sample"]);
  assert.equal(JSON.stringify(body).includes("baseUrl"), false);
  assert.equal(JSON.stringify(body).includes("token"), false);
});


test("stream endpoint returns original links with [Fallback] when every probe fails", async () => {
  const env: Env = { UPSTREAMS_JSON: JSON.stringify([source({ probePolicy: "probe" })]) };
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async input => String(input).includes("/stream/movie/")
    ? Response.json({ streams: [{ url: "https://media.example/original.mp4", name: "Original 1080p" }] })
    : new Response("forbidden", { status: 403, headers: { "content-type": "text/plain" } });
  try {
    const response = await app.fetch(new Request("https://addon.example/stream/movie/tt123.json"), env);
    const body = await response.json() as { streams: Array<{ url: string; name: string }> };
    assert.equal(body.streams.length, 1);
    assert.equal(body.streams[0]!.url, "https://media.example/original.mp4");
    assert.match(body.streams[0]!.name, /^\[Fallback\]/);
  } finally { globalThis.fetch = originalFetch; }
});

test("skips live probes when less than 900ms remains after upstream fan-out", async () => {
  const env: Env = { UPSTREAMS_JSON: JSON.stringify([source({ probePolicy: "probe" })]) };
  const originalFetch = globalThis.fetch;
  let calls = 0;
  globalThis.fetch = async input => {
    calls++;
    if (String(input).includes("/stream/movie/")) {
      await new Promise(resolve => setTimeout(resolve, 3700));
      return Response.json({ streams: [{ url: "https://media.example/late.mp4" }] });
    }
    throw new Error("probe should have been skipped");
  };
  try {
    const response = await app.fetch(new Request("https://addon.example/stream/movie/tt456.json"), env);
    const body = await response.json() as { streams: Array<{ name: string }> };
    assert.equal(response.status, 200);
    assert.equal(calls, 1);
    assert.equal(body.streams.length, 1);
    assert.match(body.streams[0]!.name, /Probe Skipped/);
  } finally { globalThis.fetch = originalFetch; }
});
