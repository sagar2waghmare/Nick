import { Hono } from "hono";
import { cors } from "hono/cors";
import { canonicalizeMediaUrl, deduplicateRankedStreams, deduplicateStreams } from "../domain/deduplication.ts";
import { probeStreams } from "../services/prober.ts";
import { scoreStreams } from "../domain/ranking.ts";
import { formatRankedStream } from "../domain/presentation.ts";
import { safeResolverTarget, signResolverTarget, verifyResolverSignature } from "../services/resolver.ts";
import { publicBasePath } from "./middleware/basePath.ts";
import { createMirrorPlayUrl, resolveMirrorPlay } from "../services/mirrorFailover.ts";
import { getHostHealthSummary } from "../services/hostHealth.ts";
import { applyEdgeProxy } from "../services/edgeProxy.ts";
import { getFailoverTokenTtlSeconds } from "../config/env.ts";
import { isHubCloudLanding, resolveHubCloudDirect } from "../services/hubcloudResolver.ts";
import { extractStreams, getUpstreams, normalizeUpstreamResults } from "../domain/normalization.ts";
import { GLOBAL_DEADLINE_MS, INITIAL_PROBE_RANGE_BYTES, INITIAL_SAMPLE_TIME_CAP_MS, MAX_CONCURRENT_FETCHES, MAX_CONCURRENT_PROBES, MAX_PROBES_PER_REQUEST, MINIMUM_PROBE_BUDGET_MS, PROBE_TIMEOUT_MS, SECONDARY_PROBE_OFFSET, SECONDARY_PROBE_RANGE_BYTES, SECONDARY_PROBE_TIMEOUT_MS, UPSTREAM_TIMEOUT_MS, MAX_UPSTREAM_TIMEOUT_MS } from "../config/constants.ts";
import type { Env } from "../config/env.ts";
import type { AddonManifest, UpstreamConfig, UpstreamFetchResult } from "../domain/types.ts";
import { acquireProviderPermit, getProviderHealthSummary, recordProviderPerformance, recordProviderResult, releaseProviderPermit } from "../services/providerHealth.ts";
import { AdaptiveRequestBudget } from "../infra/requestBudget.ts";

const app = new Hono<{ Bindings: Env }>();
app.use("*", cors({ origin: "*", allowMethods: ["GET", "OPTIONS"] }));

function addonName(env: Env): string {
  return env.ADDON_NAME?.trim() || "Stream Optimizer";
}

function addonVersion(env: Env): string {
  return env.ADDON_VERSION?.trim() || "0.5.2";
}

function manifest(env: Env): AddonManifest {
  return {
    id: "org.streamoptimizer.addon",
    version: addonVersion(env),
    name: addonName(env),
    description: "Aggregates and ranks compatible stream sources.",
    resources: ["stream"],
    types: ["movie", "series"],
    idPrefixes: ["tt"],
    catalogs: [],
    behaviorHints: { configurable: false, configurationRequired: false }
  };
}

function upstreamUrl(source: UpstreamConfig, type: string, id: string): string {
  const url = new URL(source.baseUrl);
  url.hash = "";
  const basePath = url.pathname
    .replace(/\/manifest\.json$/i, "")
    .replace(/\/+$/, "");
  url.pathname = `${basePath}/stream/${encodeURIComponent(type)}/${encodeURIComponent(id)}.json`;
  return url.toString();
}

async function fetchUpstream(
  source: UpstreamConfig,
  sourceOrder: number,
  type: string,
  id: string,
  globalSignal: AbortSignal,
  env: Env,
  budget: AdaptiveRequestBudget
): Promise<UpstreamFetchResult> {
  const permit = await acquireProviderPermit(env, source.id);
  if (!permit.allowed) return { source, streams: [], sourceOrder, error: permit.reason ?? "Provider circuit open" };
  if (globalSignal.aborted) {
    await releaseProviderPermit(env, source.id);
    return { source, streams: [], sourceOrder, error: "Global deadline reached" };
  }
  const timeoutMs = Math.min(source.timeoutMs, budget.upstreamTimeoutMs());
  if (timeoutMs <= 0) {
    await releaseProviderPermit(env, source.id);
    return { source, streams: [], sourceOrder, error: "No upstream budget remains" };
  }

  const controller = new AbortController();
  const abortGlobal = () => controller.abort("Global request aborted");
  globalSignal.addEventListener("abort", abortGlobal, { once: true });
  const timeout = setTimeout(() => controller.abort("Upstream soft timeout"), timeoutMs);
  const started = Date.now();
  let recorded = false;

  try {
    const requestUrl = upstreamUrl(source, type, id);
    const requestInit: RequestInit = {
      method: "GET",
      headers: { Accept: "application/json", "User-Agent": "Mozilla/5.0" },
      redirect: "follow",
      signal: controller.signal
    };
    const response = await fetch(requestUrl, requestInit);

    if (!response.ok) {
      await response.body?.cancel().catch(() => {});
      const error = `Upstream returned HTTP ${response.status}`;
      await recordProviderResult(env, source.id, false, Date.now() - started);
      recorded = true;
      return { source, streams: [], sourceOrder, error };
    }

    let payload: unknown;
    try {
      payload = await response.json();
    } catch {
      // response.json() locks the body; do not cancel it again.
      await recordProviderResult(env, source.id, false, Date.now() - started);
      recorded = true;
      return { source, streams: [], sourceOrder, error: "Invalid upstream JSON" };
    }

    const streams = extractStreams(payload);
    await recordProviderResult(env, source.id, true, Date.now() - started);
    recorded = true;
    return { source, streams, sourceOrder };
  } catch (error) {
    if (!globalSignal.aborted) await recordProviderResult(env, source.id, false, Date.now() - started);
    else await releaseProviderPermit(env, source.id);
    recorded = true;
    return {
      source,
      streams: [],
      sourceOrder,
      error: error instanceof Error ? error.message : "Unknown upstream error"
    };
  } finally {
    if (!recorded && controller.signal.aborted) {
      if (globalSignal.aborted) await releaseProviderPermit(env, source.id);
      else await recordProviderResult(env, source.id, false, Date.now() - started);
    }
    clearTimeout(timeout);
    globalSignal.removeEventListener("abort", abortGlobal);
  }
}

app.get("/health", async c => c.json({
  status: "ok", service: "stream-optimizer", version: addonVersion(c.env),
  hosts: getHostHealthSummary(),
  providers: await getProviderHealthSummary(c.env, getUpstreams(c.env).map(source => source.id))
}, 200, { "Cache-Control": "no-store" }));

app.get("/", async c => c.json({
  name: addonName(c.env),
  version: addonVersion(c.env),
  status: "ok",
  phase: 2,
  adapters: getUpstreams(c.env).map(source => ({
    id: source.id,
    name: source.name,
    kind: source.kind,
    probePolicy: source.probePolicy,
    enabled: source.enabled,
    manifestUrl: source.baseUrl
  })),
  probePolicy: {
    maxProbesPerRequest: MAX_PROBES_PER_REQUEST,
    concurrency: MAX_CONCURRENT_PROBES,
    timeoutMs: PROBE_TIMEOUT_MS,
    rangeBytes: INITIAL_PROBE_RANGE_BYTES,
    sampleTimeCapMs: INITIAL_SAMPLE_TIME_CAP_MS,
    upstreamSoftTimeoutMs: UPSTREAM_TIMEOUT_MS,
    minimumProbeBudgetMs: MINIMUM_PROBE_BUDGET_MS,
    secondaryRangeBytes: SECONDARY_PROBE_RANGE_BYTES,
    secondaryOffset: SECONDARY_PROBE_OFFSET,
    secondaryTimeoutMs: SECONDARY_PROBE_TIMEOUT_MS,
    cacheTtlSeconds: Number(c.env.PROBE_CACHE_TTL_SECONDS ?? "900"),
    globalDeadlineMs: GLOBAL_DEADLINE_MS,
    minimumRemainingBeforeProbeMs: 900,
    upstreamConcurrency: MAX_CONCURRENT_FETCHES
  },
  storage: { HOST_HEALTH: { bound: Boolean(c.env.HOST_HEALTH), driver: "local-json-ttl" }, PROVIDER_HEALTH: { bound: Boolean(c.env.PROVIDER_HEALTH || c.env.HOST_HEALTH), driver: "local-json-ttl" }, RESOLVE_CACHE: { bound: Boolean(c.env.RESOLVE_CACHE) } },
  excludeKeywords: (c.env.EXCLUDE_KEYWORDS ?? "")
    .split(",").map(value => value.trim()).filter(Boolean),
  filters: { language: c.env.LANGUAGE_FILTER ?? "hindi", languageFallback: "Other languages fill a tier only when no preferred-language candidate exists", minSeeders: Number(c.env.MIN_SEEDERS ?? "5"), maxPerProviderQuality: Math.max(1, Math.min(6, Math.floor(Number(c.env.MAX_PER_PROVIDER_QUALITY ?? "1") || 1))), maxStreams: Number(c.env.MAX_STREAMS ?? "6"), allowedResolutions: ["2160p", "1080p", "720p"], max4kGb: Number(c.env.MAX_4K_GB ?? "28"), max1080pGb: Number(c.env.MAX_1080P_GB ?? "18"), max720pGb: Number(c.env.MAX_720P_GB ?? "8"), maxBitrateMbps: { "2160p": Number(c.env.MAX_4K_BITRATE_MBPS ?? "65"), "1080p": Number(c.env.MAX_1080P_BITRATE_MBPS ?? "24"), "720p": Number(c.env.MAX_720P_BITRATE_MBPS ?? "12") }, globalBestOnly: (c.env.GLOBAL_BEST_ONLY ?? "false").toLowerCase() === "true" },
  resolver: { enabled: true, type: "signed-redirect", endpoint: "/resolve", providers: ["HubCloud", "R2"] },
  mirrorFailover: { enabled: c.env.ENABLE_MIRROR_FAILOVER === "true", endpoint: "/play/:id", ttlSeconds: getFailoverTokenTtlSeconds(c.env) },
  providerCircuits: await getProviderHealthSummary(c.env, getUpstreams(c.env).map(source => source.id)),
  edgeProxy: { configured: Boolean(c.env.EDGE_PROXY_URL && c.env.EDGE_PROXY_SECRET), mode: c.env.EDGE_PROXY_MODE ?? "cloudflare" },
  endpoints: { manifest: "/manifest.json", stream: "/stream/:type/:id", resolve: "/resolve", play: "/play/:id" }
}));

app.get("/resolve", async c => {
  const target = c.req.query("u") ?? "";
  const signature = c.req.query("sig") ?? "";
  if (!signature) return c.json({ error: "Missing HMAC signature" }, 401, { "Cache-Control": "no-store" });
  if (!c.env.RESOLVE_HMAC_SECRET || !await verifyResolverSignature(target, signature, c.env.RESOLVE_HMAC_SECRET)) {
    return c.json({ error: "Invalid HMAC signature" }, 403, { "Cache-Control": "no-store" });
  }
  const safeTarget = safeResolverTarget(target);
  if (!safeTarget) return c.json({ error: "Target is not allowlisted or is a private/IP address" }, 403, { "Cache-Control": "no-store" });
  if (c.env.DIRECT_RESOLVER_ENABLED === "false") return c.json({ error: "Direct resolver is disabled" }, 503, { "Cache-Control": "no-store" });
  try {
    const direct = await resolveHubCloudDirect(safeTarget.toString(), c.env);
    c.header("Cache-Control", "no-store");
    return c.redirect(direct, 302);
  } catch (error) {
    return c.json({ error: "Direct resolution failed", message: error instanceof Error ? error.message : "Unknown resolver error" }, 502, { "Cache-Control": "no-store" });
  }
});

app.get("/play/:id", async c => {
  if (c.env.ENABLE_MIRROR_FAILOVER !== "true") return c.json({ error: "Mirror failover is disabled" }, 404, { "Cache-Control": "no-store" });
  if (!c.env.RESOLVE_HMAC_SECRET) return c.json({ error: "Mirror failover is unavailable" }, 503, { "Cache-Control": "no-store" });
  const target = await resolveMirrorPlay(
    c.req.param("id"), c.req.query("e") ?? "", c.req.query("s") ?? "",
    c.env.RESOLVE_HMAC_SECRET, fetch, getFailoverTokenTtlSeconds(c.env), c.env.RESOLVE_CACHE
  );
  if (!target) return c.json({ error: "No available mirror" }, 502, { "Cache-Control": "no-store" });
  const playbackUrl = await applyEdgeProxy(target, c.env);
  c.header("Cache-Control", "no-store");
  return c.redirect(playbackUrl, 302);
});

app.get("/manifest.json", c => c.json(manifest(c.env), 200, {
  "Cache-Control": "public, max-age=300"
}));




function diagText(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  return value.replace(/https?:\/\/[^\s)\]}]+/gi, "[url-redacted]")
    .replace(/([?&](?:token|sig|signature|key|auth|expires|x-amz-[^=]+)=)[^&\s]+/gi, "$1[redacted]")
    .slice(0, 500);
}
function diagHostPath(value: unknown): { hostname: string; pathPrefix: string } | undefined {
  if (typeof value !== "string") return undefined;
  try { const u = new URL(value); const pathPrefix = /^\/(?:hub|hax)\//i.test(u.pathname) ? `/${u.pathname.split("/")[1]}/…` : /^\/api\/file\//i.test(u.pathname) ? "/api/file/…" : "/…"; return { hostname: u.hostname, pathPrefix }; } catch { return undefined; }
}
function diagQuality(item: import("../domain/types.ts").NormalizedStream): string {
  const text = [item.stream.title, item.stream.description, item.stream.name, item.stream.behaviorHints?.filename].filter(x => typeof x === "string").join(" ");
  const m = text.match(/\b(2160|1080|720)p\b/i); return m ? (m[1] === "2160" ? "4K" : `${m[1]}p`) : /\b4k\b/i.test(text) ? "4K" : "unknown";
}
function diagLanguages(item: import("../domain/types.ts").NormalizedStream): string[] {
  const t = [item.stream.name, item.stream.title, item.stream.description].filter(x => typeof x === "string").join(" ").toLowerCase();
  return ["hindi", "english", "tamil", "telugu", "malayalam", "kannada"].filter(x => t.includes(x));
}
async function diagDedupKey(item: import("../domain/types.ts").NormalizedStream): Promise<string> {
  const raw = item.stream.url || item.stream.infoHash || `${item.sourceId}:${item.streamOrder}`;
  const hash = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(raw));
  return Array.from(new Uint8Array(hash).slice(0, 8), b => b.toString(16).padStart(2, "0")).join("");
}

app.get("/stream/:type/:id", async c => {
  const type = c.req.param("type");
  const rawId = c.req.param("id");

  if (!["movie", "series", "anime", "tv"].includes(type)) {
    return c.json({ streams: [], error: "Unsupported stream type" }, 400, {
      "Cache-Control": "no-store", "X-Cache": "MISS"
    });
  }
  if (!rawId.endsWith(".json")) {
    return c.json({ streams: [], error: "Stream route must end with .json" }, 400, {
      "Cache-Control": "no-store", "X-Cache": "MISS"
    });
  }

  let id: string;
  try { id = decodeURIComponent(rawId.slice(0, -5)); }
  catch { return c.json({ streams: [], error: "Invalid encoded stream ID" }, 400, { "Cache-Control": "no-store", "X-Cache": "MISS" }); }
  if (!id || id.length > 512) {
    return c.json({ streams: [], error: "Invalid stream ID" }, 400, {
      "Cache-Control": "no-store", "X-Cache": "MISS"
    });
  }

  const upstreams = getUpstreams(c.env);
  if (!upstreams.length) return c.json({ streams: [] }, 200, {
    "Cache-Control": "no-store", "X-Cache": "MISS"
  });

  const controller = new AbortController();
  const requestSignal = c.req.raw.signal;
  const abortClient = () => controller.abort("Client disconnected");
  if (requestSignal.aborted) controller.abort("Client disconnected");
  else requestSignal.addEventListener("abort", abortClient, { once: true });

  const deadline = setTimeout(
    () => controller.abort("Global request deadline reached"),
    GLOBAL_DEADLINE_MS
  );

  const requestStartedAt = Date.now();
  try {
    const budget = new AdaptiveRequestBudget(requestStartedAt, GLOBAL_DEADLINE_MS, MAX_UPSTREAM_TIMEOUT_MS, MINIMUM_PROBE_BUDGET_MS);
    const settled = await Promise.allSettled(upstreams.slice(0, MAX_CONCURRENT_FETCHES).map((source, index) =>
      fetchUpstream(source, index, type, id, controller.signal, c.env, budget)
    ));
    const upstreamResults: UpstreamFetchResult[] = settled.map((result, index) => result.status === "fulfilled"
      ? result.value
      : { source: upstreams[index]!, streams: [], sourceOrder: index, error: result.reason instanceof Error ? result.reason.message : "Upstream rejected" });
    const normalizedRaw = normalizeUpstreamResults(upstreamResults).map(item => ({
      ...item,
      mediaType: type as "movie" | "series",
      stream: item.stream.url ? { ...item.stream, url: canonicalizeMediaUrl(item.stream.url) ?? item.stream.url } : item.stream
    }));
    const publicBase = c.env.PUBLIC_BASE_URL || new URL(c.req.url).origin;
    const normalized = await Promise.all(normalizedRaw.map(async item => {
      if (item.sourceKind !== "direct" || !item.stream.url ||
          !isHubCloudLanding(item.stream.url) || !c.env.RESOLVE_HMAC_SECRET) return item;
      const originalUrl = item.stream.url;
      const signature = await signResolverTarget(originalUrl, c.env.RESOLVE_HMAC_SECRET);
      const basePath = publicBasePath(publicBase);
      const resolveUrl = new URL((basePath || "") + "/resolve", new URL(publicBase).origin);
      resolveUrl.searchParams.set("u", originalUrl);
      resolveUrl.searchParams.set("sig", signature);
      return {
        ...item,
        stream: {
          ...item.stream,
          url: resolveUrl.toString(),
          behaviorHints: { ...(item.stream.behaviorHints ?? {}), notWebReady: false }
        },
        probePolicy: "trustedDirect" as const
      };
    }));
    const unique = deduplicateStreams(normalized);
    const remaining = budget.remainingMs();
    const probes = budget.canProbe(900)
      ? await probeStreams(unique, c.env, controller.signal)
      : new Map();
    // The endpoint is a HIT only when every probe result came from a fresh
    // probe-cache entry. Stale probe entries are not served by this cache.
    const cacheStatus = probes.size > 0 && [...probes.values()].every(probe => probe.probeState === "CACHED")
      ? "HIT"
      : "MISS";
    const providerProbeResults = new Map<string, { failures: number; bestSpeed?: number; bestLatency?: number }>();
    for (let index = 0; index < unique.length; index += 1) {
      const probe = probes.get(index);
      if (!probe || unique[index]!.sourceKind === "p2p") continue;
      const providerId = unique[index]!.sourceId;
      const aggregate = providerProbeResults.get(providerId) ?? { failures: 0 };
      if (probe.outcome === "FAIL") aggregate.failures += 1;
      if (probe.outcome === "PASS") {
        const speed = probe.effectiveMbps ?? probe.sustainedSpeedMbps ?? probe.speedMbps;
        if (typeof speed === "number" && (aggregate.bestSpeed === undefined || speed > aggregate.bestSpeed)) aggregate.bestSpeed = speed;
        const latency = probe.firstByteMs ?? probe.ttfbMs;
        if (typeof latency === "number" && (aggregate.bestLatency === undefined || latency < aggregate.bestLatency)) aggregate.bestLatency = latency;
      }
      providerProbeResults.set(providerId, aggregate);
    }
    await Promise.all([...providerProbeResults].map(async ([providerId, metrics]) => {
      if (metrics.bestSpeed !== undefined || metrics.bestLatency !== undefined) await recordProviderPerformance(c.env, providerId, metrics.bestLatency, metrics.bestSpeed);
      else if (metrics.failures > 0) await recordProviderResult(c.env, providerId, false);
    }));
    const playbackCandidates = unique.map((item, index) => {
      const finalUrl = probes.get(index)?.finalUrl;
      return finalUrl ? { ...item, stream: { ...item.stream, url: finalUrl } } : item;
    });
    const rankedBeforeReleaseDedupe = await scoreStreams(playbackCandidates, probes, c.env);
    const ranked = deduplicateRankedStreams(rankedBeforeReleaseDedupe);
    const streams = await Promise.all(ranked.map(async entry => {
      const formatted = formatRankedStream(entry);
      if (c.env.ENABLE_MIRROR_FAILOVER === "true" && c.env.RESOLVE_HMAC_SECRET &&
          entry.item.stream.url && entry.mirrorUrls?.length) {
        const playUrl = await createMirrorPlayUrl([entry.item.stream.url, ...entry.mirrorUrls], c.env.RESOLVE_HMAC_SECRET, publicBase, getFailoverTokenTtlSeconds(c.env), c.env.RESOLVE_CACHE);
        return { ...formatted, url: playUrl };
      }
      if (entry.item.sourceKind === "direct" && formatted.url) {
        return { ...formatted, url: await applyEdgeProxy(formatted.url, c.env) };
      }
      return formatted;
    }));

    if (c.env.DIAG_TRACE === "1") {
      const selected = new Set(ranked.map(x => `${x.item.sourceId}:${x.item.streamOrder}`));
      const uniqueIndex = new Map(unique.map((x, i) => [`${x.sourceId}:${x.streamOrder}`, i]));
      const direct = await Promise.all(normalizedRaw.filter(x => x.sourceKind !== "p2p" && x.stream.url).map(async item => {
        const key = `${item.sourceId}:${item.streamOrder}`;
        const index = uniqueIndex.get(key);
        const probe = index === undefined ? undefined : probes.get(index);
        const inUnique = index !== undefined;
        const isSelected = selected.has(key);
        const raw = upstreamResults.find(x => x.source.id === item.sourceId);
        const rawStream = raw?.streams[item.streamOrder];
        const text = [item.stream.name, item.stream.title, item.stream.description].filter(x => typeof x === "string").join(" ");
        const releaseType = /\bweb[ ._-]?dl\b/i.test(text) ? "WEB-DL" : /\bweb[ ._-]?rip\b/i.test(text) ? "WEBRip" : /\bblu[ ._-]?ray|bluray\b/i.test(text) ? "BluRay" : /\bhdrip\b/i.test(text) ? "HDRip" : "unknown";
        let outcome = "SKIPPED"; let reason = !inUnique ? "duplicate URL removed before probe" : item.probePolicy === "skip" ? "probePolicy=skip" : item.sourceKind === "p2p" ? "P2P streams are not HTTP-probed" : "probe not scheduled";
        if (probe) { outcome = probe.probeState || "PROBED"; reason = probe.reason || (probe.outcome === "PASS" ? "media probe passed" : probe.outcome); }
        else if (inUnique && item.probePolicy === "skip") reason = "probePolicy=skip";
        else if (inUnique && item.probePolicy === "trustedDirect" && item.stream.url && /\/resolve\/?$/i.test(new URL(item.stream.url).pathname)) reason = "trusted signed resolver URL; media validation deferred until resolve";
        else if (inUnique && remaining < 900) reason = "global deadline left under 900ms; all probes skipped";
        else if (inUnique) reason = "no probe result recorded";
        let gate = isSelected ? "SELECTED" : "NOT_SELECTED";
        if (!isSelected) {
          if (!inUnique) reason = "duplicate URL removed by dedupe";
          else if (probe?.outcome === "FAIL") reason = `probe failure: ${probe.reason || `HTTP ${probe.status ?? "unknown"}`}`;
          else if (item.stream.behaviorHints?.notWebReady && probe?.outcome !== "PASS" && item.probePolicy !== "trustedDirect") reason = "eligibility: notWebReady without successful probe";
          else if (releaseType === "HDRip") reason = "blacklist: HDRip";
          else reason = "ranker eligibility/quality/language/slot selection; see final cards and candidate metadata";
        }
        return { sourceId: item.sourceId, streamOrder: item.streamOrder, raw: { name: diagText(rawStream?.name), title: diagText(rawStream?.title), description: diagText(rawStream?.description), url: diagHostPath(rawStream?.url), behaviorHints: rawStream?.behaviorHints ? { notWebReady: rawStream.behaviorHints.notWebReady, hasProxyHeaders: Boolean(rawStream.behaviorHints.proxyHeaders) } : undefined }, normalized: { quality: diagQuality(item), mode: "Direct", releaseType, sizeBytes: item.stream.sizeBytes ?? item.stream.fileSize ?? item.stream.behaviorHints?.videoSize ?? null, languages: diagLanguages(item), notWebReady: Boolean(item.stream.behaviorHints?.notWebReady), dedupKey: await diagDedupKey(item), hostname: diagHostPath(item.stream.url)?.hostname }, probe: { outcome, reason, verdict: probe?.outcome ?? null, probeReason: probe?.reason ?? null, status: probe?.status, contentType: probe?.contentType, ttfbMs: probe?.ttfbMs, speedMbps: probe?.speedMbps, magicByteCheck: probe?.magicByteCheck }, gate, selectionReason: isSelected ? "selected by ranker" : reason };
      }));
      console.log(JSON.stringify({ event: "stream_optimizer_diag", imdbId: id, type, durationMs: Date.now() - requestStartedAt, upstreams: upstreamResults.map(x => ({ id: x.source.id, name: x.source.name, rawCount: x.streams.length, error: diagText(x.error) })), directCandidates: direct, returned: streams.map(x => ({ quality: diagQuality({ stream: x, sourceId: "", sourceName: "", sourceKind: "direct", probePolicy: "skip", sourceOrder: 0, streamOrder: 0 }), mode: x.infoHash ? "P2P" : "Direct", provider: x.description?.match(/⚙️\s*([^\n]+)/u)?.[1] || "unknown" })) }));
    }

    return c.json({ streams }, 200, { "Cache-Control": "no-store", "X-Cache": cacheStatus });
  } finally {
    clearTimeout(deadline);
    requestSignal.removeEventListener("abort", abortClient);
  }
});

app.notFound(c => c.json({ error: "Not found" }, 404));
app.onError((error, c) => c.json({
  error: "Internal server error",
  message: error.message
}, 500, { "Cache-Control": "no-store" }));

export default app;