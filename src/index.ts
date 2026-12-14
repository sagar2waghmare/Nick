import { Hono } from "hono";
import { cors } from "hono/cors";
import { runWithConcurrency } from "./concurrency";
import { deduplicateStreams } from "./dedupe";
import { probeStreams } from "./prober";
import { scoreStreams } from "./ranker";
import { extractStreams, getUpstreams, normalizeUpstreamResults } from "./normalizer";
import {
  GLOBAL_DEADLINE_MS,
  MAX_CONCURRENT_FETCHES,
  UPSTREAM_TIMEOUT_MS,
  type AddonManifest,
  type Env,
  type UpstreamConfig,
  type UpstreamFetchResult
} from "./types";

const app = new Hono<{ Bindings: Env }>();
app.use("*", cors({ origin: "*", allowMethods: ["GET", "OPTIONS"] }));

function addonName(env: Env): string {
  return env.ADDON_NAME?.trim() || "Stream Optimizer";
}

function addonVersion(env: Env): string {
  return env.ADDON_VERSION?.trim() || "0.1.0";
}

function manifest(env: Env): AddonManifest {
  return {
    id: "org.streamoptimizer.addon",
    version: addonVersion(env),
    name: addonName(env),
    description: "Aggregates and ranks compatible stream sources.",
    resources: ["stream"],
    types: ["movie", "series", "anime", "tv"],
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
  globalSignal: AbortSignal
): Promise<UpstreamFetchResult> {
  if (globalSignal.aborted) {
    return { source, streams: [], sourceOrder, error: "Global deadline reached" };
  }

  const controller = new AbortController();
  const abortGlobal = () => controller.abort("Global request aborted");
  globalSignal.addEventListener("abort", abortGlobal, { once: true });
  const timeout = setTimeout(
    () => controller.abort("Upstream timeout"),
    UPSTREAM_TIMEOUT_MS
  );

  try {
    const requestUrl = upstreamUrl(source, type, id);
    const requestInit: RequestInit = {
      method: "GET",
      headers: { Accept: "application/json", "User-Agent": "Mozilla/5.0" },
      redirect: "follow",
      signal: controller.signal
    };
    const response = source.id === "nuviogdrive" && env.NUVIO_GDRIVE
      ? await env.NUVIO_GDRIVE.fetch(requestUrl, requestInit)
      : await fetch(requestUrl, requestInit);

    if (!response.ok) {
      await response.body?.cancel().catch(() => {});
      return {
        source,
        streams: [],
        sourceOrder,
        error: `Upstream returned HTTP ${response.status}`
      };
    }

    let payload: unknown;
    try {
      payload = await response.json();
    } catch {
      // response.json() locks the body; do not cancel it again.
      return { source, streams: [], sourceOrder, error: "Invalid upstream JSON" };
    }

    return { source, streams: extractStreams(payload), sourceOrder };
  } catch (error) {
    return {
      source,
      streams: [],
      sourceOrder,
      error: error instanceof Error ? error.message : "Unknown upstream error"
    };
  } finally {
    clearTimeout(timeout);
    globalSignal.removeEventListener("abort", abortGlobal);
  }
}

function addBadge(name: unknown, fallback: string, badge: string): string {
  const original = typeof name === "string" ? name.trim() : "";
  return `${badge} ${original || fallback}`;
}

app.get("/", c => c.json({
  name: addonName(c.env),
  version: addonVersion(c.env),
  status: "ok",
  phase: 5,
  adapters: getUpstreams(c.env).map(source => ({
    id: source.id,
    name: source.name,
    kind: source.kind,
    probePolicy: source.probePolicy,
    enabled: source.enabled
  })),
  probePolicy: {
    maxProbesPerRequest: 3,
    timeoutMs: 1200,
    globalDeadlineMs: GLOBAL_DEADLINE_MS,
    minimumRemainingBeforeProbeMs: 900
  },
  kv: { HOST_HEALTH: { bound: Boolean(c.env.HOST_HEALTH) } },
  excludeKeywords: (c.env.EXCLUDE_KEYWORDS ?? "")
    .split(",").map(value => value.trim()).filter(Boolean),
  endpoints: { manifest: "/manifest.json", stream: "/stream/:type/:id" }
}));

app.get("/manifest.json", c => c.json(manifest(c.env), 200, {
  "Cache-Control": "public, max-age=300"
}));

app.get("/stream/:type/:id", async c => {
  const type = c.req.param("type");
  const rawId = c.req.param("id");

  if (!["movie", "series", "anime", "tv"].includes(type)) {
    return c.json({ streams: [], error: "Unsupported stream type" }, 400, {
      "Cache-Control": "no-store"
    });
  }
  if (!rawId.endsWith(".json")) {
    return c.json({ streams: [], error: "Stream route must end with .json" }, 400, {
      "Cache-Control": "no-store"
    });
  }

  const id = rawId.slice(0, -5);
  if (!id || id.length > 512) {
    return c.json({ streams: [], error: "Invalid stream ID" }, 400, {
      "Cache-Control": "no-store"
    });
  }

  const upstreams = getUpstreams(c.env);
  if (!upstreams.length) return c.json({ streams: [] }, 200, {
    "Cache-Control": "no-store"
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
    const upstreamResults = await runWithConcurrency(
      upstreams,
      MAX_CONCURRENT_FETCHES,
      (source, index) => fetchUpstream(source, index, type, id, controller.signal)
    );
    const normalized = normalizeUpstreamResults(upstreamResults);
    const unique = deduplicateStreams(normalized);
    const elapsed = Date.now() - requestStartedAt;
    const remaining = GLOBAL_DEADLINE_MS - elapsed;
    const probes = remaining >= 900
      ? await probeStreams(unique, c.env, controller.signal)
      : new Map();
    let ranked = await scoreStreams(unique, probes, c.env);
    let fallback = false;

    // Keep valid upstream candidates available during transient probe failures.
    if (ranked.length === 0 && unique.length > 0) {
      ranked = await scoreStreams(unique, new Map(), c.env);
      fallback = ranked.length > 0;
    }

    const streams = ranked.map(entry => ({
      ...entry.item.stream,
      name: addBadge(
        entry.item.stream.name,
        entry.item.sourceName,
        fallback ? "[Fallback]" : entry.badge
      )
    }));

    return c.json({ streams }, 200, {
      "Cache-Control": "no-store",
      "X-Debug-Upstream": upstreamResults.map(result =>
        `${result.source.id}:${result.error ?? `streams=${result.streams.length}`}`
      ).join(",")
    });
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