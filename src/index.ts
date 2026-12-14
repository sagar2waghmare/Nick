import { Hono } from "hono";
import { cors } from "hono/cors";
import { runWithConcurrency } from "./concurrency";
import { deduplicateStreams } from "./dedupe";
import { probeStreams } from "./prober";
import { extractStreams, getUpstreams, normalizeUpstreamResults } from "./normalizer";
import {
  GLOBAL_DEADLINE_MS,
  MAX_CONCURRENT_FETCHES,
  UPSTREAM_TIMEOUT_MS,
  type AddonManifest,
  type Env,
  type NormalizedStream,
  type ProbeResult,
  type StreamObject,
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
    description: "Aggregates and deduplicates compatible stream sources.",
    resources: ["stream"],
    types: ["movie", "series", "anime", "tv"],
    catalogs: [],
    behaviorHints: { configurable: false, configurationRequired: false }
  };
}

function upstreamUrl(source: UpstreamConfig, type: string, id: string): string {
  const url = new URL(source.baseUrl);
  url.hash = "";
  url.pathname = url.pathname.replace(/\/manifest\.json$/i, "").replace(/\/+$/, "");
  url.pathname += `/stream/${encodeURIComponent(type)}/${encodeURIComponent(id)}.json`;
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
  const timeout = setTimeout(() => controller.abort("Upstream timeout"), UPSTREAM_TIMEOUT_MS);

  try {
    const response = await fetch(upstreamUrl(source, type, id), {
      method: "GET",
      headers: { Accept: "application/json" },
      redirect: "follow",
      signal: controller.signal
    });

    if (!response.ok) {
      await response.body?.cancel().catch(() => {});
      return {
        source, streams: [], sourceOrder,
        error: `Upstream returned HTTP ${response.status}`
      };
    }

    let payload: unknown;
    try {
      payload = await response.json();
    } catch {
      // The body is locked by response.json(); do not cancel it again.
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

function probeRank(
  item: NormalizedStream,
  probe: ProbeResult | undefined
): number {
  if (item.probePolicy === "trustedDirect" && !item.stream.infoHash) return 0;
  if (probe?.outcome === "PASS") return 1;
  if (item.stream.infoHash || item.sourceKind === "p2p") return 3;
  if (probe?.reason === "Host is in cooldown" || probe?.outcome === "FAIL") return 4;
  return 2;
}

function badge(item: NormalizedStream, probe?: ProbeResult): string {
  if (item.stream.infoHash || item.sourceKind === "p2p") return "[P2P]";
  if (item.probePolicy === "trustedDirect") return "[⚡ Trusted]";
  if (item.probePolicy === "skip") return "[Probe Skipped]";
  if (probe?.reason === "Host is in cooldown") return "[Cooldown]";
  if (probe?.outcome === "PASS") {
    const time = typeof probe.ttfbMs === "number" ? ` • ${Math.round(probe.ttfbMs)}ms` : "";
    return `[${probe.status ?? "HTTP"}${time}]`;
  }
  if (probe?.outcome === "FAIL") return `[HTTP ${probe.status ?? "FAIL"}]`;
  return "[Probe Skipped]";
}

function addBadge(item: NormalizedStream, probe?: ProbeResult): StreamObject {
  const current = typeof item.stream.name === "string" ? item.stream.name.trim() : "";
  return {
    ...item.stream,
    name: `${badge(item, probe)} ${current || item.sourceName}`
  };
}

app.get("/", c => c.json({
  name: addonName(c.env),
  version: addonVersion(c.env),
  status: "ok",
  phase: 3,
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

  try {
    const upstreamResults = await runWithConcurrency(
      upstreams,
      MAX_CONCURRENT_FETCHES,
      (source, index) => fetchUpstream(source, index, type, id, controller.signal)
    );
    const normalized = normalizeUpstreamResults(upstreamResults);
    const unique = deduplicateStreams(normalized);
    const probes = await probeStreams(unique, c.env, controller.signal);

    const ordered = unique.map((item, index) => ({
      item,
      probe: probes.get(index),
      index
    })).sort((a, b) =>
      probeRank(a.item, a.probe) - probeRank(b.item, b.probe) ||
      a.item.sourceOrder - b.item.sourceOrder ||
      a.item.streamOrder - b.item.streamOrder ||
      a.index - b.index
    );

    const streams = ordered.map(entry => addBadge(entry.item, entry.probe));
    return c.json({ streams }, 200, { "Cache-Control": "no-store" });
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
