import { runWithConcurrency } from "./concurrency";
import { getHostHealth, recordHostProbe } from "./healthStore";
import {
  MAX_CONCURRENT_FETCHES,
  MAX_PROBES_PER_REQUEST,
  PROBE_TIMEOUT_MS,
  type Env,
  type NormalizedStream,
  type ProbeResult
} from "./types";

const MAX_RANGE_BYTES = 32 * 1024;
const BLOCKED_HEADERS = new Set([
  "host", "connection", "content-length", "transfer-encoding",
  "range", "accept-encoding", "upgrade", "proxy-authorization",
  "proxy-connection", "te", "trailer"
]);

function hostnameOf(item: NormalizedStream): string | null {
  if (!item.stream.url) return null;
  try {
    const url = new URL(item.stream.url);
    if (url.protocol !== "http:" && url.protocol !== "https:") return null;
    return url.hostname.toLowerCase();
  } catch {
    return null;
  }
}

function requestHeaders(item: NormalizedStream): Headers {
  const headers = new Headers();
  const supplied = item.stream.behaviorHints?.proxyHeaders?.request;
  let count = 0;

  if (supplied && typeof supplied === "object") {
    for (const [rawName, value] of Object.entries(supplied)) {
      const name = rawName.trim().toLowerCase();
      if (
        count >= 32 || !name || BLOCKED_HEADERS.has(name) ||
        typeof value !== "string" || value.length > 4096
      ) continue;
      try {
        headers.set(name, value);
        count += 1;
      } catch {
        // Ignore invalid upstream headers.
      }
    }
  }

  headers.set("Range", `bytes=0-${MAX_RANGE_BYTES - 1}`);
  headers.set("Accept", "*/*");
  return headers;
}

function result(
  outcome: ProbeResult["outcome"],
  host: string,
  extras: Partial<ProbeResult> = {}
): ProbeResult {
  return { outcome, host, checkedAt: Date.now(), ...extras };
}

async function probeOne(
  item: NormalizedStream,
  host: string,
  signal: AbortSignal
): Promise<ProbeResult> {
  if (!item.stream.url || signal.aborted) {
    return result("UNKNOWN", host, { reason: "Aborted or missing URL" });
  }

  const controller = new AbortController();
  const abortGlobal = () => controller.abort("Global deadline or client abort");
  signal.addEventListener("abort", abortGlobal, { once: true });
  const timeout = setTimeout(() => controller.abort("Probe timeout"), PROBE_TIMEOUT_MS);
  const started = Date.now();
  let response: Response | undefined;

  try {
    response = await fetch(item.stream.url, {
      method: "GET",
      headers: requestHeaders(item),
      redirect: "manual",
      signal: controller.signal
    });

    const ttfbMs = Date.now() - started;
    const status = response.status;
    const contentType = (response.headers.get("content-type") ?? "").toLowerCase();

    if ([403, 404, 410].includes(status) || status >= 500) {
      return result("FAIL", host, { status, ttfbMs, reason: `HTTP ${status}` });
    }
    if (status >= 300 && status < 400) {
      return result("UNKNOWN", host, { status, ttfbMs, reason: "Redirect not followed" });
    }
    if (contentType.includes("text/html")) {
      return result("FAIL", host, { status, ttfbMs, reason: "HTML response" });
    }
    if (
      contentType.includes("application/json") ||
      contentType.includes("text/plain")
    ) {
      return result("UNKNOWN", host, { status, ttfbMs, reason: "Inconclusive content type" });
    }
    if (status !== 206 && status !== 200) {
      return result("UNKNOWN", host, { status, ttfbMs, reason: `HTTP ${status}` });
    }
    if (!contentType) {
      return result("UNKNOWN", host, { status, ttfbMs, reason: "Missing Content-Type" });
    }

    if (!response.body) {
      return result("UNKNOWN", host, { status, ttfbMs, reason: "Empty response body" });
    }

    const reader = response.body.getReader();
    try {
      const first = await reader.read();
      if (first.done || !first.value || first.value.byteLength === 0) {
        return result("UNKNOWN", host, { status, ttfbMs, reason: "Empty response chunk" });
      }
      // The first bounded fetch chunk is sufficient; do not consume the stream.
    } finally {
      await reader.cancel().catch(() => {});
    }

    return result("PASS", host, { status, ttfbMs });
  } catch (error) {
    return result("UNKNOWN", host, {
      reason: controller.signal.aborted
        ? "Probe timeout or abort"
        : error instanceof Error ? error.message : "Probe failed"
    });
  } finally {
    clearTimeout(timeout);
    signal.removeEventListener("abort", abortGlobal);
    if (response?.body) await response.body.cancel().catch(() => {});
  }
}

export async function probeStreams(
  items: NormalizedStream[],
  env: Env,
  globalSignal: AbortSignal
): Promise<Map<number, ProbeResult>> {
  const results = new Map<number, ProbeResult>();
  const candidates: Array<{ item: NormalizedStream; index: number; host: string }> = [];
  const now = Date.now();

  for (let index = 0; index < items.length; index += 1) {
    const item = items[index]!;
    if (item.probePolicy !== "probe" || item.sourceKind === "p2p" || item.stream.infoHash) {
      continue;
    }
    const host = hostnameOf(item);
    if (!host) {
      results.set(index, result("UNKNOWN", "", { reason: "Invalid HTTP URL" }));
      continue;
    }
    const health = await getHostHealth(env, host);
    if (health.cooldownUntil > now) {
      results.set(index, result("FAIL", host, { reason: "Host is in cooldown" }));
      continue;
    }
    candidates.push({ item, index, host });
  }

  const selected = candidates.slice(0, MAX_PROBES_PER_REQUEST);
  for (const candidate of candidates.slice(MAX_PROBES_PER_REQUEST)) {
    results.set(candidate.index, result("UNKNOWN", candidate.host, {
      reason: "Per-request probe limit reached"
    }));
  }

  const completed = await runWithConcurrency(
    selected,
    MAX_CONCURRENT_FETCHES,
    async candidate => {
      if (globalSignal.aborted) {
        return {
          index: candidate.index,
          probe: result("UNKNOWN", candidate.host, { reason: "Global abort" })
        };
      }
      const probe = await probeOne(candidate.item, candidate.host, globalSignal);
      await recordHostProbe(env, candidate.host, probe.outcome, probe.ttfbMs);
      return { index: candidate.index, probe };
    }
  );

  for (const entry of completed) results.set(entry.index, entry.probe);
  return results;
}
