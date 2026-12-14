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
const MAX_REDIRECT_HOPS = 2;
const BLOCKED_HEADERS = new Set([
  "host", "connection", "content-length", "transfer-encoding",
  "range", "accept-encoding", "upgrade", "proxy-authorization",
  "proxy-connection", "te", "trailer"
]);

function hostnameOf(item: NormalizedStream): string | null {
  if (!item.stream.url) return null;
  try {
    const url = new URL(item.stream.url);
    return url.protocol === "http:" || url.protocol === "https:"
      ? url.hostname.toLowerCase()
      : null;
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
        // Ignore invalid header names or values.
      }
    }
  }

  headers.set("Range", `bytes=0-${MAX_RANGE_BYTES - 1}`);
  headers.set("Accept", "*/*");
  return headers;
}

function makeResult(
  outcome: ProbeResult["outcome"],
  host: string,
  extras: Partial<ProbeResult> = {}
): ProbeResult {
  return { outcome, host, checkedAt: Date.now(), ...extras };
}

function isAllowedHttpUrl(value: URL): boolean {
  return (value.protocol === "http:" || value.protocol === "https:") &&
    !value.username && !value.password;
}

async function probeOne(
  item: NormalizedStream,
  originalHost: string,
  signal: AbortSignal
): Promise<ProbeResult> {
  const originalUrl = item.stream.url;
  if (!originalUrl || signal.aborted) {
    return makeResult("UNKNOWN", originalHost, { reason: "Aborted or missing URL" });
  }

  const controller = new AbortController();
  const abortGlobal = () => controller.abort("Global request aborted");
  signal.addEventListener("abort", abortGlobal, { once: true });
  const timeout = setTimeout(() => controller.abort("Probe timeout"), PROBE_TIMEOUT_MS);
  const started = Date.now();
  let response: Response | undefined;

  try {
    let currentUrl = new URL(originalUrl);
    if (!isAllowedHttpUrl(currentUrl)) {
      return makeResult("UNKNOWN", originalHost, { reason: "Unsupported URL scheme" });
    }

    const headers = requestHeaders(item);

    for (let hop = 0; hop <= MAX_REDIRECT_HOPS; hop += 1) {
      response = await fetch(currentUrl.toString(), {
        method: "GET",
        headers,
        redirect: "manual",
        signal: controller.signal
      });

      const status = response.status;
      const ttfbMs = Date.now() - started;
      const contentType = (response.headers.get("content-type") ?? "").toLowerCase();

      if ([403, 404, 410].includes(status) || status >= 500) {
        return makeResult("FAIL", originalHost, {
          status, ttfbMs, reason: `HTTP ${status}`
        });
      }

      if ([301, 302, 303, 307, 308].includes(status)) {
        const location = response.headers.get("location");
        await response.body?.cancel().catch(() => {});
        response = undefined;

        if (!location || hop === MAX_REDIRECT_HOPS) {
          return makeResult("UNKNOWN", originalHost, {
            status, ttfbMs, reason: "Redirect limit or missing Location"
          });
        }

        let nextUrl: URL;
        try {
          nextUrl = new URL(location, currentUrl);
        } catch {
          return makeResult("UNKNOWN", originalHost, {
            status, ttfbMs, reason: "Invalid redirect Location"
          });
        }

        if (!isAllowedHttpUrl(nextUrl)) {
          return makeResult("UNKNOWN", originalHost, {
            status, ttfbMs, reason: "Redirect to disallowed URL scheme"
          });
        }

        if (nextUrl.hostname !== currentUrl.hostname) {
          headers.delete("authorization");
          headers.delete("cookie");
          headers.delete("proxy-authorization");
        }

        currentUrl = nextUrl;
        continue;
      }

      if (contentType.includes("text/html") || contentType.includes("text/plain")) {
        return makeResult("FAIL", originalHost, {
          status, ttfbMs, reason: "Text error response"
        });
      }

      if (contentType.includes("application/json")) {
        return makeResult("UNKNOWN", originalHost, {
          status, ttfbMs, reason: "JSON response is not a media stream"
        });
      }

      if (status !== 206 && status !== 200) {
        return makeResult("UNKNOWN", originalHost, {
          status, ttfbMs, reason: `Inconclusive HTTP ${status}`
        });
      }

      if (
        !contentType ||
        !(contentType.startsWith("video/") ||
          contentType.startsWith("audio/") ||
          contentType.includes("application/octet-stream"))
      ) {
        return makeResult("UNKNOWN", originalHost, {
          status, ttfbMs, reason: "Unrecognized media Content-Type"
        });
      }

      if (!response.body) {
        return makeResult("UNKNOWN", originalHost, {
          status, ttfbMs, reason: "Empty response body"
        });
      }

      const reader = response.body.getReader();
      let hasChunk = false;
      try {
        const first = await reader.read();
        hasChunk = !first.done && Boolean(first.value?.byteLength);
      } finally {
        reader.releaseLock();
      }

      await response.body?.cancel().catch(() => {});
      response = undefined;

      if (!hasChunk) {
        return makeResult("UNKNOWN", originalHost, {
          status, ttfbMs, reason: "Empty first media chunk"
        });
      }

      return makeResult("PASS", originalHost, { status, ttfbMs });
    }

    return makeResult("UNKNOWN", originalHost, { reason: "Redirect limit reached" });
  } catch (error) {
    return makeResult("UNKNOWN", originalHost, {
      reason: controller.signal.aborted
        ? "Probe timeout or global abort"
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
  const checkedHosts = new Map<string, boolean>();
  const now = Date.now();

  for (let index = 0; index < items.length; index += 1) {
    const item = items[index]!;
    if (
      item.probePolicy !== "probe" ||
      item.sourceKind === "p2p" ||
      item.stream.infoHash
    ) continue;

    const host = hostnameOf(item);
    if (!host) {
      results.set(index, makeResult("UNKNOWN", "", { reason: "Invalid HTTP URL" }));
      continue;
    }

    const previousHostState = checkedHosts.get(host);
    if (previousHostState !== undefined) {
      results.set(index, previousHostState
        ? makeResult("FAIL", host, { reason: "Host is in cooldown" })
        : makeResult("UNKNOWN", host, { reason: "Host already selected for request probe" }));
      continue;
    }

    if (checkedHosts.size >= MAX_PROBES_PER_REQUEST) {
      results.set(index, makeResult("UNKNOWN", host, {
        reason: "Per-request host health lookup limit reached"
      }));
      continue;
    }

    const health = await getHostHealth(env, host);
    const cooling = health.cooldownUntil > now;
    checkedHosts.set(host, cooling);
    if (cooling) {
      results.set(index, makeResult("FAIL", host, {
        reason: "Host is in cooldown"
      }));
      continue;
    }

    candidates.push({ item, index, host });
  }

  const selected = candidates.slice(0, MAX_PROBES_PER_REQUEST);
  for (const candidate of candidates.slice(MAX_PROBES_PER_REQUEST)) {
    results.set(candidate.index, makeResult("UNKNOWN", candidate.host, {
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
          probe: makeResult("UNKNOWN", candidate.host, { reason: "Global abort" })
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