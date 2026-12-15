# Stream Optimizer Add-on (v0.5.1)

A TypeScript + Hono Stremio/Nuvio stream aggregator for Cloudflare Workers and standalone Node.js. It fans out to configured add-ons, preserves original stream URLs and playback headers, deduplicates results, performs bounded direct-HTTP health probes, and ranks eligible direct and P2P results. The primary optimizer never relays video bytes; an optional separately deployed edge Worker can stream configured PixelDrain traffic without buffering.

## Requirements

- Node.js 24 for the standalone Alwaysdata service
- A Cloudflare account with Workers and KV access
- Wrangler CLI (installed through the project dependencies)

## Configure KV

Create the namespace:

```bash
npx wrangler kv namespace create HOST_HEALTH
```

Copy the returned namespace ID into `wrangler.jsonc`, replacing `REPLACE_WITH_KV_NAMESPACE_ID`.

The local KV preview uses Wrangler's local persistence. No remote namespace ID is needed for local-only testing once the configuration parses.

## Install and run locally

```bash
npm install
npm run typecheck
npm run dev
```

Wrangler normally serves the Worker at `http://localhost:8787`.

Try:

```bash
curl -i http://localhost:8787/
curl -i http://localhost:8787/manifest.json
curl -i http://localhost:8787/stream/movie/tt1254207.json
```

## Configure upstreams

Edit `UPSTREAMS_JSON` in `wrangler.jsonc`. Each source has an `id`, `name`, `baseUrl`, `kind`, `probePolicy`, and `enabled` field.

- `trustedDirect`: verified direct streams; skips probing and receives a trusted diagnostic.
- `probe`: direct HTTP streams eligible for bounded Range checks (maximum three unique hosts per request).
- `skip`: sources that must not be HTTP-probed, including P2P or expiring/IP-bound links.

Use actual upstream manifest URLs and assign the policy appropriate to the source. The checked-in Worker configuration defines the configured HdHub and Torrentio sources.

Optional `EXCLUDE_KEYWORDS` is a comma-separated list of terms to exclude from stream names and metadata, for example `cam,ts,hdcam,telesync`.

Release eligibility hard-blocks CAM/HDCAM, TS/HDTS/TELESYNC, TC, SCR/DVDSCR, PreDVD, R5, HDRip (including punctuation variants), and unsupported rip/TV-source families. Direct streams may be accepted when the provider omits a release-source tag, provided no blocked source label is present; OTT labels such as WEB, AMZN, NF, DSNP, and similar are accepted. Untagged P2P releases remain provenance-gated.

## Ranking (v0.5.1 Phase 3)

The eligibility stage rejects malformed stream locators, confirmed failed probes, and configured excluded keywords. Unknown probe outcomes and streams without optional size, bitrate, or seeder metadata remain eligible.

Direct streams receive a deterministic 0–100 composite score: live measured throughput, confidence and bitrate headroom (40%); persisted host and provider EWMA speed/reliability (25%); true first-byte latency, falling back to persisted TTFB (20%); and HTTP range plus route health (15%). Codec, language and resolution are bounded tie-breakers only among smooth streams, so a fast playable 1080p result is not displaced by a slow 4K release. Ordering is fastest healthy Direct first, then unprobed Direct and strong P2P, then risky/range-degraded Direct and weak P2P. `MAX_PER_PROVIDER_QUALITY` is enforced after ranking. Torrentio remains an optional P2P upstream configured through `UPSTREAMS_JSON`.

Nuvio/Stremio cards use deterministic 1–5 stars: five stars require smooth headroom and HTTP 206; four require smooth/playable headroom and range support; three is the ceiling for P2P; HTTP 200-only/no-seek results are capped at two; risky or degraded results are capped at one or two. The card name is compact quality plus stars (for example `⚡ 1080p • ★★★★★` or `P2P 1080p • ★★★☆☆`). Descriptions are exactly three lines: measured Mbps/first-byte latency/headroom (or P2P seeders), provider/route/mirror count, and codec/language/file size. Ratings are comparative preflight signals, not guarantees of sustained playback speed.

The health store uses per-host KV records, EWMA TTFB/speed, a three-minute cooldown after three consecutive failures, and a ten-minute write throttle with cooldown-transition exceptions. `/health` exposes only masked host labels and aggregate health measurements.

## Deploy

After replacing the KV namespace ID:

```bash
npm run typecheck
npm run deploy
```

The Cloudflare Worker remains a rollback fallback. The standalone Node.js service adds a signed HubCloud-to-R2 redirect resolver and local persistent caching; it never relays media bytes.

## Edge range proxy

The separately deployed `stream-edge-proxy` Worker streams upstream response bodies without buffering, forwards GET/HEAD range headers, and only proxies HTTPS targets on its explicit hostname allowlist. The primary Stream Optimizer Worker never relays video bytes; proxy wrapping is applied only to the final playback URL after origin probing and ranking. Requests require an expiring HMAC-SHA256 token signed with EDGE_PROXY_SECRET. Configure EDGE_PROXY_URL, EDGE_PROXY_SECRET, EDGE_PROXY_HOSTS and EDGE_PROXY_MODE=cloudflare in the Node service to enable it; the default host scope is pixeldrain.dev. The Worker secret is set separately with Wrangler and is never stored in the repository.

Deploy from the repository root after Wrangler is authenticated:
- npx wrangler secret put EDGE_PROXY_SECRET --config edge-proxy/wrangler.jsonc
- npx wrangler deploy --config edge-proxy/wrangler.jsonc

## Architecture

- src/config/: typed environment contract and shared runtime budgets.
- src/domain/: stream types, normalization, deduplication, ranking and presentation.
- src/services/: upstream probing, host health, HubCloud resolution, mirror failover and edge-proxy policy.
- src/infra/: Node keep-alive pool, bounded concurrency and persistent cache adapter.
- src/http/: shared Hono application and reverse-proxy base-path middleware.
- src/entrypoints/: Node.js 24 server bootstrap.
- tests/integration/: end-to-end behavior and service contract tests.

The Worker compatibility entry remains src/index.ts in Wrangler; it re-exports the shared Hono app. The Alwaysdata service uses the separate Node entrypoint.

## Standalone Node.js (Alwaysdata)

Version 0.5.1 keeps mirror failover sets in the persistent JSON TTL store so signed `/play/:id` links survive process restarts. JSON cache writes are coalesced with a 200 ms flush window and flushed during graceful shutdown. Provider requests fan out concurrently under a 4.5-second global deadline with a 2.2-second soft upstream cap and persisted provider circuit breakers (three consecutive failures open a four-minute cooldown; one half-open recovery probe is allowed). Direct media probes request 256 KiB, measure response-header and first-body-byte latency, sample multiple chunks for up to 900 ms, cancel immediately at the sample cap, and use a strict 64 KiB secondary range at 40% when valid range metadata is available. HubCloud resolution is capped at 5 seconds, four pages, depth two, and three parallel media checks. Bitrate-versus-probe-speed buffer scoring (120-minute movie / 45-minute episode defaults when runtime metadata is absent), a secondary 64 KiB Range probe near 40% of known file size, and a shared Node 24 `undici` keep-alive Agent. The probe uses the slower sample for scoring; unknown file sizes skip the second probe and buffer adjustment.

When `ENABLE_MIRROR_FAILOVER=true`, same-release Direct mirrors are kept as ordered backups behind short-lived signed `/play/:id` URLs. The redirector tests each mirror with a bounded Range request and issues a 302 to the first usable target. Mirror targets, expiry, last-use time and per-mirror failure timestamps are persisted under a short-lived namespaced cache key; signed URLs contain only the opaque set ID, expiry and HMAC. These values are never written to logs.

Optional edge proxying is disabled when `EDGE_PROXY_URL` is empty. To enable a host-scoped URL template, set `EDGE_PROXY_URL` to a URL containing `{url}` (and optionally `{mode}`), `EDGE_PROXY_HOSTS` to comma-separated exact hostnames or suffixes, and `EDGE_PROXY_MODE` to `cloudflare`, `mediaflow`, or `stremthru`. The target URL is percent-encoded into the template.

The same Hono application and filtering/ranking engine can run on Node.js without Cloudflare Worker bindings.

- Node entry point: src/entrypoints/server.ts (production bundle: dist/server.js)
- Worker compatibility entry: src/index.ts (configured by wrangler.jsonc; re-exports the shared HTTP app)
- Listen address: process.env.IP || process.env.HOST || "::"
- Listen port: Number(process.env.PORT || 8100)
- Persistent JSON TTL cache: data/cache.json (atomic writes; no KV dependency)
- Health endpoint: /health
- Stremio manifest: /manifest.json
- Stream endpoint: /stream/:type/:id.json
- Signed direct resolver: /resolve?u=...&sig=...
- Signed mirror failover redirector: /play/:id

Build and run: npm ci, npm run check, then node --env-file=.env dist/server.js.

Create .env from .env.example, generate a unique RESOLVE_HMAC_SECRET, and set PUBLIC_BASE_URL to the public HTTPS site URL. Alwaysdata's Node.js site should run Node 24 with command node --env-file=.env dist/server.js and working directory /home/nick20k/apps/stream-optimizer. Alwaysdata injects the site-specific IP and PORT; do not hard-code a site port.

The signed resolver follows HubCloud's landing page to its first-party link-generator endpoint, extracts a signed R2 object URL, validates it with a one-byte HTTP Range request, and responds with an HTTP redirect. It never relays media bytes. Direct R2 object links and PixelDrain media links remain client-playback URLs.

UPSTREAMS_JSON remains the source registry. The included production configuration uses the HdHub Stremio source (which currently returns direct PixelDrain/R2 links for HDHub4u/4KHDHub releases) and Torrentio. Additional Stremio stream providers can be added as HTTPS manifest sources without changing the shared ranker. A dedicated UHDMovies scraper is not included in this first port; Sootio's HTTP-provider modules were reviewed but not embedded because they are coupled to the wider Sootio runtime and its dependencies.

## Stream selection and playback health (v0.5.1)

The optimizer accepts only 2160p/4K, 1080p and 720p. It rejects CAM/HDCAM, TS/HDTS, TC, SCR/DVDSCR, PreDVD, R5, HDRip (including punctuation variants), DVDRip, BRRip and other explicit low-grade labels. Release provenance must identify WEB-DL, WEBRip, BluRay, BDRip or Remux; unknown provenance is rejected rather than assumed clean.

Selection keeps up to `MAX_PER_PROVIDER_QUALITY` results per provider and quality tier (default one), up to `MAX_STREAMS` cards. Direct results are ordered ahead of P2P backups. The configured `LANGUAGE_FILTER` is preferred within each tier; other languages fill a tier only when that tier has no preferred-language candidate. Set `LANGUAGE_FILTER=off` to disable language preference filtering. P2P candidates use the configured seeder floor, with a one-seeder fallback only if no candidate reaches the floor.

Direct media URLs (including allowlisted PixelDrain/CDN links) receive an initial 0–256 KiB Range request and, when total size is known, a second 64 KiB Range request near 40% of the file (1,400 ms secondary budget). At most six candidate URLs are probed with concurrency six in bounded batches; distinct files on the same CDN host are probed independently. Header latency, true first-byte latency, multi-chunk throughput and a conservative effective Mbps (the slower of both samples) feed buffer scoring. The initial sample is capped at 900 ms and is cancelled as soon as 256 KiB is read; HTTP 200 range responses are marked non-seekable. Safe stable HTTPS redirects are flattened only for playback, never for the original probe-cache key. Successful probe results are cached for 15 minutes; failures are cached for at most two minutes.

`MAX_STREAMS=6`, `MAX_4K_GB=28`, `MAX_1080P_GB=18`, `MAX_720P_GB=8`, `MAX_4K_BITRATE_MBPS=65`, `MAX_1080P_BITRATE_MBPS=24`, `MAX_720P_BITRATE_MBPS=12` and `PROBE_CACHE_TTL_SECONDS=900` tune the selection. Size and bitrate limits are ranking penalties, not hard exclusions, so a tier is not silently removed when only a large release exists. Set `MAX_STREAMS` lower if your client prefers fewer cards.

The addon redirects clients to direct media/CDN URLs and never proxies video bytes. The HubCloud resolver validates signed CDN targets with a byte-range request and revalidates cached signed URLs before reuse. A third-party CDN can still fail or throttle after the check; no preflight can guarantee zero future playback errors or sustained 4K throughput. Resolver-side upstream failures remain reported as gateway errors rather than being hidden as successful streams.

### v0.5.1 verification

```bash
npm run typecheck
npm test
npm run build
curl -i https://YOUR_HOST/optimizer/health
curl -i https://YOUR_HOST/optimizer/manifest.json
curl -i https://YOUR_HOST/optimizer/stream/movie/tt5074352.json
```

Check that each response contains at most one Direct and one P2P option for each of 4K/1080p/720p, that no low-grade rip labels appear, and that direct cards with probe metadata show HTTP status/TTFB. For playback validation, open a returned Direct URL and test a small byte range; then measure sustained throughput in the actual player. Do not treat bounded preflight ranges as a sustained-speed guarantee.

The bundled HdHub manifest configuration requests all three quality tiers (`2160p,1080p,720p`). If a particular title still has only one Direct tier after v0.5.1, compare the raw HdHub `/stream/movie/<imdb-id>.json` payload with the optimizer's response: if HdHub itself returns only 4K, the missing 1080p/720p links are upstream availability/configuration, not something the aggregator can synthesize. If the raw payload contains the lower tiers, the ranker now retains them independently of the P2P tier cap.


## v0.3.1 resolver and probe fixes

- Empty upstream `proxyHeaders` objects no longer force a stream into `notWebReady`; trusted HDHub R2 `/hub/` and `/hax/` objects and PixelDrain API URLs retain their direct classification.
- Probe admission reserves one slot for each available 2160p, 1080p, and 720p Direct tier before round-robin filling the remaining request budget. Probe cache keys use the `probe:v2:` namespace so v0.3.0 PASS/FAIL entries cannot mask the new checks.
- `application/octet-stream` and `binary/octet-stream` are accepted only with a recognizable media signature or video extension, and text/HTML/JSON payloads are rejected even when returned as HTTP 206.
- HubCloud resolution follows the current gamerxyt generator, accepts signed R2 `/hax/` objects, explores supported FSL/PixelDrain/PixelServer/HubCDN/Cloudflare mirror pages, validates each candidate with a bounded Range read, and fails over until a real media response is verified. Resolver cache keys use `resolve:v2:`.
