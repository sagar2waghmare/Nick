# Stream Optimizer Add-on

A TypeScript + Hono Stremio/Nuvio stream aggregator for Cloudflare Workers. It fans out to configured add-ons, preserves original stream URLs and playback headers, deduplicates results, performs bounded direct-HTTP health probes, and ranks eligible direct and P2P results. It never proxies or relays video bytes.

## Requirements

- Node.js 20+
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

Use actual upstream manifest URLs and assign the policy appropriate to the source. The default configuration includes Nuvio GDrive only.

Optional `EXCLUDE_KEYWORDS` is a comma-separated list of terms to exclude from stream names and metadata, for example `cam,ts,hdcam,telesync`.

## Ranking (Phase 4)

The eligibility stage rejects malformed stream locators, confirmed failed probes, and configured excluded keywords. Unknown probe outcomes and streams without optional size, bitrate, or seeder metadata remain eligible.

Eligible direct HTTP streams are scored on host reliability, probe status/TTFB, media fit, and URL/header readiness. P2P streams are scored on seeder availability, resolution/codec fit, and metadata completeness. Results are merged deterministically: trusted or probe-passing direct streams, unknown direct streams, P2P streams, then cooldown/degraded fallbacks. Badges report observed facts only; they do not promise playback speed or buffering performance.

The health store uses per-host KV records, a 15-minute cooldown after three consecutive failures, and a ten-minute write throttle with cooldown-transition exceptions.

## Deploy

After replacing the KV namespace ID:

```bash
npm run typecheck
npm run deploy
```

The Worker returns original upstream stream URLs and playback headers. It never relays media content. Phase 5 is not implemented.