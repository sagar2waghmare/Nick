# Stream Optimizer Add-on

A TypeScript + Hono Stremio/Nuvio stream aggregator for Cloudflare Workers. It fans out to configured add-ons, preserves original stream URLs and playback headers, deduplicates results, and performs a small number of bounded direct-HTTP health probes. It does not proxy video bytes.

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

- `trustedDirect`: verified direct streams; skips probing.
- `probe`: direct HTTP streams eligible for bounded Range checks.
- `skip`: sources that must not be HTTP-probed, including P2P or expiring/IP-bound links.

Use actual upstream manifest URLs and assign the policy appropriate to the source. The default configuration includes Nuvio GDrive only.

## Deploy

After replacing the KV namespace ID:

```bash
npm run typecheck
npm run deploy
```

The Worker returns original upstream stream URLs. It never relays media content. Phase 4 scoring is intentionally not included.
