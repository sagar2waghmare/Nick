# Stream Optimizer Engineering Rules

## Project architecture
- TypeScript + Hono Stremio/Nuvio stream aggregator running on Cloudflare Workers + Cloudflare KV (`HOST_HEALTH`).

## Hard bans
- The primary Stream Optimizer Worker must never relay video bytes; return the original upstream `url` and playback headers. The optional separately deployed `stream-edge-proxy` Worker is an explicit exception for configured PixelDrain hosts: it streams upstream bytes without buffering and must remain supported.
- NEVER require a paid VPS, Docker, or paid Debrid services.
- NEVER put API keys or secrets in the manifest query string.
- NEVER leave `// TODO` or truncated placeholders in files.

## Cloudflare Workers Free tier limits
- Max 4 simultaneous outgoing fetch connections via a bounded concurrency pool (staying below the 6-connection header limit).
- Hard global request deadline of 4,500 ms (`AbortController`) and per-upstream timeout of 2,800 ms.
- Max 3 direct HTTP probes per request (hard ceiling 4) to stay well within the 50 external subrequests/invocation limit.
- KV write throttling: Free tier allows 1,000 KV writes/day and 1 write/sec per key. Store `updatedAt` and `cooldownUntil` inside the JSON value and write to KV at most once every 10 minutes (`600_000 ms`) per hostname, bypassing the throttle ONLY when entering or exiting cooldown.

## Stremio & Nuvio protocol rules
- Support types `["movie", "series", "anime", "tv"]`.
- Enable `cors({ origin: "*", allowMethods: ["GET", "OPTIONS"] })` from `hono/cors`.
- Match `/stream/:type/:id` and strip a trailing `.json` so URL-encoded episode IDs (`tt12345%3A1%3A1.json`) route cleanly.
- Preserve all unknown upstream stream fields (`[key: string]: unknown`) and `behaviorHints`. If `behaviorHints.proxyHeaders` is present, enforce `behaviorHints.notWebReady = true`.
- Never call `response.body?.cancel()` after `response.json()` fails (the stream is already locked); only cancel unread response bodies when `!response.ok` or after reading the first probe chunk.

## Phase discipline
- Implement only the requested phase, run `npm run typecheck` if dependencies are installed, and stop for review before starting the next phase.
