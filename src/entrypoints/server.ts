import { serve } from "@hono/node-server";
import { resolve } from "node:path";
import app from "../http/app.ts";
import { JsonTtlStore } from "../infra/persistentStore.ts";
import { stripPublicBasePath } from "../http/middleware/basePath.ts";
import { createServerEnv } from "./serverEnv.ts";
import { installKeepAlivePool } from "../infra/keepAlive.ts";

installKeepAlivePool();

const host = process.env.IP || process.env.HOST || "::";
const port = Number(process.env.PORT || 8100);
if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error("Invalid PORT environment variable");

const dataDirectory = resolve(process.env.DATA_DIR || resolve(process.cwd(), "data"));
const store = new JsonTtlStore(resolve(dataDirectory, "cache.json"));
const env = createServerEnv(process.env, store);

if (!env.RESOLVE_HMAC_SECRET || env.RESOLVE_HMAC_SECRET.length < 32) {
  throw new Error("RESOLVE_HMAC_SECRET must be set to at least 32 characters in .env");
}
if (!env.PUBLIC_BASE_URL) console.warn("[startup] PUBLIC_BASE_URL is not set; signed landing-page URLs will not be generated.");

const server = serve({
  fetch: request => app.fetch(stripPublicBasePath(request, env.PUBLIC_BASE_URL), env),
  hostname: host,
  port
}, info => {
  console.log("[startup] " + env.ADDON_NAME + " listening on " + info.address + ":" + info.port);
  console.log("[startup] data directory: " + dataDirectory);
});

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.on(signal, () => {
    console.log("[shutdown] received " + signal);
    server.close(error => {
      if (error) {
        console.error("[shutdown] server close failed:", error);
        process.exitCode = 1;
      }
      void store.flush().catch(error => {
        console.error("[shutdown] cache flush failed:", error instanceof Error ? error.message : error);
        process.exitCode = 1;
      });
    });
  });
}
