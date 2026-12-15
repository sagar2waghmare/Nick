import { Agent, setGlobalDispatcher } from "undici";

let installed = false;

/** One shared Node 24 upstream pool. Cloudflare Worker builds never import this module. */
export function installKeepAlivePool(): void {
  if (installed) return;
  const agent = new Agent({
    connections: 12,
    pipelining: 1,
    keepAliveTimeout: 10_000,
    keepAliveMaxTimeout: 30_000,
    connect: { timeout: 3_000 }
  });
  setGlobalDispatcher(agent);
  installed = true;
}
