/** Runtime budgets shared by the Worker and Node.js entrypoints. */
export const GLOBAL_DEADLINE_MS = 4500;
export const UPSTREAM_TIMEOUT_MS = 4000;
export const PROBE_TIMEOUT_MS = 2500;
export const MAX_CONCURRENT_FETCHES = 4;
export const MAX_CONCURRENT_PROBES = 6;
export const MAX_PROBES_PER_REQUEST = 6;

export const INITIAL_PROBE_RANGE_BYTES = 128 * 1024;
export const SECONDARY_PROBE_RANGE_BYTES = 64 * 1024;
export const SECONDARY_PROBE_OFFSET = 0.4;
export const SECONDARY_PROBE_TIMEOUT_MS = 1_400;
