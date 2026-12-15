/** Runtime budgets shared by the Worker and Node.js entrypoints. */
export const GLOBAL_DEADLINE_MS = 5500;
export const UPSTREAM_TIMEOUT_MS = 2200;
export const MAX_UPSTREAM_TIMEOUT_MS = 4000;
export const MINIMUM_PROBE_BUDGET_MS = 1800;
export const PROBE_TIMEOUT_MS = 2500;
export const MAX_CONCURRENT_FETCHES = 8;
export const MAX_CONCURRENT_PROBES = 6;
export const MAX_PROBES_PER_REQUEST = 6;

export const INITIAL_PROBE_RANGE_BYTES = 256 * 1024;
export const INITIAL_SAMPLE_TIME_CAP_MS = 900;
export const SECONDARY_PROBE_RANGE_BYTES = 64 * 1024;
export const SECONDARY_PROBE_OFFSET = 0.4;
export const SECONDARY_PROBE_TIMEOUT_MS = 1_400;
