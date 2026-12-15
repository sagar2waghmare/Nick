/** One monotonic wall-clock budget shared by upstream fan-out and downstream probes. */
export class AdaptiveRequestBudget {
  readonly deadlineAt: number;
  constructor(
    readonly startedAt: number,
    readonly totalMs: number,
    readonly upstreamSoftCapMs: number,
    readonly reservedProbeMs: number
  ) { this.deadlineAt = startedAt + totalMs; }

  remainingMs(now = Date.now()): number { return Math.max(0, this.deadlineAt - now); }

  upstreamTimeoutMs(now = Date.now()): number {
    return Math.min(this.upstreamSoftCapMs, Math.max(0, this.remainingMs(now) - this.reservedProbeMs));
  }

  canProbe(minimumMs = 900, now = Date.now()): boolean { return this.remainingMs(now) >= minimumMs; }
}
