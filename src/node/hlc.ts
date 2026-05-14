// Hybrid logical clock: timestamps are wallMs * 1024 + counter. now() never repeats or goes back on a
// node, and observe() moves the clock past any timestamp seen from elsewhere. skewMs shifts the wall
// clock to test what clock skew does (it is a drill knob, not a feature).
export class Hlc {
  private last = 0;
  skewMs: number;

  constructor(skewMs = 0) {
    this.skewMs = skewMs;
  }

  now(): number {
    const wall = Math.floor(Date.now() + this.skewMs) * 1024;
    this.last = Math.max(this.last + 1, wall);
    return this.last;
  }

  observe(ts: number): void {
    if (ts > this.last) this.last = ts;
  }

  /** A timestamp later than both the clock and `after` (atomic-mode writes). */
  after(ts: number): number {
    this.observe(ts);
    return this.now();
  }
}
