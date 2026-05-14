// Request counters and latency percentiles over a sliding window of recent samples.
export class LatencyWindow {
  private buf: Float64Array;
  private n = 0;
  count = 0;
  errors = 0;

  constructor(size = 4096) {
    this.buf = new Float64Array(size);
  }

  add(ms: number): void {
    this.buf[this.n++ % this.buf.length] = ms;
    this.count++;
  }

  percentiles(): { p50: number; p99: number; samples: number } {
    const k = Math.min(this.n, this.buf.length);
    if (k === 0) return { p50: 0, p99: 0, samples: 0 };
    const a = Array.from(this.buf.subarray(0, k)).sort((x, y) => x - y);
    const q = (p: number) => a[Math.min(k - 1, Math.floor(p * k))];
    return { p50: round(q(0.5)), p99: round(q(0.99)), samples: k };
  }
}

const round = (x: number) => Math.round(x * 1000) / 1000;
