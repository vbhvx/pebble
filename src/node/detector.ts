// Failure detector: ping every peer every pingMs. A peer is down when it has not answered for
// downAfterMs (or refused the connection); it is up again on its next answer.
export interface PeerHealth {
  up: boolean;
  lastOk: number;
  lastError: string | null;
  epoch?: number;
  phase?: string;
}

export class FailureDetector {
  private health = new Map<string, PeerHealth>();
  private timer: NodeJS.Timeout | null = null;
  private inflight = new Set<string>();
  readonly pingMs: number;
  readonly downAfterMs: number;
  private ping: (id: string, timeoutMs: number) => Promise<{ epoch?: number; phase?: string }>;
  private peers: () => string[];
  onUp: (id: string) => void = () => {};
  onDown: (id: string) => void = () => {};

  constructor(peers: () => string[], ping: (id: string, timeoutMs: number) => Promise<{ epoch?: number; phase?: string }>, pingMs = 250, downAfterMs = 1000) {
    this.peers = peers;
    this.ping = ping;
    this.pingMs = pingMs;
    this.downAfterMs = downAfterMs;
  }

  start(): void {
    this.tick();
    this.timer = setInterval(() => this.tick(), this.pingMs);
    this.timer.unref();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
  }

  private get(id: string): PeerHealth {
    let h = this.health.get(id);
    if (!h) {
      // Optimistic at start: a peer is up until it fails to answer, so a booting cluster can serve.
      h = { up: true, lastOk: Date.now(), lastError: null };
      this.health.set(id, h);
    }
    return h;
  }

  isUp(id: string): boolean {
    return this.get(id).up;
  }

  snapshot(): Record<string, PeerHealth> {
    return Object.fromEntries(this.peers().map((id) => [id, { ...this.get(id) }]));
  }

  private tick(): void {
    const now = Date.now();
    for (const id of this.peers()) {
      const h = this.get(id);
      if (h.up && now - h.lastOk > this.downAfterMs) this.mark(id, false, h.lastError ?? 'no answer');
      if (this.inflight.has(id)) continue;
      this.inflight.add(id);
      this.ping(id, this.downAfterMs).then(
        (info) => {
          this.inflight.delete(id);
          h.lastOk = Date.now();
          h.lastError = null;
          h.epoch = info.epoch;
          h.phase = info.phase;
          if (!h.up) this.mark(id, true, null);
        },
        (e: Error & { code?: string }) => {
          this.inflight.delete(id);
          h.lastError = e.message;
          // A refused connection is definite; a timeout waits for downAfterMs.
          if (h.up && e.code === 'CONNECTION') this.mark(id, false, e.message);
        },
      );
    }
  }

  private mark(id: string, up: boolean, err: string | null): void {
    const h = this.get(id);
    h.up = up;
    h.lastError = err;
    if (up) this.onUp(id);
    else this.onDown(id);
  }
}
