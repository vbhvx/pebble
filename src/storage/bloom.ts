// Bloom filter with double hashing (Kirsch-Mitzenmacher): bit_i = h1 + i*h2 mod m.
import { murmur3 } from '../ring/murmur3.ts';

export class Bloom {
  readonly bits: Uint8Array;
  readonly k: number;
  constructor(bits: Uint8Array, k: number) {
    this.bits = bits;
    this.k = k;
  }

  static create(n: number, bitsPerKey = 10): Bloom {
    const m = Math.max(64, n * bitsPerKey);
    const k = Math.max(1, Math.min(30, Math.round(bitsPerKey * 0.69)));
    return new Bloom(new Uint8Array(Math.ceil(m / 8)), k);
  }

  private positions(key: string, fn: (bit: number) => boolean | void): boolean {
    const m = this.bits.length * 8;
    const h1 = murmur3(key, 0x9747b28c);
    const h2 = murmur3(key, 0x5bd1e995) | 1;
    for (let i = 0; i < this.k; i++) {
      const bit = (h1 + Math.imul(i, h2)) >>> 0;
      if (fn(bit % m) === false) return false;
    }
    return true;
  }

  add(key: string): void {
    this.positions(key, (b) => {
      this.bits[b >>> 3] |= 1 << (b & 7);
    });
  }

  mayContain(key: string): boolean {
    return this.positions(key, (b) => (this.bits[b >>> 3] & (1 << (b & 7))) !== 0);
  }
}
