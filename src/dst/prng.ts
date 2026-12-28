import { createHash } from "node:crypto";
import { canonicalJson } from "../effects/gateway.ts";

/**
 * Deterministic xoshiro128** seeded PRNG for Deterministic Simulation Testing
 * (FoundationDB / TigerBeetle style).
 *
 * Zero dependency on `Math.random()` or wall-clock time -> 100% bit-for-bit reproducible by seed.
 */
export class SeededPrng {
  private s0: number;
  private s1: number;
  private s2: number;
  private s3: number;

  constructor(readonly seed: number) {
    // SplitMix32 seeding so even adjacent seeds (1, 2, 3...) diverge cleanly
    let z = (seed >>> 0) || 0x9e3779b9;
    const nextMix = (): number => {
      z = (z + 0x9e3779b9) >>> 0;
      let t = z ^ (z >>> 16);
      t = Math.imul(t, 0x85ebca6b) >>> 0;
      t = t ^ (t >>> 13);
      t = Math.imul(t, 0xc2b2ae35) >>> 0;
      return (t ^ (t >>> 16)) >>> 0;
    };
    this.s0 = nextMix();
    this.s1 = nextMix();
    this.s2 = nextMix();
    this.s3 = nextMix();
  }

  nextUint32(): number {
    const rotl = (x: number, k: number): number => ((x << k) | (x >>> (32 - k))) >>> 0;
    const result = Math.imul(rotl(Math.imul(this.s1, 5) >>> 0, 7), 9) >>> 0;
    const t = (this.s1 << 9) >>> 0;
    this.s2 = (this.s2 ^ this.s0) >>> 0;
    this.s3 = (this.s3 ^ this.s1) >>> 0;
    this.s1 = (this.s1 ^ this.s2) >>> 0;
    this.s0 = (this.s0 ^ this.s3) >>> 0;
    this.s2 = (this.s2 ^ t) >>> 0;
    this.s3 = rotl(this.s3, 11);
    return result;
  }

  nextFloat(): number {
    return this.nextUint32() / 4294967296;
  }

  chance(probability: number): boolean {
    return this.nextFloat() < probability;
  }

  intBetween(minInclusive: number, maxInclusive: number): number {
    if (maxInclusive <= minInclusive) return minInclusive;
    const span = maxInclusive - minInclusive + 1;
    return minInclusive + (this.nextUint32() % span);
  }

  pick<T>(items: readonly T[]): T {
    if (items.length === 0) throw new Error("SeededPrng.pick called on empty array");
    return items[this.nextUint32() % items.length]!;
  }
}

export function computeSimulationHash(snapshot: unknown): string {
  return createHash("sha256").update(canonicalJson(snapshot)).digest("hex");
}
