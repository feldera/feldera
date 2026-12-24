/** Seeded random numbers for property tests (mulberry32). The same seed gives the same sequence. */
export function createRandom(seed: number) {
  let state = seed >>> 0
  const next = () => {
    state = (state + 0x6d2b79f5) >>> 0
    let t = state
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
  return {
    /** In [0, 1). */
    next,
    /** Integer in [min, max]. */
    int: (min: number, max: number) => min + Math.floor(next() * (max - min + 1)),
    /** In [min, max). */
    float: (min: number, max: number) => min + next() * (max - min)
  }
}

export type Random = ReturnType<typeof createRandom>

/** Seeds for the property tests. A failure message shows the seed, so the case can run again. */
export const SEEDS = Array.from({ length: 200 }, (_, i) => i + 1)
