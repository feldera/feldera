// Waits for turns of the event loop. The browser fixes the order of these turns, so a slow machine
// delays a test that uses them, but does not change its result.

/** Waits for the next task. The promise callbacks that are ready, and the timers without a delay
 *  that the test already started, run before it. */
export const nextTask = () => new Promise<void>((resolve) => setTimeout(resolve))

/** Waits for `count` animation frames. */
export const nextFrames = async (count: number) => {
  for (let frame = 0; frame < count; frame++) {
    await new Promise((resolve) => requestAnimationFrame(resolve))
  }
}
