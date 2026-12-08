// Setup file of the browser tests in `vitest.config.ts`.
//
// Monaco components such as `WordHighlighter` cancel queued async work by rejecting a
// `Canceled` promise when disposed. The rejection is harmless, but it is an unhandled
// rejection during test teardown and fails the run. Ignore only rejections with this name.

const isMonacoCanceled = (reason: unknown): boolean =>
  reason instanceof Error && reason.name === 'Canceled'

window.addEventListener('unhandledrejection', (event) => {
  if (isMonacoCanceled(event.reason)) {
    event.preventDefault()
  }
})
