import { describe, expect, it } from 'vitest'
import { isMonacoDisposeRace } from './monacoDisposeRace'

const disposedMessage = 'TextModelPart is disposed!'

const stackThrough = (callerFile: string) =>
  [
    `Error: ${disposedMessage}`,
    '    at TokenizationTextModelPart.assertNotDisposed (monaco-editor/esm/vs/editor/common/model/textModelPart.js:18:19)',
    `    at monaco-editor/esm/vs/${callerFile}:192:30`
  ].join('\n')

const completionStack = stackThrough('language/common/lspLanguageFeatures.js')

/** Builds the error that `unexpectedErrorHandler` in monaco-editor/esm/vs/base/common/errors.js throws. */
const rethrownFromTimer = (original: { message: string; stack: string }) => {
  const message = original.message + '\n\n' + original.stack
  return {
    name: 'Error',
    message,
    stack: `Error: ${message}\n    at monaco-editor/esm/vs/base/common/errors.js:15:27`
  }
}

describe('isMonacoDisposeRace', () => {
  it('matches the completion on a disposed model as an unhandled rejection', () => {
    const rejection = { name: 'Error', message: disposedMessage, stack: completionStack }
    expect(isMonacoDisposeRace(rejection)).toBe(true)
  })

  it('matches the completion on a disposed model thrown again from a timer', () => {
    const rethrown = rethrownFromTimer({ message: disposedMessage, stack: completionStack })
    expect(isMonacoDisposeRace(rethrown)).toBe(true)
  })

  it('matches the canceled word highlight', () => {
    expect(isMonacoDisposeRace({ name: 'Canceled', message: 'Canceled' })).toBe(true)
  })

  it('does not match a disposed model that another caller reads', () => {
    const otherStack = stackThrough('editor/contrib/hover/browser/hover.js')
    expect(isMonacoDisposeRace({ message: disposedMessage, stack: otherStack })).toBe(false)
    expect(
      isMonacoDisposeRace(rethrownFromTimer({ message: disposedMessage, stack: otherStack }))
    ).toBe(false)
  })

  it('does not match an unrelated error from the completion code', () => {
    const unrelated = { name: 'TypeError', message: 'x is undefined', stack: completionStack }
    expect(isMonacoDisposeRace(unrelated)).toBe(false)
  })

  it('does not match an error with the name Canceled and another message', () => {
    expect(isMonacoDisposeRace({ name: 'Canceled', message: 'save failed' })).toBe(false)
  })

  it('does not match an error without a message and a stack', () => {
    expect(isMonacoDisposeRace({})).toBe(false)
  })
})
