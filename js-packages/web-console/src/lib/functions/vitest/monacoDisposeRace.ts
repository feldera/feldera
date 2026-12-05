type UnhandledError = { name?: string; message?: string; stack?: string }

const isCanceledHighlight = (error: UnhandledError) =>
  error.name === 'Canceled' && error.message === 'Canceled'

// Monaco reports this error in one of two forms. A rejection has the original
// message and stack. An error that Monaco throws from a timer has the original
// stack appended to the message.
const isCompletionOnDisposedModel = (error: UnhandledError) =>
  !!error.message?.startsWith('TextModelPart is disposed!') &&
  `${error.message}\n${error.stack}`.includes('lspLanguageFeatures')

// A Monaco editor that a test disposes soon after typing leaves async work
// that fails with errors that Monaco does not handle. The word highlighter
// rejects with `Canceled`. The JSON completion reads the disposed model.
export const isMonacoDisposeRace = (error: UnhandledError) =>
  isCanceledHighlight(error) || isCompletionOnDisposedModel(error)
