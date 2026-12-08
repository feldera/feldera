import * as monaco from 'monaco-editor'
import {
  FELDERA_SQL_JSON_LANGUAGE_ID,
  felderaSqlJsonLanguageConfiguration,
  felderaSqlJsonMonarch
} from './json'
import {
  FELDERA_SQL_LANGUAGE_ID,
  felderaSqlLanguageConfiguration,
  felderaSqlMonarch
} from './language'
import { felderaMonacoThemes } from './themes'

let isRegistered = false

/**
 * Registers with Monaco the `feldera-sql` language, the tokenizer that colors the JSON inside
 * connector strings, and the `feldera-light` and `feldera-dark` themes. The web console
 * `CodeEditor` and `JSONForm` and the profiler `SourceCodeView` call it. Call it before the first
 * model that uses them. Further calls have no effect.
 */
export function registerFelderaMonaco() {
  if (isRegistered) {
    return
  }
  isRegistered = true

  monaco.languages.register({ id: FELDERA_SQL_JSON_LANGUAGE_ID })
  monaco.languages.setLanguageConfiguration(
    FELDERA_SQL_JSON_LANGUAGE_ID,
    felderaSqlJsonLanguageConfiguration
  )
  monaco.languages.setMonarchTokensProvider(FELDERA_SQL_JSON_LANGUAGE_ID, felderaSqlJsonMonarch)

  monaco.languages.register({ id: FELDERA_SQL_LANGUAGE_ID })
  monaco.languages.setLanguageConfiguration(
    FELDERA_SQL_LANGUAGE_ID,
    felderaSqlLanguageConfiguration
  )
  monaco.languages.setMonarchTokensProvider(FELDERA_SQL_LANGUAGE_ID, felderaSqlMonarch)

  for (const [name, theme] of Object.entries(felderaMonacoThemes())) {
    monaco.editor.defineTheme(name, theme)
  }
}
