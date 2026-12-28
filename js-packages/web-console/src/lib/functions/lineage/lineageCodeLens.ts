import { FELDERA_SQL_LANGUAGE_ID } from 'common-ui'
import * as monaco from 'monaco-editor'
import { definedRelations } from 'profiler-layout'

const COMMAND = 'feldera.viewLineage'

/** Puts a "View lineage" link above each table and view of one SQL file. */
export const registerLineageCodeLens = (path: string, onview: (name: string) => void) => {
  const uri = monaco.Uri.file(path).toString()
  const command = monaco.editor.registerCommand(COMMAND, (_accessor, name: string) => onview(name))
  const provider = monaco.languages.registerCodeLensProvider(FELDERA_SQL_LANGUAGE_ID, {
    provideCodeLenses: (model) => ({
      lenses:
        model.uri.toString() === uri
          ? definedRelations(model.getValue()).map(({ name, line }) => ({
              range: new monaco.Range(line, 1, line, 1),
              command: { id: COMMAND, title: 'View lineage', arguments: [name] }
            }))
          : [],
      dispose: () => {}
    })
  })
  return () => {
    provider.dispose()
    command.dispose()
  }
}
