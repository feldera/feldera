declare module 'virtual:felderaApiJsonSchemas.json' {
  // eslint-disable-next-line
  const module: {
    readonly uri: string
    readonly fileMatch?: string[]
    readonly schema?: any
  }[]
  export default module
}

declare module 'virtual:feldera-triage-plugins' {
  import type { ZipItem } from 'but-unzip'
  import type { TriagePlugin, DecodedBundle } from 'triage-types'
  export { TriageResults } from 'triage-types'
  export function createBundle(files: ZipItem[]): Promise<DecodedBundle>
  const plugins: TriagePlugin[]
  export default plugins
}

// The line diff of the Monaco diff editor. Monaco does not export it in its public API.
declare module 'monaco-editor/esm/vs/editor/common/diff/linesDiffComputers.js' {
  type LineRange = { startLineNumber: number; endLineNumberExclusive: number }
  export const linesDiffComputers: {
    getDefault(): {
      computeDiff(
        originalLines: string[],
        modifiedLines: string[],
        options: {
          ignoreTrimWhitespace: boolean
          maxComputationTimeMs: number
          computeMoves: boolean
          extendToSubwords?: boolean
        }
      ): { changes: { original: LineRange; modified: LineRange }[]; hitTimeout: boolean }
    }
  }
}
