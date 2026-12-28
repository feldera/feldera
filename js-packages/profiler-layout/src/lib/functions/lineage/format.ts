/** Decoders of the lineage wire format v1. The format is defined in the module documentation of `crates/ir/src/lineage.rs`. */

import type { Lineage, LineageRelation, RelationKind, SourceSpan } from './types'

export class LineageFormatError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'LineageFormatError'
  }
}

/** The highest major version of the format that this reader understands. */
export const SUPPORTED_MAJOR_VERSION = 1

/** Throws `LineageFormatError` if the reader cannot parse the lineage. A newer minor version is fine. */
export const checkVersion = (lineage: Lineage): void => {
  const version: unknown = lineage.version
  if (!Array.isArray(version) || !Number.isInteger(version[0])) {
    throw new LineageFormatError('This lineage has no version')
  }
  if (version[0] > SUPPORTED_MAJOR_VERSION) {
    throw new LineageFormatError('This lineage needs a newer version of Feldera')
  }
}

/**
 * What an edge means for the value of the downstream column. `D`: the upstream value flows into it.
 * `I`: the upstream value decides which rows exist. `null`: a dependency of unknown type.
 */
export type EdgeKind = { code: string; type: 'D' | 'I' | null }

/** The kind of the edges that have no kind index. */
const DEFAULT_KIND_INDEX = 0

/**
 * Resolves the kind index of an edge through the `kinds` table of the lineage. An absent index is 0.
 * An unknown code gives its type, and an unknown type or a bad index gives a plain dependency.
 */
export const decodeEdgeKind = (kinds: readonly string[], kindIndex?: number): EdgeKind => {
  const code = kinds[kindIndex ?? DEFAULT_KIND_INDEX]
  if (typeof code !== 'string') {
    return { code: '', type: null }
  }
  const type = code.split(':', 1)[0]
  return { code, type: type === 'D' || type === 'I' ? type : null }
}

/** Reads `system` and any unknown relation kind as a view. */
export const decodeRelationKind = (kind: string): RelationKind =>
  kind === 'table' || kind === 'local_view' ? kind : 'view'

const decodeSpan = (wire: unknown, startLine: number, what: string): SourceSpan => {
  const isValid =
    Array.isArray(wire) && wire.length >= 4 && wire.slice(0, 4).every(Number.isInteger)
  if (!isValid) {
    throw new LineageFormatError(`Bad source span of ${what}: ${JSON.stringify(wire)}`)
  }
  // A relative start line can be negative, but the absolute line is at least 1.
  if (startLine < 1) {
    throw new LineageFormatError(`Source span of ${what} starts at line ${startLine}`)
  }
  const [, startColumn, lineDelta, endColumn] = wire as number[]
  return [startLine, startColumn, startLine + lineDelta, endColumn]
}

/** Converts the spans of a relation and its columns to absolute spans. The base of each start line is in the format definition. */
export const decodeRelationSpans = (
  relation: LineageRelation
): { span: SourceSpan | null; columnSpans: (SourceSpan | null)[] } => {
  const { name, span: wireSpan, column_spans: wireColumnSpans } = relation
  const span = wireSpan ? decodeSpan(wireSpan, wireSpan[0], `relation ${name}`) : null
  let previousStartLine = span ? span[0] : 0
  const columnSpans = relation.columns.map((column, c) => {
    const wire = wireColumnSpans?.[c]
    if (!wire) {
      return null
    }
    const decoded = decodeSpan(wire, previousStartLine + wire[0], `column ${name}.${column}`)
    previousStartLine = decoded[0]
    return decoded
  })
  return { span, columnSpans }
}
