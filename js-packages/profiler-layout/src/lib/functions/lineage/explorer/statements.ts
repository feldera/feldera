import type { SourceSpan } from '../types'

interface Statement {
  /** Offset of the first character that is not a space or a comment. */
  start: number
  /** Offset after the semicolon, or the end of the program. */
  end: number
}

/** Splits a SQL program at the semicolons that are not in a string, a quoted name or a comment. */
export const splitStatements = (code: string): Statement[] => {
  const statements: Statement[] = []
  let start = -1
  // One match is a comment, a string, a quoted name, a semicolon or any other text.
  const token =
    /--[^\n]*|\/\*[\s\S]*?(?:\*\/|$)|'(?:[^']|'')*(?:'|$)|"(?:[^"]|"")*(?:"|$)|;|\s+|[\s\S]/g
  for (const match of code.matchAll(token)) {
    const text = match[0]
    if (text === ';') {
      if (start >= 0) {
        statements.push({ start, end: match.index + 1 })
      }
      start = -1
    } else if (start < 0 && text.trim() && !text.startsWith('--') && !text.startsWith('/*')) {
      start = match.index
    }
  }
  if (start >= 0) {
    statements.push({ start, end: code.length })
  }
  return statements
}

const offsetOf = (code: string, line: number, column: number) => {
  let offset = 0
  for (let i = 1; i < line; i++) {
    const next = code.indexOf('\n', offset)
    if (next < 0) {
      return -1
    }
    offset = next + 1
  }
  return offset + column - 1
}

/** The whole statement around a source span. The compiler gives only the span of the name. */
export const statementAt = (code: string, span: SourceSpan | null): string | null => {
  const offset = span ? offsetOf(code, span[0], span[1]) : -1
  const statement =
    offset < 0 ? undefined : splitStatements(code).find((s) => s.start <= offset && offset < s.end)
  return statement ? code.slice(statement.start, statement.end).trimEnd() : null
}

const definition =
  /CREATE\s+(?:OR\s+REPLACE\s+)?(?:(?:MATERIALIZED|LOCAL|RECURSIVE)\s+)*(?:TABLE|VIEW)\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:"((?:[^"]|"")+)"|([\p{L}_][\p{L}\p{N}_$]*))/iuy

/** The tables and views that a SQL program defines, with the 1-based line where each one starts. */
export const definedRelations = (code: string): { name: string; line: number }[] => {
  const relations: { name: string; line: number }[] = []
  let line = 1
  let counted = 0
  for (const { start } of splitStatements(code)) {
    definition.lastIndex = start
    const match = definition.exec(code)
    if (!match) {
      continue
    }
    for (; counted < start; counted++) {
      line += code[counted] === '\n' ? 1 : 0
    }
    relations.push({ name: match[1]?.replaceAll('""', '"') ?? match[2].toLowerCase(), line })
  }
  return relations
}
