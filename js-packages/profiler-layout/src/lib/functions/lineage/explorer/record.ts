import type { LineageModel } from './model'
import { columnName, traceColumn } from './trace'

/** One line of the lineage record: a column that the target column depends on. */
export interface RecordRow {
  /** The column that the line explains. */
  column: string
  /** Steps from the column. Empty for a filter, join or group, which decides rows and not a value. */
  step: number | ''
  reads: string
  into: string
  how: string
  /** Where the pipeline loads the column from. Empty if it is not a table column. */
  source: string
}

export interface RecordInfo {
  pipeline: string
  programVersion: number
  compilerVersion: string
}

export type RecordTarget = { relation: number; column: number }

const qualified = (model: LineageModel, cell: number) =>
  `${model.graph.names[model.columnRelation[cell]]}.${columnName(model, cell)}`

const sourceOf = (model: LineageModel, cell: number) => {
  const { graph, columnRelation } = model
  const relation = columnRelation[cell]
  if (graph.kinds[relation] !== 'table') {
    return ''
  }
  return graph.connectors
    .slice(graph.connectorOffset[relation], graph.connectorOffset[relation + 1])
    .map((connector) => connector.endpoint ?? connector.name)
    .join(' ')
}

/** Every value and condition behind each target column. */
export const lineageRecord = (model: LineageModel, targets: RecordTarget[]): RecordRow[] =>
  targets.flatMap(({ relation, column }) => {
    const target = `${model.graph.names[relation]}.${model.graph.columns[relation][column]}`
    const { steps, conditions } = traceColumn(model, relation, column)
    return [
      ...steps.map((step) => ({
        column: target,
        step: step.distance,
        reads: qualified(model, step.from),
        into: qualified(model, step.to),
        how: step.labels.join(', '),
        source: sourceOf(model, step.from)
      })),
      ...conditions.map((condition) => ({
        column: target,
        step: '' as const,
        reads: qualified(model, condition.from),
        into: `${model.graph.names[condition.relation]} (rows)`,
        how: condition.label,
        source: sourceOf(model, condition.from)
      }))
    ]
  })

export const columnsOf = (model: LineageModel, relations: number[]): RecordTarget[] =>
  relations.flatMap((relation) =>
    model.graph.columns[relation].map((_, column) => ({ relation, column }))
  )

/** Quotes a CSV value. A quote in front of a formula character stops a spreadsheet from running it. */
const csvValue = (value: unknown) => {
  const text = String(value)
  return `"${(/^[=+\-@\t\r]/.test(text) ? `'${text}` : text).replaceAll('"', '""')}"`
}

export const recordToCsv = (info: RecordInfo, rows: RecordRow[], exportedAt: string): string => {
  const header = ['pipeline', 'program_version', 'compiler_version', 'exported_at']
  const keys = ['column', 'step', 'reads', 'into', 'how', 'source'] as const
  const common = [info.pipeline, info.programVersion, info.compilerVersion, exportedAt]
  return [
    [...header, ...keys].join(','),
    ...rows.map((row) => [...common, ...keys.map((key) => row[key])].map(csvValue).join(','))
  ].join('\n')
}

export const recordToJson = (info: RecordInfo, rows: RecordRow[], exportedAt: string): string =>
  JSON.stringify(
    {
      pipeline: info.pipeline,
      program_version: info.programVersion,
      compiler_version: info.compilerVersion,
      exported_at: exportedAt,
      dependencies: rows
    },
    null,
    2
  )
