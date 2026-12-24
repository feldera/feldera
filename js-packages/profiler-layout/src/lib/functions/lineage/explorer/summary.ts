import type { LineageModel } from './model'
import { reach } from './model'
import { columnId, traceColumn } from './trace'

/** A piece of the summary: text, the subject of the sentence, or a link to a relation. */
export type SummaryPart = string | { strong: string } | { relation: number }

export const formatCount = (n: number) => n.toLocaleString('en-US')
export const plural = (n: number, noun: string) => `${formatCount(n)} ${noun}${n === 1 ? '' : 's'}`

const countKind = (model: LineageModel, relations: Iterable<number>, kind: string) => {
  let count = 0
  for (const r of relations) {
    count += model.graph.kinds[r] === kind ? 1 : 0
  }
  return count
}

/** Says what the whole pipeline takes in and gives out. */
export const pipelineSummary = (model: LineageModel): SummaryPart[] => {
  const outputs = model.outputs.length
  if (outputs === 0) {
    return [`This pipeline has ${plural(model.tables.length, 'table')} and no output views.`]
  }
  if (model.tables.length === 0) {
    return [`This pipeline has ${plural(outputs, 'output view')} and no tables.`]
  }
  const most = model.tables.reduce((max, t) => Math.max(max, model.outputsFed[t]), 0)
  const text = `This pipeline turns ${plural(model.tables.length, 'table')} into ${plural(outputs, 'output view')}.`
  if (most === 0 || model.tables.length < 2) {
    return [text]
  }
  const leaders = model.tables.filter((t) => model.outputsFed[t] === most)
  const amount = most === outputs && outputs > 1 ? 'all of them' : `${formatCount(most)} of them`
  if (leaders.length === 1) {
    return [`${text} `, { relation: leaders[0] }, ` feeds the most, ${amount}.`]
  }
  if (leaders.length === model.tables.length) {
    return [`${text} Each table feeds ${amount}.`]
  }
  return leaders.length === 2
    ? [
        `${text} `,
        { relation: leaders[0] },
        ' and ',
        { relation: leaders[1] },
        ` feed the most, ${amount} each.`
      ]
    : [`${text} ${formatCount(leaders.length)} of the tables feed ${amount} each.`]
}

/** Says what one table or view is built from, and what it feeds. */
export const relationSummary = (model: LineageModel, relation: number): SummaryPart[] => {
  const { graph } = model
  const up = reach(graph, relation, 'up')
  const down = reach(graph, relation, 'down')
  const kind = graph.kinds[relation]
  const fed = countKind(model, down.keys(), 'view')
  const through = (relations: Iterable<number>) => {
    const count = countKind(model, relations, 'local_view')
    return count ? ` through ${plural(count, 'intermediate view')}` : ''
  }
  const feeds =
    kind === 'view'
      ? `feeds ${plural(fed, 'other output view')}`
      : `feeds ${formatCount(fed)} of ${plural(model.outputs.length, 'output view')}`
  const name = { strong: graph.names[relation] }
  if (kind === 'table') {
    return fed
      ? [name, ` ${feeds}${through(down.keys())}.`]
      : [name, ' does not feed an output view.']
  }
  const tables = countKind(model, up.keys(), 'table')
  const built = tables
    ? ` is built from ${plural(tables, 'table')}${through(up.keys())}`
    : ' reads no table'
  return [name, `${built}${fed ? `, and ${feeds}` : ''}.`]
}

/** The relations that a change to a column can affect. */
export const affectedRelations = (model: LineageModel, relation: number, column: number) => {
  const trace = traceColumn(model, relation, column)
  const affected = new Set(trace.rowsAffected)
  for (const [cell, side] of trace.cells) {
    if (side > 0) {
      affected.add(model.columnRelation[cell])
    }
  }
  return affected
}

/** Says where one column comes from, and how far a change to it goes. */
export const columnSummary = (
  model: LineageModel,
  relation: number,
  column: number
): SummaryPart[] => {
  const { graph } = model
  const start = columnId(model, relation, column)
  const { cells } = traceColumn(model, relation, column)
  let sources = 0
  for (const [cell, side] of cells) {
    sources += side < 0 && graph.kinds[model.columnRelation[cell]] === 'table' ? 1 : 0
  }
  const affected = affectedRelations(model, relation, column).size
  const origin =
    graph.kinds[relation] === 'table'
      ? ' is a source column.'
      : sources
        ? ` is calculated from ${plural(sources, 'source column')}.`
        : ' uses no source column.'
  const impact = affected
    ? ` A change to it can affect ${plural(affected, 'view')}.`
    : ' No other view uses it.'
  return [
    { strong: graph.columns[relation][start - graph.columnOffset[relation]] },
    origin + impact
  ]
}
