import { connectorProtocol } from '../../../functions/lineage/connectors'
import type { Usage } from '../../../functions/lineage/explorer/scene'
import { formatCount } from '../../../functions/lineage/explorer/summary'
import type { LineageGraph, RelationKind } from '../../../functions/lineage/types'

export const kindIcon: Record<RelationKind, string> = {
  table: 'fd fd-table-2',
  view: 'fd fd-square-menu rotate-90',
  local_view: 'fd fd-square-dashed-kanban rotate-90'
}

export const kindName: Record<RelationKind, string> = {
  table: 'Table',
  view: 'Output view',
  local_view: 'Intermediate view'
}

const productNames: Record<string, string> = {
  deltalake: 'Delta Lake',
  kafka: 'Kafka',
  s3: 'S3',
  postgres: 'Postgres',
  postgres_cdc: 'Postgres CDC',
  iceberg: 'Iceberg',
  dynamodb: 'DynamoDB',
  redis: 'Redis',
  nats: 'NATS',
  pub_sub: 'Pub/Sub',
  datagen: 'Generated data',
  http: 'HTTP',
  url: 'URL',
  file: 'File',
  null: 'Null sink'
}

export const transportName = (transport: string) => {
  const protocol = connectorProtocol(transport)
  return Object.hasOwn(productNames, protocol) ? productNames[protocol] : protocol
}

export const connectorsOf = (graph: LineageGraph, relation: number) =>
  graph.connectors.slice(graph.connectorOffset[relation], graph.connectorOffset[relation + 1])

/** For example "Table · Kafka", or "Table · 2 connectors". */
export const relationSubtitle = (graph: LineageGraph, relation: number) =>
  withSystems(kindName[graph.kinds[relation]], graph, relation)

/** For example "Feeds 6 of 7 · Kafka", or "Uses 5 of 7 tables". The count is first, so that it is never cut. */
export const usageSubtitle = (graph: LineageGraph, relation: number, { count, total }: Usage) => {
  const amount = `${formatCount(count)} of ${formatCount(total)}`
  const text = graph.kinds[relation] === 'table' ? `Feeds ${amount}` : `Uses ${amount} tables`
  return withSystems(text, graph, relation)
}

const withSystems = (text: string, graph: LineageGraph, relation: number) => {
  const systems = new Set(connectorsOf(graph, relation).map((c) => transportName(c.transport)))
  if (systems.size === 0) {
    return text
  }
  return `${text} · ${systems.size === 1 ? [...systems][0] : `${systems.size} systems`}`
}
