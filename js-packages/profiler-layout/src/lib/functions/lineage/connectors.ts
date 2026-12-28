import { type LineageGraph, type LineageHighlight, Mark } from './types'

/** Splits on `/`, but not inside a `${...}` reference such as `${secret:kubernetes:crm/uri}`. */
const splitPath = (endpoint: string): string[] => {
  const segments: string[] = []
  let start = 0
  let depth = 0
  for (let i = 0; i < endpoint.length; i++) {
    if (endpoint.startsWith('${', i)) {
      depth++
    } else if (endpoint[i] === '}' && depth > 0) {
      depth--
    } else if (endpoint[i] === '/' && depth === 0) {
      segments.push(endpoint.slice(start, i))
      start = i + 1
    }
  }
  segments.push(endpoint.slice(start))
  return segments
}

const SCHEME = /^[a-z][a-z0-9+.-]*:$/i

/** Last path segment of a connector endpoint, or its host when it has no path. */
export const endpointTail = (endpoint: string): string => {
  const segments = splitPath(endpoint)
  if (SCHEME.test(segments[0])) {
    segments.shift()
  }
  return segments.findLast((segment) => segment !== '') ?? endpoint
}

/** Protocol names that differ from the transport name without its direction. */
const protocolNames: Record<string, string> = { delta_table: 'deltalake' }

/** Short protocol name of a transport: `deltalake` for `delta_table_input`. */
export const connectorProtocol = (transport: string): string => {
  const protocol = transport.replace(/_(input|output)$/, '')
  return Object.hasOwn(protocolNames, protocol) ? protocolNames[protocol] : protocol
}

/** A group is traced when one of its relations is traced. */
export const groupMark = (
  graph: LineageGraph,
  highlight: LineageHighlight,
  group: number
): Mark => {
  const selection = highlight.selection
  if (selection?.kind === 'group' && selection.group === group) {
    return Mark.Selected
  }
  const isTraced = graph.groups[group].relations.some((r) => highlight.relations[r] !== Mark.None)
  return isTraced ? Mark.Related : Mark.None
}

/** Short name of an origin: a host, a bucket or a container. See `ConnectorLineage.origin` in the SQL compiler. */
export const originLabel = (origin: string): string => {
  if (origin === 'api:pipeline') {
    return 'Pipeline HTTP API'
  }
  if (origin.startsWith('internal:')) {
    return connectorProtocol(origin.slice('internal:'.length))
  }
  if (origin === 'file://') {
    return 'Local files'
  }
  const match = /^([a-z][a-z0-9+.-]*):\/\/(.*)$/.exec(origin)
  if (!match) {
    // A secret or environment variable reference
    return origin
  }
  const scheme = match[1]
  // A reference in the authority can contain a '/'
  const authority = splitPath(match[2])[0]
  if (scheme === 'glue' || scheme === 's3tables') {
    return authority ? `${scheme} ${authority}` : scheme
  }
  if (scheme === 'kafka') {
    const hosts = authority.split(',')
    return hosts.length > 1 ? `${hosts[0]} +${hosts.length - 1}` : authority
  }
  // The container of an Azure URI `container@account`
  return authority.split('@')[0]
}

/** Transports whose icon shows an origin with this scheme. */
const schemeTransports: Record<string, string> = {
  s3: 's3_input',
  kafka: 'kafka_input',
  postgres: 'postgres_input',
  redis: 'redis_output',
  nats: 'nats_input'
}

/**
 * The transport whose icon the node of a group shows. The transport of the connectors when they
 * all have one transport, else a transport of the origin scheme, else '', which has the generic icon.
 */
export const groupIconTransport = (graph: LineageGraph, group: number): string => {
  const { connectors, origin } = graph.groups[group]
  const transport = graph.connectors[connectors[0]].transport
  if (connectors.every((c) => graph.connectors[c].transport === transport)) {
    return transport
  }
  const scheme = origin?.split('://')[0] ?? ''
  return Object.hasOwn(schemeTransports, scheme) ? schemeTransports[scheme] : ''
}

/** The label of the node of a group: its origin, else the name of its only connector. */
export const groupLabel = (graph: LineageGraph, group: number): string => {
  const { origin, connectors } = graph.groups[group]
  return origin === null ? graph.connectors[connectors[0]].name : originLabel(origin)
}

/** A table or view, with the connectors to show under it. */
export interface RelationConnections {
  relation: number
  /** Connector indexes. */
  connectors: number[]
}

export interface Connections {
  /** Tables and views upstream of the selection, in relation order. */
  upstream: RelationConnections[]
  /** Tables and views downstream of the selection. */
  downstream: RelationConnections[]
}

/**
 * External connections of a selection, grouped by relation.
 * A selected relation is on the side of its connectors: a table upstream, a view downstream.
 * A selected group shows only its own connectors on its side.
 * O(V + connectors).
 */
export const computeConnections = (
  graph: LineageGraph,
  highlight: LineageHighlight
): Connections => {
  const selection = highlight.selection
  if (!selection) {
    return { upstream: [], downstream: [] }
  }
  const connectorsOf = (relation: number): number[] => {
    const result: number[] = []
    for (let c = graph.connectorOffset[relation]; c < graph.connectorOffset[relation + 1]; c++) {
      result.push(c)
    }
    return result
  }
  const relationsWhere = (isIncluded: (relation: number) => boolean): RelationConnections[] => {
    const result: RelationConnections[] = []
    for (let r = 0; r < graph.relationCount; r++) {
      if (isIncluded(r)) {
        result.push({ relation: r, connectors: connectorsOf(r) })
      }
    }
    return result
  }
  const isSelectedOn = (r: number, kind: 'table' | 'view') =>
    highlight.selected[r] === 1 && graph.kinds[r] === kind
  const upstream = relationsWhere((r) => highlight.upstream[r] === 1 || isSelectedOn(r, 'table'))
  const downstream = relationsWhere((r) => highlight.downstream[r] === 1 || isSelectedOn(r, 'view'))
  if (selection.kind !== 'group') {
    return { upstream, downstream }
  }
  const group = graph.groups[selection.group]
  const own = group.relations.map((relation) => ({
    relation,
    connectors: group.connectors.filter((c) => graph.connectorRelation[c] === relation)
  }))
  return group.isInput ? { upstream: own, downstream } : { upstream, downstream: own }
}
