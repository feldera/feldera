import { unzip, type ZipItem } from 'but-unzip'
import {
  aggregateConnectorMetrics,
  type ConnectorMetrics,
  type ConnectorStatus
} from 'common-ui/connectorMetrics'
import type { PipelineMonitorEvent } from 'common-ui/pipelineHealth'
import { CircuitProfile, type Dataflow, type JsonProfiles } from 'profiler-lib'
import sortOn from 'sort-on'
import { groupBy } from './array'
import type { GlobalMetrics } from './globalMetrics'
import { parseLineage } from './lineage/graph'
import type { Lineage, LineageGraph } from './lineage/types'

// Bundles store the JSON profile gzip-compressed (`.json.gz`);
// but legacy bundles may still carry plain `.json`.
const circuitProfileRegex = /circuit_profile\.json(\.gz)?$/
const dataflowGraphRegex = /dataflow_graph\.json$/
const pipelineConfigRegex = /pipeline_config\.json$/
const logsRegex = /logs\.txt$/
const statsRegex = /stats\.json$/
const pipelineEventsRegex = /pipeline_events\.json$/
const lineageRegex = /(?:^|\/)lineage\.json$/

// Any of these files makes a collection worth opening. A bundle missing the circuit profile
// still carries program code, config, logs, stats and events, all of which the viewer can display.
const usefulFileRegexes = [
  circuitProfileRegex,
  dataflowGraphRegex,
  pipelineConfigRegex,
  logsRegex,
  statsRegex,
  pipelineEventsRegex,
  lineageRegex
]

// New bundle layout (since support-bundle metadata_version 1): each collection
// lives under a directory named after its timestamp, e.g.
// "2026-05-25T12-34-56.789Z/circuit_profile.json". Collisions get a "-N" suffix
// on the directory. The directory may be placed in a nested directory
// (e.g. "support/2026-05-25T12-34-56.789Z/circuit_profile.json"),
// so we match the timestamp segment anywhere in the path, not only at the start.
const collectionDirRegex = /(?:^|\/)(\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}(?:\.\d+)?Z(?:-\d+)?)\//

// Legacy layout: files were named "<ISO_TIMESTAMP>_<file>", optionally inside
// a sub-path, e.g. "2026-01-19T12:55:54.152834443+00:00_logs.txt".
const legacyTimestampPrefixRegex = /(?:^|\/)(\d{4}-\d{2}-\d{2}T[^/_]+)_/

/** Group key identifying one collection. Empty string means "not a collection file". */
function collectionKey(filename: string): string {
  return (
    filename.match(collectionDirRegex)?.[1] ?? filename.match(legacyTimestampPrefixRegex)?.[1] ?? ''
  )
}

/** Parse a collection key back into a Date for sorting and display. */
function collectionDate(key: string): Date {
  // New keys use '-' between hours/minutes/seconds; JavaScript's Date parser
  // wants ':', so rewrite the time portion. The trailing "-N" collision suffix
  // (if any) is dropped — it carries no temporal information.
  const m = key.match(/^(\d{4}-\d{2}-\d{2})T(\d{2})-(\d{2})-(\d{2})(\.\d+)?Z/)
  if (m) {
    return new Date(`${m[1]}T${m[2]}:${m[3]}:${m[4]}${m[5] ?? ''}Z`)
  }
  return new Date(key)
}

/** A pipeline source file, named as in the web-console editor. */
export interface SourceFile {
  name: 'program.sql' | 'udf.rs' | 'udf.toml'
  /** Monaco language id. Monaco has no TOML grammar, so TOML uses `graphql`, the same as the
   *  web-console editor. */
  language: 'sql' | 'rust' | 'graphql'
  code: string
}

export interface ProcessedProfile {
  /** The model of `circuit_profile.json`, with the source positions from `dataflow_graph.json` */
  profile?: CircuitProfile
  /** The reason why `CircuitProfile` could not read `circuit_profile.json`. Set only when `profile` is not set. */
  profileError?: string
  logText?: string
  pipelineName?: string
  /** Cumulative pipeline-wide metrics from `stats.json`, when the bundle includes them. */
  globalMetrics?: GlobalMetrics
  /** Input and output connector statistics from `stats.json`, grouped by table and view, when the
   *  bundle includes them. */
  connectorMetrics?: ConnectorMetrics
  /** The `connectorMetrics` source, with the error lists of the connectors. */
  connectorStatus?: ConnectorStatus
  /** Pipeline runtime configuration (`runtime_config` from `pipeline_config.json`), when the
   *  bundle includes it. */
  runtimeConfig?: unknown
  /** Pipeline monitor events from `pipeline_events.json`, newest first, when the bundle includes
   *  them. */
  pipelineEvents?: PipelineMonitorEvent[]
  /** The pipeline source files from `pipeline_config.json`, `program.sql` first. A missing
   *  `program_code` and empty UDF files are left out. */
  sourceFiles?: SourceFile[]
  /** The lineage of the program from `lineage.json`, or else from `dataflow_graph.json` */
  lineage?: LineageGraph
  /** The reason why the bundle lineage could not be read. Set only when `lineage` is not set. */
  lineageError?: string
}

/**
 * Unzip a bundle and extract every readable profile with its files.
 * This function only unzips once - store the result for efficient timestamp switching.
 * A profile is readable when it holds any recognised file (circuit profile, dataflow graph,
 * pipeline config, logs, stats, events or lineage).
 * @param zipData Raw zip file data
 * @returns Array of [timestamp, files] tuples sorted by timestamp (oldest first)
 * @throws Error if the zip is invalid
 */
export function getSuitableProfiles(zipData: Uint8Array): [Date, ZipItem[]][] {
  let profileFiles: ZipItem[]
  try {
    profileFiles = unzip(zipData)
  } catch (error) {
    throw new Error(
      `Failed to unzip bundle: ${error instanceof Error ? error.message : String(error)}`
    )
  }
  return selectProfiles(profileFiles)
}

/**
 * Group already-unzipped bundle files into readable profiles, sorted oldest-first.
 * A collection is kept when its timestamp directory holds any recognised file; the circuit
 * profile is not required.
 */
export function selectProfiles(files: ZipItem[]): [Date, ZipItem[]][] {
  const profiles = groupBy(files, (file) => collectionKey(file.filename)).filter(
    (group) =>
      group[0] &&
      group[1].some((file) => usefulFileRegexes.some((regex) => regex.test(file.filename)))
  )

  return sortOn(
    profiles.map(([key, files]) => [collectionDate(key), files] as [Date, ZipItem[]]),
    (p) => p[0]
  )
}

/**
 * Returns the contents of a zip entry, gunzipped when the entry name ends in `.gz`.
 * `file.read()` performs the unzip.
 */
async function readZipItem(file: ZipItem): Promise<Uint8Array> {
  const bytes = await file.read()
  if (!file.filename.endsWith('.gz')) {
    return bytes
  }
  const inflated = new Blob([new Uint8Array(bytes)])
    .stream()
    .pipeThrough(new DecompressionStream('gzip'))
  return new Uint8Array(await new Response(inflated).arrayBuffer())
}

/** Builds the model of a parsed circuit profile and adds the source positions to it. */
export function buildCircuitProfile(
  json: JsonProfiles,
  dataflow: Dataflow | undefined,
  programCode: string[] | undefined
): CircuitProfile {
  const { profile } = CircuitProfile.fromJson(json)
  profile.setDataflow(dataflow, programCode)
  return profile
}

/** Reads `circuit_profile.json` into its model. The parsed JSON is local to this function, so the
 *  garbage collector can free it when the function returns. If the file cannot be unzipped or
 *  parsed, or `CircuitProfile` cannot read the JSON, the function returns `profileError` and does
 *  not throw. */
async function readCircuitProfile(
  file: ZipItem,
  dataflow: Dataflow | undefined,
  programCode: string[] | undefined
): Promise<{ profile?: CircuitProfile; profileError?: string }> {
  try {
    const json = JSON.parse(new TextDecoder().decode(await readZipItem(file))) as JsonProfiles
    return { profile: buildCircuitProfile(json, dataflow, programCode) }
  } catch (e) {
    return {
      profileError: `Failed to read the circuit profile: ${e instanceof Error ? e.message : String(e)}`
    }
  }
}

/**
 * Process a specific set of profile files (already unzipped) into structured data.
 * Use this with the files from getSuitableProfiles() for efficient processing.
 * @param files Array of ZipItem files for a specific profile timestamp
 * @returns Processed profile data
 */
export async function processProfileFiles(files: ZipItem[]): Promise<ProcessedProfile> {
  const decoder = new TextDecoder()

  const dataflowFile = files.find((file) => dataflowGraphRegex.test(file.filename))
  let dataflow: Dataflow | undefined
  if (dataflowFile) {
    dataflow = JSON.parse(decoder.decode(await dataflowFile.read()))
  }

  const configFile = files.find((file) => pipelineConfigRegex.test(file.filename))
  let pipelineName: string | undefined
  let runtimeConfig: unknown
  let sourceFiles: SourceFile[] | undefined
  if (configFile) {
    const pipelineConfig = JSON.parse(decoder.decode(await configFile.read())) as unknown as {
      program_code?: unknown
      name?: string
      runtime_config?: unknown
      udf_rust?: string
      udf_toml?: string
    }
    pipelineName = pipelineConfig.name || undefined
    runtimeConfig = pipelineConfig.runtime_config ?? undefined
    const program = pipelineConfig.program_code
    const programFiles: SourceFile[] =
      typeof program === 'string' ? [{ name: 'program.sql', language: 'sql', code: program }] : []
    const udfFiles = (
      [
        { name: 'udf.rs', language: 'rust', code: pipelineConfig.udf_rust },
        { name: 'udf.toml', language: 'graphql', code: pipelineConfig.udf_toml }
      ] as const
    ).flatMap(({ code, ...file }) => (typeof code === 'string' && code ? [{ ...file, code }] : []))
    sourceFiles = [...programFiles, ...udfFiles]
  }

  // The circuit profile is optional. A bundle without it still gives the config, logs and stats.
  const profileFile = files.find((file) => circuitProfileRegex.test(file.filename))
  // The model shows the SQL of each circuit node from the lines of `program.sql` when the dataflow
  // has no `sources`, as in a support bundle.
  const programCode = sourceFiles?.find((f) => f.name === 'program.sql')?.code.split('\n')
  const { profile, profileError } = profileFile
    ? await readCircuitProfile(profileFile, dataflow, programCode)
    : {}

  const logsFile = files.find((file) => logsRegex.test(file.filename))
  let logText: string | undefined
  if (logsFile) {
    logText = decoder.decode(await logsFile.read())
  }

  // `stats.json` holds the `/stats` response. The overview tile reads its `global_metrics`, and the
  // Connectors tab reads its `inputs` and `outputs`. A missing file or a file that is not JSON
  // leaves both undefined and does not fail the load, because the profile does not need the stats.
  // Connector entries that cannot be aggregated fail the load.
  const statsFile = files.find((file) => statsRegex.test(file.filename))
  let globalMetrics: GlobalMetrics | undefined
  let connectorMetrics: ConnectorMetrics | undefined
  let connectorStatus: ConnectorStatus | undefined
  if (statsFile) {
    let stats: (Partial<ConnectorStatus> & { global_metrics?: GlobalMetrics }) | undefined
    try {
      stats = JSON.parse(decoder.decode(await statsFile.read()))
    } catch {
      stats = undefined
    }
    globalMetrics = stats?.global_metrics
    connectorStatus = parseConnectorStatus(stats)
    connectorMetrics = connectorStatus && aggregateBundleConnectorMetrics(connectorStatus)
  }

  // A malformed file leaves the events undefined and does not fail the load.
  const pipelineEventsFile = files.find((file) => pipelineEventsRegex.test(file.filename))
  let pipelineEvents: PipelineMonitorEvent[] | undefined
  if (pipelineEventsFile) {
    try {
      const parsed: unknown = JSON.parse(decoder.decode(await pipelineEventsFile.read()))
      pipelineEvents = Array.isArray(parsed) ? parsed.filter(isPipelineMonitorEvent) : undefined
    } catch {
      pipelineEvents = undefined
    }
  }

  const { lineage, lineageError } = await readLineage(files, dataflow)

  return {
    profile,
    profileError,
    logText,
    pipelineName,
    globalMetrics,
    connectorMetrics,
    connectorStatus,
    runtimeConfig,
    pipelineEvents,
    sourceFiles,
    lineage,
    lineageError
  }
}

/** Reads the lineage from `lineage.json`, or else from the `lineage` field of the dataflow graph.
 *  `lineage.json` holds `null` for a program compiled before lineage support. Does not throw. */
async function readLineage(
  files: ZipItem[],
  dataflow: Dataflow | undefined
): Promise<{ lineage?: LineageGraph; lineageError?: string }> {
  try {
    const lineageFile = files.find((file) => lineageRegex.test(file.filename))
    const fileLineage: Lineage | null = lineageFile
      ? JSON.parse(new TextDecoder().decode(await lineageFile.read()))
      : null
    const lineage = fileLineage ?? (dataflow as { lineage?: Lineage | null } | undefined)?.lineage
    return lineage ? { lineage: parseLineage(lineage) } : {}
  } catch (e) {
    return {
      lineageError: `Failed to read the lineage: ${e instanceof Error ? e.message : String(e)}`
    }
  }
}

/** Checks only the fields that identify an event and place it on the timeline. The Health tab
 *  shows the other fields without a check. */
function isPipelineMonitorEvent(value: unknown): value is PipelineMonitorEvent {
  const e = value as Partial<PipelineMonitorEvent> | null
  return (
    typeof e === 'object' &&
    e !== null &&
    typeof e.event_id === 'string' &&
    typeof e.recorded_at === 'string'
  )
}

/**
 * Returns the connector statistics of a parsed `stats.json`, or `undefined` when it lists no
 * input and no output connectors. The entries are not validated.
 */
export function parseConnectorStatus(
  stats: Partial<ConnectorStatus> | null | undefined
): ConnectorStatus | undefined {
  const inputs = Array.isArray(stats?.inputs) ? stats.inputs : []
  const outputs = Array.isArray(stats?.outputs) ? stats.outputs : []
  if (inputs.length === 0 && outputs.length === 0) {
    return undefined
  }
  return { inputs, outputs, global_metrics: stats?.global_metrics }
}

/**
 * Groups the connector statistics of a `stats.json` by table and view.
 *
 * @throws Error if a connector entry cannot be aggregated, for example one without
 *         `config.stream`
 */
function aggregateBundleConnectorMetrics(connectorStatus: ConnectorStatus): ConnectorMetrics {
  // A bundle holds one `/stats` sample, so `io_active` is false for all connectors.
  try {
    return aggregateConnectorMetrics(connectorStatus)
  } catch (e) {
    throw new Error(
      `Cannot read the connector statistics in stats.json: ${e instanceof Error ? e.message : String(e)}`,
      { cause: e }
    )
  }
}
