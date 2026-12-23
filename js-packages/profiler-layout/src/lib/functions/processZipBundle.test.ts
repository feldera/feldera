import type { ZipItem } from 'but-unzip'
import { describe, expect, it } from 'vitest'
import { LINEAGE_V1 } from '../test-support/lineage'
import { processProfileFiles, selectProfiles } from './processZipBundle.js'

/** Build a ZipItem whose `read()` returns the UTF-8 bytes of `text`. */
function file(filename: string, text: string): ZipItem {
  return { filename, comment: '', read: () => new TextEncoder().encode(text) }
}

const TIMESTAMP = '2026-05-25T12-34-56.789Z'

/** A minimal circuit profile. */
function circuitProfile(dir = TIMESTAMP): ZipItem {
  return file(`${dir}/circuit_profile.json`, JSON.stringify({ nodes: [] }))
}

/** A `pipeline_config.json` with the given extra top-level fields alongside `program_code`. */
function pipelineConfig(extra: Record<string, unknown>, dir = TIMESTAMP): ZipItem {
  return file(
    `${dir}/pipeline_config.json`,
    JSON.stringify({ program_code: 'SELECT 1;', name: 'p', ...extra })
  )
}

function logs(dir = TIMESTAMP): ZipItem {
  return file(`${dir}/logs.txt`, 'starting up\n')
}

describe('selectProfiles', () => {
  it('keeps a collection that has no circuit profile but does have other files', () => {
    // Regression: the old filter required a circuit_profile.json, so a config/logs-only bundle
    // was dropped and refused to open.
    const collections = selectProfiles([pipelineConfig({}), logs()])
    expect(collections).toHaveLength(1)
    expect(collections[0][1]).toHaveLength(2)
  })

  it('drops files that carry no recognised content', () => {
    const collections = selectProfiles([
      file(`${TIMESTAMP}/unknown.bin`, 'x'),
      file('README.txt', 'not in a collection dir')
    ])
    expect(collections).toEqual([])
  })

  it('sorts multiple collections oldest-first', () => {
    const older = '2026-05-25T12-00-00.000Z'
    const newer = '2026-05-25T13-00-00.000Z'
    const collections = selectProfiles([circuitProfile(newer), logs(older)])
    expect(collections.map(([d]) => d.getTime())).toEqual([
      new Date('2026-05-25T12:00:00.000Z').getTime(),
      new Date('2026-05-25T13:00:00.000Z').getTime()
    ])
  })
})

describe('processProfileFiles without a circuit profile', () => {
  it('leaves profile undefined while still extracting config and logs', async () => {
    const result = await processProfileFiles([pipelineConfig({}), logs()])
    expect(result.profile).toBeUndefined()
    expect(result.sourceFiles).toEqual([
      { name: 'program.sql', language: 'sql', code: 'SELECT 1;' }
    ])
    expect(result.pipelineName).toBe('p')
    expect(result.logText).toBe('starting up\n')
  })
})

/** Build a ZipItem whose `read()` returns `bytes`. */
function binaryFile(filename: string, bytes: Uint8Array): ZipItem {
  return { filename, comment: '', read: () => bytes }
}

async function gzip(text: string): Promise<Uint8Array> {
  const compressed = new Blob([text]).stream().pipeThrough(new CompressionStream('gzip'))
  return new Uint8Array(await new Response(compressed).arrayBuffer())
}

describe('processProfileFiles sourceFiles', () => {
  it('extracts the SQL program and the UDF files in the editor order, without the UDF stubs', async () => {
    const result = await processProfileFiles([
      pipelineConfig({
        udf_rust: 'pub fn f() {}',
        udf_toml: 'chrono = "0.4"',
        program_info: { udf_stubs: '// stubs' }
      })
    ])
    expect(result.sourceFiles).toEqual([
      { name: 'program.sql', language: 'sql', code: 'SELECT 1;' },
      { name: 'udf.rs', language: 'rust', code: 'pub fn f() {}' },
      { name: 'udf.toml', language: 'graphql', code: 'chrono = "0.4"' }
    ])
  })

  it('keeps only the SQL program when the pipeline has no UDF files', async () => {
    const result = await processProfileFiles([pipelineConfig({})])
    expect(result.sourceFiles?.map((f) => f.name)).toEqual(['program.sql'])
  })

  it('keeps an empty SQL program', async () => {
    const result = await processProfileFiles([pipelineConfig({ program_code: '' })])
    expect(result.sourceFiles).toEqual([{ name: 'program.sql', language: 'sql', code: '' }])
  })

  it('leaves out UDF fields that are not strings', async () => {
    const result = await processProfileFiles([pipelineConfig({ udf_rust: 42, udf_toml: null })])
    expect(result.sourceFiles?.map((f) => f.name)).toEqual(['program.sql'])
  })

  it('leaves out empty UDF files', async () => {
    const result = await processProfileFiles([
      pipelineConfig({ udf_rust: 'pub fn f() {}', udf_toml: '' })
    ])
    expect(result.sourceFiles?.map((f) => f.name)).toEqual(['program.sql', 'udf.rs'])
  })

  it('leaves out the SQL program when pipeline_config.json has no program_code', async () => {
    const result = await processProfileFiles([
      pipelineConfig({ program_code: undefined, udf_rust: 'pub fn f() {}' })
    ])
    expect(result.sourceFiles?.map((f) => f.name)).toEqual(['udf.rs'])
  })

  it('leaves out a program_code that is not a string', async () => {
    const result = await processProfileFiles([pipelineConfig({ program_code: 42 })])
    expect(result.sourceFiles).toEqual([])
  })

  it('loads the rest of the profile when pipeline_config.json has no program_code', async () => {
    const result = await processProfileFiles([pipelineConfig({ program_code: undefined }), logs()])
    expect(result.pipelineName).toBe('p')
    expect(result.logText).toBe('starting up\n')
  })

  it('leaves sourceFiles undefined when the bundle has no pipeline_config.json', async () => {
    const result = await processProfileFiles([logs()])
    expect(result.sourceFiles).toBeUndefined()
  })
})

/** A circuit profile with one operator on two workers. */
const profile = {
  metrics: [],
  worker_profiles: [{ metadata: {} }, { metadata: {} }],
  graph: {
    nodes: { id: 'n', label: 'circuit', nodes: [{ Simple: { id: 'n1', label: 'source' } }] },
    edges: []
  }
}

describe('processProfileFiles with a gzip-compressed circuit profile', () => {
  it('recognises circuit_profile.json.gz as a collection file', async () => {
    const collections = selectProfiles([
      binaryFile(`${TIMESTAMP}/circuit_profile.json.gz`, await gzip('{}'))
    ])
    expect(collections).toHaveLength(1)
  })

  it('inflates circuit_profile.json.gz before parsing it', async () => {
    const result = await processProfileFiles([
      binaryFile(`${TIMESTAMP}/circuit_profile.json.gz`, await gzip(JSON.stringify(profile)))
    ])
    expect(result.profile?.worker_count).toBe(2)
  })

  it('still parses a plain circuit_profile.json', async () => {
    const result = await processProfileFiles([
      file(`${TIMESTAMP}/circuit_profile.json`, JSON.stringify(profile))
    ])
    expect(result.profile?.worker_count).toBe(2)
  })
})

describe('processProfileFiles circuit profile model', () => {
  it('gives the model the lines of program.sql', async () => {
    const result = await processProfileFiles([
      file(`${TIMESTAMP}/circuit_profile.json`, JSON.stringify(profile)),
      pipelineConfig({ program_code: 'a\nb' })
    ])
    expect(result.profile?.sources.unwrap().lines).toEqual(['a', 'b'])
  })

  it('gives profileError, and keeps the other files, when the model cannot read the profile', async () => {
    const result = await processProfileFiles([circuitProfile(), logs()])
    expect(result.profile).toBeUndefined()
    expect(result.profileError).toMatch(/^Failed to read the circuit profile: /)
    expect(result.logText).toBe('starting up\n')
  })

  it('gives profileError, and keeps the other files, when the profile is not valid JSON', async () => {
    const result = await processProfileFiles([
      file(`${TIMESTAMP}/circuit_profile.json`, '{"metrics": [trunc'),
      logs()
    ])
    expect(result.profile).toBeUndefined()
    expect(result.profileError).toMatch(/^Failed to read the circuit profile: /)
    expect(result.logText).toBe('starting up\n')
  })
})

describe('processProfileFiles runtimeConfig', () => {
  it('extracts runtime_config from pipeline_config.json', async () => {
    const runtime_config = { workers: 8, storage: { backend: { name: 'default' } } }
    const result = await processProfileFiles([circuitProfile(), pipelineConfig({ runtime_config })])
    expect(result.runtimeConfig).toEqual(runtime_config)
  })

  it('leaves runtimeConfig undefined when the config lacks runtime_config', async () => {
    const result = await processProfileFiles([circuitProfile(), pipelineConfig({})])
    expect(result.runtimeConfig).toBeUndefined()
  })

  it('leaves runtimeConfig undefined when the bundle has no pipeline_config.json', async () => {
    const result = await processProfileFiles([circuitProfile()])
    expect(result.runtimeConfig).toBeUndefined()
  })
})

/** A pipeline monitor event with the fields that the bundle has, recorded at `recordedAt`. */
function monitorEvent(eventId: string, recordedAt = '2026-05-25T12:30:00Z') {
  return {
    event_id: eventId,
    recorded_at: recordedAt,
    program_status: 'Success',
    storage_status: 'InUse',
    deployment_has_error: false,
    deployment_resources_status: 'Provisioned',
    deployment_resources_desired_status: 'Provisioned',
    deployment_runtime_status: 'Running'
  }
}

function pipelineEvents(text: string, dir = TIMESTAMP): ZipItem {
  return file(`${dir}/pipeline_events.json`, text)
}

describe('processProfileFiles pipelineEvents', () => {
  it('extracts the events from pipeline_events.json in their order', async () => {
    const events = [
      monitorEvent('e2', '2026-05-25T12:30:00Z'),
      monitorEvent('e1', '2026-05-25T12:00:00Z')
    ]
    const result = await processProfileFiles([pipelineEvents(JSON.stringify(events))])
    expect(result.pipelineEvents).toEqual(events)
  })

  it('extracts an empty event list', async () => {
    const result = await processProfileFiles([pipelineEvents('[]')])
    expect(result.pipelineEvents).toEqual([])
  })

  it('leaves pipelineEvents undefined when the bundle has no pipeline_events.json', async () => {
    const result = await processProfileFiles([circuitProfile()])
    expect(result.pipelineEvents).toBeUndefined()
  })

  it.each([
    ['is not valid JSON', '[{'],
    ['is an object', '{"events": []}'],
    ['is null', 'null']
  ])('leaves pipelineEvents undefined and loads the rest when the file %s', async (_, text) => {
    const result = await processProfileFiles([logs(), pipelineEvents(text)])
    expect(result.pipelineEvents).toBeUndefined()
    expect(result.logText).toBe('starting up\n')
  })

  it('skips the entries that have no event ID or recording time', async () => {
    const valid = monitorEvent('e1')
    const entries = [
      null,
      7,
      'e0',
      { ...valid, event_id: 5 },
      { ...valid, recorded_at: null },
      { event_id: 'e9' },
      valid
    ]
    const result = await processProfileFiles([pipelineEvents(JSON.stringify(entries))])
    expect(result.pipelineEvents).toEqual([valid])
  })
})

describe('selectProfiles with pipeline events', () => {
  it('keeps a collection that has only pipeline_events.json', () => {
    const profiles = selectProfiles([pipelineEvents('[]')])
    expect(profiles).toHaveLength(1)
    expect(profiles[0][1].map((f) => f.filename)).toEqual([`${TIMESTAMP}/pipeline_events.json`])
  })
})

describe('processProfileFiles lineage', () => {
  const lineageJson = (name: string) => ({
    ...LINEAGE_V1,
    relations: [{ name, kind: 'table', columns: ['a'] }],
    columns: [[[]]],
    rows: [[]]
  })
  const lineageFile = (content: unknown, dir = TIMESTAMP) =>
    file(`${dir}/lineage.json`, typeof content === 'string' ? content : JSON.stringify(content))
  const dataflowWith = (extra: Record<string, unknown>) =>
    file(`${TIMESTAMP}/dataflow_graph.json`, JSON.stringify({ sources: [], mir: {}, ...extra }))

  it('reads lineage.json', async () => {
    const result = await processProfileFiles([lineageFile(lineageJson('from_file'))])
    expect(result.lineage?.names).toEqual(['from_file'])
    expect(result.lineageError).toBeUndefined()
  })

  it('prefers lineage.json to the lineage of the dataflow graph', async () => {
    const result = await processProfileFiles([
      dataflowWith({ lineage: lineageJson('from_dataflow') }),
      lineageFile(lineageJson('from_file'))
    ])
    expect(result.lineage?.names).toEqual(['from_file'])
  })

  it('reads the lineage of the dataflow graph when lineage.json holds null', async () => {
    const result = await processProfileFiles([
      lineageFile('null'),
      dataflowWith({ lineage: lineageJson('from_dataflow') })
    ])
    expect(result.lineage?.names).toEqual(['from_dataflow'])
  })

  it('reads the lineage of the dataflow graph when the bundle has no lineage.json', async () => {
    const result = await processProfileFiles([
      dataflowWith({ lineage: lineageJson('from_dataflow') })
    ])
    expect(result.lineage?.names).toEqual(['from_dataflow'])
  })

  it.each([
    ['no lineage file and no dataflow graph', () => [logs()]],
    ['a dataflow graph with no lineage field', () => [dataflowWith({})]],
    ['a dataflow graph with a null lineage', () => [dataflowWith({ lineage: null })]],
    ['lineage.json with null and no dataflow graph', () => [lineageFile('null')]]
  ])('gives no lineage and no error for %s', async (_name, files) => {
    const result = await processProfileFiles(files())
    expect(result.lineage).toBeUndefined()
    expect(result.lineageError).toBeUndefined()
  })

  it.each([
    ['lineage.json that is not JSON', '{"relations": ['],
    ['lineage.json with no relations', '{}'],
    ['lineage.json with a number', '42'],
    [
      'lineage.json with an edge to a missing column',
      JSON.stringify({
        ...LINEAGE_V1,
        relations: [{ name: 't', kind: 'table', columns: ['a'] }],
        columns: [[[[3, 0]]]],
        rows: [[]]
      })
    ]
  ])('gives lineageError and keeps the other files for %s', async (_name, content) => {
    const result = await processProfileFiles([lineageFile(content), logs()])
    expect(result.lineage).toBeUndefined()
    expect(result.lineageError).toMatch(/^Failed to read the lineage: ./)
    expect(result.logText).toBe('starting up\n')
  })

  it.each([
    [
      'a lineage with no version',
      { relations: [], columns: [], rows: [] },
      'This lineage has no version'
    ],
    [
      'a lineage with a newer major version',
      { ...LINEAGE_V1, version: [2, 0], relations: [], columns: [], rows: [] },
      'This lineage needs a newer version of Feldera'
    ]
  ])('gives the version message as lineageError for %s', async (_name, content, message) => {
    const result = await processProfileFiles([lineageFile(content), logs()])
    expect(result.lineage).toBeUndefined()
    expect(result.lineageError).toBe(`Failed to read the lineage: ${message}`)
    expect(result.logText).toBe('starting up\n')
  })

  it.each([
    [
      'a newer major version',
      { ...LINEAGE_V1, version: [2, 0], relations: [], columns: [], rows: [] }
    ],
    ['no version', { relations: [], columns: [], rows: [] }]
  ])('gives lineageError for a lineage of the dataflow graph with %s', async (_name, lineage) => {
    const result = await processProfileFiles([dataflowWith({ lineage }), logs()])
    expect(result.lineage).toBeUndefined()
    expect(result.lineageError).toMatch(/^Failed to read the lineage: This lineage /)
    expect(result.logText).toBe('starting up\n')
  })

  it('gives lineageError for a lineage.json that is an array or a string', async () => {
    for (const content of ['[]', '"text"']) {
      const result = await processProfileFiles([lineageFile(content), logs()])
      expect(result.lineageError, content).toMatch(/^Failed to read the lineage: /)
    }
  })

  it('does not take a file that only ends in lineage.json', async () => {
    const result = await processProfileFiles([
      file(`${TIMESTAMP}/old_lineage.json`, JSON.stringify(lineageJson('other')))
    ])
    expect(result.lineage).toBeUndefined()
  })
})

describe('selectProfiles with a lineage', () => {
  it('keeps a collection that has only lineage.json', () => {
    const collections = selectProfiles([
      file(`${TIMESTAMP}/lineage.json`, '{"relations": [], "columns": [], "rows": []}')
    ])
    expect(collections).toHaveLength(1)
  })
})
