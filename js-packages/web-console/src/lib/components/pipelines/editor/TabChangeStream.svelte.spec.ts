import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import { usePipelineActionCallbacks } from '#lib/compositions/pipelines/usePipelineActionCallbacks.svelte.ts'
import { ServerDate } from '#lib/compositions/serverTime.ts'
import type { ExtendedPipeline } from '#lib/services/pipelineManager.ts'

// The egress streams stay open, and the tests push changes into the latest one
const egress = vi.hoisted(() => ({
  controllers: [] as ReadableStreamDefaultController<Uint8Array>[]
}))
vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({
  usePipelineManager: () => ({
    relationEgressStream: async () => {
      const stream = new ReadableStream<Uint8Array>({
        start: (controller) => {
          egress.controllers.push(controller)
        }
      })
      return { stream, cancel: () => {} }
    }
  })
}))

import TabChangeStream, { hasSelectedRelations } from './TabChangeStream.svelte'

const pipelineProp = (id: string, name: string, status: string) => ({
  current: {
    id,
    name,
    status,
    programInfo: {
      schema: {
        inputs: [
          {
            name: 't1',
            fields: [{ name: 'c1', case_sensitive: false, columntype: { type: 'INTEGER' } }]
          }
        ],
        outputs: []
      }
    }
  } as unknown as ExtendedPipeline
})

const sendInsert = () =>
  egress.controllers
    .at(-1)!
    .enqueue(
      new TextEncoder().encode(JSON.stringify({ json_data: [{ insert: { c1: 1 } }] }) + '\n')
    )

const sinceBanner = (since: Date) => `Changes since ${since.toLocaleTimeString()}.`

// The selections stay in module state after unmount and count toward the HTTP stream limit, so
// each test forgets its pipelines through the delete callbacks, even when it fails
let renderedNames: string[] = []
const renderTab = (name: string, status: string) => {
  renderedNames.push(name)
  return render(TabChangeStream, { pipeline: pipelineProp(name, name, status) })
}

// Tick the relation, then show the change stream: the test viewport is narrow, so the tab shows
// the mobile layout
const followRelation = async () => {
  await page.getByRole('checkbox').first().click()
  await page.getByText('Data stream').click()
}

describe('TabChangeStream.svelte', () => {
  // The clock stands still, so that the offset of the server clock is exactly 0 after each test
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['Date'] })
  })

  afterEach(async () => {
    ServerDate.sync(vi.getMockedSystemTime()!)
    vi.useRealTimers()
    for (const name of renderedNames) {
      for (const callback of usePipelineActionCallbacks().getAll('', 'delete')) {
        await callback(name)
      }
    }
    renderedNames = []
  })

  it('mounts and lists the relations of a stopped pipeline', async () => {
    render(TabChangeStream, {
      pipeline: pipelineProp('p-changestream-mount', 'p-changestream-mount', 'Stopped')
    })

    await expect.element(page.getByText('t1')).toBeInTheDocument()
  })

  it('tracks the selected relations of a pipeline that replaces a deleted one with the same name', async () => {
    const first = render(TabChangeStream, {
      pipeline: pipelineProp('id-old', 'p-recreate', 'Running')
    })
    await page.getByRole('checkbox').first().click()
    expect(hasSelectedRelations('id-old')).toBe(true)
    for (const callback of usePipelineActionCallbacks().getAll('', 'delete')) {
      await callback('p-recreate')
    }
    await first.unmount()

    render(TabChangeStream, { pipeline: pipelineProp('id-new', 'p-recreate', 'Running') })
    await page.getByRole('checkbox').first().click()
    expect(hasSelectedRelations('id-new')).toBe(true)
  })

  it('forgets a pipeline deleted without the delete callbacks when a new pipeline takes its name', async () => {
    const first = render(TabChangeStream, {
      pipeline: pipelineProp('id-stale', 'p-stale', 'Running')
    })
    await page.getByRole('checkbox').first().click()
    expect(hasSelectedRelations('id-stale')).toBe(true)
    // A delete from the home page or the API does not call the delete callbacks
    await first.unmount()
    const staleStartPaused = [...usePipelineActionCallbacks().getAll('p-stale', 'start_paused')]
    expect(staleStartPaused).toHaveLength(1)

    render(TabChangeStream, { pipeline: pipelineProp('id-fresh', 'p-stale', 'Running') })
    await expect.element(page.getByText('t1')).toBeInTheDocument()
    expect(hasSelectedRelations('id-stale')).toBe(false)
    const startPaused = usePipelineActionCallbacks().getAll('p-stale', 'start_paused')
    expect(startPaused).toHaveLength(1)
    expect(startPaused).not.toContain(staleStartPaused[0])
  })

  it.each([
    ['Running', 'No changes yet.'],
    ['Paused', 'No changes yet.'],
    ['Suspended', 'The selected tables and views have not emitted any new changes'],
    ['Stopped', 'The selected tables and views have not emitted any new changes']
  ])('shows the empty-stream hint of a %s pipeline', async (status, hint) => {
    renderTab(`p-changestream-empty-${status}`, status)
    await followRelation()

    await expect.element(page.getByText(hint)).toBeInTheDocument()
  })

  it('says it receives live data when a Running pipeline sends changes', async () => {
    renderTab('p-changestream-live-running', 'Running')
    await followRelation()
    sendInsert()

    await expect
      .element(page.getByText('Receiving live data. Some changes can be missing.'))
      .toBeInTheDocument()
  })

  it('does not say it receives live data when a Paused pipeline sends changes', async () => {
    renderTab('p-changestream-live-paused', 'Paused')
    await followRelation()
    sendInsert()

    await expect.element(page.getByText('Some changes can be missing.')).toBeInTheDocument()
    await expect.element(page.getByText('Receiving live data.')).not.toBeInTheDocument()
  })

  it('shows the changes since the time when all relations were unticked', async () => {
    const [first, second] = [new Date(2026, 11, 8, 13, 0, 0), new Date(2026, 11, 8, 14, 0, 0)]
    vi.setSystemTime(first)
    renderTab('p-changestream-since-untick', 'Running')
    await followRelation()
    sendInsert()
    await expect.element(page.getByText(sinceBanner(first))).toBeInTheDocument()

    vi.setSystemTime(second)
    await page.getByText('Tables and Views', { exact: true }).click()
    await page.getByRole('checkbox').first().click()
    await followRelation()
    sendInsert()

    await expect.element(page.getByText(sinceBanner(second))).toBeInTheDocument()
  })

  it('shows the changes since the time when the streams restarted', async () => {
    const [first, second] = [new Date(2026, 11, 8, 13, 0, 0), new Date(2026, 11, 8, 14, 0, 0)]
    vi.setSystemTime(first)
    const name = 'p-changestream-since-restart'
    renderTab(name, 'Running')
    await followRelation()
    sendInsert()
    await expect.element(page.getByText(sinceBanner(first))).toBeInTheDocument()

    vi.setSystemTime(second)
    for (const callback of usePipelineActionCallbacks().getAll(name, 'start_paused')) {
      await callback(name)
    }
    sendInsert()

    await expect.element(page.getByText(sinceBanner(second))).toBeInTheDocument()
  })

  it('shows the time of the changes on the server clock', async () => {
    const [client, server] = [new Date(2026, 11, 8, 13, 0, 0), new Date(2026, 11, 8, 14, 0, 0)]
    vi.setSystemTime(client)
    ServerDate.sync(server)
    renderTab('p-changestream-since-server', 'Running')
    await followRelation()
    sendInsert()

    await expect.element(page.getByText(sinceBanner(server))).toBeInTheDocument()
  })
})
