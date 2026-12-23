import { afterEach, describe, expect, it } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import type { SystemError } from '#lib/compositions/health/systemErrors.ts'
import { useLayoutSettings } from '#lib/compositions/layout/useLayoutSettings.svelte.ts'
import type { ExtendedPipeline } from '#lib/services/pipelineManager.ts'
import TabPipelineErrors from './TabPipelineErrors.svelte'

const makeWarning = (index: number) =>
  ({
    message: `Warning ${index}: unused column\n  SELECT * FROM t${index}`,
    cause: {
      entityName: 'p-test',
      source: `#program.sql:${index + 1}`,
      report: undefined,
      tag: 'programError',
      body: undefined,
      warning: true
    }
  }) as SystemError

describe('TabPipelineErrors.svelte', () => {
  it('renders only the visible part of a long error list', async () => {
    const target = document.body.appendChild(document.createElement('div'))
    target.style.height = '400px'
    const errors = Array.from({ length: 5000 }, (_, i) => makeWarning(i))

    render(TabPipelineErrors, {
      target,
      props: { pipeline: { current: { name: 'p-test' } as ExtendedPipeline }, errors }
    })

    await expect.element(page.getByText('Warning 0:')).toBeVisible()
    const renderedCount = target.querySelectorAll('a[aria-label="Warning location"]').length
    expect(renderedCount).toBeGreaterThan(0)
    expect(renderedCount).toBeLessThan(100)
  })
})

describe('TabPipelineErrors.svelte with warnings and errors', () => {
  const makeError = (index: number) =>
    ({
      ...makeWarning(index),
      message: `Error ${index}: no such table`,
      cause: { ...makeWarning(index).cause, warning: false }
    }) as SystemError

  const renderErrors = (errors: SystemError[], hideWarnings = false) => {
    useLayoutSettings().hideWarnings.value = hideWarnings
    const target = document.body.appendChild(document.createElement('div'))
    target.style.height = '400px'
    render(TabPipelineErrors, {
      target,
      props: { pipeline: { current: { name: 'p-test' } as ExtendedPipeline }, errors }
    })
    return target
  }

  afterEach(() => (useLayoutSettings().hideWarnings.value = false))
  // The picture of the empty state has a `<title>` with the same text.
  const emptyText = () => document.querySelector('span.text-surface-600-400')?.textContent

  it('says there are no errors for an empty list', async () => {
    renderErrors([])
    await expect.poll(emptyText).toBe('No errors')
  })

  it('says the warnings are hidden when only warnings exist', async () => {
    renderErrors([makeWarning(0), makeWarning(1)], true)
    await expect.poll(emptyText).toBe('No errors, warnings hidden')
    expect(page.getByText('Warning 0:').elements()).toHaveLength(0)
  })

  it('shows only the errors when the warnings are hidden', async () => {
    const target = renderErrors([makeWarning(0), makeError(1), makeWarning(2)], true)
    await expect.element(page.getByText('Error 1:')).toBeVisible()
    expect(target.querySelectorAll('a[aria-label="Warning location"]')).toHaveLength(0)
    expect(target.querySelectorAll('a[aria-label="Error location"]')).toHaveLength(1)
  })

  it('shows one error', async () => {
    const target = renderErrors([makeError(0)])
    await expect.element(page.getByText('Error 0:')).toBeVisible()
    expect(target.querySelector('a[aria-label="Error location"]')?.getAttribute('href')).toBe(
      '#program.sql:1'
    )
  })

  it('renders the last error after a scroll to the end of a long list', async () => {
    const target = renderErrors(Array.from({ length: 5000 }, (_, i) => makeWarning(i)))
    await expect.element(page.getByText('Warning 0:')).toBeVisible()
    const scroller = target.querySelector<HTMLElement>('.scrollbar')!
    scroller.scrollTop = scroller.scrollHeight
    await expect.element(page.getByText('Warning 4999:')).toBeInTheDocument()
    expect(page.getByText('Warning 0:').elements()).toHaveLength(0)
  })
})
