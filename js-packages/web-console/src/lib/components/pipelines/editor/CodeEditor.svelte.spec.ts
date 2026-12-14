/**
 * The code editor:
 * - Pipeline code can contain connector credentials, so PostHog session replays must mask the
 *   code. The recorder shows the text under the `ph-mask` class as asterisks.
 * - The gutter marks the lines that differ from the code that runs, and the editor reports the
 *   files that differ.
 */
import { editor, Uri } from 'monaco-editor'
import { describe, expect, it } from 'vitest'
import { render } from 'vitest-browser-svelte'
import CodeEditorFixture from './CodeEditorFixture.svelte'

const CODE = "CREATE TABLE t (x INT) WITH ('connectors' = '[]');"

describe('CodeEditor', () => {
  it('masks the code in session replays', async () => {
    const { container } = render(CodeEditorFixture, { code: CODE })
    const codeLines = () => container.querySelector('.monaco-editor .view-lines')
    await expect.poll(() => codeLines()?.textContent).toContain('CREATE')
    expect(codeLines()?.closest('.ph-mask')).toBeInstanceOf(Element)
  })

  it('masks the hidden input of the editor in session replays', async () => {
    const { container } = render(CodeEditorFixture, { code: CODE })
    const hiddenInput = () => container.querySelector('.monaco-editor textarea')
    await expect.poll(hiddenInput).toBeTruthy()
    expect(hiddenInput()?.closest('.ph-mask')).toBeInstanceOf(Element)
  })
})

let pathCount = 0
const renderEditor = (props: {
  code: string
  original?: string
  otherCode?: string
  otherOriginal?: string
}) => {
  const path = `gutter-pipeline-${pathCount++}`
  const result = render(CodeEditorFixture, { ...props, path })
  const model = () => editor.getModel(Uri.file(`${path}/program.sql`))
  const changedFileNames = () =>
    result.container
      .querySelector('[data-testid="box-fixture-editor"]')!
      .getAttribute('data-changed-files')!
      .split(',')
      .filter(Boolean)
  return { ...result, model, changedFileNames }
}

/** The gutter classes of the model, as `line: class` */
const gutterMarks = (model: editor.ITextModel | null) =>
  (model?.getAllDecorations() ?? [])
    .filter((d) => d.options.linesDecorationsClassName)
    .map(
      (d) =>
        `${d.range.startLineNumber}-${d.range.endLineNumber}: ${d.options.linesDecorationsClassName}`
    )
    .sort()

describe('CodeEditor changed lines', () => {
  it('marks no line and no file without a text to compare with', async () => {
    const { model, changedFileNames, rerender } = renderEditor({ code: 'a\nb', original: 'a' })
    await expect.poll(() => gutterMarks(model())).toEqual(['2-2: line-change-added'])
    await expect.poll(changedFileNames).toEqual(['program.sql'])
    await rerender({ original: undefined })
    await expect.poll(() => gutterMarks(model())).toEqual([])
    await expect.poll(changedFileNames).toEqual([])
    // An edit does not mark the lines again
    model()!.setValue('a\nB')
    await expect.poll(() => gutterMarks(model())).toEqual([])
    expect(changedFileNames()).toEqual([])
  })

  it('marks added, changed and deleted lines in the gutter', async () => {
    const { model, container } = renderEditor({ code: 'x\na\nB\nc\ne', original: 'a\nb\nc\nd\ne' })
    await expect
      .poll(() => gutterMarks(model()))
      .toEqual(['1-1: line-change-added', '3-3: line-change-changed', '5-5: line-change-deleted'])
    // Monaco draws the marks in the gutter
    await expect
      .poll(() => container.querySelectorAll('.margin-view-overlays .line-change-added').length)
      .toBe(1)
  })

  it('marks a deletion at the end of the file on the last line', async () => {
    const { model } = renderEditor({ code: 'a\nb', original: 'a\nb\nc' })
    await expect.poll(() => gutterMarks(model())).toEqual(['2-2: line-change-deleted at-end'])
  })

  it('updates the marks and the changed files on each edit, before a save', async () => {
    const { model, changedFileNames, container } = renderEditor({ code: 'a', original: 'a' })
    await expect.poll(model).toBeTruthy()
    expect(changedFileNames()).toEqual([])
    expect(
      container.querySelector('[data-testid="box-fixture-tab"]')?.getAttribute('data-changed')
    ).toBe('false')

    model()!.setValue('a\nb')
    await expect.poll(() => gutterMarks(model())).toEqual(['2-2: line-change-added'])
    await expect.poll(changedFileNames).toEqual(['program.sql'])
    await expect
      .poll(() =>
        container.querySelector('[data-testid="box-fixture-tab"]')?.getAttribute('data-changed')
      )
      .toBe('true')

    // An edit back to the original text clears both
    model()!.setValue('a')
    await expect.poll(() => gutterMarks(model())).toEqual([])
    await expect.poll(changedFileNames).toEqual([])
  })

  it('compares a file that the editor did not open by its saved text', async () => {
    const { changedFileNames } = renderEditor({
      code: 'a',
      original: 'a',
      otherCode: 'fn f() {}',
      otherOriginal: ''
    })
    await expect.poll(changedFileNames).toEqual(['udf.rs'])
  })
})
