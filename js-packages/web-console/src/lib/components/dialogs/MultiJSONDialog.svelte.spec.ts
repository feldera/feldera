/**
 * Tests for MultiJSONDialog. With `onSave`, the dialog shows a Save button.
 * Without `onSave`, it shows a Close button and read-only editors. The pipeline
 * configurations popup omits `onSave` for a caller without `write:pipeline_config`.
 */

import { editor } from 'monaco-editor'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { page, userEvent } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import { useGlobalDialog } from '#lib/compositions/layout/useGlobalDialog.svelte.ts'
import MultiJSONDialog from './MultiJSONDialog.svelte'

const savedRuntimeConfig = '{\n  "a": 1\n}'

const baseProps = () => ({
  values: { runtimeConfig: savedRuntimeConfig, programConfig: '{}' },
  metadata: {
    runtimeConfig: {
      title: 'Runtime configuration',
      editorClass: 'h-24',
      filePath: 'file://p/RuntimeConfig.json'
    },
    programConfig: {
      title: 'Compilation configuration',
      editorClass: 'h-24',
      filePath: 'file://p/ProgramConfig.json'
    }
  },
  title: 'Configure test'
})

const saveButton = () => page.getByRole('button', { name: 'Save' })
const cancelButton = () => page.getByTestId('btn-dialog-cancel')
const savedMessage = () => page.getByTestId('box-dialog-saved')

const isRuntimeConfig = (model: editor.ITextModel | null) =>
  model?.uri.path.endsWith('RuntimeConfig.json')

/** Puts the cursor in the runtime config editor. */
const focusEditor = async () => {
  const runtimeEditor = () => editor.getEditors().find((e) => isRuntimeConfig(e.getModel()))
  await expect.poll(runtimeEditor).toBeDefined()
  runtimeEditor()!.focus()
}

/** Changes `"a": 1` to `"a": 12`, a valid JSON with a different value. */
const changeValue = async () => {
  await focusEditor()
  await userEvent.keyboard('{Control>}{Home}{/Control}{ArrowDown}{End}2')
}

const pressCtrlS = () => userEvent.keyboard('{Control>}s{/Control}')

/** The text in the runtime config editor. */
const runtimeEditorText = () => editor.getModels().find(isRuntimeConfig)?.getValue()

/** A promise that the test settles by hand. */
const deferred = () => {
  let resolve!: () => void
  const promise = new Promise<void>((res) => (resolve = res))
  return { promise, resolve }
}

/** Renders the dialog. Like the pipeline popup, a save passes the saved values back as `values`. */
const renderSavingDialog = (props: Record<string, unknown> = {}) => {
  const onSave = vi.fn(async (values: Record<string, string>) => {
    await dialog.rerender({ values: { ...values } })
  })
  const dialog = render(MultiJSONDialog, { ...baseProps(), onSave, ...props })
  return { dialog, onSave }
}

afterEach(() => {
  useGlobalDialog().dialog = null
})

describe('MultiJSONDialog.svelte', () => {
  describe('read-only mode', () => {
    it('renders the Save button when onSave is provided', async () => {
      render(MultiJSONDialog, { ...baseProps(), onSave: vi.fn(async () => {}) })
      await expect.element(saveButton()).toBeInTheDocument()
    })

    it('drops Save and shows a Close button when onSave is omitted', async () => {
      render(MultiJSONDialog, baseProps())
      await expect.element(saveButton()).not.toBeInTheDocument()
      await expect.element(cancelButton()).toHaveTextContent('Close')
    })
  })

  describe('Cancel button label', () => {
    it('says Close without changes and Cancel with changes', async () => {
      renderSavingDialog()
      await expect.element(cancelButton()).toHaveTextContent('Close')
      await changeValue()
      await expect.element(cancelButton()).toHaveTextContent('Cancel')
      await pressCtrlS()
      await expect.element(cancelButton()).toHaveTextContent('Close')
    })
  })

  describe('change detection', () => {
    it('disables Save and hides the saved message when the dialog opens', async () => {
      renderSavingDialog()
      await expect.element(saveButton()).toBeDisabled()
      await expect.element(savedMessage()).not.toBeInTheDocument()
    })

    it('enables Save after a change of a value', async () => {
      renderSavingDialog()
      await changeValue()
      await expect.element(saveButton()).toBeEnabled()
    })

    it('treats invalid JSON as a change', async () => {
      renderSavingDialog()
      await focusEditor()
      await userEvent.keyboard('{Control>}{End}{/Control}x')
      await expect.element(saveButton()).toBeEnabled()
    })

    it('keeps Save disabled after a change of only the formatting', async () => {
      renderSavingDialog()
      await focusEditor()
      await userEvent.keyboard('{Control>}{End}{/Control}{Enter}')
      // Wait for the edit to land, so the check below does not pass too early.
      await expect
        .poll(() => document.querySelectorAll('.monaco-editor')[0].querySelectorAll('.view-line'))
        .toHaveLength(4)
      await expect.element(saveButton()).toBeDisabled()
    })

    it('disables Save again when an undo restores the saved value', async () => {
      renderSavingDialog()
      await changeValue()
      await expect.element(saveButton()).toBeEnabled()
      await userEvent.keyboard('{Control>}z{/Control}')
      await expect.element(saveButton()).toBeDisabled()
    })

    it('enables Save on open when the values differ from savedValues', async () => {
      renderSavingDialog({
        values: { runtimeConfig: '{"a": 2}', programConfig: '{}' },
        savedValues: { runtimeConfig: savedRuntimeConfig, programConfig: '{}' }
      })
      await expect.element(saveButton()).toBeEnabled()
    })
  })

  describe('Save button', () => {
    it('saves the edited text and closes the dialog', async () => {
      const globalDialog = useGlobalDialog()
      globalDialog.dialog = (() => {}) as any
      const { onSave } = renderSavingDialog()
      await changeValue()
      await saveButton().click()
      await expect.poll(() => globalDialog.dialog).toBeNull()
      expect(onSave).toHaveBeenCalledExactlyOnceWith({
        runtimeConfig: '{\n  "a": 12\n}',
        programConfig: '{}'
      })
    })

    it('closes the dialog when the refreshed values have a different format', async () => {
      const globalDialog = useGlobalDialog()
      globalDialog.dialog = (() => {}) as any
      const onSave = vi.fn(async () => {
        await dialog.rerender({ values: { runtimeConfig: '{"a": 12}', programConfig: '{}' } })
      })
      const dialog = render(MultiJSONDialog, { ...baseProps(), onSave })
      await changeValue()
      await saveButton().click()
      await expect.poll(() => globalDialog.dialog).toBeNull()
    })

    it('keeps the dialog open and the edits typed during the save', async () => {
      const globalDialog = useGlobalDialog()
      const openDialog = (() => {}) as any
      globalDialog.dialog = openDialog
      const pendingSave = deferred()
      const onSave = vi.fn(async (values: Record<string, string>) => {
        await pendingSave.promise
        await dialog.rerender({ values: { ...values } })
      })
      const dialog = render(MultiJSONDialog, { ...baseProps(), onSave })
      await changeValue()
      await saveButton().click()
      await expect.poll(() => onSave.mock.calls.length).toBe(1)
      await focusEditor()
      await userEvent.keyboard('{Control>}{Home}{/Control}{ArrowDown}{End}3')
      pendingSave.resolve()
      await expect.element(saveButton()).not.toHaveAttribute('aria-disabled', 'true')
      expect(globalDialog.dialog).toBe(openDialog)
      expect(runtimeEditorText()).toBe('{\n  "a": 123\n}')
      await expect.element(saveButton()).toBeEnabled()
    })

    it('keeps the dialog open and Save enabled when the save fails', async () => {
      const globalDialog = useGlobalDialog()
      const openDialog = (() => {}) as any
      globalDialog.dialog = openDialog
      const onSave = vi.fn(async () => {
        throw new Error('save failed')
      })
      render(MultiJSONDialog, { ...baseProps(), onSave })
      await changeValue()
      await saveButton().click()
      await expect.poll(() => onSave.mock.calls.length).toBe(1)
      await expect.element(saveButton()).toBeEnabled()
      await expect.element(saveButton()).not.toHaveAttribute('aria-disabled', 'true')
      await expect.element(savedMessage()).not.toBeInTheDocument()
      expect(globalDialog.dialog).toBe(openDialog)
    })
  })

  describe('Ctrl+S', () => {
    it('saves, keeps the dialog open and shows the saved message', async () => {
      const globalDialog = useGlobalDialog()
      const openDialog = (() => {}) as any
      globalDialog.dialog = openDialog
      const { onSave } = renderSavingDialog()
      await changeValue()
      await pressCtrlS()
      await expect.element(savedMessage()).toHaveTextContent('Changes saved')
      await expect.element(saveButton()).toBeDisabled()
      expect(onSave).toHaveBeenCalledOnce()
      expect(globalDialog.dialog).toBe(openDialog)
    })

    it('hides the saved message after the next change', async () => {
      renderSavingDialog()
      await changeValue()
      await pressCtrlS()
      await expect.element(savedMessage()).toBeInTheDocument()
      await userEvent.keyboard('3')
      await expect.element(savedMessage()).not.toBeInTheDocument()
      await expect.element(saveButton()).toBeEnabled()
    })

    it('replaces the editor text with the refreshed values after a save', async () => {
      const onSave = vi.fn(async () => {
        await dialog.rerender({ values: { runtimeConfig: '{"a": 12}', programConfig: '{}' } })
      })
      const dialog = render(MultiJSONDialog, { ...baseProps(), onSave })
      await changeValue()
      await pressCtrlS()
      await expect.poll(runtimeEditorText).toBe('{"a": 12}')
      await expect.element(savedMessage()).toBeInTheDocument()
    })

    it('keeps the edits typed during the save when the values refresh', async () => {
      const pendingSave = deferred()
      const onSave = vi.fn(async () => {
        await pendingSave.promise
        await dialog.rerender({ values: { runtimeConfig: '{"a": 12}', programConfig: '{}' } })
      })
      const dialog = render(MultiJSONDialog, { ...baseProps(), onSave })
      await changeValue()
      await pressCtrlS()
      await userEvent.keyboard('3')
      pendingSave.resolve()
      await expect.element(saveButton()).not.toHaveAttribute('aria-disabled', 'true')
      expect(runtimeEditorText()).toBe('{\n  "a": 123\n}')
      await expect.element(savedMessage()).not.toBeInTheDocument()
      await expect.element(saveButton()).toBeEnabled()
    })

    it('keeps the dialog open without the saved message when the save fails', async () => {
      const globalDialog = useGlobalDialog()
      const openDialog = (() => {}) as any
      globalDialog.dialog = openDialog
      const onSave = vi.fn(async () => {
        throw new Error('save failed')
      })
      render(MultiJSONDialog, { ...baseProps(), onSave })
      await changeValue()
      await pressCtrlS()
      expect(onSave).toHaveBeenCalledOnce()
      await expect.element(saveButton()).toBeEnabled()
      await expect.element(savedMessage()).not.toBeInTheDocument()
      expect(globalDialog.dialog).toBe(openDialog)
    })

    it('keeps the edits of a failed save when the values refresh', async () => {
      const onSave = vi.fn(async () => {
        throw new Error('save failed')
      })
      const dialog = render(MultiJSONDialog, { ...baseProps(), onSave })
      await changeValue()
      await pressCtrlS()
      expect(onSave).toHaveBeenCalledOnce()
      await dialog.rerender({ values: { runtimeConfig: '{"a": 5}', programConfig: '{}' } })
      expect(runtimeEditorText()).toBe('{\n  "a": 12\n}')
    })

    it('does not save without changes', async () => {
      const { onSave } = renderSavingDialog()
      await focusEditor()
      await pressCtrlS()
      expect(onSave).not.toHaveBeenCalled()
      await expect.element(savedMessage()).not.toBeInTheDocument()
    })

    it('does not save while the dialog is disabled', async () => {
      const { onSave } = renderSavingDialog({
        disabled: true,
        savedValues: { runtimeConfig: '{"a": 2}', programConfig: '{}' }
      })
      await focusEditor()
      await pressCtrlS()
      expect(onSave).not.toHaveBeenCalled()
    })

    it('does not start a second save while one is in progress', async () => {
      const pendingSave = deferred()
      const onSave = vi.fn(() => pendingSave.promise)
      render(MultiJSONDialog, { ...baseProps(), onSave })
      await changeValue()
      await pressCtrlS()
      await expect.poll(() => onSave.mock.calls.length).toBe(1)
      await expect.element(saveButton()).toHaveAttribute('aria-disabled', 'true')
      await pressCtrlS()
      expect(onSave).toHaveBeenCalledOnce()
      pendingSave.resolve()
      await expect.element(saveButton()).toHaveAttribute('aria-disabled', 'false')
    })
  })
})
