<script lang="ts">
  import JSONbig from 'true-json-bigint'
  import GenericDialog from '#lib/components/dialogs/GenericDialog.svelte'
  import JsonForm from '#lib/components/dialogs/JSONForm.svelte'
  import { useGlobalDialog } from '#lib/compositions/layout/useGlobalDialog.svelte.ts'

  const {
    values,
    savedValues = values,
    metadata,
    onSave,
    title,
    disabled,
    disabledMessage,
    refreshOnChange = true
  }: {
    values: Record<string, string>
    /** The saved config. Save is disabled while the editors match it. Defaults to `values`. */
    savedValues?: Record<string, string>
    metadata?: Record<
      string,
      { title?: string; editorClass?: string; filePath?: string; readOnlyMessage?: string }
    >
    /** Shows its own error and rejects if the save fails. Without `onSave` the dialog is read-only. */
    onSave?: (values: Record<string, string>) => Promise<void>
    title: string
    disabled?: boolean
    disabledMessage?: string
    refreshOnChange?: boolean
  } = $props()

  const globalDialog = useGlobalDialog()

  // The editor text on each keystroke. `current` updates only on Ctrl+S and blur.
  const editorText: Record<string, string> = $state({ ...values })
  // The text of the last save that `onSave` started. It is `null` after a failed save.
  let sentText: Record<string, string> | null = null
  // The text that a refresh wrote into the editors after the last save started.
  let refreshedText: Record<string, string> = {}
  // Unchanged text, or text that is already saved, is safe to replace.
  const hasUnsavedEdits = (key: string, previousValue: string) =>
    editorText[key] !== previousValue && editorText[key] !== sentText?.[key]

  let current = $state(values)
  {
    let original = $state(refreshOnChange ? values : undefined)
    $effect(() => {
      if (original === undefined) {
        return
      }
      values
      $effect.root(() => {
        Object.keys(values).forEach((key) => {
          if (original[key] === values[key]) {
            return
          }
          // A refresh during or after a save must not replace the edits typed meanwhile.
          if (!hasUnsavedEdits(key, original[key])) {
            current[key] = values[key]
            refreshedText[key] = values[key]
          }
          original[key] = values[key]
        })
      })
    })
  }

  // Ignores the formatting, so a reformatted but equal JSON is not a change.
  const normalizeJson = (text: string) => {
    try {
      return JSONbig.stringify(JSONbig.parse(text))
    } catch {
      return text
    }
  }
  const hasChanges = $derived(
    Object.keys(savedValues).some(
      (key) => normalizeJson(editorText[key]) !== normalizeJson(savedValues[key])
    )
  )

  let isSaving = $state(false)
  let hasSaved = $state(false)

  /** Returns the saved text, or `null` if `onSave` did not run or failed. */
  const save = async () => {
    if (!onSave || isSaving || disabled || !hasChanges) {
      return null
    }
    isSaving = true
    const text = { ...editorText }
    sentText = text
    refreshedText = {}
    try {
      await onSave(text)
    } catch {
      // `onSave` reports the error to the user.
      sentText = null
      return null
    } finally {
      isSaving = false
    }
    hasSaved = true
    return text
  }

  // The Save button closes the dialog after a save. Ctrl+S calls `save` and keeps the dialog open.
  // Edits typed during the save keep the dialog open, so that they are not lost.
  // Text that the refresh wrote is not an edit, also if its format is different.
  const saveAndClose = async () => {
    const text = await save()
    const isEditedDuringSave =
      text &&
      Object.keys(text).some(
        (key) => editorText[key] !== text[key] && editorText[key] !== refreshedText[key]
      )
    if (text && !isEditedDuringSave) {
      globalDialog.dialog = null
    }
  }
</script>

<GenericDialog
  content={{
    title,
    onSuccess: onSave
      ? {
          name: 'Save',
          callback: saveAndClose,
          // Without changes Save is also disabled, but the hint applies only to `disabled`.
          disabledMessage: disabled ? disabledMessage : undefined,
          inProgress: isSaving
        }
      : undefined,
    // "Cancel" only when it discards changes.
    onCancel: { name: onSave && hasChanges ? 'Cancel' : 'Close' }
  }}
  disabled={disabled || !hasChanges}
>
  {#snippet footerStatus()}
    {#if hasSaved && !hasChanges}
      <span class="text-surface-600-400" data-testid="box-dialog-saved">Changes saved</span>
    {/if}
  {/snippet}
  {#each Object.keys(current) as key}
    <span class="font-normal">{metadata?.[key].title ?? ''}</span>
    <div class={metadata?.[key].editorClass}>
      <JsonForm
        filePath={metadata?.[key].filePath ?? key}
        onSubmit={onSave ? save : undefined}
        onTextChange={(text) => (editorText[key] = text)}
        bind:value={current[key]}
        readOnlyMessage={metadata?.[key]?.readOnlyMessage
          ? { value: metadata[key].readOnlyMessage }
          : undefined}
        disabled={disabled || !onSave}
      ></JsonForm>
    </div>
  {/each}
</GenericDialog>
