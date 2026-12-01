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
          if (original[key] !== values[key]) {
            current[key] = original[key] = values[key]
          }
        })
      })
    })
  }

  // The editor text on each keystroke. `current` updates only on Ctrl+S and blur.
  const editorText: Record<string, string> = $state({ ...values })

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

  /** Returns `true` only if `onSave` ran and succeeded. */
  const save = async () => {
    if (!onSave || isSaving || disabled || !hasChanges) {
      return false
    }
    isSaving = true
    try {
      await onSave({ ...editorText })
    } catch {
      // `onSave` reports the error to the user.
      return false
    } finally {
      isSaving = false
    }
    hasSaved = true
    return true
  }

  // The Save button closes the dialog after a save. Ctrl+S calls `save` and keeps the dialog open.
  const saveAndClose = async () => {
    if (await save()) {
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
    onCancel: onSave ? undefined : { name: 'Close' }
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
