<script lang="ts">
  import { editor, KeyCode, KeyMod } from 'monaco-editor'
  import { onDestroy, onMount } from 'svelte'

  let {
    original,
    modified,
    options,
    onsave
  }: {
    /** The text to compare with. Read-only. */
    original: string
    /** The model on the right side. The user edits it as in the normal editor. */
    modified: editor.ITextModel
    options?: editor.IDiffEditorConstructionOptions
    /** Called on Ctrl+S in the right side */
    onsave?: () => void
  } = $props()

  let container: HTMLDivElement
  let diffEditor: editor.IStandaloneDiffEditor | undefined = $state()
  // Update the text of one model, so that a change of `original` does not recreate the diff view
  const originalModel = editor.createModel(original, modified.getLanguageId())

  $effect(() => {
    if (originalModel.getValue() !== original) {
      originalModel.setValue(original)
    }
  })

  $effect(() => {
    diffEditor?.setModel({ original: originalModel, modified })
  })

  $effect(() => {
    diffEditor?.updateOptions(options ?? {})
  })

  onMount(() => {
    diffEditor = editor.createDiffEditor(container, {
      originalEditable: false,
      automaticLayout: true,
      ...options
    })
    diffEditor.getModifiedEditor().addCommand(KeyMod.CtrlCmd | KeyCode.KeyS, () => onsave?.())
  })

  onDestroy(() => {
    // Dispose the editor before the model it shows. The modified model belongs to the caller.
    diffEditor?.dispose()
    originalModel.dispose()
  })
</script>

<div class="h-full w-full" bind:this={container}></div>
