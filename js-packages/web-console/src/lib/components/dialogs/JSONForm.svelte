<script lang="ts">
  import felderaApiJsonSchemas from 'virtual:felderaApiJsonSchemas.json'
  import { MonacoEditor, registerFelderaMonaco } from 'common-ui'
  import * as MonacoImports from 'monaco-editor'
  import { editor } from 'monaco-editor'
  import { useCodeEditorSettings } from '#lib/compositions/pipelines/useCodeEditorSettings.svelte.ts'
  import { useDarkMode } from '#lib/compositions/useDarkMode.svelte.ts'
  import { useSkeletonTheme } from '#lib/compositions/useSkeletonTheme.svelte.ts'
  import { isMonacoEditorDisabled } from '#lib/functions/monacoEditor.ts'

  registerFelderaMonaco()

  let {
    filePath,
    onSubmit,
    onTextChange,
    value = $bindable(),
    readOnlyMessage,
    disabled,
    refreshOnChange = true
  }: {
    filePath: string
    // Absent for a read-only viewer. Ctrl+S then does nothing.
    onSubmit?: (json: string) => Promise<unknown>
    /** Called on every change of the editor text. `value` updates only on Ctrl+S and blur. */
    onTextChange?: (text: string) => void
    value?: string
    readOnlyMessage?: { value: string }
    disabled?: boolean
    refreshOnChange?: boolean
  } = $props()

  const theme = useSkeletonTheme()
  const darkMode = useDarkMode()
  const { editorFontSize } = useCodeEditorSettings()

  let currentModel: editor.ITextModel = $state(undefined!)
  let editorRef: editor.IStandaloneCodeEditor = $state()!

  const getValue = () => currentModel?.getValue() ?? ''

  const updateUpstream = () => {
    value = getValue()
  }

  const modelUri = $derived(MonacoImports.Uri.file(filePath))

  $effect(() => {
    if (!refreshOnChange) {
      return
    }
    value
    if (editor.getModel(modelUri)?.getValue() !== value) {
      if (value) {
        editor.getModel(modelUri)?.setValue(value)
      }
    }
  })

  $effect(() => {
    return () => {
      currentModel?.dispose()
      currentModel = undefined!
    }
  })

  $effect.pre(() => {
    const model = editor.getModel(modelUri) ?? editor.createModel(value ?? '', 'json', modelUri)
    currentModel = model
  })

  $effect(() => {
    if (!onTextChange) {
      return
    }
    const subscription = currentModel.onDidChangeContent(() => onTextChange(getValue()))
    return () => subscription.dispose()
  })
</script>

<!-- Pipeline config can contain secrets, such as `runtime_config.env`. PostHog session
     replays show the text under `ph-mask` as asterisks. -->
<div class="ph-mask h-full w-full">
  <MonacoEditor
    model={currentModel}
    jsonSchemas={felderaApiJsonSchemas}
    extras={{ isDarkMode: darkMode.current === 'dark' }}
    onready={(ref) => {
      ref.onKeyDown((e) => {
        if (e.code === 'KeyS' && (e.ctrlKey || e.metaKey)) {
          const currentValue = currentModel.getValue()
          updateUpstream()
          onSubmit?.(currentValue)
          e.preventDefault()
        }
      })

      // Update bound value when editor loses focus (avoiding keystroke updates)
      ref.onDidBlurEditorText(() => {
        setTimeout(() => updateUpstream())
      })
    }}
    bind:editor={editorRef}
    options={{
      fontFamily: theme.config.monospaceFontFamily,
      fontSize: editorFontSize.value,
      theme: darkMode.current === 'dark' ? 'feldera-dark' : 'feldera-light',
      automaticLayout: true,
      lineNumbersMinChars: 2,
      overviewRulerLanes: 0,
      hideCursorInOverviewRuler: true,
      overviewRulerBorder: false,
      scrollbar: {
        vertical: 'visible'
      },
      minimap: {
        enabled: false
      },
      stickyScroll: {
        enabled: false
      },
      scrollBeyondLastLine: false,
      readOnlyMessage,
      ...isMonacoEditorDisabled(disabled)
    }}
  />
</div>
