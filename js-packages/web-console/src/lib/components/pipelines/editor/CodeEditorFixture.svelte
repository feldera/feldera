<!--
  Renders the real CodeEditor in a test. This wrapper fills the required snippet
  props and gives the editor one writable file, and optionally a second file that the editor
  does not open.
-->
<script lang="ts">
  import CodeEditor from '#lib/components/pipelines/editor/CodeEditor.svelte'

  let {
    code,
    original,
    otherCode,
    otherOriginal,
    path = 'fixture-pipeline',
    class: sizeClass = 'h-96 w-200'
  }: {
    code: string
    /** The text to compare `program.sql` with */
    original?: string
    /** The text of `udf.rs`, which the editor does not open */
    otherCode?: string
    otherOriginal?: string
    /** The editor keeps the text of a path between renders, so each test needs its own path */
    path?: string
    class?: string
  } = $props()

  const files = $derived([
    {
      name: 'program.sql',
      language: 'feldera-sql' as const,
      access: {
        get current() {
          return code
        },
        set current(value: string) {
          code = value
        }
      },
      original
    },
    ...(otherCode === undefined
      ? []
      : [
          {
            name: 'udf.rs',
            language: 'rust' as const,
            access: {
              get current() {
                return otherCode!
              }
            },
            original: otherOriginal
          }
        ])
  ])
  let currentFileName = $state('program.sql')
  let changedFileNames: string[] = $state([])
</script>

<div
  class={sizeClass}
  data-testid="box-fixture-editor"
  data-changed-files={changedFileNames.join(',')}
>
  <CodeEditor {path} {files} bind:currentFileName bind:changedFileNames autoSave={false}>
    {#snippet codeEditor(textEditor)}
      {@render textEditor()}
    {/snippet}
    {#snippet fileTabs(tabs)}
      {#each tabs as { name, isChanged }}
        <span data-testid="box-fixture-tab" data-changed={isChanged}>{name}</span>
      {/each}
    {/snippet}
  </CodeEditor>
</div>
