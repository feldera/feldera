<!--
  @component
  The files of the code editor: quiet text tabs, or one menu when the toolbar is narrow.
-->
<script lang="ts" module>
  export type FileTab = {
    name: string
    isCurrent: boolean
    isSaved: boolean
    /** Whether the file differs from the code that runs. */
    isChanged: boolean
    onclick: () => void
  }
</script>

<script lang="ts">
  import { fade } from 'svelte/transition'
  import Popup from '#lib/components/common/Popup.svelte'

  const { tabs, isMenu }: { tabs: FileTab[]; isMenu: boolean } = $props()

  const current = $derived(tabs.find((tab) => tab.isCurrent))
  // The menu button speaks for all files, so that a closed menu does not hide unsaved changes.
  const isAllSaved = $derived(tabs.every((tab) => tab.isSaved))
  const isAnyChanged = $derived(tabs.some((tab) => tab.isChanged))
</script>

<!-- An unsaved file gets a 10px ring after its name. A saved file that differs from the code
     that runs gets a green dot at the same place. -->
{#snippet mark(isSaved: boolean, isChanged: boolean)}
  {#if !isSaved || isChanged}
    <!-- The 6px box of the dot, so that the larger ring does not move the text -->
    <span class="relative size-1.5 shrink-0">
      {#if !isSaved}
        <span
          class="absolute -inset-0.5 rounded-full border-2 border-current"
          title="Unsaved changes"
          data-testid="box-file-tab-unsaved"
        ></span>
      {:else}
        <span
          class="absolute inset-0 rounded-full bg-(--line-change-added)"
          title="Differs from the code that runs"
          data-testid="box-file-tab-changed"
        ></span>
      {/if}
    </span>
  {/if}
{/snippet}

<div class="flex min-w-0 items-stretch pl-1">
  <div class="mr-1 h-4 w-px shrink-0 self-center bg-surface-950-50/15" aria-hidden="true"></div>
  {#if isMenu}
    <Popup wrapperClass="flex min-w-0 items-center">
      {#snippet trigger(toggle, isOpen)}
        <button
          class="hover-bg flex h-7 min-w-0 items-center gap-2 rounded px-2 text-base"
          onclick={toggle}
          aria-haspopup="true"
          aria-expanded={isOpen}
          aria-label="Files, {current?.name} is open"
          data-testid="btn-file-menu"
        >
          <span class="truncate">{current?.name}</span>
          {@render mark(isAllSaved, isAnyChanged)}
          <span class="fd fd-chevron-down text-[14px] text-surface-600-400"></span>
        </button>
      {/snippet}
      {#snippet content(close)}
        <div
          transition:fade={{ duration: 100 }}
          class="bg-white-dark absolute top-full left-0 z-30 flex w-44 flex-col rounded p-1 shadow-md dark:border dark:border-surface-950-50/10"
        >
          {#each tabs as tab (tab.name)}
            <button
              class="hover-bg flex h-9 items-center gap-2 rounded px-3 text-left"
              aria-current={tab.isCurrent}
              onclick={() => {
                close()
                tab.onclick()
              }}
              data-testid="btn-file-tab"
            >
              <span class="w-4 text-[16px] {tab.isCurrent ? 'fd fd-check' : ''}"></span>
              {tab.name}
              {@render mark(tab.isSaved, tab.isChanged)}
            </button>
          {/each}
        </div>
      {/snippet}
    </Popup>
  {:else}
    {#each tabs as tab (tab.name)}
      <!-- The line of the open file covers the bottom line of the toolbar. -->
      <button
        class="-mb-px flex items-center gap-2 border-b-2 px-2.5 text-base whitespace-nowrap {tab.isCurrent
          ? 'border-chart-line text-surface-950-50'
          : 'border-transparent text-surface-600-400 hover:text-surface-950-50'}"
        aria-current={tab.isCurrent}
        onclick={tab.onclick}
        data-testid="btn-file-tab"
      >
        {tab.name}
        {@render mark(tab.isSaved, tab.isChanged)}
      </button>
    {/each}
  {/if}
</div>
