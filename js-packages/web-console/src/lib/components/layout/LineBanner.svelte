<script lang="ts" module>
  export { BannerButton }
</script>

<script lang="ts">
  import type { Snippet } from '#lib/types/svelte.ts'

  // `--hover-base` is the fill under the dismiss button. On a gradient, it is the end colour.
  const variants = {
    formal:
      'bg-secondary-800 dark:bg-secondary-700 [--hover-base:var(--color-secondary-800)] dark:[--hover-base:var(--color-secondary-700)] text-surface-50 justify-between',
    aether:
      'bg-gradient-to-r from-orange-100 to-purple-100 dark:from-orange-800 dark:to-purple-900 [--hover-base:var(--color-purple-100)] dark:[--hover-base:var(--color-purple-900)] justify-between',
    error: 'preset-tonal-error justify-center'
  }

  const {
    start,
    center,
    end,
    variant = 'formal',
    dismiss,
    testid
  }: {
    start?: Snippet
    center?: Snippet
    end?: Snippet
    variant?: keyof typeof variants
    dismiss?: () => void
    testid?: string
  } = $props()
</script>

{#snippet BannerButton({
  text,
  ariaLabel,
  href,
  onclick,
  class: _class
}: {
  text?: string
  ariaLabel?: string
  href?: string
  onclick?: () => void
  class?: string
})}
  {#if onclick}
    <button
      {onclick}
      class="hover-bg -my-1 rounded bg-surface-50 px-2 py-1 text-sm text-dark [--hover-base:var(--color-surface-50)] {_class}"
      aria-label={ariaLabel}
    >
      {text}
    </button>
  {:else}
    <a
      {href}
      target="_blank"
      rel="noreferrer"
      class="hover-bg -my-1 rounded bg-surface-50 px-2 py-1 text-sm text-dark [--hover-base:var(--color-surface-50)] {_class}"
    >
      {text}
    </a>
  {/if}
{/snippet}

<div
  class="{variants[
    variant
  ]} flex min-h-9 flex-nowrap items-center gap-1 px-2 py-2 text-base font-medium sm:px-8"
  data-testid={testid}
>
  <div class="flex flex-nowrap items-center gap-2 sm:gap-6">
    {@render start?.()}
  </div>
  <div class="flex flex-nowrap items-center gap-2 sm:gap-6">
    {@render center?.()}
  </div>
  <div class="flex flex-nowrap items-center gap-2 sm:gap-6">
    {@render end?.()}
    {#if dismiss}
      <button
        onclick={dismiss}
        aria-label="Dismiss message"
        class="fd fd-x hover-bg rounded px-1 text-[20px]"
      ></button>
    {/if}
  </div>
</div>
