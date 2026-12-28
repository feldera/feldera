<script lang="ts">
  import { connectorIcon } from './connectorIcons'

  const { transport, class: className = '' }: { transport: string; class?: string } = $props()

  const icon = $derived(connectorIcon(transport))
</script>

{#if 'logo' in icon}
  <icon.logo class="shrink-0 fill-current {className}" aria-hidden="true"></icon.logo>
{:else}
  <span class="fd {icon.fdClass} shrink-0 {className}" aria-hidden="true"></span>
{/if}
