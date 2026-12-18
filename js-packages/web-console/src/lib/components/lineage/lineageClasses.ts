// Tailwind class strings of the lineage nodes. Tune the highlight colors here.

export const relationBorderClass = {
  base: 'border-surface-200-800',
  // The ring is outside the box and adds 2px to the 2px border, with no layout shift.
  related: 'border-tertiary-100-900 ring-2 ring-tertiary-100-900',
  selected: 'border-tertiary-100-900 ring-2 ring-tertiary-100-900'
} as const

export const relationHeaderClass = {
  base: 'bg-surface-100-900',
  selected: 'bg-tertiary-100-900'
} as const

export const columnRowClass = {
  base: 'hover:bg-surface-100-900',
  related: 'bg-tertiary-100-900',
  selected: 'bg-tertiary-100-900 font-semibold'
} as const

export const edgeClass = {
  base: 'text-surface-300-700',
  highlighted: 'text-tertiary-100-900 [stroke-width:3px]'
} as const
