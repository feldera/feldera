// Tailwind class strings of the lineage nodes. Tune the highlight colors here.

export const relationBorderClass = {
  base: 'border-surface-200-800',
  related: 'border-tertiary-100-900',
  selected: 'border-tertiary-100-900'
} as const

/** Added to the border of a marked solid node. The ring is outside the box and adds 2px to the 2px border, with no layout shift.
 * Not used on a dashed node, where the background in the gaps of the dashes looks like a second border. */
export const relationRingClass = 'ring-2 ring-tertiary-100-900'

/** A node out of the traced lineage while a selection is active. */
export const untracedRelationClass = 'opacity-60'

export const relationHeaderClass = {
  base: 'bg-surface-100-900',
  selected: 'bg-tertiary-100-900'
} as const

export const connectorClass = {
  base: 'bg-surface-50-950',
  selected: 'bg-tertiary-100-900'
} as const

export const columnRowClass = {
  base: 'hover:bg-surface-100-900',
  related: 'bg-tertiary-100-900',
  selected: 'bg-tertiary-100-900 font-semibold'
} as const

export const edgeClass = {
  base: 'text-surface-300-700',
  highlighted: 'text-tertiary-100-900 [--vf-edge-width:3px]',
  /** Added to an edge that exists only because of row-only edges. */
  rowOnly: '[--vf-edge-dashed:1]'
} as const
