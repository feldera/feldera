/** What the pipeline toolbar shows at a width. The toolbar always stays on one row. */
export type ToolbarLayout = {
  /** The text of the storage status. Without it, only the icon shows. */
  hasStorageLabel: boolean
  /** A tab for each file. Without them, a menu lists the files. */
  hasFileTabs: boolean
  /** Text on the secondary buttons, and the storage and the settings outside the "..." menu. */
  hasLabels: boolean
  /** Text on the start button. */
  hasStartLabel: boolean
}

/**
 * The layout for the width of the toolbar itself, not of the screen, because the side panels
 * also take space. Each limit leaves room for the widest set of buttons of all pipeline statuses.
 */
export const toolbarLayout = (width: number): ToolbarLayout => ({
  hasStorageLabel: width >= 1080,
  hasFileTabs: width >= 960,
  hasLabels: width >= 760,
  hasStartLabel: width >= 520
})
