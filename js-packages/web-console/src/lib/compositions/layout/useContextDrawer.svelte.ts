import type { Snippet } from '#lib/types/svelte.ts'

let drawerContent: Snippet | null = $state(null)
// Tailwind classes for the width of the drawer. `undefined` gives the default width.
let drawerWidth: string | undefined = $state()

export const useContextDrawer = () => {
  return {
    get content() {
      return drawerContent
    },
    /** Shows `value` in a drawer of the default width, or closes the drawer for `null`. */
    set content(value: typeof drawerContent) {
      drawerContent = value
      // The drawer keeps its width while it closes
      if (value) {
        drawerWidth = undefined
      }
    },
    get width() {
      return drawerWidth
    },
    /** Shows `content` in a drawer of the given width. */
    show(content: Snippet, { width }: { width?: string }) {
      drawerContent = content
      drawerWidth = width
    }
  }
}
