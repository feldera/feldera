export interface TextMeasurer {
  /** Width in px. Results are cached per string. */
  measure(text: string): number
}

/** `font` is a CSS font shorthand, for example '12px Inter'. Waits until the font is loaded. */
export async function createTextMeasurer(font: string): Promise<TextMeasurer> {
  await document.fonts.load(font)
  const ctx = document.createElement('canvas').getContext('2d')!
  ctx.font = font
  const cache = new Map<string, number>()
  return {
    measure(text) {
      let w = cache.get(text)
      if (w === undefined) {
        w = ctx.measureText(text).width
        cache.set(text, w)
      }
      return w
    }
  }
}
