/**
 * Checks how each interactive element reacts to the mouse pointer, in the light and in the dark
 * theme.
 *
 * `HoverConsistencyFixture.svelte` renders buttons, the TabsPanel tabs, the pipelines sidebar
 * list, the pipelines table, the header, the Start button and the runtime Update button. Each
 * theme has one test for each element. The test takes a screenshot of the element in the idle
 * state, on hover and, for a button, on press. It checks them in two ways:
 *
 * 1. It samples one background pixel, and computes the step of the perceived brightness
 *    P = ln(Y + Y0) from the idle colour to the hover colour, with Y the linear luminance and Y0
 *    of the theme (see `feldera-theme/hover.css`). The step of an element that reacts must be near
 *    `STEP` of the theme, negative (darker) on a light base and positive (lighter) on a dark base,
 *    so that all hovers look equally strong. In the dark theme a lighter hover must also reach the
 *    contrast ratio `DARK_CONTRAST` against the background next to the element. A disabled or
 *    static element and a selected tab must not change. A press must reach `PRESS_STEP`.
 *
 * 2. It compares the states with a reference image in `playwright-snapshots/component/`. The
 *    comparison accepts no change of a pixel, so that a refactor of the hover CSS cannot change a
 *    shade.
 */

import 'feldera-theme/fd.css'
import { mount, unmount } from 'svelte'
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest'
import { page, userEvent } from 'vitest/browser'
import { nextFrames } from '#lib/functions/vitest/eventLoop.ts'
import type { PipelineThumb } from '#lib/services/pipelineManager.ts'

type Theme = 'light' | 'dark'
/** Equal to `--hover-y0` of each theme in `feldera-theme/hover.css`. */
const Y0 = { light: 0.8, dark: 0.05 }
/** Equal to `--hover-k` of each theme, and to the press power. */
const K = { light: 1.077, dark: 1.45 }
const PRESS_POWER = 1.7
/** The step ln(K) of a lighter (`up`) and of a darker (`down`) hover or press. */
const stepsOf = (power: number) => {
  const of = (theme: Theme) => {
    const step = power * Math.log(K[theme])
    return { up: step, down: step }
  }
  return { light: of('light'), dark: of('dark') }
}
const STEP = stepsOf(1)
const PRESS_STEP = stepsOf(PRESS_POWER)
/** The contrast ratio (Y1 + 0.05) / (Y2 + 0.05) of a lighter hover against its background,
 *  with the flare 0.05 of WCAG. It is equal to K of the dark theme, because Y0 is 0.05. */
const DARK_CONTRAST = K.dark
const DARK_CONTRAST_TOLERANCE = 0.04
/** The largest relative error of a step. */
const TOLERANCE = 0.12
/** The largest |ΔL| of an element that must not react. */
const STATIC_MAX_DELTA_L = 0.005

const { PLATFORM_VERSION } = vi.hoisted(() => ({ PLATFORM_VERSION: '1.0.0' }))

// Table reads `page.data.feldera`. A version equal to each thumb's `platformVersion`
// keeps the runtime column in its "latest" state. The permissions show the Update button
// in the runtime banner and the New Pipeline button.
vi.mock('$app/state', () => ({
  page: {
    data: {
      feldera: {
        version: PLATFORM_VERSION,
        unstableFeatures: [],
        permissions: ['exec:runtime_upgrade', 'write:pipeline']
      }
    }
  }
}))
// The header renders without the profile menu, which needs the auth state.
vi.mock('#lib/components/auth/ProfileButton.svelte', () => ({ default: () => {} }))

import HoverConsistencyFixture, {
  buttonSamples,
  tabVariants
} from './HoverConsistencyFixture.svelte'

/** The table shows the time since the last status change, so the tests freeze the clock. */
const NOW = new Date(2026, 11, 8, 13)
const SINCE = new Date(2026, 11, 3, 13)

// Only the fields that List and Table read.
const thumb = (name: string): PipelineThumb =>
  ({
    name,
    description: '',
    tags: [],
    status: 'Stopped',
    storageStatus: 'Cleared',
    deploymentStatusSince: SINCE.toISOString(),
    programStatusSince: SINCE.toISOString(),
    deploymentError: undefined,
    platformVersion: PLATFORM_VERSION,
    programConfig: { runtime_version: null },
    deploymentResourcesStatus: 'Stopped',
    deploymentResourcesStatusSince: SINCE,
    deploymentRuntimeStatusDetails: { connector_stats: { num_errors: 0 } },
    connectors: { numErrors: 0 }
  }) as unknown as PipelineThumb

/** One element to measure. The test hovers `hover` and reads the pixel at `x`, `y` CSS
 *  pixels in `sample`, on the background away from text. `bgX` is the x of a pixel of
 *  the background next to `sample`, outside it. `reacts` is false for an element that
 *  must keep its look. */
type Probe = {
  hover: HTMLElement
  sample: HTMLElement
  x: number
  y: number
  bgX: number
  reacts: boolean
}

const byTestId = (id: string) => document.querySelector<HTMLElement>(`[data-testid="${id}"]`)!

const middle = (el: HTMLElement) => el.getBoundingClientRect().height / 2

/** A probe that hovers and samples the same element, 4px from its left edge. The
 *  background pixel is 4px to the left of the element. */
const probeOf = (el: HTMLElement, reacts = true): Probe => ({
  hover: el,
  sample: el,
  x: 4,
  y: middle(el),
  bgX: -4,
  reacts
})

const tabsOf = (i: number) =>
  byTestId(`box-hover-tabs-${i}`).querySelectorAll<HTMLElement>('[role="tab"]')

/** The first element in the area with test ID `id` that matches `selector`. */
const elementIn = (id: string, selector = 'button') =>
  byTestId(id).querySelector<HTMLElement>(selector)!

const buttonWithText = (id: string, text: string) =>
  [...byTestId(id).querySelectorAll<HTMLElement>('button')].find((b) =>
    b.textContent?.includes(text)
  )!

/** Each element by its name. The function finds it in the mounted fixture. */
const probes: [name: string, find: () => Probe][] = [
  ['Start', () => probeOf(byTestId('btn-hover-start'))],
  ['Update on banner', () => probeOf(elementIn('box-hover-update-banner'))],
  ['Update in tooltip', () => probeOf(elementIn('box-hover-update-tooltip'))],
  ['Community Resources', () => probeOf(buttonWithText('box-hover-header', 'Community Resources'))],
  ['New Pipeline', () => probeOf(elementIn('box-hover-new-pipeline'))],
  ['profile lock button', () => probeOf(byTestId('btn-hover-lock'))],
  ['layout toggle on status bar', () => probeOf(byTestId('btn-hover-layout-toggle'))],
  ['editor options on status bar', () => probeOf(byTestId('btn-hover-editor-options'))],
  ['pipelines toggle on toolbar', () => probeOf(byTestId('btn-hover-panel-toggle'))],
  ['Start split main', () => probeOf(byTestId('btn-hover-split-start'))],
  ['Start split chevron', () => probeOf(elementIn('box-hover-split-start', '.btn-split-toggle'))],
  ['Stop split main', () => probeOf(byTestId('btn-hover-split-stop'))],
  ['Stop split chevron', () => probeOf(elementIn('box-hover-split-stop', '.btn-split-toggle'))],
  ['Pause outlined btn-sm', () => probeOf(byTestId('btn-hover-pause'))],
  ['btn-icon-sm tonal on page', () => probeOf(byTestId('btn-hover-short-tonal'))],
  ['btn-icon-sm outlined on page', () => probeOf(byTestId('btn-hover-short-outlined'))],
  ['clear storage in storage chip', () => probeOf(byTestId('btn-hover-clear-storage'))],
  ['Pipeline ID copy on panel', () => probeOf(elementIn('box-hover-copy-id'))],
  ['View profile split main', () => probeOf(byTestId('btn-hover-view-profile'))],
  [
    'View profile split chevron',
    () => probeOf(elementIn('box-hover-split-profile', '.btn-split-toggle'))
  ],
  [
    'pipeline banner dismiss',
    () => probeOf(elementIn('box-hover-pipeline-banner', '[aria-label^="Dismiss"]'))
  ],
  ['pipeline banner action', () => probeOf(buttonWithText('box-hover-pipeline-banner', 'Restart'))],
  ['demo tile', () => probeOf(elementIn('box-hover-demo-tile'))],
  ['hover-bg row in popup', () => probeOf(byTestId('btn-hover-popup-row'))],
  ['hover-bg on surface-100-900', () => probeOf(byTestId('btn-hover-conflict'))],
  ...buttonSamples.map(({ id }, i): (typeof probes)[number] => [
    id,
    () => probeOf(byTestId(`btn-hover-sample-${i}`))
  ]),
  // The second tab is not selected, so it shows the hover colour. The selected tab is on
  // its left, so the background pixel is on the right, on the empty tab bar.
  ...tabVariants.map(({ variant, framed }, i): (typeof probes)[number] => [
    `tab ${variant} ${framed ? 'in panel' : 'on page'}`,
    () => {
      const tab = tabsOf(i)[1]
      return { ...probeOf(tab), bgX: tab.getBoundingClientRect().width + 4 }
    }
  ]),
  // The first row is not the current pipeline, so it shows the hover. The row has a 12px
  // left padding.
  ['pipelines sidebar row', () => probeOf(elementIn('box-hover-list', 'a[href]'))],
  [
    'pipelines table row',
    () => {
      const row = elementIn('box-hover-table', 'tbody tr')
      // The first cell of a table row holds only a centred checkbox.
      const cell = row.querySelector<HTMLElement>('td')!
      return { ...probeOf(cell), hover: row, x: 3 }
    }
  ],
  ['hover-bg menu row', () => probeOf(byTestId('btn-hover-menu-row'))],
  ['transaction chip blue', () => probeOf(elementIn('box-hover-chip-blue'))],
  ['transaction chip warning', () => probeOf(elementIn('box-hover-chip-warning'))],
  ['error banner dismiss', () => probeOf(elementIn('box-hover-error-banner'))],
  ['disabled btn', () => probeOf(byTestId('btn-hover-disabled'), false)],
  ['btn in disabled button', () => probeOf(byTestId('box-hover-disabled-child'), false)],
  ['btn in aria-disabled link', () => probeOf(byTestId('box-hover-aria-disabled-child'), false)],
  ['aria-disabled btn', () => probeOf(byTestId('btn-hover-aria-disabled'), false)],
  ['static div.btn', () => probeOf(byTestId('box-hover-static-btn'), false)],
  ['selected tab', () => probeOf(tabsOf(0)[0], false)],
  [
    'selected sidebar row',
    () => probeOf(elementIn('box-hover-list', 'a[aria-current="page"]'), false)
  ]
]

type Point = { x: number; y: number }
/** A part of the page, in whole CSS pixels. */
type Area = { left: number; top: number; width: number; height: number }

/** A screenshot of a part of the page. `scale` is its number of device pixels per CSS pixel. */
type Shot = { canvas: OffscreenCanvas; area: Area; scale: number }

/** The area of `el` and `CROP_MARGIN` around it, inside `grid`. */
const areaAround = (grid: HTMLElement, el: HTMLElement): Area => {
  const bounds = grid.getBoundingClientRect()
  const rect = el.getBoundingClientRect()
  const left = Math.max(bounds.left, Math.round(rect.left - CROP_MARGIN))
  const top = Math.max(bounds.top, Math.round(rect.top - CROP_MARGIN))
  const right = Math.min(bounds.right, Math.round(rect.right + CROP_MARGIN))
  const bottom = Math.min(bounds.bottom, Math.round(rect.bottom + CROP_MARGIN))
  return { left, top, width: right - left, height: bottom - top }
}

/** A transparent element over the part of the page that a screenshot shows. The selector of a probe
 *  can also match a different element, so a screenshot cannot name the probe itself. */
const shotArea = document.createElement('div')
shotArea.dataset.testid = 'box-hover-shot-area'

const shoot = async (area: Area): Promise<Shot> => {
  shotArea.style.cssText = `position: fixed; pointer-events: none; left: ${area.left}px; top: ${area.top}px; width: ${area.width}px; height: ${area.height}px`
  const base64 = await page.screenshot({ element: shotArea, save: false })
  const bytes = Uint8Array.from(atob(base64), (c) => c.charCodeAt(0))
  const image = await createImageBitmap(new Blob([bytes], { type: 'image/png' }))
  const canvas = new OffscreenCanvas(image.width, image.height)
  canvas.getContext('2d')!.drawImage(image, 0, 0)
  return { canvas, area, scale: image.width / area.width }
}

/** The sRGB colour of `shot` at a point of the page. */
const colorAt = ({ canvas, area, scale }: Shot, { x, y }: Point) => {
  const [left, top] = [x - area.left, y - area.top].map((offset) => Math.round(offset * scale))
  const [r, g, b, a] = canvas.getContext('2d')!.getImageData(left, top, 1, 1).data
  expect(a, `the point ${x}, ${y} is in the screenshot`).toBe(255)
  return [r, g, b]
}

const linear = (c: number) => ((c /= 255) <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4)

const oklabL = (rgb: number[]) => {
  const [R, G, B] = rgb.map(linear)
  const l = Math.cbrt(0.4122214708 * R + 0.5363325363 * G + 0.0514459929 * B)
  const m = Math.cbrt(0.2119034982 * R + 0.6806995451 * G + 0.1073969566 * B)
  const s = Math.cbrt(0.0883024619 * R + 0.2817188376 * G + 0.6299787005 * B)
  return 0.2104542553 * l + 0.793617785 * m - 0.0040720468 * s
}

const luminance = (rgb: number[]) => {
  const [R, G, B] = rgb.map(linear)
  return 0.2126 * R + 0.7152 * G + 0.0722 * B
}

/** APCA 0.0.98G-4g Lc of `text` on `background`, positive if the text is darker. The
 *  APCA low clip sets |Lc| < 7.3 to 0, so this function leaves it out to measure small
 *  hover changes. */
const apcaLc = (background: number[], text: number[]) => {
  const luminance = (rgb: number[]) => {
    const [R, G, B] = rgb.map(linear)
    const y = 0.2126729 * R + 0.7151522 * G + 0.072175 * B
    return y < 0.022 ? y + (0.022 - y) ** 1.414 : y
  }
  const bg = luminance(background)
  const txt = luminance(text)
  return bg > txt
    ? ((bg ** 0.56 - txt ** 0.57) * 1.14 - 0.027) * 100
    : ((bg ** 0.65 - txt ** 0.62) * 1.14 + 0.027) * 100
}

const hex = (rgb: number[]) => '#' + rgb.map((c) => c.toString(16).padStart(2, '0')).join('')
const slug = (s: string) => s.replace(/[^a-z0-9]+/gi, '-')

/** `lc` is the plain APCA Lc. `step` is the change of P = ln(Y + Y0) that the test
 *  checks. `contrast` is the contrast ratio of the hover against `bg`, the background
 *  next to the element. `expected` is the expected step, or ΔL for an element that must not
 *  change. */
type Row = {
  name: string
  theme: string
  idle: number[]
  hover: number[]
  bg: number[]
  deltaL: number
  lc: number
  step: number
  contrast: number
  expected: string
}

/** Without the low clip, APCA rates two equal colours at about ±2.7. The table shows 0. */
const contrastRatio = (a: number[], b: number[]) => (luminance(a) + 0.05) / (luminance(b) + 0.05)

const measure = (theme: Theme, idle: number[], hover: number[], bg: number[]) => ({
  idle,
  hover,
  bg,
  deltaL: oklabL(hover) - oklabL(idle),
  lc: hex(idle) === hex(hover) ? 0 : apcaLc(idle, hover),
  step: Math.log((luminance(hover) + Y0[theme]) / (luminance(idle) + Y0[theme])),
  contrast: contrastRatio(hover, bg)
})

/** Checks the step against `target`: negative on a light base (Y > 0.125, OKLab L > 0.5),
 *  positive on a dark base. */
const checkStep = (idle: number[], step: number, target: { up: number; down: number }) => {
  const isLight = luminance(idle) > 0.125
  const expected = isLight ? -target.down : target.up
  return {
    expected: (isLight ? '' : '+') + expected.toFixed(3),
    isOk: Math.abs(step - expected) <= TOLERANCE * Math.abs(expected)
  }
}

/** Checks the step. In the dark theme it also checks the contrast ratio of a lighter
 *  hover against the background next to the element. For an element with its own fill,
 *  such as a chip on the page, it checks the ratio against the idle fill. */
const checkHover = (
  theme: Theme,
  idle: number[],
  hover: number[],
  change: ReturnType<typeof measure>
) => {
  const result = checkStep(idle, change.step, STEP[theme])
  if (theme === 'dark' && luminance(idle) <= 0.125) {
    const hasOwnFill = Math.abs(oklabL(change.bg) - oklabL(idle)) > STATIC_MAX_DELTA_L
    const ratio = hasOwnFill ? contrastRatio(hover, idle) : change.contrast
    return {
      expected: `${result.expected} C${DARK_CONTRAST}${hasOwnFill ? ' fill' : ''}`,
      isOk: result.isOk && Math.abs(ratio - DARK_CONTRAST) <= DARK_CONTRAST_TOLERANCE
    }
  }
  return result
}

const checkProbe = (
  probe: Probe,
  theme: Theme,
  idle: number[],
  hover: number[],
  change: ReturnType<typeof measure>
) =>
  probe.reacts
    ? checkHover(theme, idle, hover, change)
    : {
        expected: `|ΔL|<${STATIC_MAX_DELTA_L}`,
        isOk: Math.abs(change.deltaL) < STATIC_MAX_DELTA_L
      }

/** The failure message of a row. */
const formatRow = (r: Row) => {
  const signed = (n: number, digits: number) => (n >= 0 ? '+' : '') + n.toFixed(digits)
  const header = `${'element'.padEnd(30)} ${'theme'.padEnd(5)} ${'bg'.padEnd(7)} ${'idle'.padEnd(7)} ${'hover'.padEnd(7)}     ΔL      Lc    step      C  ${'expected'.padEnd(20)}`
  const line = `${r.name.padEnd(30)} ${r.theme.padEnd(5)} ${hex(r.bg)} ${hex(r.idle)} ${hex(r.hover)} ${signed(r.deltaL, 3).padStart(7)} ${signed(r.lc, 1).padStart(7)} ${signed(r.step, 3).padStart(7)} ${r.contrast.toFixed(3).padStart(6)}  ${r.expected.padEnd(20)}`
  const legend = `ΔL and Lc (plain APCA) are for reference. The test checks "step", the change of ln(Y + Y0), with Y0 ${Y0.light} (light) and ${Y0.dark} (dark). In the dark theme it also checks C, the contrast ratio of the hover against bg, or against idle for an element with its own fill ("fill").`
  const tolerance = `step tolerance ± ${TOLERANCE * 100}%, dark C tolerance ± ${DARK_CONTRAST_TOLERANCE}`
  return ['', legend, tolerance, header, line, ''].join('\n')
}

/** Returns the grid of the fixture. All of the grid must be in the viewport, because a screenshot
 *  shows only the part in the viewport. */
const shownGrid = async () => {
  await expect.poll(() => document.querySelectorAll('tbody tr[data-testid]').length).toBe(2)
  const grid = byTestId('box-hover-grid')
  const { right, bottom } = grid.getBoundingClientRect()
  expect(
    right <= window.innerWidth && bottom <= window.innerHeight,
    `the grid (right ${right}, bottom ${bottom}) fits in the viewport (${window.innerWidth}x${window.innerHeight})`
  ).toBe(true)
  return grid
}

beforeAll(async () => {
  vi.useFakeTimers({ toFake: ['Date'], now: NOW })
  await page.viewport(1900, 1060)
  document.documentElement.dataset.theme = 'feldera-modern-theme'
})

afterAll(() => {
  vi.useRealTimers()
  delete document.documentElement.dataset.theme
})

/** The background around an element in its screenshot, in CSS pixels. */
const CROP_MARGIN = 6
/** The gap between two states in a reference image, in CSS pixels. */
const STATE_GAP = 4
/** Any change of a pixel colour fails the comparison. A hover step in the light theme
 *  changes a channel by only about 15, which the default threshold of 0.1 accepts. */
const exactScreenshot = { comparatorOptions: { threshold: 0, allowedMismatchedPixels: 0 } }

/** Removes transitions, animations, the text caret and the focus outline, so that each
 *  screenshot shows the final colours. Returns the function that removes the style. */
const freezeStyles = () => {
  const style = document.createElement('style')
  style.textContent = `*, *::before, *::after {
    transition: none !important;
    animation: none !important;
    caret-color: transparent !important;
    outline: none !important;
  }`
  document.head.append(style)
  return () => style.remove()
}

/** Stops the events of a press, so that the press does not open a menu, select a tab or
 *  follow a link. Returns the function that removes the listeners. */
const blockPressEvents = () => {
  const types = ['focus', 'focusin', 'keydown', 'keyup', 'click'] as const
  const block = (e: Event) => {
    e.stopImmediatePropagation()
    if (e.type === 'click') {
      e.preventDefault()
    }
  }
  types.forEach((type) => window.addEventListener(type, block, true))
  return () => types.forEach((type) => window.removeEventListener(type, block, true))
}

/** Holds Space on the hovered button, which sets `:active` like a mouse press. */
const shootPress = async (grid: HTMLElement, el: HTMLElement) => {
  const unblock = blockPressEvents()
  try {
    el.focus()
    await userEvent.keyboard('{Space>}')
    await nextFrames(2)
    expect(el.matches(':active'), 'the button is pressed').toBe(true)
    return await shoot(areaAround(grid, el))
  } finally {
    await userEvent.keyboard('{/Space}')
    el.blur()
    unblock()
  }
}

/** Firefox does not set `:active` on a key press, and `userEvent` has no mouse press. */
const canPress = !navigator.userAgent.includes('Firefox')

/** Takes the screenshots of one probe. `colorsOf` returns the colours of its `x` and of its `bgX`.
 *
 *  Chromium paints a rounded corner one shade lighter after a hover than before the first one. So
 *  the reference images depend on the order of the steps, and on the elements before this one. */
const shootProbe = async (grid: HTMLElement, probe: Probe) => {
  const el = probe.hover
  const { left, top } = probe.sample.getBoundingClientRect()
  const colorsOf = (shot: Shot) => {
    const y = top + probe.y
    return {
      fill: colorAt(shot, { x: left + probe.x, y }),
      bg: colorAt(shot, { x: left + probe.bgX, y })
    }
  }
  await userEvent.unhover(el)
  await nextFrames(2)
  const idle = await shoot(areaAround(grid, el))
  await userEvent.hover(el)
  await nextFrames(2)
  // Chromium does not set `:hover` on the content of a disabled button.
  if (probe.reacts) {
    expect(el.matches(':hover'), 'the element is hovered').toBe(true)
  }
  const hover = await shoot(areaAround(grid, el))
  const press =
    canPress && probe.reacts && el.matches('button') ? await shootPress(grid, el) : undefined
  return { idle, hover, press, colorsOf }
}

/** Puts the screenshots side by side, with a grey gap between them, into an `<img>` on top of
 *  the page at 1:1 device pixels. */
const showStates = async (shots: Shot[]) => {
  const { scale } = shots[0]
  const gap = Math.round(STATE_GAP * scale)
  const width = shots.reduce((sum, { canvas }) => sum + canvas.width, gap * (shots.length - 1))
  const height = Math.max(...shots.map(({ canvas }) => canvas.height))
  const strip = new OffscreenCanvas(width, height)
  const ctx = strip.getContext('2d')!
  ctx.fillStyle = '#808080'
  ctx.fillRect(0, 0, width, height)
  let x = 0
  for (const { canvas } of shots) {
    ctx.drawImage(canvas, x, 0)
    x += canvas.width + gap
  }
  const img = document.createElement('img')
  img.src = URL.createObjectURL(await strip.convertToBlob({ type: 'image/png' }))
  img.style.cssText = `position: fixed; top: 0; left: 0; z-index: 9999; width: ${width / scale}px; height: ${height / scale}px`
  document.body.append(img)
  await img.decode()
  return img
}

describe.each(['light', 'dark'] as const)('the %s theme', (theme) => {
  beforeAll(async () => {
    const target = document.createElement('div')
    document.body.append(target, shotArea)
    const unfreeze = freezeStyles()
    document.documentElement.classList.toggle('dark', theme === 'dark')
    const pipelines = [thumb('orders'), thumb('payments')]
    const fixture = mount(HoverConsistencyFixture, { target, props: { pipelines } })
    await nextFrames(2)
    await document.fonts.ready
    return async () => {
      await unmount(fixture)
      target.remove()
      shotArea.remove()
      unfreeze()
      document.documentElement.classList.remove('dark')
    }
  })

  // The reference image shows the states from left to right.
  it.each(probes)('keeps the hover step and the look of: %s', async (name, find) => {
    const grid = await shownGrid()
    const probe = find()
    const { idle, hover, press, colorsOf } = await shootProbe(grid, probe)
    const { fill, bg } = colorsOf(idle)
    const hoverFill = colorsOf(hover).fill
    const change = measure(theme, fill, hoverFill, bg)
    const { expected, isOk } = checkProbe(probe, theme, fill, hoverFill, change)
    expect.soft(isOk, formatRow({ name, theme, expected, ...change })).toBe(true)

    const img = await showStates(press ? [idle, hover, press] : [idle, hover])
    try {
      await expect
        .element(page.elementLocator(img))
        .toMatchScreenshot(`${theme}-${slug(name).toLowerCase()}`, exactScreenshot)
    } finally {
      URL.revokeObjectURL(img.src)
      img.remove()
    }
  })

  it.runIf(canPress)('darkens or lightens a pressed button more than a hovered one', async () => {
    const grid = await shownGrid()
    const button = byTestId('btn-hover-press')
    const probe = { ...probeOf(button), x: button.getBoundingClientRect().width / 2 }
    const { idle, press, colorsOf } = await shootProbe(grid, probe)
    const { fill, bg } = colorsOf(idle)
    const change = measure(theme, fill, colorsOf(press!).fill, bg)
    const { expected, isOk } = checkStep(fill, change.step, PRESS_STEP[theme])
    expect(isOk, formatRow({ name: 'press', theme, expected, ...change })).toBe(true)
  })
})
