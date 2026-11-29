/**
 * Measures how much the hover changes the brightness of each interactive element.
 *
 * The test renders buttons, the TabsPanel tabs, the pipelines sidebar list and the
 * pipelines table, the header, the Start button and the runtime Update button (see
 * `HoverConsistencyFixture.svelte`), in the light and in the dark theme. For each element
 * it samples one background pixel in a screenshot before and during the hover, and
 * computes the step of the perceived brightness P = ln(Y + Y0) from the idle colour to the
 * hover colour, with Y the linear luminance and Y0 of the theme (see
 * `feldera-theme/hover.css`). Each step of an element that reacts must be near `STEP` of the
 * theme, negative (darker) on a light base and positive (lighter) on a dark base, so
 * that all hovers look equally strong. In the dark theme each lighter hover must also
 * reach the contrast ratio `DARK_CONTRAST` against the background next to the element.
 * A disabled or static element and a selected tab must not change. A press must reach
 * `PRESS_STEP`.
 *
 * The failure message holds the full table. Browser console output does not reach the
 * terminal. Debug screenshots go to `__screenshots__/HoverConsistency/` next to this file.
 *
 * A second test, one for each theme, compares each element with a reference image. The
 * image shows the element in the idle state, on hover and, for a button, on press. The
 * comparison accepts no change of a pixel, so that a refactor of the hover CSS cannot
 * change a shade. The reference images are in `playwright-snapshots/component/`.
 */

import 'feldera-theme/fd.css'
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest'
import { page, userEvent } from 'vitest/browser'
import { render } from 'vitest-browser-svelte'
import type { PipelineThumb } from '#lib/services/pipelineManager.ts'

type Theme = 'light' | 'dark'
/** Equal to `--hover-y0` of each theme in `feldera-theme/hover.css`. */
const Y0 = { light: 0.8, dark: 0.05 }
/** Equal to `--hover-k` and `--hover-down-power` of each theme, and to the press power. */
const K = { light: 1.077, dark: 1.45 }
const DOWN_POWER = { light: 1, dark: 1.6 }
const PRESS_POWER = 1.7
/** The step ln(K) of a lighter (`up`) and of a darker (`down`) hover or press. */
const stepsOf = (power: number) => {
  const of = (theme: Theme) => ({
    up: power * Math.log(K[theme]),
    down: power * DOWN_POWER[theme] * Math.log(K[theme])
  })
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
const SAVE_SCREENSHOTS = true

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

/** The table shows the time since the last status change. Five days keep its text the
 *  same in each run. */
const SINCE = new Date(Date.now() - 5 * 24 * 3600 * 1000)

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
  name: string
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
const probeOf = (name: string, el: HTMLElement, reacts = true): Probe => ({
  name,
  hover: el,
  sample: el,
  x: 4,
  y: middle(el),
  bgX: -4,
  reacts
})

const tabsOf = (i: number) =>
  byTestId(`box-hover-tabs-${i}`).querySelectorAll<HTMLElement>('[role="tab"]')

const probes = (): Probe[] => {
  const buttons = buttonSamples.map((sample, i) =>
    probeOf(sample.id, byTestId(`btn-hover-sample-${i}`))
  )
  // The second tab is not selected, so it shows the hover colour. The selected tab is on
  // its left, so the background pixel is on the right, on the empty tab bar.
  const tabs = tabVariants.map(({ variant, framed }, i) => {
    const tab = tabsOf(i)[1]
    const probe = probeOf(`tab ${variant} ${framed ? 'in panel' : 'on page'}`, tab)
    probe.bgX = tab.getBoundingClientRect().width + 4
    return probe
  })
  // The first row is not the current pipeline, so it shows the hover. The row has a 12px
  // left padding.
  const listRow = byTestId('box-hover-list').querySelector<HTMLElement>('a[href]')!
  // The first cell of a table row holds only a centred checkbox.
  const tableRow = byTestId('box-hover-table').querySelector<HTMLElement>('tbody tr')!
  const tableCell = tableRow.querySelector<HTMLElement>('td')!
  const chip = (tone: string) =>
    byTestId(`box-hover-chip-${tone}`).querySelector<HTMLElement>('button')!
  const dismiss = byTestId('box-hover-error-banner').querySelector<HTMLElement>('button')!
  const communityResources = [
    ...byTestId('box-hover-header').querySelectorAll<HTMLElement>('button')
  ].find((b) => b.textContent?.includes('Community Resources'))!
  const updateIn = (id: string) => byTestId(id).querySelector<HTMLElement>('button')!
  const chevronIn = (id: string) => byTestId(id).querySelector<HTMLElement>('.btn-split-toggle')!
  const banner = byTestId('box-hover-pipeline-banner')
  const bannerAction = [...banner.querySelectorAll<HTMLElement>('button')].find(
    (b) => b.textContent?.trim() === 'Restart'
  )!
  const selectedListRow =
    byTestId('box-hover-list').querySelector<HTMLElement>('a[aria-current="page"]')!
  return [
    probeOf('Start', byTestId('btn-hover-start')),
    probeOf('Update on banner', updateIn('box-hover-update-banner')),
    probeOf('Update in tooltip', updateIn('box-hover-update-tooltip')),
    probeOf('Community Resources', communityResources),
    probeOf('New Pipeline', byTestId('box-hover-new-pipeline').querySelector('button')!),
    probeOf('profile lock button', byTestId('btn-hover-lock')),
    probeOf('layout toggle on status bar', byTestId('btn-hover-layout-toggle')),
    probeOf('editor options on status bar', byTestId('btn-hover-editor-options')),
    probeOf('pipelines toggle on toolbar', byTestId('btn-hover-panel-toggle')),
    probeOf('Start split main', byTestId('btn-hover-split-start')),
    probeOf('Start split chevron', chevronIn('box-hover-split-start')),
    probeOf('Stop split main', byTestId('btn-hover-split-stop')),
    probeOf('Stop split chevron', chevronIn('box-hover-split-stop')),
    probeOf('Pause outlined btn-sm', byTestId('btn-hover-pause')),
    probeOf('btn-icon-sm tonal on page', byTestId('btn-hover-short-tonal')),
    probeOf('btn-icon-sm outlined on page', byTestId('btn-hover-short-outlined')),
    probeOf('clear storage in storage chip', byTestId('btn-hover-clear-storage')),
    probeOf('Pipeline ID copy on panel', updateIn('box-hover-copy-id')),
    probeOf('View profile split main', byTestId('btn-hover-view-profile')),
    probeOf('View profile split chevron', chevronIn('box-hover-split-profile')),
    probeOf(
      'pipeline banner dismiss',
      banner.querySelector<HTMLElement>('[aria-label^="Dismiss"]')!
    ),
    probeOf('pipeline banner action', bannerAction),
    probeOf('demo tile', updateIn('box-hover-demo-tile')),
    probeOf('hover-bg row in popup', byTestId('btn-hover-popup-row')),
    probeOf('hover-bg on surface-100-900', byTestId('btn-hover-conflict')),
    ...buttons,
    ...tabs,
    probeOf('pipelines sidebar row', listRow),
    {
      name: 'pipelines table row',
      hover: tableRow,
      sample: tableCell,
      x: 3,
      y: middle(tableCell),
      bgX: -4,
      reacts: true
    },
    probeOf('hover-bg menu row', byTestId('btn-hover-menu-row')),
    probeOf('transaction chip blue', chip('blue')),
    probeOf('transaction chip warning', chip('warning')),
    probeOf('error banner dismiss', dismiss),
    probeOf('disabled btn', byTestId('btn-hover-disabled'), false),
    probeOf('btn in disabled button', byTestId('box-hover-disabled-child'), false),
    probeOf('btn in aria-disabled link', byTestId('box-hover-aria-disabled-child'), false),
    probeOf('aria-disabled btn', byTestId('btn-hover-aria-disabled'), false),
    probeOf('static div.btn', byTestId('box-hover-static-btn'), false),
    probeOf('selected tab', tabsOf(0)[0], false),
    probeOf('selected sidebar row', selectedListRow, false)
  ]
}

/** Takes a screenshot of `grid` and draws it on a canvas. `path` also saves it to a file.
 *  A screenshot of a small element can show a different element with the same selector,
 *  so the test takes a screenshot of the whole grid. */
const shootGrid = async (grid: HTMLElement, path?: string) => {
  const shot: any = await page.screenshot({
    element: grid,
    base64: true,
    ...(path ? { path } : { save: false })
  })
  const base64: string = typeof shot === 'string' ? shot : shot.base64
  const bytes = Uint8Array.from(atob(base64), (c) => c.charCodeAt(0))
  const img = await createImageBitmap(new Blob([bytes], { type: 'image/png' }))
  const canvas = new OffscreenCanvas(img.width, img.height)
  const ctx = canvas.getContext('2d')!
  ctx.drawImage(img, 0, 0)
  const gridRect = grid.getBoundingClientRect()
  // The screenshot is in device pixels.
  return { canvas, ctx, gridRect, scale: img.width / gridRect.width }
}

/** Returns the sRGB colours of the pixel of `probe` and of its background pixel. */
const samplePixel = async (grid: HTMLElement, probe: Probe, path?: string) => {
  const { ctx, gridRect, scale } = await shootGrid(grid, path)
  const rect = probe.sample.getBoundingClientRect()
  const y = Math.round((rect.top - gridRect.top + probe.y) * scale)
  const at = (dx: number) => {
    const x = Math.round((rect.left - gridRect.left + dx) * scale)
    return [...ctx.getImageData(x, y, 1, 1).data.slice(0, 3)]
  }
  return { fill: at(probe.x), bg: at(probe.bgX) }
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
 *  next to the element. `expected` is the expected step, or ΔL for an element that must not change.
 *  `isOk` holds the result of the check of this row. */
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
  isOk: boolean
}

/** Without the low clip, APCA rates two equal colours at about ±2.7. The table shows 0. */
const contrastRatio = (a: number[], b: number[]) => (luminance(a) + 0.05) / (luminance(b) + 0.05)

const measure = (theme: Theme, idle: number[], hover: number[], bg: number[]) => ({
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

const formatTable = (rows: Row[]) => {
  const signed = (n: number, digits: number) => (n >= 0 ? '+' : '') + n.toFixed(digits)
  const header = `${'element'.padEnd(30)} ${'theme'.padEnd(5)} ${'bg'.padEnd(7)} ${'idle'.padEnd(7)} ${'hover'.padEnd(7)}     ΔL      Lc    step      C  ${'expected'.padEnd(20)} ok`
  const lines = rows.map(
    (r) =>
      `${r.name.padEnd(30)} ${r.theme.padEnd(5)} ${hex(r.bg)} ${hex(r.idle)} ${hex(r.hover)} ${signed(r.deltaL, 3).padStart(7)} ${signed(r.lc, 1).padStart(7)} ${signed(r.step, 3).padStart(7)} ${r.contrast.toFixed(3).padStart(6)}  ${r.expected.padEnd(20)} ${r.isOk ? 'yes' : 'NO'}`
  )
  const legend = `ΔL and Lc (plain APCA) are for reference. The test checks "step", the change of ln(Y + Y0), with Y0 ${Y0.light} (light) and ${Y0.dark} (dark). In the dark theme it also checks C, the contrast ratio of the hover against bg, or against idle for an element with its own fill ("fill").`
  const tolerance = `step tolerance ± ${TOLERANCE * 100}%, dark C tolerance ± ${DARK_CONTRAST_TOLERANCE}`
  return [legend, tolerance, header, ...lines].join('\n')
}

/** Renders the fixture and returns its grid. All of the grid must be in the viewport,
 *  because a screenshot shows only the part in the viewport. */
const renderFixture = async () => {
  render(HoverConsistencyFixture, {
    pipelines: [thumb('orders'), thumb('payments')]
  })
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
  await page.viewport(1900, 1060)
  document.documentElement.dataset.theme = 'feldera-modern-theme'
})

afterAll(() => {
  delete document.documentElement.dataset.theme
  document.documentElement.classList.remove('dark')
})

it('changes the APCA contrast by the same amount on hover of each element', async () => {
  const grid = await renderFixture()
  const unfreeze = freezeStyles()

  const rows: Row[] = []
  for (const theme of ['light', 'dark'] as const) {
    document.documentElement.classList.toggle('dark', theme === 'dark')
    await nextFrames()
    for (const probe of probes()) {
      await userEvent.unhover(probe.hover)
      await nextFrames()
      const { fill: idle, bg } = await samplePixel(grid, probe)
      await userEvent.hover(probe.hover)
      await nextFrames()
      // Chromium does not set `:hover` on the content of a disabled button.
      if (probe.reacts) {
        expect(probe.hover.matches(':hover'), `${probe.name} is hovered`).toBe(true)
      }
      const path = SAVE_SCREENSHOTS
        ? `__screenshots__/HoverConsistency/${theme}-${slug(probe.name)}.png`
        : undefined
      const { fill: hover } = await samplePixel(grid, probe, path)
      const change = measure(theme, idle, hover, bg)
      rows.push({
        name: probe.name,
        theme,
        idle,
        hover,
        ...change,
        ...checkProbe(probe, theme, idle, hover, change)
      })
    }
    rows.push(await measurePress(grid, theme))
    await userEvent.unhover(grid)
  }

  unfreeze()

  const failing = rows.filter((r) => !r.isOk)
  expect(failing.length, '\n' + formatTable(rows) + '\n').toBe(0)
}, 180_000)

/** Holds Space on a hovered button, which sets `:active` like a mouse press. The row
 *  compares the press with the idle button. */
const measurePress = async (grid: HTMLElement, theme: Theme): Promise<Row> => {
  const probe = probeOf('press', byTestId('btn-hover-press'))
  probe.x = probe.sample.getBoundingClientRect().width / 2
  await userEvent.unhover(probe.hover)
  await nextFrames()
  const { fill: idle, bg } = await samplePixel(grid, probe)
  // Firefox does not set `:active` on a key press, and `userEvent` has no mouse press.
  if (navigator.userAgent.includes('Firefox')) {
    const skipped = {
      hover: idle,
      bg,
      deltaL: 0,
      lc: 0,
      step: 0,
      contrast: 1,
      expected: 'skipped',
      isOk: true
    }
    return { name: probe.name, theme, idle, ...skipped }
  }
  await userEvent.hover(probe.hover)
  probe.hover.focus()
  await userEvent.keyboard('{Space>}')
  await nextFrames()
  expect(probe.hover.matches(':active'), 'the press button is active').toBe(true)
  const path = SAVE_SCREENSHOTS ? `__screenshots__/HoverConsistency/${theme}-press.png` : undefined
  const { fill: pressed } = await samplePixel(grid, probe, path)
  await userEvent.keyboard('{/Space}')
  probe.hover.blur()
  const change = measure(theme, idle, pressed, bg)
  return {
    name: probe.name,
    theme,
    idle,
    hover: pressed,
    ...change,
    ...checkStep(idle, change.step, PRESS_STEP[theme])
  }
}

/** The background around an element in its reference image, in CSS pixels. */
const CROP_MARGIN = 6
/** The gap between two states in a reference image, in CSS pixels. */
const STATE_GAP = 4
/** Any change of a pixel colour fails the comparison. A hover step in the light theme
 *  changes a channel by only about 15, which the default threshold of 0.1 accepts. */
const exactScreenshot = {
  comparatorOptions: { threshold: 0, allowedMismatchedPixels: 0 },
  timeout: 15_000
}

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

const nextFrames = () =>
  new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve)))

/** Copies `el` and `CROP_MARGIN` around it from a screenshot of the grid. */
const cropOf = async (grid: HTMLElement, el: HTMLElement) => {
  const { canvas, gridRect, scale } = await shootGrid(grid)
  const rect = el.getBoundingClientRect()
  const left = Math.max(0, Math.round((rect.left - gridRect.left - CROP_MARGIN) * scale))
  const top = Math.max(0, Math.round((rect.top - gridRect.top - CROP_MARGIN) * scale))
  const right = Math.min(
    canvas.width,
    Math.round((rect.right - gridRect.left + CROP_MARGIN) * scale)
  )
  const bottom = Math.min(
    canvas.height,
    Math.round((rect.bottom - gridRect.top + CROP_MARGIN) * scale)
  )
  return { canvas, left, top, width: right - left, height: bottom - top, scale }
}

/** Puts the crops side by side, with a grey gap between them, into an `<img>` on top of
 *  the page at 1:1 device pixels. */
const showStates = async (crops: Awaited<ReturnType<typeof cropOf>>[]) => {
  const gap = Math.round(STATE_GAP * crops[0].scale)
  const width = crops.reduce((sum, c) => sum + c.width, gap * (crops.length - 1))
  const height = Math.max(...crops.map((c) => c.height))
  const strip = new OffscreenCanvas(width, height)
  const ctx = strip.getContext('2d')!
  ctx.fillStyle = '#808080'
  ctx.fillRect(0, 0, width, height)
  let x = 0
  for (const c of crops) {
    ctx.drawImage(c.canvas, c.left, c.top, c.width, c.height, x, 0, c.width, c.height)
    x += c.width + gap
  }
  const img = document.createElement('img')
  img.src = URL.createObjectURL(await strip.convertToBlob({ type: 'image/png' }))
  img.style.cssText = `position: fixed; top: 0; left: 0; z-index: 9999; width: ${width / crops[0].scale}px; height: ${height / crops[0].scale}px`
  document.body.append(img)
  await img.decode()
  return img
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

/** Holds Space on the hovered button and returns the crop of the press. */
const cropOfPress = async (grid: HTMLElement, el: HTMLElement, name: string) => {
  const unblock = blockPressEvents()
  try {
    el.focus()
    await userEvent.keyboard('{Space>}')
    await nextFrames()
    expect(el.matches(':active'), `${name} is pressed`).toBe(true)
    return await cropOf(grid, el)
  } finally {
    await userEvent.keyboard('{/Space}')
    el.blur()
    unblock()
  }
}

/** The lines of a `toMatchScreenshot` error that tell how many pixels differ and where the
 *  images are, without the colour codes. */
const ANSI_COLOUR = new RegExp(String.fromCharCode(27) + '\\[[0-9;]*m', 'g')
const screenshotError = (e: unknown) =>
  (e as Error).message
    .replace(ANSI_COLOUR, '')
    .split('\n')
    .map((line) => line.trim())
    .filter((line) => line && !line.includes('toMatchScreenshot'))
    .join(' ')

// Each reference image shows one element in the idle state, on hover and, for a button
// that reacts, on press, from left to right. Firefox does not set `:active` on a key press.
describe.each(['light', 'dark'] as const)('the %s theme', (theme) => {
  it('keeps the idle, hover and press look of each element', async () => {
    const grid = await renderFixture()
    const unfreeze = freezeStyles()
    document.documentElement.classList.toggle('dark', theme === 'dark')
    await document.fonts.ready
    const failures: string[] = []
    try {
      for (const probe of probes()) {
        const el = probe.hover
        await userEvent.unhover(el)
        await nextFrames()
        const crops = [await cropOf(grid, el)]
        await userEvent.hover(el)
        await nextFrames()
        crops.push(await cropOf(grid, el))
        if (probe.reacts && el.matches('button') && !navigator.userAgent.includes('Firefox')) {
          crops.push(await cropOfPress(grid, el, probe.name))
        }
        await userEvent.unhover(el)
        const img = await showStates(crops)
        try {
          await expect
            .element(page.elementLocator(img))
            .toMatchScreenshot(`${theme}-${slug(probe.name).toLowerCase()}`, exactScreenshot)
        } catch (e) {
          failures.push(`${probe.name}: ${screenshotError(e)}`)
        } finally {
          URL.revokeObjectURL(img.src)
          img.remove()
        }
      }
    } finally {
      unfreeze()
      document.documentElement.classList.remove('dark')
    }
    expect(failures, '\n' + failures.join('\n') + '\n').toEqual([])
  }, 240_000)
})
