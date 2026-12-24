/**
 * Tests for the pipeline editor's support bundle dropdown: the menu entries specific to
 * the editor, and the two ways a bundle reaches the viewer from here.
 * `showOpenFilePicker` gives back a handle, which the history stores as it is, and an
 * `<input type=file>` gives back a `File`, of which the history keeps a copy.
 */

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { render } from 'vitest-browser-svelte'

type AddToBundleHistory = typeof import('#lib/services/supportBundleHistory.ts').addToBundleHistory

const {
  addToBundleHistory,
  cancelHandoff,
  downloadPipelineSupportBundle,
  openRemoteBundleTab,
  openStoredBundleTab,
  openUploadBundleTab,
  realHistory,
  sendBundle,
  showOpenFilePicker
} = vi.hoisted(() => {
  const sendBundle = vi.fn(async (_bundle: ArrayBuffer) => {})
  const cancelHandoff = vi.fn()
  return {
    addToBundleHistory: vi.fn<AddToBundleHistory>(),
    cancelHandoff,
    downloadPipelineSupportBundle: vi.fn(() => ({
      dataPromise: Promise.resolve({}),
      cancel: vi.fn()
    })),
    openRemoteBundleTab: vi.fn(),
    openStoredBundleTab: vi.fn(),
    openUploadBundleTab: vi.fn(() => ({ send: sendBundle, cancel: cancelHandoff })),
    // Filled in by the `supportBundleHistory` mock factory below.
    realHistory: { addToBundleHistory: null as unknown as AddToBundleHistory },
    sendBundle,
    showOpenFilePicker: vi.fn()
  }
})

vi.mock('#lib/compositions/profileBundleHandoff.ts', () => ({
  openRemoteBundleTab,
  openUploadBundleTab,
  openStoredBundleTab,
  receiveUploadedBundle: vi.fn()
}))
/**
 * Only `addToBundleHistory` is replaced, and it runs the real one unless a test says
 * otherwise, so the tests below still write to and read from IndexedDB. The stub is
 * here for the one case that cannot be staged with a real file: a history that refuses
 * the bundle, which needs an archive over `maxCachedBundleBytes` or a browser out of
 * storage quota.
 */
vi.mock('#lib/services/supportBundleHistory.ts', async (importOriginal) => {
  const actual = await importOriginal<typeof import('#lib/services/supportBundleHistory.ts')>()
  realHistory.addToBundleHistory = actual.addToBundleHistory
  return { ...actual, addToBundleHistory }
})
vi.mock('#lib/compositions/usePipelineManager.svelte.ts', () => ({
  usePipelineManager: () => ({ downloadPipelineSupportBundle })
}))

// These imports come after the vi.mock calls above, so that the mocks are in place.
import GlobalModal from '#lib/components/dialogs/GlobalModal.svelte'
import { useGlobalDialog } from '#lib/compositions/layout/useGlobalDialog.svelte.ts'
import { clearBundleHistory, listBundleHistory } from '#lib/services/supportBundleHistory.ts'
import { fakeHandle } from '#lib/services/testSupportBundleHelpers.ts'
import DownloadSupportBundle from './DownloadSupportBundle.svelte'

const PIPELINE = 'my-pipeline'

let mounted: { unmount: () => Promise<void> } | undefined

const renderControls = () => {
  const rendered = render(DownloadSupportBundle, { pipelineName: PIPELINE })
  mounted = rendered as any
  return rendered.container
}

const find = (container: HTMLElement, testid: string) =>
  container.querySelector<HTMLElement>(`[data-testid=${testid}]`)

const click = (element: Element | null | undefined) => (element as HTMLElement).click()

/** Opens the dropdown and returns once its menu is on screen. */
const openDropdown = async (container: HTMLElement) => {
  click(container.querySelector('[aria-label="Support bundle options"]'))
  await expect.poll(() => find(container, 'box-support-bundle-menu')).toBeTruthy()
}

/** Chooses a file the way a browser without `showOpenFilePicker` does, through the input. */
const pickThroughFileInput = (container: HTMLElement, name: string) => {
  const input = find(container, 'input-upload-support-bundle') as HTMLInputElement
  const transfer = new DataTransfer()
  transfer.items.add(new File(['bundle contents'], name))
  input.files = transfer.files
  input.dispatchEvent(new Event('change', { bubbles: true }))
}

describe('DownloadSupportBundle.svelte', () => {
  beforeEach(() => {
    localStorage.setItem('layout/pipelines/supportBundle/collect', 'true')
    vi.clearAllMocks()
    addToBundleHistory.mockImplementation((picked) => realHistory.addToBundleHistory(picked))
  })

  afterEach(async () => {
    await mounted?.unmount()
    mounted = undefined
    useGlobalDialog().dialog = null
    vi.unstubAllGlobals()
  })

  it('opens the viewer for the pipeline straight from the button', async () => {
    const container = renderControls()

    click(find(container, 'btn-view-profile'))

    expect(openRemoteBundleTab).toHaveBeenCalledWith(PIPELINE, true)
  })

  it('offers download, collect and upload in the dropdown', async () => {
    const container = renderControls()

    await openDropdown(container)

    expect(find(container, 'btn-download-support-bundle')).toBeTruthy()
    expect(find(container, 'btn-upload-support-bundle')).toBeTruthy()
    expect(container.querySelector('input[type=checkbox]')).toBeTruthy()
  })

  it('closes the dropdown and opens the download dialog', async () => {
    const container = renderControls()
    await openDropdown(container)

    click(find(container, 'btn-download-support-bundle'))

    expect(useGlobalDialog().dialog).not.toBe(null)
    await expect.poll(() => find(container, 'box-support-bundle-menu')).toBe(null)
  })

  it('restores the log setting when the user clears No user data', async () => {
    const container = renderControls()
    await openDropdown(container)
    click(find(container, 'btn-download-support-bundle'))

    const modal = await render(GlobalModal, { dialog: useGlobalDialog().dialog })
    try {
      const checkbox = modal.getByRole('checkbox', {
        name: 'No user data',
        exact: true
      })
      await expect.element(checkbox).not.toBeChecked()
      const logs = modal.getByRole('checkbox', { name: 'Logs', exact: true })
      await expect.element(logs).toBeChecked()
      await checkbox.click()
      await expect.element(logs).toBeDisabled()
      await expect.element(logs).not.toBeChecked()
      await checkbox.click()
      await expect.element(logs).toBeEnabled()
      await expect.element(logs).toBeChecked()
      await logs.click()
      await checkbox.click()
      await checkbox.click()
      await expect.element(logs).not.toBeChecked()
      await checkbox.click()
      await modal.getByRole('button', { name: 'Download', exact: true }).click()
      expect(downloadPipelineSupportBundle).toHaveBeenCalledWith(
        PIPELINE,
        expect.objectContaining({ no_user_data: true, logs: false }),
        expect.any(Function)
      )
    } finally {
      await modal.unmount()
    }
  })

  it('has no lineage option: the lineage goes with the source code', async () => {
    const container = renderControls()
    await openDropdown(container)
    click(find(container, 'btn-download-support-bundle'))
    const modal = render(GlobalModal, { dialog: useGlobalDialog().dialog })
    const checkbox = (id: string) => modal.container.querySelector<HTMLInputElement>(`input#${id}`)
    await expect.poll(() => checkbox('source_code')).toBeTruthy()
    expect(checkbox('source_code')!.checked).toBe(true)
    expect(checkbox('lineage')).toBe(null)

    click(
      [...modal.container.querySelectorAll('button')].find(
        (b) => b.textContent?.trim() === 'Download'
      )
    )
    await expect.poll(() => downloadPipelineSupportBundle.mock.calls.length).toBe(1)
    const options = (downloadPipelineSupportBundle.mock.calls[0] as unknown[])[1]
    expect(options).toMatchObject({ pipeline_config: true, source_code: true })
    expect(options).not.toHaveProperty('lineage')
    await modal.unmount()
  })

  it('remembers a bundle picked here and links the viewer to it', async () => {
    // The bundle goes into the history, so that the viewer tab can read the file from
    // disk itself.
    await clearBundleHistory()
    vi.stubGlobal('showOpenFilePicker', showOpenFilePicker)
    showOpenFilePicker.mockResolvedValue([fakeHandle('bundle-from-picker.zip')])
    const container = renderControls()
    await openDropdown(container)

    click(find(container, 'btn-upload-support-bundle'))

    await expect.poll(() => find(container, 'btn-confirm-view-profile')).toBeTruthy()
    expect(container.textContent).toContain('bundle-from-picker.zip')
    await expect
      .poll(async () => (await listBundleHistory())[0]?.name)
      .toBe('bundle-from-picker.zip')
    const { id } = (await listBundleHistory())[0]

    click(find(container, 'btn-confirm-view-profile'))

    expect(openStoredBundleTab).toHaveBeenCalledWith(id)
    expect(openUploadBundleTab).not.toHaveBeenCalled()
  })

  it('remembers a bundle from the file input where the browser has no picker', async () => {
    await clearBundleHistory()
    vi.stubGlobal('showOpenFilePicker', undefined)
    const container = renderControls()
    await openDropdown(container)

    click(find(container, 'btn-upload-support-bundle'))
    expect(showOpenFilePicker).not.toHaveBeenCalled()
    pickThroughFileInput(container, 'bundle-from-input.zip')
    await expect.poll(() => find(container, 'btn-confirm-view-profile')).toBeTruthy()
    expect(container.textContent).toContain('bundle-from-input.zip')
    // Picking a file must not open the tab by itself. `window.open` has to run inside
    // the click on the confirmation, or the browser blocks it as a popup.
    expect(openStoredBundleTab).not.toHaveBeenCalled()
    await expect
      .poll(async () => (await listBundleHistory())[0]?.name)
      .toBe('bundle-from-input.zip')
    const { id } = (await listBundleHistory())[0]

    click(find(container, 'btn-confirm-view-profile'))

    // The history holds a copy of the archive, so the viewer reads it from there and
    // nothing is handed from one tab to the other.
    expect(openStoredBundleTab).toHaveBeenCalledWith(id)
    expect(openUploadBundleTab).not.toHaveBeenCalled()
    expect(sendBundle).not.toHaveBeenCalled()
  })

  it('hands the bytes over when the history will not take the bundle', async () => {
    // The last resort, and the one path a hand test can barely reach: it needs an
    // archive over `maxCachedBundleBytes` or a browser out of storage quota. With no
    // entry to point the viewer at, this tab opens the viewer and transfers the
    // archive to it, once.
    addToBundleHistory.mockResolvedValue(null)
    vi.stubGlobal('showOpenFilePicker', showOpenFilePicker)
    showOpenFilePicker.mockResolvedValue([fakeHandle('too-large.zip')])
    const container = renderControls()
    await openDropdown(container)

    click(find(container, 'btn-upload-support-bundle'))
    await expect.poll(() => find(container, 'btn-confirm-view-profile')).toBeTruthy()

    click(find(container, 'btn-confirm-view-profile'))

    expect(openStoredBundleTab).not.toHaveBeenCalled()
    expect(openUploadBundleTab).toHaveBeenCalledOnce()
    await expect.poll(() => sendBundle.mock.calls.length).toBe(1)
    expect(new TextDecoder().decode(sendBundle.mock.calls[0][0])).toBe('bundle contents')
    expect(cancelHandoff).not.toHaveBeenCalled()
  })

  it('cancels the handoff when the picked file can no longer be read', async () => {
    // The viewer tab is already open by the time the read fails, so the handoff has to
    // be called off; otherwise that tab waits for bytes that never come.
    addToBundleHistory.mockResolvedValue(null)
    vi.stubGlobal('showOpenFilePicker', showOpenFilePicker)
    showOpenFilePicker.mockResolvedValue([
      Object.create(
        {
          getFile: async () => {
            throw new DOMException('The file has been moved', 'NotFoundError')
          }
        },
        {
          name: { value: 'moved.zip', enumerable: true },
          kind: { value: 'file', enumerable: true }
        }
      )
    ])
    const container = renderControls()
    await openDropdown(container)

    click(find(container, 'btn-upload-support-bundle'))
    await expect.poll(() => find(container, 'btn-confirm-view-profile')).toBeTruthy()

    click(find(container, 'btn-confirm-view-profile'))

    await expect.poll(() => cancelHandoff.mock.calls.length).toBe(1)
    expect(sendBundle).not.toHaveBeenCalled()
  })

  it('keeps the menu up when the user dismisses the file picker', async () => {
    // Dismissing the operating system's dialog is not an error, and must leave the
    // dropdown exactly as the user left it.
    vi.stubGlobal('showOpenFilePicker', showOpenFilePicker)
    showOpenFilePicker.mockRejectedValue(new DOMException('dismissed', 'AbortError'))
    const container = renderControls()
    await openDropdown(container)

    click(find(container, 'btn-upload-support-bundle'))

    await expect.poll(() => showOpenFilePicker.mock.calls.length).toBe(1)
    // Let the dismissed pick settle before checking that nothing moved.
    await new Promise((resolve) => setTimeout(resolve))
    expect(find(container, 'btn-upload-support-bundle')).toBeTruthy()
    expect(find(container, 'btn-confirm-view-profile')).toBe(null)
    expect(openStoredBundleTab).not.toHaveBeenCalled()
    expect(openUploadBundleTab).not.toHaveBeenCalled()
  })
})
