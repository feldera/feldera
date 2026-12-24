<script lang="ts" module>
  let currentPipelineFile: Record<string, string> = $state({})

  /** The status bar under the editor. In dark mode it takes the editor's near-black, so it
   *  reads as part of the editor above it. `bg-white-dark` also sets `--hover-base`, so the
   *  hover colour of the buttons in the bar starts from the near-black, not from the panel. */
  export const codeStatusBarClass =
    'bg-white-dark flex flex-wrap items-center gap-x-8 border-t border-line py-[5px] pr-5 pl-5 dark:border-white/[0.06]'
</script>

<script lang="ts">
  import { SegmentedControl } from 'common-ui'
  import type { LineageLocation, SourceSpan } from 'profiler-layout'
  import { nonNull } from 'common-lib/function'
  import PipelineActions from '#lib/components/pipelines/list/Actions.svelte'
  import {
    compilerOutputKey,
    extractProgramErrors,
    programErrorReport,
    programErrorsPerFile,
    pipelineFileNameRegex
  } from '#lib/compositions/health/systemErrors.ts'
  import {
    extractErrorMarkers,
    felderaCompilerMarkerSource
  } from '#lib/functions/pipelines/monaco.ts'
  import { type Pipeline, type PipelineAction } from '#lib/services/pipelineManager.ts'
  import { useUpdatePipelineList } from '#lib/compositions/pipelines/usePipelineList.svelte.ts'
  import { usePipelineActionCallbacks } from '#lib/compositions/pipelines/usePipelineActionCallbacks.svelte.ts'
  import { usePermission } from '#lib/compositions/usePermission.svelte.ts'
  import CodeEditor, {
    disposeFile as disposeCodeEditorFile
  } from '#lib/components/pipelines/editor/CodeEditor.svelte'
  import type { WritablePipeline } from '#lib/compositions/useWritablePipeline.svelte.ts'
  import { untrack } from 'svelte'
  import { page } from '$app/state'
  import UnsavedPipelineChanges, { gotoWithoutUnsavedGuard } from './UnsavedPipelineChanges.svelte'
  import PipelineLineage from '#lib/components/pipelines/editor/PipelineLineage.svelte'
  import FileTabs from '#lib/components/pipelines/editor/FileTabs.svelte'
  import { toolbarLayout } from '#lib/functions/pipelines/toolbarLayout.ts'
  import { registerLineageCodeLens } from '#lib/functions/lineage/lineageCodeLens.ts'
  import { lineageLocationOf, lineageUrl } from '#lib/functions/lineage/lineageLocation.ts'
  import { spanToEditorHash } from '#lib/functions/lineage/sourceSpan.ts'
  import type { Snippet } from '#lib/types/svelte.ts'
  import { getRuntimeVersion } from '#lib/functions/pipelines/runtimeVersion.ts'
  import { isUpgradeRequired, isPipelineCodeEditable } from '#lib/functions/pipelines/status.ts'
  import FocusBanner from '#lib/components/pipelines/editor/FocusBanner.svelte'
  import StorageInUseBanner from '#lib/components/pipelines/editor/StorageInUseBanner.svelte'
  import PastedLinkSaveDialog from '#lib/components/pipelines/editor/PastedLinkSaveDialog.svelte'
  import {
    pastedLinkFileNames,
    usePastedLinks
  } from '#lib/compositions/pipelines/usePastedLink.svelte.ts'
  import { useGlobalDialog } from '#lib/compositions/layout/useGlobalDialog.svelte.ts'
  import { useCodeEditorSettings } from '#lib/compositions/pipelines/useCodeEditorSettings.svelte.ts'
  import { stagedOrActiveProgram } from '#lib/compositions/useWritablePipeline.svelte.ts'
  import { useStagedProgramRestart } from '#lib/compositions/pipelines/useStagedProgramRestart.svelte.ts'
  import { useContextDrawer } from '#lib/compositions/layout/useContextDrawer.svelte.ts'
  import { useIsEnterprise } from '#lib/compositions/useEdition.svelte.ts'
  import { usePipelineManager } from '#lib/compositions/usePipelineManager.svelte.ts'
  import {
    stagedDiffSubject,
    stagedProgramApproval,
    stagedProgramBannerState,
    stagedReviewSqlStatus,
    stagedReviewDescription,
    type StagedProgramApply
  } from '#lib/functions/pipelines/stagedProgram.ts'
  import type { PipelineDiff } from '#lib/types/pipelineManager.ts'
  import StagedProgramBanner from '#lib/components/pipelines/editor/StagedProgramBanner.svelte'
  import ReviewPipelineChanges from '#lib/components/pipelines/editor/ReviewPipelineChangesDialog.svelte'
  import GenericDialog from '#lib/components/dialogs/GenericDialog.svelte'
  import { editorBannerSlide } from '#lib/components/pipelines/editor/editorBanner.ts'
  import { slide } from 'svelte/transition'
  import { match } from 'ts-pattern'

  let {
    pipeline,
    deleted,
    children,
    statusBarCenter,
    statusBarEnd,
    toolBarStart: toolBarFirst,
    unsavedChanges = $bindable(false)
  }: {
    pipeline: WritablePipeline<true>
    deleted: boolean
    children?: Snippet<[editor: Snippet]>
    statusBarCenter: Snippet
    statusBarEnd: Snippet
    /** Rendered before the file tabs, such as the pipelines list toggle. */
    toolBarStart?: Snippet
    /** Whether the editor holds changes that are not saved yet. Read-only for the parent. */
    unsavedChanges?: boolean
  } = $props()

  let runtimeVersion = $derived(
    getRuntimeVersion(
      {
        runtime: pipeline.current.platformVersion,
        base: page.data.feldera!.version,
        configured: pipeline.current.programConfig?.runtime_version
      },
      page.data.feldera!.unstableFeatures
    )
  )

  // Status/upgrade reasons the code (and, downstream, the config) cannot be
  // edited right now. Feeds `editConfigDisabled` for PipelineActions, which
  // applies its own `write:pipeline_config` gate on top.
  let editCodeDisabled = $derived(
    !pipeline.current ||
      deleted ||
      (nonNull(pipeline.current.status) &&
        (!isPipelineCodeEditable(pipeline.current.status) ||
          isUpgradeRequired(pipeline.current, runtimeVersion)))
  )

  // With the `staged_program` feature, every code change goes to a staged program. The staged
  // program compiles next to the running program, and a restart or the next start applies it.
  // Until then, the active program keeps the code that ran last, so that the user can revert to
  // it, also on a stopped pipeline.
  const isStagingEnabled = $derived(page.data.feldera!.unstableFeatures.includes('staged_program'))
  let isEditingStaged = $derived(isStagingEnabled && !deleted && nonNull(pipeline.current.status))
  let editProgramDisabled = $derived(editCodeDisabled && !isEditingStaged)

  // Editing pipeline code additionally needs write:pipeline_code. Kept separate
  // from editCodeDisabled so the permission does not leak into config gating.
  const codeEdit = usePermission('write:pipeline_code')
  const canExecute = usePermission('exec:pipeline')
  const isEnterprise = useIsEnterprise()
  let codeReadOnly = $derived(editProgramDisabled || !codeEdit.allowed)

  const { updatePipelines } = useUpdatePipelineList()

  const pipelineActionCallbacks = usePipelineActionCallbacks()
  const handleActionSuccess = async (pipelineName: string, action: PipelineAction) => {
    const cbs = pipelineActionCallbacks.getAll(pipelineName, action)
    await Promise.allSettled(cbs.map((cb) => cb(pipelineName)))
  }
  const handleDeletePipeline = async (pipelineName: string) => {
    updatePipelines((pipelines) => pipelines.filter((p) => p.name !== pipelineName))
    const cbs = pipelineActionCallbacks
      .getAll('', 'delete')
      .concat(pipelineActionCallbacks.getAll(pipelineName, 'delete'))
    cbs.map((cb) => cb(pipelineName))
  }

  let program = $derived(
    isEditingStaged ? stagedOrActiveProgram(pipeline.current) : pipeline.current
  )
  // The active program, to compare the edited code with. A stopped pipeline ran it last.
  let comparedProgram = $derived(isEditingStaged ? pipeline.current : undefined)

  // Extract the errors only when the compiler output of the active or the staged program changes
  const programErrorsKey = $derived.by(() => {
    const staged = pipeline.current.stagedProgramStatus
    return [
      compilerOutputKey(pipeline.current),
      staged?.version,
      staged?.statusSince,
      // A list response has the staged status, and a later full response adds its output
      pipeline.current.stagedProgram !== undefined,
      isEditingStaged
    ].join(':')
  })
  const programErrors = $derived.by(() => {
    void programErrorsKey
    return untrack(() =>
      programErrorsPerFile(
        extractProgramErrors(programErrorReport({ ...pipeline.current, ...program }))({
          ...pipeline.current,
          // Before the first edit is staged, the errors are those of the active program
          compilerOutput: (pipeline.current.stagedProgram ?? pipeline.current).compilerOutput
        })
      )
    )
  })

  // With Rust UDFs turned off, an empty UDF file is read-only and says why, while existing
  // UDF code stays editable so that its author can remove it.
  const rustUdfsOffMessage = 'Rust UDFs are turned off by the operator of this Feldera instance'
  const rustUdfsAllowed = $derived(page.data.feldera?.config.allow_rust_udfs ?? true)

  const pastedLinks = usePastedLinks()
  let pastedLinkFiles = $derived(pastedLinks.get(pipeline.current.id))

  let files = $derived.by(() => {
    const current = program
    const info = pipeline.current.programInfo
    const compared = comparedProgram
    const patch = isEditingStaged
      ? (fields: Partial<Pipeline>) => pipeline.patchStaged(fields, true)
      : (fields: Partial<Pipeline>) => pipeline.patch(fields, true)
    const drafts = pastedLinkFiles
    const lockUdfRs = !rustUdfsAllowed && current.programUdfRs.trim() === ''
    const lockUdfToml = !rustUdfsAllowed && current.programUdfToml.trim() === ''
    return [
      {
        name: `program.sql`,
        access: {
          get current() {
            return current.programCode
          },
          set current(programCode: string) {
            patch({ programCode })
          }
        },
        language: 'feldera-sql' as const,
        markers: ((errors) =>
          errors ? { [felderaCompilerMarkerSource]: extractErrorMarkers(errors) } : undefined)(
          programErrors['program.sql']
        ),
        initialDraft: drafts?.['program.sql'],
        original: compared?.programCode
      },
      {
        name: `stubs.rs`,
        access: {
          get current() {
            return info?.udf_stubs ?? ''
          }
        },
        language: 'rust' as const,
        markers: ((errors) =>
          errors ? { [felderaCompilerMarkerSource]: extractErrorMarkers(errors) } : undefined)(
          programErrors['stubs.rs']
        ),
        behaviorOnConflict: 'auto-pull' as const
      },
      {
        name: `udf.rs`,
        access: lockUdfRs
          ? {
              get current() {
                return current.programUdfRs
              }
            }
          : {
              get current() {
                return current.programUdfRs
              },
              set current(programUdfRs: string) {
                patch({ programUdfRs })
              }
            },
        language: 'rust' as const,
        markers: ((errors) =>
          errors ? { [felderaCompilerMarkerSource]: extractErrorMarkers(errors) } : undefined)(
          programErrors['udf.rs']
        ),
        initialDraft: lockUdfRs ? undefined : drafts?.['udf.rs'],
        // A locked UDF file cannot change, so it has no diff
        original: lockUdfRs ? undefined : compared?.programUdfRs,
        placeholder: lockUdfRs
          ? `// ${rustUdfsOffMessage}.`
          : `// UDF implementation in Rust.
// See function prototypes in \`stubs.rs\`

pub fn my_udf(input: String) -> Result<String, Box<dyn std::error::Error>> {
  todo!()
}`,
        readOnlyMessage: rustUdfsOffMessage
      },
      {
        name: `udf.toml`,
        access: lockUdfToml
          ? {
              get current() {
                return current.programUdfToml
              }
            }
          : {
              get current() {
                return current.programUdfToml
              },
              set current(programUdfToml: string) {
                patch({ programUdfToml })
              }
            },
        language: 'graphql' as const,
        markers: ((errors) =>
          errors ? { [felderaCompilerMarkerSource]: extractErrorMarkers(errors) } : undefined)(
          programErrors['udf.toml']
        ),
        initialDraft: lockUdfToml ? undefined : drafts?.['udf.toml'],
        original: lockUdfToml ? undefined : compared?.programUdfToml,
        placeholder: lockUdfToml
          ? `# ${rustUdfsOffMessage}.`
          : `# List Rust dependencies required by udf.rs.
example = "1.0"`,
        readOnlyMessage: rustUdfsOffMessage
      }
    ]
  })

  let pipelineName = $derived(pipeline.current.name)
  // Editor state is keyed by the id, so a rename keeps open files, drafts and undo history
  let pipelineId = $derived(pipeline.current.id)

  $effect.pre(() => {
    currentPipelineFile[pipelineId] ??= 'program.sql'
  })

  let downstreamChanged = $state(false)
  $effect(() => {
    unsavedChanges = downstreamChanged
  })
  let saveFile = $state(async () => false)

  // While the pipeline has code from a link, every save asks the user to confirm.
  // Confirming clears the pipeline's entry in `usePastedLinks`, which restores the
  // user's autosave setting.
  const globalDialog = useGlobalDialog()
  let pastedLinkSaveRequest = $state<{
    fileNames: string[]
    resolve: (isConfirmed: boolean) => void
  }>()
  const confirmPastedLinkSave = () => {
    // `pipelineId` can change before the user answers.
    const confirmedPipelineId = pipelineId
    const fileNames = pastedLinkFiles ? pastedLinkFileNames(pastedLinkFiles) : []
    return new Promise<boolean>((resolve) => {
      pastedLinkSaveRequest = {
        fileNames,
        resolve: (isConfirmed) => {
          if (isConfirmed) {
            pastedLinks.clear(confirmedPipelineId)
          }
          resolve(isConfirmed)
        }
      }
      globalDialog.dialog = pastedLinkSaveDialog
    })
  }
  let confirmSave = $derived(pastedLinkFiles ? confirmPastedLinkSave : undefined)
  const { autoSaveFiles } = useCodeEditorSettings()

  // Reference to CodeEditor component to access openFile/revealLine/setSelections
  let codeEditorRef: CodeEditor | undefined = $state(undefined)

  const PIPELINE_FILE_NAMES = ['program.sql', 'stubs.rs', 'udf.rs', 'udf.toml'] as const

  // Dispose the in-memory editor state (DecoupledStateProxy + Monaco model) for
  // every file belonging to the given pipeline. Uses the module-level
  // `disposeCodeEditorFile` so it's safe to call from cleanup after the
  // CodeEditor instance has torn down.
  const dropPipelineFileState = (pipelineIdToDrop: string) => {
    for (const fileName of PIPELINE_FILE_NAMES) {
      disposeCodeEditorFile(`${pipelineIdToDrop}/${fileName}`)
    }
    delete currentPipelineFile[pipelineIdToDrop]
    // Disposing the models discards the link's code. Clear the entry, so that the
    // code does not come back when the pipeline opens again.
    pastedLinks.clear(pipelineIdToDrop)
  }
  // Delete callbacks get the pipeline name. Only the mounted pipeline has file state,
  // so compare the name with the mounted pipeline.
  const dropDeletedPipelineFileState = async (deletedPipelineName: string) => {
    if (deletedPipelineName === pipelineName) {
      dropPipelineFileState(pipelineId)
    }
  }

  // Enforce the "only the current pipeline has in-memory state" invariant:
  // when the mounted pipeline changes (navigation to another pipeline or
  // unmount), drop the previous pipeline's file state.
  $effect(() => {
    const mountedId = pipelineId
    return () => {
      untrack(() => dropPipelineFileState(mountedId))
    }
  })

  // Also drop file state when ANY pipeline is deleted elsewhere in the tree —
  // handles the case where the currently-open pipeline is deleted from a
  // different view before unmount runs.
  $effect(() => {
    untrack(() => pipelineActionCallbacks.add('', 'delete', dropDeletedPipelineFileState))
    return () => {
      untrack(() => pipelineActionCallbacks.remove('', 'delete', dropDeletedPipelineFileState))
    }
  })

  let showEditorBanner = $derived(
    pipeline.current.status === 'Stopped' && pipeline.current.storageStatus === 'InUse'
  )
  let isEditorFocused = $state(false)

  const api = usePipelineManager()
  const contextDrawer = useContextDrawer()
  const stagedRestart = useStagedProgramRestart()
  let changedFileNames: string[] = $state([])
  let isAutoSave = $derived(autoSaveFiles.value && !pastedLinkFiles)
  let stagedBanner = $derived(
    stagedProgramBannerState({
      status: pipeline.current.status,
      staged: pipeline.current.stagedProgramStatus,
      restart: stagedRestart.get(pipelineId),
      isEdited: changedFileNames.length > 0,
      isAutoSave
    })
  )
  let showDiff = $state(false)
  $effect(() => {
    if (!comparedProgram) {
      showDiff = false
    }
  })
  let canDiffCurrentFile = $derived(
    files.find((file) => file.name === currentPipelineFile[pipelineId])?.original !== undefined
  )
  let diffSubject = $derived(stagedDiffSubject(files))

  // The review of the staged changes in the context drawer. It follows the staged program, so
  // it shows the changes of a new edit, and it waits for the SQL to compile.
  let isReviewOpen = $derived(contextDrawer.content === reviewStagedChanges)
  let reviewedVersion = $derived(
    isReviewOpen ? pipeline.current.stagedProgramStatus?.version : undefined
  )
  let reviewedSqlStatus = $derived(
    stagedReviewSqlStatus(pipeline.current.stagedProgramStatus?.status)
  )
  const noChanges = { added: [], removed: [], modified: [] }
  const reviewWithError = (e: unknown): PipelineDiff => ({
    tables: noChanges,
    views: noChanges,
    inputConnectors: noChanges,
    outputConnectors: noChanges,
    error: e instanceof Error ? e.message : String(e)
  })
  // The manager computes the changes from the compiled SQL of both programs. The result keeps
  // the version that the user reviews, so that the approval applies only to that version.
  let reviewedChanges = $derived.by(() => {
    const version = reviewedVersion
    if (version === undefined) {
      return undefined
    }
    return match(reviewedSqlStatus)
      .with('compiling', () => undefined)
      .with('error', () =>
        Promise.resolve(reviewWithError('Fix the SQL errors to review your changes'))
      )
      .with('compiled', () => api.getStagedProgramDiff(pipelineName).catch(reviewWithError))
      .exhaustive()
      ?.then((changes) => ({ version, changes }))
  })
  let versionChange = $derived.by(() => {
    const staged = pipeline.current.stagedProgramStatus
    return !staged || staged.platformVersion === pipeline.current.platformVersion
      ? undefined
      : { from: pipeline.current.platformVersion, to: staged.platformVersion }
  })
  const applyStagedProgram = (apply: StagedProgramApply) => {
    if (apply.action === 'unschedule') {
      stagedRestart.cancel(pipelineId)
      return
    }
    contextDrawer.show(reviewStagedChanges, { width: 'w-[100vw] sm:w-[26rem]' })
  }
  const approveStagedProgram = async (reviewedVersion: number) => {
    const approval = stagedProgramApproval({
      apply: stagedBanner?.apply,
      version: pipeline.current.stagedProgramStatus?.version,
      reviewedVersion
    })
    if (approval?.action === 'schedule') {
      stagedRestart.schedule(pipeline.current, approval.version, approval.options)
    } else if (approval?.action === 'restart') {
      void stagedRestart.restart(pipeline.current, approval.version, approval.options)
    }
  }
  const closeStagedReview = () => {
    contextDrawer.content = null
  }

  $effect(() => {
    if (!codeEditorRef) {
      return
    }

    // This effect detects when the code editor should scroll to reveal a source position or multiple source ranges
    // Supported formats:
    // 1. Simple: #filename:line:column (scroll only)
    // 2. Range(s): #filename:startLine:startColumn-endLine:endColumn,startLine2:startColumn2-endLine2:endColumn2 (multiple selections)

    const { fileName, selection } = parseSourcePosition(page.url)
    if (!selection) {
      return
    }

    codeEditorRef.openFile(fileName)

    setTimeout(() => {
      if ('ranges' in selection) {
        // Range format found - create selections for multiple source positions

        const { ranges } = selection
        codeEditorRef?.setSelections(ranges)
      } else {
        // Simple format, single position: `line:column` (scroll only)
        codeEditorRef?.revealLine(selection)
      }

      // Replace the entry, so that the Back button does not reveal the position again.
      void gotoWithoutUnsavedGuard(page.url.pathname + page.url.search, {
        replace: true,
        reset: false
      })
    }, 50)
  })

  // The code and the lineage show the same program. The URL says which one is open, so that a
  // link and the Back button work.
  const lineageLocation = $derived(lineageLocationOf(page.url))
  const goToLineage = (location: LineageLocation | null, hash = '') => {
    const { pathname, search } = lineageUrl(page.url, location)
    void gotoWithoutUnsavedGuard(pathname + search + hash, { reset: false })
  }
  const revealSpan = (span: SourceSpan) => goToLineage(null, spanToEditorHash(span))
  $effect(() =>
    registerLineageCodeLens(`${pipelineId}/program.sql`, (at) => untrack(() => goToLineage({ at })))
  )

  type CodePosition = { line: number; column: number }

  /**
   * Parse source position(s) from URL anchor.
   *
   * Supported formats:
   * 1. Simple: "line:column"
   * 2. Range(s): "startLine:startColumn-endLine:endColumn,startLine2:startColumn2-endLine2:endColumn2"
   */
  function parseSourcePosition(url: { hash: string }):
    | {
        fileName: string
        selection:
          | {
              ranges: {
                start: CodePosition
                end: CodePosition
              }[]
            }
          | CodePosition
          | null
      }
    | {
        fileName: null
        selection: null
      } {
    const hashMatch = url.hash.match(new RegExp(`#(${pipelineFileNameRegex}):(.+)`))
    if (!hashMatch) {
      return {
        fileName: null,
        selection: null
      }
    }

    const [, fileName, positionString] = hashMatch

    if (!positionString) {
      return {
        fileName: null,
        selection: null
      }
    }

    // Try to match all ranges pattern: startLine:startColumn-endLine:endColumn
    const rangeMatches = [...positionString.matchAll(/(\d+):(\d+)-(\d+):(\d+)/g)]

    if (rangeMatches.length > 0) {
      return {
        fileName,
        selection: {
          ranges: rangeMatches.map((match) => {
            const [, startLine, startColumn, endLine, endColumn] = match
            return {
              start: {
                line: parseInt(startLine),
                column: parseInt(startColumn)
              },
              end: {
                line: parseInt(endLine),
                column: parseInt(endColumn)
              }
            }
          })
        }
      }
    }

    // Simple format, single position: `line:column` (scroll only)
    const parts = positionString.split(':')
    const position = {
      line: parseInt(parts[0]),
      column: parseInt(parts[1]) || 1
    }

    if (isNaN(position.line)) {
      return {
        fileName: null,
        selection: null
      }
    }

    return {
      fileName,
      selection: position
    }
  }
</script>

<CodeEditor
  bind:this={codeEditorRef}
  path={pipelineId}
  {files}
  editDisabled={codeReadOnly}
  readOnlyMessage={!codeEdit.allowed ? 'You have read-only access' : undefined}
  bind:currentFileName={currentPipelineFile[pipelineId]}
  autoSave={autoSaveFiles.value && !pastedLinkFiles}
  {showDiff}
  {confirmSave}
  bind:downstreamChanged
  bind:saveFile
  {statusBarCenter}
  {statusBarEnd}
  bind:isFocused={isEditorFocused}
  bind:changedFileNames
  cover={lineageLocation ? lineageView : undefined}
>
  {#snippet toolBarStart()}
    {@render toolBarFirst?.()}
    <div class="flex shrink-0 items-center">
      <SegmentedControl
        size="sm"
        value={lineageLocation ? 'lineage' : 'code'}
        onValueChange={(view) => goToLineage(view === 'lineage' ? {} : null)}
        items={[
          { value: 'code', label: 'Code', testid: 'btn-view-code' },
          { value: 'lineage', label: 'Lineage', testid: 'btn-view-lineage' }
        ]}
      />
    </div>
  {/snippet}
  {#snippet beforeTextArea()}
    {#if stagedBanner}
      <div transition:slide={editorBannerSlide}>
        <StagedProgramBanner
          state={stagedBanner}
          bind:showDiff
          canDiff={canDiffCurrentFile}
          {diffSubject}
          canApply={codeEdit.allowed && canExecute.allowed}
          onDiscard={() => (globalDialog.dialog = discardStagedDialog)}
          onApply={() => stagedBanner?.apply && applyStagedProgram(stagedBanner.apply)}
        />
      </div>
    {/if}
    <FocusBanner show={showEditorBanner} isFocused={isEditorFocused}>
      {#snippet content()}
        <StorageInUseBanner {pipelineName} {runtimeVersion} />
      {/snippet}
    </FocusBanner>
  {/snippet}
  {#snippet codeEditor(textEditor, statusBar)}
    {#snippet editor()}
      <!-- No padding: the tab row's and status bar's lines run to the panel's edges, and
           each row pads its own content instead. The file tabs' 12px margins centre the
           header row, as in the tabbed panels below (`TabsPanel`). -->
      <div class="panel flex h-full flex-col p-0">
        {@render textEditor()}
        <div class={codeStatusBarClass}>
          {@render statusBar()}
        </div>
      </div>
    {/snippet}
    {#if children}
      {@render children(editor)}
    {:else}
      {@render editor()}
    {/if}
  {/snippet}
  {#snippet fileTabs(tabs, toolBarWidth)}
    <FileTabs {tabs} isMenu={!toolbarLayout(toolBarWidth).hasFileTabs}></FileTabs>
  {/snippet}
  {#snippet toolBarEnd({ toolBarWidth })}
    <div class="ml-auto flex shrink-0 items-center pr-3 pl-2">
      <PipelineActions
        class=""
        layout={toolbarLayout(toolBarWidth)}
        {pipeline}
        {deleted}
        onDeletePipeline={handleDeletePipeline}
        editConfigDisabled={editCodeDisabled}
        unsavedChanges={downstreamChanged}
        onActionSuccess={handleActionSuccess}
        {saveFile}
        onRevertStaged={() => (globalDialog.dialog = discardStagedDialog)}
      ></PipelineActions>
    </div>
  {/snippet}
</CodeEditor>

<!--
  Prevents leaving the pipeline with unsaved changes. The dialog offers
  "Save and continue", "Discard changes", or "Cancel". On "Save and continue",
  the panel saves all unsaved files and then navigation proceeds. If the user
  cancels the save, the page stays open.
-->
<UnsavedPipelineChanges unsavedChanges={downstreamChanged} save={() => saveFile()} />

{#snippet lineageView()}
  <PipelineLineage
    {pipeline}
    location={lineageLocation ?? {}}
    onnavigate={goToLineage}
    onrevealspan={revealSpan}
    onopencode={() => goToLineage(null)}
  ></PipelineLineage>
{/snippet}

{#snippet discardStagedDialog()}
  <GenericDialog
    danger
    content={{
      title: 'Discard your changes?',
      description:
        pipeline.current.status === 'Stopped'
          ? 'The editor goes back to the code that ran last.'
          : 'The editor goes back to the code that is running now. The pipeline is not affected.',
      onSuccess: {
        name: 'Discard',
        callback: async () => {
          stagedRestart.cancel(pipelineId)
          await pipeline.discardStaged()
          globalDialog.dialog = null
        },
        'data-testid': 'btn-discard-staged-program'
      },
      onCancel: { name: 'Keep editing' }
    }}
  ></GenericDialog>
{/snippet}

{#snippet reviewStagedChanges()}
  {#if reviewedChanges}
    {#await reviewedChanges}
      {@render reviewPlaceholder('Computing the changes...')}
    {:then { version, changes }}
      {@const isScheduled = stagedBanner?.apply?.action === 'schedule'}
      <ReviewPipelineChanges
        {changes}
        description={stagedReviewDescription(isScheduled ? 'schedule' : 'restart')}
        isStateLost={!isEnterprise.value}
        {versionChange}
        approveLabel={isScheduled ? 'Restart when compiled' : 'Restart'}
        approvingLabel={isScheduled ? 'Scheduling...' : 'Restarting...'}
        isApproveDisabled={!stagedBanner?.apply || stagedBanner.apply.isDisabled}
        onCancel={closeStagedReview}
        onApprove={() => approveStagedProgram(version)}
      >
        {#snippet titleEnd()}
          <button
            class="fd fd-x btn-icon btn text-[20px]"
            aria-label="Close"
            onclick={closeStagedReview}
          ></button>
        {/snippet}
      </ReviewPipelineChanges>
    {/await}
  {:else}
    {@render reviewPlaceholder('Waiting for the SQL of your changes to compile...')}
  {/if}
{/snippet}

{#snippet reviewPlaceholder(text: string)}
  <div class="flex items-center justify-between gap-2">
    {text}
    <button class="fd fd-x btn-icon btn text-[20px]" aria-label="Close" onclick={closeStagedReview}
    ></button>
  </div>
{/snippet}

{#snippet pastedLinkSaveDialog()}
  {#if pastedLinkSaveRequest}
    <PastedLinkSaveDialog
      fileNames={pastedLinkSaveRequest.fileNames}
      onResolve={pastedLinkSaveRequest.resolve}
    />
  {/if}
{/snippet}
