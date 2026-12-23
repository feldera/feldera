import { singleton } from 'common-lib/array'
import { tuple } from 'common-lib/tuple'
import {
  addTenantUser as _addTenantUser,
  type CombinedDesiredStatus as _CombinedDesiredStatus,
  type CombinedStatus as _CombinedStatus,
  checkpointPipeline as _checkpointPipeline,
  createTenant as _createTenant,
  deleteApiKey as _deleteApiKey,
  deleteOidcTrust as _deleteOidcTrust,
  deletePipeline as _deletePipeline,
  deleteStagedProgram as _deleteStagedProgram,
  deleteTenant as _deleteTenant,
  deleteTenantUser as _deleteTenantUser,
  getCheckpointStatus as _getCheckpointStatus,
  getCheckpointSyncStatus as _getCheckpointSyncStatus,
  getCheckpoints as _getCheckpoints,
  getClusterEvent as _getClusterEvent,
  getConfig as _getConfig,
  getConfigOwners as _getConfigOwners,
  getConfigSession as _getConfigSession,
  getOidcTrust as _getOidcTrust,
  getPipeline as _getPipeline,
  getPipelineDataflowGraph as _getPipelineDataflowGraph,
  getPipelineEvent as _getPipelineEvent,
  getPipelineInputConnectorStatus as _getPipelineInputConnectorStatus,
  getPipelineOutputConnectorStatus as _getPipelineOutputConnectorStatus,
  getPipelineStats as _getPipelineStats,
  getStagedProgramDiff as _getStagedProgramDiff,
  listOidcTrust as _listOidcTrust,
  listTenants as _listTenants,
  listTenantUsers as _listTenantUsers,
  type ProgramStatus as _ProgramStatus,
  patchPipeline as _patchPipeline,
  patchStagedProgram as _patchStagedProgram,
  patchTenant as _patchTenant,
  postApiKey as _postApiKey,
  postOidcTrust as _postOidcTrust,
  postPipeline as _postPipeline,
  postUpdateRuntime as _postUpdateRuntime,
  putPipeline as _putPipeline,
  putTenantUser as _putTenantUser,
  syncCheckpoint as _syncCheckpoint,
  type CheckpointMetadata,
  type CheckpointResponse,
  type CheckpointStatus,
  type ControllerStatus,
  type Dataflow,
  type ErrorResponse,
  type GetPipelineSupportBundleData,
  getConfigAuthentication,
  getConfigDemos,
  httpInput,
  listApiKeys,
  listClusterEvents,
  listPipelineEvents,
  listPipelines,
  type NewOidcTrustRequest,
  type PatchPipeline,
  type PipelineSelectedInfo,
  type PostPutPipeline,
  type ProgramError,
  postPipelineActivate,
  postPipelineApprove,
  postPipelineClear,
  postPipelineDismissError,
  postPipelinePause,
  postPipelineResume,
  postPipelineStart,
  postPipelineStop,
  type StagedProgramInfo,
  startSamplyProfile,
  type TenantInfo,
  type TenantMember
} from '#lib/services/manager/index.ts'

export type {
  CheckpointActivity,
  CheckpointFailure,
  CheckpointMetadata,
  CheckpointResponse,
  CheckpointStatus,
  InputEndpointConfig,
  InputEndpointStatus,
  MemberRole,
  NewOidcTrustRequest,
  // RBAC/OIDC-trust/tenant admin types (generated from the manager's OpenAPI).
  OidcTrustDescr,
  OutputEndpointConfig,
  OutputEndpointStatus,
  Role,
  RuntimeConfig,
  RustCompilerMessage,
  SqlCompilerMessage
} from '#lib/services/manager/index.ts'

import { match, P } from 'ts-pattern'
import { toPipelineDiff } from '#lib/functions/pipelines/pipelineDiff.ts'
import type { XgressRecord } from '#lib/types/pipelineManager.ts'

export type { ProgramSchema } from '#lib/services/manager/index.ts'
export type ProgramStatus = _ProgramStatus

import JSONbig from 'true-json-bigint'
import { felderaEndpoint } from '#lib/functions/configs/felderaEndpoint.ts'
import {
  applyAuthToRequest,
  getAuthorizationHeaders,
  handleAuthResponse
} from '#lib/services/auth.ts'
import { createClient } from '#lib/services/manager/client/index.ts'

const unauthenticatedClient = createClient({
  bodySerializer: JSONbig.stringify,
  baseUrl: felderaEndpoint
})

type PipelineDescr = PostPutPipeline

type ExtendedPipelineDescr = PipelineSelectedInfo

export type ExtendedPipelineDescrNoCode = Omit<ExtendedPipelineDescr, 'program_code'>

export type CompilerOutput = ReturnType<typeof toCompilerOutput>

export type FetchOptions = { fetch?: typeof globalThis.fetch; signal?: AbortSignal }

const toCompilerOutput = (programError: ProgramError | null | undefined) => {
  return {
    sql: programError?.sql_compilation,
    rust: programError?.rust_compilation,
    systemError: programError?.system_error
  }
}

const _postPipelineAction = (
  {
    path
  }: {
    path: {
      pipeline_name: string
      action: PipelineAction
    }
  },
  options?: FetchOptions
) =>
  match(path.action)
    .with('start', () =>
      postPipelineStart({
        path,
        query: { initial: 'running', bootstrap_policy: 'await_approval' },
        ...options
      })
    )
    .with('resume', () => postPipelineResume({ path, ...options }))
    .with('pause', () => postPipelinePause({ path, ...options }))
    .with('stop', 'kill', (action) =>
      postPipelineStop({ path, query: { force: action === 'kill' }, ...options })
    )
    .with('standby', () =>
      postPipelineStart({
        path,
        query: { initial: 'standby', bootstrap_policy: 'await_approval' },
        ...options
      })
    )
    .with('activate', () => postPipelineActivate({ path, ...options }))
    .with('start_paused', () =>
      postPipelineStart({
        path,
        query: { initial: 'paused', bootstrap_policy: 'await_approval' },
        ...options
      })
    )
    .with('clear', () => postPipelineClear({ path, ...options }))
    .with('approve_changes', () => postPipelineApprove({ path, ...options }))
    .exhaustive()

export type PipelineStatus = ReturnType<typeof consolidatePipelineStatus>['status']

export const consolidatePipelineStatus = (
  programStatus: ProgramStatus,
  deploymentStatus: _CombinedStatus,
  desiredStatus: _CombinedDesiredStatus,
  pipelineError: ErrorResponse | null | undefined
) => {
  // The `cause` tells why a stopped pipeline compiles. The `cause` is `'start'` when a
  // start is scheduled after the compilation, and `'compile'` otherwise.
  const cause = desiredStatus === 'Stopped' ? ('compile' as const) : ('start' as const)
  const status = match([deploymentStatus, desiredStatus, programStatus])
    .with(['Stopped', P.any, 'Pending'], () => ({ Queued: { cause } }))
    .with(['Stopped', P.any, 'CompilingSql'], () => ({ CompilingSql: { cause } }))
    .with(['Stopped', P.any, 'SqlCompiled'], () => ({ SqlCompiled: { cause } }))
    .with(['Stopped', P.any, 'CompilingRust'], () => ({ CompilingRust: { cause } }))
    .with(['Stopped', P.any, 'SqlError'], () => 'SqlError' as const)
    .with(['Stopped', P.any, 'RustError'], () => 'RustError' as const)
    .with(['Stopped', P.any, 'SystemError'], () => 'SystemError' as const)
    .with(['Stopped', 'Running', P._], () => 'Preparing' as const)
    .with(['Stopped', 'Paused', P._], () => 'Preparing' as const)
    .with(['Stopped', 'Stopped', 'Success'], () => 'Stopped' as const)
    .with(['Provisioning', P.any, P._], () => 'Provisioning' as const)
    .with(['Initializing', P.any, P._], () => 'Initializing' as const)
    .with(['Stopping', P.any, P._], () => 'Stopping' as const)
    .with(['Paused', 'Running', P._], () => 'Resuming' as const)
    .with(['Paused', 'Stopped', P._], () => 'Stopping' as const)
    .with(['Paused', 'Suspended', P._], () => 'Stopping' as const)
    .with(['Paused', P.any, P._], () => 'Paused' as const)
    .with(['Running', 'Paused', P._], () => 'Pausing' as const)
    .with(['Running', 'Stopped', P._], () => 'Stopping' as const)
    .with(['Running', 'Suspended', P._], () => 'Stopping' as const)
    .with(['Suspended', 'Suspended', P._], () => 'Suspended' as const)
    .with(['Standby', P._, P._], () => 'Standby' as const)
    .with(['Bootstrapping', P._, P._], () => 'Bootstrapping' as const)
    .with(['Replaying', P._, P._], () => 'Replaying' as const)
    .with(['ConcurrentBootstrapping', P._, P._], () => 'ConcurrentBootstrapping' as const)
    .with(['Synchronizing', P._, P._], () => 'Synchronizing' as const)
    .with(['Running', P.any, P._], () => 'Running' as const)
    .with(['Unavailable', P.any, P.any], () => 'Unavailable' as const)
    .with(['AwaitingApproval', P.any, P._], () => 'AwaitingApproval' as const)
    .with([P._, 'Suspended', P._], () => 'Suspending' as const)
    .otherwise(() => {
      // throw new Error(
      //   `Unable to consolidatePipelineStatus: ${deploymentStatus} ${desiredStatus} ${pipelineError} ${programStatus}`
      // )
      console.error(
        `Unable to consolidatePipelineStatus: ${deploymentStatus} ${desiredStatus} ${pipelineError} ${programStatus}`
      )
      return 'Unavailable' as const
    })

  return {
    status
  }
}

export const programStatusOf = (status: PipelineStatus) =>
  match(status)
    .returnType<ProgramStatus | undefined>()
    .with(
      'Preparing',
      'Provisioning',
      'Initializing',
      'Pausing',
      'Resuming',
      'Unavailable',
      'Running',
      'Paused',
      'Stopping',
      'Stopped',
      'Suspending',
      'Suspended',
      'Standby',
      'Bootstrapping',
      'Replaying',
      'ConcurrentBootstrapping',
      'Synchronizing',
      'AwaitingApproval',
      () => 'Success' as const
    )
    .with({ Queued: P.any }, () => 'Pending' as const)
    .with({ CompilingSql: P.any }, () => 'CompilingSql')
    .with({ SqlCompiled: P.any }, () => 'SqlCompiled')
    .with({ CompilingRust: P.any }, () => 'CompilingRust')
    .with('SqlError', 'RustError', 'SystemError', (programStatus) => programStatus)
    .exhaustive()

/** The compilation status of the program that replaces the active program at the next start. */
const toStagedProgramStatus = (staged: StagedProgramInfo | null | undefined) =>
  staged
    ? {
        version: staged.program_version,
        status: staged.program_status,
        statusSince: staged.program_status_since,
        platformVersion: staged.platform_version
      }
    : undefined

/** The code of the staged program. Present only when the request selects all fields. */
const toStagedProgram = (staged: StagedProgramInfo | null | undefined) =>
  staged && staged.program_code !== undefined && staged.program_code !== null
    ? {
        programCode: staged.program_code,
        programUdfRs: staged.udf_rust ?? '',
        programUdfToml: staged.udf_toml ?? '',
        programConfig: staged.program_config!,
        compilerOutput: toCompilerOutput(staged.program_error)
      }
    : undefined

export type StagedProgramStatus = NonNullable<ReturnType<typeof toStagedProgramStatus>>
export type StagedProgram = NonNullable<ReturnType<typeof toStagedProgram>>

const toPipelineThumb = (
  pipeline: Omit<ExtendedPipelineDescr, 'program_code' | 'program_error' | 'udf_rust' | 'udf_toml'>
) => ({
  id: pipeline.id,
  name: pipeline.name,
  description: pipeline.description ?? '',
  tags: pipeline.tags ?? [],
  storageStatus: pipeline.storage_status,
  ...consolidatePipelineStatus(
    pipeline.program_status,
    pipeline.deployment_status,
    pipeline.deployment_desired_status,
    pipeline.deployment_error
  ),
  deploymentStatusSince: pipeline.deployment_status_since,
  deploymentError: pipeline.deployment_error,
  programStatusSince: pipeline.program_status_since,
  refreshVersion: pipeline.refresh_version,
  platformVersion: pipeline.platform_version,
  deploymentResourcesStatus: pipeline.deployment_resources_status,
  deploymentResourcesStatusSince: new Date(pipeline.deployment_resources_status_since),
  programConfig: pipeline.program_config!,
  deploymentRuntimeStatusDetails: pipeline.deployment_runtime_status_details,
  stagedProgramStatus: toStagedProgramStatus(pipeline.staged_program),
  connectors: pipeline.connectors
    ? {
        numErrors: pipeline.connectors.num_errors
      }
    : undefined
})

const toPipeline = <
  P extends Omit<PipelineDescr, 'program_code'> & { program_code?: string | null | undefined }
>(
  pipeline: P
) => ({
  name: pipeline.name,
  description: pipeline.description ?? '',
  tags: pipeline.tags ?? [],
  runtimeConfig: pipeline.runtime_config,
  programConfig: pipeline.program_config!,
  programCode: pipeline.program_code ?? '',
  programUdfRs: pipeline.udf_rust ?? '',
  programUdfToml: pipeline.udf_toml ?? ''
})

const toExtendedPipeline = ({
  program_status,
  deployment_status,
  deployment_desired_status,
  deployment_error,
  ...pipeline
}: ExtendedPipelineDescr) => ({
  createdAt: pipeline.created_at,
  deploymentDesiredStatus: deployment_desired_status,
  deploymentError: deployment_error,
  deploymentStatus: deployment_status,
  deploymentStatusSince: pipeline.deployment_status_since,
  programStatusSince: pipeline.program_status_since,
  description: pipeline.description ?? '',
  tags: pipeline.tags ?? [],
  id: pipeline.id,
  name: pipeline.name,
  programCode: pipeline.program_code ?? '',
  programUdfRs: pipeline.udf_rust ?? '',
  programUdfToml: pipeline.udf_toml ?? '',
  programConfig: pipeline.program_config!,
  programInfo: pipeline.program_info,
  programVersion: pipeline.program_version,
  runtimeConfig: pipeline.runtime_config,
  version: pipeline.version,
  refreshVersion: pipeline.refresh_version,
  platformVersion: pipeline.platform_version,
  storageStatus: pipeline.storage_status,
  ...consolidatePipelineStatus(
    program_status,
    deployment_status,
    deployment_desired_status,
    deployment_error
  ),
  compilerOutput: toCompilerOutput(pipeline.program_error),
  deploymentResourcesStatus: pipeline.deployment_resources_status,
  deploymentResourcesStatusSince: new Date(pipeline.deployment_resources_status_since),
  deploymentRuntimeStatusDetails: pipeline.deployment_runtime_status_details,
  stagedProgramStatus: toStagedProgramStatus(pipeline.staged_program),
  stagedProgram: toStagedProgram(pipeline.staged_program),
  connectors: pipeline.connectors
    ? {
        numErrors: pipeline.connectors.num_errors
      }
    : undefined
})

const fromPipeline = <T extends Partial<Pipeline>>(pipeline: T) => ({
  name: pipeline?.name,
  description: pipeline?.description,
  tags: pipeline?.tags,
  runtime_config: pipeline?.runtimeConfig,
  program_config: pipeline?.programConfig,
  program_code: pipeline?.programCode,
  udf_rust: pipeline?.programUdfRs,
  udf_toml: pipeline?.programUdfToml
})

export type PipelineThumb = ReturnType<typeof toPipelineThumb>
export type Pipeline = ReturnType<typeof toPipeline>
export type ExtendedPipeline = ReturnType<typeof toExtendedPipeline>

// The SDK is generated with `responseStyle: 'data'` + `throwOnError: true`
// (see openapi-ts.config.ts), so every call resolves to bare response data on
// success and rejects with the parsed error body on failure. The client's error
// interceptor (see auth.ts) attaches the original Response to the rejected error.
//
// Without a custom `g` handler the default wraps the rejected value in an Error
// so callers always receive a proper Error instance. Real Error subclasses (e.g.
// TypeError for network failures, AbortError for cancellations) are re-thrown
// as-is because they are already Error instances.
const mapResponse = <R, T>(
  request: Promise<R>,
  f: (v: R) => T,
  g?: (e: ErrorResponse & { response?: Response }) => T
) => {
  const p = request.then(f)
  if (g) {
    return p.catch(g)
  }
  return p.catch((e: unknown) => {
    if (e instanceof Error) {
      throw e
    }
    throw new Error((e as ErrorResponse)?.message ?? 'Request failed', { cause: e })
  })
}

export const getPipelineThumb = async (
  pipeline_name: string,
  callbacks?: { onNotFound: () => void },
  options?: FetchOptions
) => {
  return mapResponse(
    _getPipeline({
      path: { pipeline_name },
      ...options
    }),
    toPipelineThumb,
    (e) => {
      if (e.error_code === 'UnknownPipelineName') {
        callbacks?.onNotFound?.()
      }
      throw new Error(e.message, { cause: e })
    }
  )
}

export const getExtendedPipeline = async (
  pipeline_name: string,
  callbacks?: { onNotFound: () => void },
  options?: FetchOptions
) => {
  return mapResponse(
    _getPipeline({
      path: { pipeline_name },
      ...options
    }),
    toExtendedPipeline,
    (e) => {
      if (e.error_code === 'UnknownPipelineName') {
        callbacks?.onNotFound?.()
      }
      throw new Error(e.message, { cause: e })
    }
  )
}

/**
 * Fails if pipeline exists
 */
export const postPipeline = async (pipeline: PipelineDescr, options?: FetchOptions) => {
  if (!pipeline.name) {
    throw new Error('Cannot create pipeline with empty name')
  }
  return mapResponse(_postPipeline({ body: pipeline, ...options }), toPipelineThumb)
}

/**
 * Pipeline should already exist
 */
export const putPipeline = async (
  pipeline_name: string,
  newPipeline: PipelineDescr,
  options?: FetchOptions
) => {
  await mapResponse(
    _putPipeline({
      body: newPipeline,
      path: { pipeline_name },
      ...options
    }),
    (v) => v
  )
}

export const patchPipeline = async (
  pipeline_name: string,
  pipeline: Partial<Pipeline>,
  options?: FetchOptions
) => {
  return mapResponse(
    _patchPipeline({
      path: { pipeline_name },
      body: fromPipeline(pipeline),
      ...options
    }),
    toExtendedPipeline
  )
}

export type StagedProgramPatch = Partial<
  Pick<Pipeline, 'programCode' | 'programUdfRs' | 'programUdfToml' | 'programConfig'>
>

/** Stages a program that compiles while the pipeline runs the active program. */
export const patchStagedProgram = async (
  pipeline_name: string,
  program: StagedProgramPatch,
  options?: FetchOptions
) => {
  return mapResponse(
    _patchStagedProgram({
      path: { pipeline_name },
      body: {
        program_code: program.programCode,
        udf_rust: program.programUdfRs,
        udf_toml: program.programUdfToml,
        program_config: program.programConfig
      },
      ...options
    }),
    toExtendedPipeline
  )
}

export const deleteStagedProgram = async (pipeline_name: string, options?: FetchOptions) => {
  return mapResponse(
    _deleteStagedProgram({ path: { pipeline_name }, ...options }),
    toExtendedPipeline
  )
}

/** The tables, views and connectors that a start with the staged program changes. */
export const getStagedProgramDiff = async (pipeline_name: string, options?: FetchOptions) => {
  return mapResponse(_getStagedProgramDiff({ path: { pipeline_name }, ...options }), toPipelineDiff)
}

/** Makes the staged program with this version active and starts the pipeline. */
export const postPipelineStartStaged = async (
  pipeline_name: string,
  staged_program_version: number,
  initial: 'running' | 'paused' | 'standby',
  bootstrap_policy: 'allow' | 'await_approval',
  options?: FetchOptions
) => {
  return mapResponse(
    postPipelineStart({
      path: { pipeline_name },
      query: { initial, bootstrap_policy, staged_program_version },
      ...options
    }),
    (v) => v
  )
}

export const getPipelines = async (options?: FetchOptions): Promise<PipelineThumb[]> => {
  return mapResponse(
    listPipelines({
      query: { selector: 'status_with_connectors' },
      ...options
    }),
    (pipelines) => pipelines.map(toPipelineThumb)
  )
}

export const getPipelineStats = async (pipeline_name: string, options?: FetchOptions) => {
  return mapResponse(
    _getPipelineStats({
      path: { pipeline_name },
      ...options
    }),
    (status) => ({
      pipelineName: pipeline_name,
      status: status as ControllerStatus | null | 'not running'
    }),
    (e) => {
      if (e.error_code === 'PipelineInteractionNotDeployed') {
        return {
          pipelineName: pipeline_name,
          status: 'not running' as const
        }
      }
      throw new Error(e.message, { cause: e })
    }
  )
}

export const getInputConnectorStatus = (
  pipeline_name: string,
  table_name: string,
  connector_name: string,
  options?: FetchOptions
) =>
  mapResponse(
    _getPipelineInputConnectorStatus({
      path: { pipeline_name, table_name, connector_name },
      ...options
    }),
    (v) => v
  )

export const getOutputConnectorStatus = (
  pipeline_name: string,
  view_name: string,
  connector_name: string,
  options?: FetchOptions
) =>
  mapResponse(
    _getPipelineOutputConnectorStatus({
      path: { pipeline_name, view_name, connector_name },
      ...options
    }),
    (v) => v
  )

export const getPipelineCheckpoints = (pipeline_name: string, options?: FetchOptions) => {
  return mapResponse(
    _getCheckpoints({ path: { pipeline_name }, ...options }),
    (v) => v as unknown as CheckpointMetadata[]
  )
}

export const checkpointPipeline = (pipeline_name: string, options?: FetchOptions) => {
  return mapResponse(
    _checkpointPipeline({ path: { pipeline_name }, ...options }),
    (v) => v as CheckpointResponse
  )
}

export const getCheckpointStatus = (pipeline_name: string, options?: FetchOptions) => {
  return mapResponse(
    _getCheckpointStatus({ path: { pipeline_name }, ...options }),
    (v) => v as CheckpointStatus
  )
}

export const syncCheckpoint = (pipeline_name: string, options?: FetchOptions) => {
  return mapResponse(_syncCheckpoint({ path: { pipeline_name }, ...options }), (v) => v)
}

export const getCheckpointSyncStatus = (pipeline_name: string, options?: FetchOptions) => {
  return mapResponse(_getCheckpointSyncStatus({ path: { pipeline_name }, ...options }), (v) => v)
}

export const deletePipeline = async (pipeline_name: string, options?: FetchOptions) => {
  await mapResponse(_deletePipeline({ path: { pipeline_name }, ...options }), (v) => v)
}

export type PipelineAction =
  | 'start'
  | 'start_paused'
  | 'pause'
  | 'resume'
  | 'standby'
  | 'activate'
  | 'stop'
  | 'kill'
  | 'clear'
  | 'approve_changes'

export const postPipelineAction = async (
  pipeline_name: string,
  action: PipelineAction,
  options?: FetchOptions
) => {
  return mapResponse(
    _postPipelineAction(
      {
        path: {
          pipeline_name,
          action
        }
      },
      options
    ),
    (v) => v
  )
}

export const postUpdateRuntime = async (pipeline_name: string, options?: FetchOptions) => {
  return mapResponse(_postUpdateRuntime({ path: { pipeline_name }, ...options }), (v) => v)
}

export const getAuthConfig = (options?: FetchOptions) =>
  mapResponse(getConfigAuthentication({ client: unauthenticatedClient, ...options }), (v) => v)

export const getConfig = (options?: FetchOptions) => mapResponse(_getConfig(options), (v) => v)
export const getConfigSession = (options?: FetchOptions) =>
  mapResponse(_getConfigSession(options), (v) => v)

export const getApiKeys = (options?: FetchOptions) => mapResponse(listApiKeys(options), (v) => v)

export type ApiKeyRole = 'read' | 'write'

export const postApiKey = (name: string, role: ApiKeyRole = 'read', options?: FetchOptions) =>
  mapResponse(_postApiKey({ body: { name, role }, ...options }), (v) => v)

export const deleteApiKey = (name: string, options?: FetchOptions) =>
  mapResponse(
    _deleteApiKey({ path: { api_key_name: name }, ...options }),
    (v) => v,
    () => {
      throw new Error(`Failed to delete ${name} API key`)
    }
  )

// A tenant member (generated `TenantMember`). Members appear after their first
// login or via pre-provisioning; `role` is normally read/write/admin, but an
// owner resolved by the IdP can also appear and is shown read-only.
export type TenantUser = TenantMember
export type Tenant = TenantInfo

// OIDC trust relationships, tenant users, and tenant administration. These go
// through the generated client (same auth + 401-refresh interceptors as every
// other call), wrapped in `mapResponse` for uniform error handling.

// An optional `tenant` (name or UUID) sets a per-call `Feldera-Tenant` header,
// letting an owner view/manage a specific tenant on the admin page without
// changing the global acting-tenant selection. Omit it to use the current tenant.
const tenantHdr = (tenant?: string) => (tenant ? { headers: { 'Feldera-Tenant': tenant } } : {})

export const getOidcTrustList = (tenant?: string, options?: FetchOptions) =>
  mapResponse(_listOidcTrust({ ...tenantHdr(tenant), ...options }), (v) => v ?? [])

export const postOidcTrust = (body: NewOidcTrustRequest, tenant?: string, options?: FetchOptions) =>
  mapResponse(_postOidcTrust({ body, ...tenantHdr(tenant), ...options }), (v) => v)

export const deleteOidcTrust = (name: string, tenant?: string, options?: FetchOptions) =>
  mapResponse(_deleteOidcTrust({ path: { name }, ...tenantHdr(tenant), ...options }), (v) => v)

// The platform owners, from deploy-time configuration and read-only here.
export const getConfiguredOwners = (options?: FetchOptions) =>
  mapResponse(_getConfigOwners({ ...options }), (v) => v)

// Tenant users & roles (min role: admin).

export const getTenantUsers = (tenant?: string, options?: FetchOptions) =>
  mapResponse(_listTenantUsers({ ...tenantHdr(tenant), ...options }), (v) => v ?? [])

// Pre-provision a member by identity, before their first login. The grant is
// dormant until that identity authenticates into the tenant through the IdP.
// The member's provider (OIDC issuer) is fixed to the platform's configured
// issuer server-side; only the subject/email/role are caller-supplied.
export const addTenantUser = (
  body: { subject: string; email?: string; role: 'read' | 'write' | 'admin' },
  tenant?: string,
  options?: FetchOptions
) => mapResponse(_addTenantUser({ body, ...tenantHdr(tenant), ...options }), (v) => v)

export const setTenantUserRole = (
  userId: string,
  role: 'read' | 'write' | 'admin',
  tenant?: string,
  options?: FetchOptions
) =>
  mapResponse(
    _putTenantUser({ path: { user_id: userId }, body: { role }, ...tenantHdr(tenant), ...options }),
    (v) => v
  )

export const removeTenantUser = (userId: string, tenant?: string, options?: FetchOptions) =>
  mapResponse(
    _deleteTenantUser({ path: { user_id: userId }, ...tenantHdr(tenant), ...options }),
    (v) => v
  )

// Tenant administration (min role: owner).

export const getTenants = (options?: FetchOptions) =>
  mapResponse(_listTenants({ ...options }), (v) => v ?? [])

// The tenant's provider (OIDC issuer) is fixed to the platform's configured
// issuer server-side; it is not caller-settable.
export const createTenant = (name: string, options?: FetchOptions) =>
  mapResponse(_createTenant({ body: { name }, ...options }), (v) => v)

// Renaming changes only the name. A login resolves its tenant by name, so the
// new name is what the identity provider must assert for those users to land here.
// `displaceExisting` takes the name from the tenant that holds it, which is how a
// tenant no login reaches is recovered: the name it needs is the one the first
// login already created a tenant under.
export const renameTenant = (
  tenantId: string,
  name: string,
  displaceExisting = false,
  options?: FetchOptions
) =>
  mapResponse(
    _patchTenant({
      path: { tenant_id: tenantId },
      body: { name, displace_existing: displaceExisting },
      ...options
    }),
    (v) => v
  )

// Refused unless the tenant holds no pipelines, API keys or OIDC trusts, since
// everything tenant-scoped cascades on the delete.
export const deleteTenant = (tenantId: string, options?: FetchOptions) =>
  mapResponse(_deleteTenant({ path: { tenant_id: tenantId }, ...options }), (v) => v)

export const dismissDeploymentError = (pipeline_name: string) =>
  mapResponse(postPipelineDismissError({ path: { pipeline_name } }), (v) => v)

/** The lineage of the pipeline program, or `null` for a program compiled before lineage support. */
export const getPipelineLineage = (pipelineName: string, options?: FetchOptions) =>
  mapResponse(
    _getPipelineDataflowGraph({
      path: { pipeline_name: pipelineName },
      query: { lineage_only: true },
      ...options
    }),
    // The generated response type is an untyped object.
    (v) => (v as Pick<Dataflow, 'lineage'>).lineage ?? null
  )

export const getClusterEvents = () => mapResponse(listClusterEvents(), (v) => v)

export const getClusterEvent = (eventId: string) =>
  mapResponse(
    _getClusterEvent({ path: { event_id: eventId }, query: { selector: 'all' } }),
    (v) => v
  )

export const getPipelineEvents = (pipelineName: string) =>
  mapResponse(
    listPipelineEvents({
      path: { pipeline_name: pipelineName },
      query: { selector: 'status' }
    }),
    (v) => v
  )

export const getPipelineEvent = (pipelineName: string, eventId: string) =>
  mapResponse(
    _getPipelineEvent({
      path: { pipeline_name: pipelineName, event_id: eventId },
      query: { selector: 'all' }
    }),
    (v) => v
  )

/**
 * Get samply profile stream with progress tracking support.
 * Returns the stream and filename extracted from Content-Disposition header.
 */
const getSamplyProfileStream = (pipelineName: string, latest: boolean) => {
  const result = streamingFetch(
    getAuthenticatedFetch(),
    `${felderaEndpoint}/v0/pipelines/${pipelineName}/samply_profile${latest ? '?latest=true' : ''}`,
    {
      method: 'GET'
    }
  )
  return {
    cancel: result.cancel,
    abortReason: result.abortReason,
    response: result.response.then((response) => {
      if (response instanceof Error) {
        throw response
      }
      return response
    })
  }
}

/**
 * Parse filename from Content-Disposition header
 * Returns null if filename cannot be extracted
 */
const parseFilenameFromContentDisposition = (contentDisposition: string | null): string | null => {
  if (!contentDisposition) {
    return null
  }

  // Try to parse filename from Content-Disposition header
  // Format: attachment; filename="filename.ext"
  const match = contentDisposition.match(/filename="?([^"]+)"?/)
  if (match && match[1]) {
    return match[1]
  }

  return null
}

type BlobDownloadHandle = {
  downloadPromise: Promise<{ dataPromise: Promise<Blob>; filename: string }>
  cancel: () => void
}

/**
 * Download samply profile with optional progress tracking.
 * @param pipelineName - Name of the pipeline
 * @param latest - If true, returns expectedInSeconds while profiling is in progress, and null if there is no profile
 * @param onProgress - Optional callback for download progress (bytesDownloaded, bytesTotal)
 * @returns Object with a promise to profile data blob and filename plus cancel function, expectedInSeconds if in progress, or null if there is no profile
 */
export const getSamplyProfile = async (
  pipelineName: string,
  latest: boolean,
  onProgress?: (bytesDownloaded: number, bytesTotal: number) => void
): Promise<BlobDownloadHandle | { expectedInSeconds: number } | null> => {
  const result = getSamplyProfileStream(pipelineName, latest)
  const response = await result.response

  // 204 No Content: with Retry-After, a profile is in progress; without it, there is no profile
  if (response.status === 204) {
    const retryAfter = response.headers.get('Retry-After')
    if (retryAfter === null) {
      return null
    }
    const expectedInSeconds = parseInt(retryAfter)
    if (isNaN(expectedInSeconds)) {
      throw new Error(`Profile collection is in progress, but estimated time is not known`)
    }
    return { expectedInSeconds }
  }

  return {
    downloadPromise: Promise.resolve(streamToDownload(response, onProgress, result.abortReason)),
    cancel: result.cancel
  }
}

export const collectSamplyProfile = async (pipelineName: string, durationSeconds: number) => {
  const data = await startSamplyProfile({
    path: { pipeline_name: pipelineName },
    query: { duration_secs: durationSeconds }
  }).catch((error: ErrorResponse) => {
    throw new Error(apiErrorText(error), { cause: error })
  })
  return { data }
}

/**
 * Returns the raw stream for downloading a pipeline support bundle.
 * Use getPipelineSupportBundle wrapper for progress tracking.
 */
export const getPipelineSupportBundleStream = (
  pipelineName: string,
  options: Partial<SupportBundleOptions>
) => {
  const query = new URLSearchParams(
    Object.fromEntries(Object.entries(options).map(([k, v]) => [k, String(v)]))
  )
  const result = streamingFetch(
    getAuthenticatedFetch(),
    `${felderaEndpoint}/v0/pipelines/${pipelineName}/support_bundle?${query.toString()}`,
    {
      method: 'GET'
    }
  )
  return {
    cancel: result.cancel,
    abortReason: result.abortReason,
    response: result.response.then((response) => {
      if (response instanceof Error) {
        throw response
      }
      return response
    })
  }
}

// Create a transform stream that tracks progress
const progressTransform = (
  totalBytes: number,
  onProgress: (bytesDownloaded: number, bytesTotal: number) => void
) => {
  let bytesDownloaded = 0
  return new TransformStream({
    transform(chunk, controller) {
      bytesDownloaded += chunk.byteLength
      onProgress?.(bytesDownloaded, totalBytes)
      controller.enqueue(chunk)
    }
  })
}

/**
 * Convert a readable stream to a Blob with optional progress tracking.
 * @param result - Stream result with optional content length
 * @param onProgress - Optional callback for download progress (bytesDownloaded, bytesTotal)
 * @param abortReason - Function to get the custom abort reason if cancelled
 */
const streamToDownload = (
  response: Response,
  onProgress?: (bytesDownloaded: number, bytesTotal: number) => void,
  abortReason?: () => Error | undefined
): { dataPromise: Promise<Blob>; filename: string } => {
  const totalBytes = ((length) => (length ? parseInt(length) : undefined))(
    response.headers.get('content-length')
  )

  const streamWithProgress = onProgress
    ? response.body!.pipeThrough(progressTransform(totalBytes ?? 0, onProgress))
    : response.body

  // Extract filename from Content-Disposition header
  const contentDisposition = response.headers.get('Content-Disposition')
  const filename = parseFilenameFromContentDisposition(contentDisposition)
  if (!filename) {
    throw new Error('Server did not provide a filename in Content-Disposition header')
  }

  const responseWithProgress = new Response(streamWithProgress)
  return {
    filename,
    dataPromise: responseWithProgress.blob().catch((e) => {
      // If we have a custom abort reason and this looks like an abort error, throw the custom error
      const customAbortReason = abortReason?.()
      if (customAbortReason) {
        throw customAbortReason
      }
      throw e
    })
  }
}

/**
 * Downloads a pipeline support bundle with optional progress tracking.
 * @param pipelineName - Name of the pipeline
 * @param options - Support bundle options (profiling, logs, etc.)
 * @param onProgress - Optional callback for download progress (bytesDownloaded, bytesTotal)
 * @returns Object with promise to bundle data blob, filename from Content-Disposition header, and cancel function
 */
export const getPipelineSupportBundle = (
  pipelineName: string,
  options: Partial<SupportBundleOptions>,
  onProgress?: (bytesDownloaded: number, bytesTotal: number) => void
): BlobDownloadHandle => {
  const result = getPipelineSupportBundleStream(pipelineName, options)
  return {
    downloadPromise: result.response.then((response) =>
      streamToDownload(response, onProgress, result.abortReason)
    ),
    cancel: result.cancel
  }
}

/**
 * Returns a fetch function that applies authentication headers and handles 401 responses.
 * Uses the same middleware as the global @hey-api/client-fetch instance.
 */
const getAuthenticatedFetch = (options?: FetchOptions): typeof globalThis.fetch => {
  const f = async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    // Create a Request object and apply auth headers
    const request = applyAuthToRequest(new Request(input, init))

    // Perform the fetch
    const response = await (options?.fetch ?? globalThis.fetch)(request)

    // Handle 401 responses with token refresh
    return handleAuthResponse(response, request, options?.fetch ?? globalThis.fetch)
  }
  return Object.assign(f, { preconnect: globalThis.fetch.preconnect })
}

function formatValue(details: unknown): string {
  if (!details) {
    return ''
  }
  if (typeof details === 'string') {
    return details
  }

  // Pretty‑print objects, arrays, numbers, booleans, etc., dropping any
  // `error` field that merely duplicates the message shown above it.
  try {
    const json = JSON.stringify(details, (key, value) => (key === 'error' ? undefined : value), 2)
    return json === '{}' ? '' : json
  } catch {
    return String(details)
  }
}

const apiErrorText = (error: ErrorResponse) => {
  return `${error.message}\n${formatValue(error.details)}`
}

const streamingFetch = (
  fetch: typeof globalThis.fetch,
  input: RequestInfo | URL,
  init: RequestInit
): {
  response: Promise<Response | Error>
  cancel: () => void
  /**
   * Enables downstream consumers of the body stream to know the original cause of the stream abort in the case of manual cancellation
   * @returns
   */
  abortReason: () => Error | undefined
} => {
  const controller = new AbortController()
  let abortReason: Error | undefined
  const promise = fetch(input, {
    ...init,
    signal: AbortSignal.any([controller.signal, ...singleton(init.signal)])
  })

  return {
    cancel: () => {
      abortReason = new Error('cancelled', { cause: 'cancelled' })
      controller.abort(abortReason)
    },
    abortReason: () => abortReason,
    response: promise.then(
      (response) => {
        // Handle successful response with body
        if (response.ok) {
          return response
        }
        // For other non-2XX status codes, try to parse JSON error
        return response.json().then((body) => {
          // The status travels with the body. A caller that has to tell a transient 503
          // from a request not worth repeating cannot recover it from the message, and
          // `error_code` names the error rather than how to react to it.
          return new Error(apiErrorText(body), { cause: { ...body, status: response.status } })
        })
      },
      (e) => {
        const msg = e instanceof Error ? e.message : JSON.stringify(e, undefined, '\t')
        return new Error(msg, { cause: e.cause })
      }
    )
  }
}

const streamResponse = async (request: {
  response: Promise<Response | Error>
  cancel: () => void
  abortReason: () => Error | undefined
}) => {
  const response = await request.response
  if (response instanceof Error) {
    return response
  }
  return {
    response,
    stream: response.body!,
    cancel: request.cancel,
    abortReason: request.abortReason
  }
}

export const relationEgressStream = async (
  pipelineName: string,
  relationName: string,
  options?: FetchOptions
) => {
  return streamResponse(
    streamingFetch(
      getAuthenticatedFetch(options),
      `${felderaEndpoint}/v0/pipelines/${pipelineName}/egress/${encodeURIComponent(relationName)}?format=json&array=false`,
      {
        method: 'POST'
      }
    )
  )
}

/**
 * Opens the pipeline log stream.
 *
 * `cursor` asks the server to carry on from where a previous connection stopped, instead
 * of sending the whole log again. Pass the position from the last response, or an empty
 * string the first time. Either way the response reports where it resumed in its
 * `feldera-logs-*` headers and the body holds nothing but log lines. See
 * `#lib/functions/pipelines/logCursor.ts` for how the position is kept.
 */
export const pipelineLogsStream = async (
  pipelineName: string,
  cursor: string,
  requestInit?: RequestInit,
  options?: FetchOptions
) => {
  return streamResponse(
    streamingFetch(
      getAuthenticatedFetch(options),
      `${felderaEndpoint}/v0/pipelines/${pipelineName}/logs?cursor=${encodeURIComponent(cursor)}`,
      requestInit ?? {}
    )
  )
}

const httpToWs = (endpoint: string) => endpoint.replace(/^http(s?):\/\//, 'ws$1://')

// Subprotocol the manager echoes back on every browser WebSocket handshake.
// Keep in sync with `WS_SUBPROTOCOL` in crates/feldera-types.
const WS_SUBPROTOCOL = 'feldera-ws-v1'

// base64url (no padding) — the only encoding whose alphabet is a valid
// WebSocket subprotocol token, so it can carry the bearer token/tenant.
const base64UrlEncode = (value: string): string =>
  btoa(String.fromCharCode(...new TextEncoder().encode(value)))
    .replace(/\+/g, '-')
    .replace(/\//g, '_')
    .replace(/=+$/, '')

// Extract a human-readable message from an ad-hoc error frame, which the
// server sends as a serialized `PipelineError` (JSON) over the websocket.
const adhocErrorText = (raw: string): string => {
  try {
    const body = JSON.parse(raw)
    if (body && typeof body === 'object') {
      if ('message' in body) {
        return apiErrorText(body as ErrorResponse)
      }
      if ('error' in body && typeof body.error === 'string') {
        return body.error
      }
    }
  } catch {
    // Not JSON — fall through to the raw text.
  }
  return raw
}

/**
 * Runs an ad-hoc query over a WebSocket and returns its Arrow IPC result as a
 * byte stream (or an `Error` if the socket cannot be created).
 *
 * The WebSocket transport carries the result as binary frames and reports a
 * query error as a single text frame followed by an error close; that text
 * frame surfaces as a stream error, so the caller's existing arrow-decode
 * error handling reports it — without having to encode the error into the
 * result stream itself.
 *
 * Browsers cannot set the `Authorization` header on a WebSocket handshake, so
 * the bearer token and selected tenant are passed as `feldera-bearer.*` /
 * `feldera-tenant.*` subprotocols; the manager promotes them back to headers
 * (see `promote_websocket_subprotocol_auth` in the pipeline manager).
 */
export const adHocQuery = async (pipelineName: string, query: string) => {
  const url = `${httpToWs(felderaEndpoint)}/v0/pipelines/${pipelineName}/query`

  const authHeaders = await getAuthorizationHeaders()
  const protocols = [WS_SUBPROTOCOL]
  const token = authHeaders['Authorization']?.replace(/^Bearer /, '')
  if (token) {
    protocols.push(`feldera-bearer.${base64UrlEncode(token)}`)
    const tenant = authHeaders['Feldera-Tenant']
    if (tenant) {
      protocols.push(`feldera-tenant.${base64UrlEncode(tenant)}`)
    }
  }

  let ws: WebSocket
  try {
    ws = new WebSocket(url, protocols)
  } catch (e) {
    return e instanceof Error ? e : new Error(String(e))
  }
  ws.binaryType = 'arraybuffer'

  // Errors are reported out of band rather than via `controller.error`:
  // apache-arrow's ReadableStream adapter swallows a stream error (it cancels
  // and ends the stream instead of rethrowing), so the byte stream is always
  // closed cleanly and the caller inspects `error()` after draining it.
  let streamError: Error | undefined

  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      let settled = false
      const close = () => {
        if (settled) {
          return
        }
        settled = true
        controller.close()
      }
      ws.onopen = () => ws.send(JSON.stringify({ sql: query, format: 'arrow_ipc' }))
      ws.onmessage = (event) => {
        if (typeof event.data === 'string') {
          // Query error: a text frame carrying the message, then a close.
          streamError ??= new Error(adhocErrorText(event.data))
          close()
          ws.close()
          return
        }
        if (!settled) {
          controller.enqueue(new Uint8Array(event.data as ArrayBuffer))
        }
      }
      ws.onclose = (event) => {
        // An abnormal close with no preceding error frame (e.g. a failed
        // handshake or a dropped connection) still has to surface something.
        if (streamError === undefined && event.code !== 1000 && event.code !== 1005) {
          streamError = new Error(
            event.reason || `Connection to the pipeline closed (code ${event.code})`
          )
        }
        close()
      }
    },
    cancel() {
      ws.close()
    }
  })

  return { stream, cancel: () => ws.close(), error: () => streamError }
}

export const pipelineTimeSeriesStream = async (pipelineName: string, options?: FetchOptions) => {
  return streamResponse(
    streamingFetch(
      getAuthenticatedFetch(options),
      `${felderaEndpoint}/v0/pipelines/${pipelineName}/time_series_stream`,
      {}
    )
  )
}

export type XgressEntry = { previewSlice: string } & (
  | { insert: XgressRecord }
  | { delete: XgressRecord }
)

/**
 * @param force Insert changes immediately even if pipeline is stopped
 */
export const relationIngress = async (
  pipelineName: string,
  relationName: string,
  data: XgressEntry[],
  force?: 'force',
  options?: FetchOptions
) => {
  return httpInput({
    path: { pipeline_name: pipelineName, table_name: relationName },
    parseAs: 'text', // Response is empty, so no need to parse it as JSON
    query: { format: 'json', array: true, update_format: 'insert_delete', force: !!force },
    body: data as any,
    ...options
  })
}

const extractDemoType = (demo: { title: string }) => {
  const match = /([\w \-_/\\()[\]+]+):?(.*)?/.exec(demo.title)
  if (match && match[2]) {
    return tuple(match[2], match[1])
  }
  return tuple('Example', match?.[1] ?? '')
}

export const getDemos = (options?: FetchOptions) =>
  mapResponse(getConfigDemos(options), (demos) =>
    demos.map((demo) => {
      const [title, type] = extractDemoType(demo)
      return {
        ...demo,
        title,
        type
      }
    })
  )

export type Demo = Awaited<ReturnType<typeof getDemos>>[number]

export type SupportBundleOptions = NonNullable<Required<GetPipelineSupportBundleData['query']>>

export const getPipelineSupportBundleUrl = (
  pipelineName: string,
  options: SupportBundleOptions
) => {
  const query = new URLSearchParams()
  for (const [key, value] of Object.entries(options)) {
    query.append(key, String(value))
  }
  return `${felderaEndpoint}/v0/pipelines/${pipelineName}/support_bundle?${query.toString()}`
}
