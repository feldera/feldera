use crate::api::support_data_collector::SupportBundleData;
use crate::auth::{TenantRecord, generate_api_key};
use crate::config::DatabaseConfig;
use crate::db::error::DBError;
use crate::db::error::DBError::InvalidResourcesStatusNotRemain;
use crate::db::operations::pipeline::{
    get_pipeline_by_id_for_monitoring, store_support_data_collection,
};
use crate::db::operations::pipeline_parsing::LARGE_PROGRAM_INFO_FIELDS;
#[cfg(feature = "postgresql_embedded")]
use crate::db::pg_setup;
use crate::db::storage::{ExtendedPipelineDescrRunner, Storage};
use crate::db::storage_postgres::{StoragePostgres, is_pipeline_assigned_to_worker};
use crate::db::transaction;
use crate::db::types::api_key::{ApiKeyDescr, ApiKeyId};
use crate::db::types::deployment::{
    DynamicConfig, DynamicResources, check_unchanged_deployment_config,
    merge_deployment_config_on_edit, parse_deployment_config_patch, patch_deployment_config,
    running_deployment_config,
};
use crate::db::types::monitor::{
    ClusterMonitorEvent, ClusterMonitorEventId, ExtendedClusterMonitorEvent,
    ExtendedPipelineMonitorEvent, MonitorStatus, NewClusterMonitorEvent, PipelineMonitorEvent,
    PipelineMonitorEventId,
};
use crate::db::types::oidc_trust::{OidcTrustDescr, OidcTrustId, claim_matches};
use crate::db::types::pipeline::{
    ClientMetadata, ExtendedPipelineDescr, ExtendedPipelineDescrMonitoring, PatchClientMetadata,
    PipelineDescr, PipelineId, StagedProgram,
};
use crate::db::types::program::{
    CompilationProfile, PipelineProgramArtifacts, ProgramConfig, ProgramError, ProgramInfo,
    ProgramStatus, RuntimeSelector, RustCompilationInfo, SqlCompilationInfo,
    generate_pipeline_config, validate_program_status_transition,
};
use crate::db::types::resources_status::{
    ResourcesDesiredStatus, ResourcesStatus, validate_resources_desired_status_transition,
    validate_resources_status_transition,
};
use crate::db::types::role::{MemberRole, MintableKeyRole, Role};
use crate::db::types::storage::{StorageStatus, validate_storage_status_transition};
use crate::db::types::tenant::TenantId;
use crate::db::types::user::{
    MembershipOrigin, TenantInfo, TenantMember, UserId, UserMembership, UserProfile,
};
use crate::db::types::utils::{
    MAXIMUM_TAG_LENGTH, validate_api_key_name, validate_deployment_config, validate_pipeline_name,
    validate_program_config, validate_program_info, validate_runtime_config,
    validate_storage_status_details,
};
use crate::db::types::version::Version;
use crate::oidc::destination::{TenantIssuerPolicy, validate_tenant_oidc_url};
use crate::oidc::trust_name::validate_oidc_trust_name;
use crate::test_server::test_timeout;
use async_trait::async_trait;
use aws_lc_rs::digest;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use deadpool_postgres::GenericClient;
#[cfg(feature = "postgresql_embedded")]
use feldera_test::async_wait;
use feldera_test::completes;
use feldera_types::checkpoint::CheckpointMetadata;
use feldera_types::config::{
    AutoscalingConfig, DevTweaks, FtConfig, PipelineConfig, ProgramIr, ResourceConfig,
    RuntimeConfig, StorageAutoscalingConfig,
};
use feldera_types::duration::ConfigDuration;
use feldera_types::error::ErrorResponse;
use feldera_types::program_schema::ProgramSchema;
use feldera_types::runtime_status::{
    BootstrapConfig, BootstrapPolicy, RuntimeDesiredStatus, RuntimeStatus, StorageStatusDetails,
};
use feldera_types::size::ConfigSize;
use jiff::{SignedDuration, Timestamp};
#[cfg(feature = "postgresql_embedded")]
use postgresql_embedded::{PostgreSQL, Settings as PostgreSQLSettings, Status};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestRunner};
use proptest_derive::Arbitrary;
use serde_json::json;
use std::borrow::BorrowMut;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt::Debug;
#[cfg(feature = "postgresql_embedded")]
use std::process::Command;
use std::sync::Arc;
#[cfg(feature = "postgresql_embedded")]
use std::sync::Weak;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;
use std::vec;
use tokio::spawn;
use tokio::sync::{Mutex, oneshot};
use uuid::Uuid;

struct DbHandle {
    db: StoragePostgres,
    #[cfg(feature = "postgresql_embedded")]
    _server: PgServer,
    #[cfg(not(feature = "postgresql_embedded"))]
    config: tokio_postgres::Config,
}

#[cfg(not(feature = "postgresql_embedded"))]
impl Drop for DbHandle {
    fn drop(&mut self) {
        let _r = async {
            let db_name = self.config.get_dbname().unwrap_or("");

            // This command cannot be executed while connected to the target
            // database. Thus, we make a new connection.
            let mut config = self.config.clone();
            config.dbname("");
            let (client, conn) = config
                .connect(self.db.db_config.tls_connector().expect("Can't setup tls"))
                .await
                .unwrap();
            tokio::spawn(async move {
                if let Err(e) = conn.await {
                    eprintln!("connection error: {}", e);
                }
            });

            client
                .execute(format!("DROP DATABASE {} FORCE", db_name).as_str(), &[])
                .await
                .unwrap();
        };
    }
}

#[cfg(feature = "postgresql_embedded")]
async fn test_setup() -> DbHandle {
    let (db, _server) = setup_pg().await;
    DbHandle { db, _server }
}

/// The Postgres server of a test. It stops when the test drops this value.
#[cfg(feature = "postgresql_embedded")]
pub(crate) struct PgServer {
    // The first field to drop, so that the server stops before its files go.
    _postgres: PostgreSQL,
    _cluster: tempfile::TempDir,
    /// Kept for the tests that start later.
    _template: Arc<tempfile::TempDir>,
}

/// Returns a directory whose `data` is a new Postgres cluster, for each test to copy.
///
/// Installs Postgres and runs `initdb` if no running test holds the directory. One test at a time
/// does so: two installations remove the lock file of each other, and `initdb` needs 1 MiB of
/// `/dev/shm`, of which a container often has 64 MiB.
#[cfg(feature = "postgresql_embedded")]
async fn pg_template() -> Arc<tempfile::TempDir> {
    static TEMPLATE: Mutex<Weak<tempfile::TempDir>> = Mutex::const_new(Weak::new());

    let mut shared_template = TEMPLATE.lock().await;
    if let Some(template) = shared_template.upgrade() {
        return template;
    }
    let template = Arc::new(tempfile::tempdir().unwrap());
    let settings = pg_setup::settings(template.path().join("data"), PG_PORT).unwrap();
    PostgreSQL::new(settings).setup().await.unwrap();
    *shared_template = Arc::downgrade(&template);
    template
}

/// Only a part of the name of the Unix socket that a test server listens on.
#[cfg(feature = "postgresql_embedded")]
const PG_PORT: u16 = 5432;

/// Starts a Postgres of its own for a test. It listens on a Unix socket in a directory of its own,
/// so tests that run at once cannot take the port of each other.
#[cfg(feature = "postgresql_embedded")]
pub(crate) async fn setup_pg() -> (StoragePostgres, PgServer) {
    // Connecting to the database goes through `rustls`, which panics when no process-wide
    // crypto provider is installed. Install it here rather than in each test: without it a
    // test panics *after* its embedded server has started, and the panic leaks that server.
    // Enough leaked servers exhaust the host's shared memory and every later `pg_ctl` fails
    // with "could not start server", which reads as an unrelated problem.
    crate::ensure_default_crypto_provider();

    let template = pg_template().await;
    let cluster = tempfile::tempdir().unwrap();
    let copied = Command::new("cp")
        .arg("-R")
        .arg(template.path().join("data"))
        .arg(cluster.path())
        .status()
        .unwrap();
    assert!(copied.success());

    let socket_dir = cluster.path().join("socket");
    let mut pg = PostgreSQL::new(PostgreSQLSettings {
        temporary: true,
        socket_dir: Some(socket_dir.clone()),
        configuration: [
            ("listen_addresses", ""),
            // Not `/dev/shm`, which all servers would share.
            ("dynamic_shared_memory_type", "mmap"),
        ]
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .into(),
        ..pg_setup::settings(cluster.path().join("data"), PG_PORT).unwrap()
    });
    pg.setup().await.unwrap();
    // `pg_ctl` stops waiting after 60 s, although the server goes on with its start.
    let started = pg.start().await;
    assert!(
        started.is_ok() || pg.status() == Status::Started,
        "{started:?}"
    );

    let encoded_socket_dir = socket_dir.to_str().unwrap().replace('/', "%2F");
    let db_uri = format!("postgresql://postgres:postgres@{encoded_socket_dir}:{PG_PORT}/postgres");
    let db_config = DatabaseConfig::new(db_uri, None);
    let mut conn = StoragePostgres::initialize(&db_config, None).await.unwrap();
    async_wait("Postgres to accept connections", async || {
        conn.pool.get().await.is_ok()
    })
    .await
    .unwrap();
    conn.pool.lock_timeout = test_timeout();
    conn.run_migrations().await.unwrap();
    let server = PgServer {
        _postgres: pg,
        _cluster: cluster,
        _template: template,
    };
    (conn, server)
}

#[cfg(not(feature = "postgresql_embedded"))]
async fn test_setup() -> DbHandle {
    let (conn, config) = setup_pg().await;
    DbHandle { db: conn, config }
}

#[cfg(not(feature = "postgresql_embedded"))]
pub(crate) async fn setup_pg() -> (StoragePostgres, tokio_postgres::Config) {
    let db_config = DatabaseConfig::new("postgres-pg-client-embed".to_string(), None);
    let mut config = db_config.tokio_postgres_config().expect("Can't get config");
    // Workaround for https://github.com/3liz/pg-event-server/issues/1.
    if let Ok(pguser) = std::env::var("PGUSER") {
        config.user(&pguser);
    };

    let test_db = format!("test_{}", rand::random::<u32>());
    let (client, conn) = config
        .connect(tokio_postgres::NoTls)
        .await
        .expect("Failure connecting to test PG instance");
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            eprintln!("connection error: {}", e);
        }
    });
    client
        .execute(format!("CREATE DATABASE {}", test_db).as_str(), &[])
        .await
        .expect("Failure in test setup");
    drop(client);

    tracing::debug!("tests connecting to: {config:#?}");

    config.dbname(&test_db);
    let mut conn = StoragePostgres::connect(&db_config).await.unwrap();
    conn.pool.lock_timeout = test_timeout();
    conn.run_migrations().await.unwrap();

    (conn, config)
}

//////////////////////////////////////////////////////////////////////////////
/////                        DATA GENERATORS                             /////

/// Generates UUIDs but limits the randomness to the first bits.
///
/// This ensures that we have a good chance of generating a UUID that is already
/// in the database -- useful for testing error conditions.
pub(crate) fn limited_uuid() -> impl Strategy<Value = Uuid> {
    vec![any::<u8>()].prop_map(|mut bytes| {
        // prepend a bunch of zero bytes so the buffer is big enough for
        // building an uuid
        bytes.resize(16, 0);
        // restrict any::<u8> (0..255) to 1..4 this enforces more
        // interesting scenarios for testing (and we start at 1 because shaving
        bytes[0] &= 0b11;
        // an uuid of 0 is invalid and postgres will treat it as NULL
        bytes[0] |= 0b1;
        Uuid::from_bytes(
            bytes
                .as_slice()
                .try_into()
                .expect("slice with incorrect length"),
        )
    })
}

// Value aliases for proptest mapping functions
type PipelineNamePropVal = u8;
// This had to be a struct because there is a limit on the number
// of tuple fields for the automatic implementation of Arbitrary.
#[derive(Clone, Debug, PartialEq, PartialOrd)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
struct RuntimeConfigPropVal {
    invalid0: u8,
    val0: u16,
    val1: bool,
    val2: u64,
    val3: u64,
    val4: bool,
    val5: bool,
    val6: String,
    val7: Option<f64>,
    val8: Option<f64>,
    val9: Option<u64>,
    val10: Option<u64>,
    val11: Option<u64>,
    val12: Option<String>,
    val13: Option<String>,
    val14: Option<String>,
    val15: Option<u64>,
    val16: Option<u64>,
    val17: bool,
    val18: Option<u64>,
    val19: Option<u64>,
    val20: usize,
    val21: Option<u64>,
    val22: Option<u64>,
    val23: bool,
    val24: Option<String>,
}
type ProgramConfigPropVal = (u8, bool, bool, bool, u8);
type ProgramInfoPropVal = (u8, u8, u8);

/// Generates a limited pipeline name.
fn map_val_to_limited_pipeline_name(val: PipelineNamePropVal) -> String {
    let limited_val = val % 5;
    if limited_val == 0 {
        "".to_string() // An invalid pipeline name
    } else {
        format!("pipeline-{limited_val}")
    }
}

/// Generates `trust-1`, `trust-2`, `trust-3`, or the empty string, which no
/// trust may be named, so a quarter of the generated names are rejected.
fn limited_oidc_trust_name() -> impl Strategy<Value = String> {
    any::<u8>().prop_map(|val| match val % 4 {
        0 => "".to_string(),
        n => format!("trust-{n}"),
    })
}

/// Generates one of a few tenant names, so that renames collide often enough
/// to exercise the unique-name conflict.
fn limited_tenant_name() -> impl Strategy<Value = String> {
    any::<u8>().prop_map(|val| format!("tenant-{}", val % 3))
}

/// Generates one of a few issuers, so that trusts collide on issuer often
/// enough to exercise matching and the trusted-issuer gate.
fn limited_issuer() -> impl Strategy<Value = String> {
    any::<u8>().prop_map(|val| match val % 3 {
        0 => "".to_string(), // An invalid (empty) issuer
        n => format!("https://idp{n}.example"),
    })
}

/// Generates a claim pattern, mixing concrete values with `*` wildcards so that
/// matching is exercised in both directions.
fn limited_claim_pattern() -> impl Strategy<Value = String> {
    any::<u8>().prop_map(|val| {
        match val % 6 {
            0 => "".to_string(), // An invalid (empty) subject pattern
            1 => "*".to_string(),
            2 => "repo:acme/*".to_string(),
            3 => "repo:acme/api".to_string(),
            4 => "*:prod".to_string(),
            _ => "system:sa:*:default".to_string(),
        }
    })
}

/// Generates a concrete claim value to match patterns against.
fn limited_claim_value() -> impl Strategy<Value = String> {
    any::<u8>().prop_map(|val| match val % 5 {
        0 => "".to_string(),
        1 => "repo:acme/api".to_string(),
        2 => "repo:acme/api:prod".to_string(),
        3 => "system:sa:kube:default".to_string(),
        _ => "other".to_string(),
    })
}

/// Generates a limited OIDC identity `(provider, subject)`, small enough that
/// the same identity recurs and exercises the get-or-create path.
fn limited_identity() -> impl Strategy<Value = (String, String)> {
    (any::<u8>(), any::<u8>()).prop_map(|(p, s)| {
        (
            format!("https://idp{}.example", p % 2),
            format!("user-{}", s % 3),
        )
    })
}

/// The user id a caller would mint for an identity. Callers pass a fresh
/// `Uuid::now_v7()`, so two identities never share one; deriving the id from the
/// identity keeps that true here, where `limited_uuid` would collide and hit a
/// primary-key violation instead of the get-or-create path under test.
fn user_id_for_identity(provider: &str, subject: &str) -> Uuid {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    provider.hash(&mut hasher);
    subject.hash(&mut hasher);
    let half = hasher.finish().to_be_bytes();
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&half);
    bytes[8..].copy_from_slice(&half);
    Uuid::from_bytes(bytes)
}

/// The id a caller would mint for a trust. Distinct trusts get distinct ids, as
/// `Uuid::now_v7()` would give them, so that several can coexist; re-creating
/// the same trust reuses the id and collides on the name, as intended.
fn trust_id_for(name: &str) -> Uuid {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    name.hash(&mut hasher);
    let half = hasher.finish().to_be_bytes();
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&half);
    bytes[8..].copy_from_slice(&half);
    Uuid::from_bytes(bytes)
}

/// Generates an optional email, including the absent case that exercises the
/// COALESCE on update and the NULL ordering in the member listing.
fn limited_email() -> impl Strategy<Value = Option<String>> {
    any::<u8>().prop_map(|val| match val % 3 {
        0 => None,
        n => Some(format!("user{n}@example.com")),
    })
}

/// Generates a limited runtime configuration (1/8 is invalid).
fn map_val_to_limited_runtime_config(val: RuntimeConfigPropVal) -> serde_json::Value {
    if val.invalid0.is_multiple_of(8) {
        json!({ "workers": "abc" }) // An invalid runtime configuration
    } else {
        serde_json::to_value(RuntimeConfig {
            workers: val.val0,
            max_rss: val.val21.map(ConfigSize::from_mb),
            datafusion_memory: None,
            hosts: val.val20,
            cpu_profiler: val.val1,
            min_batch_size_records: val.val2,
            max_buffering_delay: Some(ConfigDuration::from_micros(val.val3)),
            storage: val.val4.then(Default::default),
            fault_tolerance: FtConfig::default(),
            tracing: val.val5,
            tracing_endpoint_jaeger: val.val6,
            resources: ResourceConfig {
                cpu_cores_min: val.val7,
                cpu_cores_max: val.val8,
                memory_min: val.val9.map(ConfigSize::from_mb),
                memory_max: val.val10.map(ConfigSize::from_mb),
                storage_min: val.val22.map(ConfigSize::from_mb),
                storage_max: val.val11.map(ConfigSize::from_mb),
                autoscaling: val.val23.then_some(AutoscalingConfig {
                    storage: Some(StorageAutoscalingConfig {
                        scale_threshold: Some(0.8),
                        scale_threshold_available: Some(ConfigSize::from_mb(10000)),
                        scale_factor: Some(2.0),
                    }),
                }),
                storage_class: val.val12,
                volume_attributes_class: val.val24,
                service_account_name: val.val13,
                namespace: val.val14,
            },
            clock_resolution: val.val15.map(ConfigDuration::from_micros),
            // Varies so the proptest exercises the "cannot edit unless
            // storage is cleared" restriction on this field.
            clock_timezone_offset: match val.val0 % 3 {
                0 => None,
                1 => Some("+05:30".parse().unwrap()),
                _ => Some("-08:00".parse().unwrap()),
            },
            pin_cpus: Vec::new(),
            provisioning_timeout: val.val16.map(ConfigDuration::from_secs),
            max_parallel_connector_init: None,
            init_containers: None,
            checkpoint_during_suspend: val.val17,
            http_workers: val.val18,
            io_workers: val.val19,
            env: BTreeMap::new(),
            dev_tweaks: DevTweaks::default(),
            logging: None,
            pipeline_template_configmap: None,
        })
        .unwrap()
    }
}

/// Generates a limited program configuration (1/8 is invalid).
fn map_val_to_limited_program_config(val: ProgramConfigPropVal) -> serde_json::Value {
    if val.0.is_multiple_of(8) {
        json!({ "profile": 111 }) // An invalid program configuration
    } else {
        serde_json::to_value(ProgramConfig {
            profile: if val.1 {
                None
            } else if val.2 {
                Some(CompilationProfile::Unoptimized)
            } else {
                Some(CompilationProfile::Optimized)
            },
            cache: val.3,
            // Exercise setting and unsetting the Gen-2 engine across create and
            // update transitions; a third of valid configs select it.
            runtime_version: if val.4.is_multiple_of(3) {
                Some(RuntimeSelector::Gen2(None))
            } else {
                None
            },
            use_platform_compiler: false,
        })
        .unwrap()
    }
}

#[test]
fn limited_program_config_exercises_gen2() {
    // Guard against a silent no-op: the generator must actually emit a Gen-2
    // runtime. A serialization slip would store null instead, and the harness
    // would never exercise setting or unsetting Gen-2.
    assert_eq!(
        map_val_to_limited_program_config((1, true, false, true, 0))["runtime_version"],
        json!("gen2")
    );
    assert!(
        map_val_to_limited_program_config((1, true, false, true, 1))["runtime_version"].is_null()
    );
}

/// Generates a limited program information (1/8 is invalid).
fn map_val_to_limited_program_info(val: ProgramInfoPropVal) -> serde_json::Value {
    if val.0.is_multiple_of(8) {
        json!({ "schema": 222 }) // An invalid program information
    } else {
        serde_json::to_value(ProgramInfo {
            schema: serde_json::to_value(ProgramSchema {
                inputs: vec![],
                outputs: vec![],
            })
            .unwrap(),
            main_rust: format!("main-rust-{}", val.1),
            udf_stubs: format!("udf-stubs-{}", val.2),
            input_connectors: BTreeMap::new(),
            output_connectors: BTreeMap::new(),
            circuit_ir: None,
            dataflow: None,
        })
        .unwrap()
    }
}

/// Generates pipeline name limited to only 5 variants.
/// This is to prevent that only the "pipeline not found" is encountered.
fn limited_pipeline_name() -> impl Strategy<Value = String> {
    any::<PipelineNamePropVal>().prop_map(map_val_to_limited_pipeline_name)
}

/// Generates platform version limited to only 3 possibilities (v0, v1, v2).
/// This is to prevent that platform versions being very often different,
/// which is not the usual case.
fn limited_platform_version() -> impl Strategy<Value = String> {
    any::<u8>().prop_map(|val| {
        let val1 = val % 10; // Map to 0, 1, ..., 9
        if val1 < 8 {
            // Approximately 80% of the time it is "v0"
            "v0".to_string()
        } else {
            // Then 10% for "v1" and 10% for "v2"
            format!("v{}", val1 - 7)
        }
    })
}

/// Generates program binary source checksum limited to 4 values
/// such that it is possible they sometimes collide.
fn limited_program_binary_source_checksum() -> impl Strategy<Value = String> {
    any::<u8>().prop_map(|val| {
        format!("source_checksum_{}", val % 4) // 0, 1, 2, 3
    })
}

/// Generates program binary integrity checksum limited to 4 values
/// such that it is possible they sometimes collide.
fn limited_program_binary_integrity_checksum() -> impl Strategy<Value = String> {
    any::<u8>().prop_map(|val| {
        format!("integrity_checksum_{}", val % 4) // 0, 1, 2, 3
    })
}

/// Generates program info integrity checksum limited to 4 values
/// such that it is possible they sometimes collide.
fn limited_program_info_integrity_checksum() -> impl Strategy<Value = String> {
    any::<u8>().prop_map(|val| {
        format!("integrity_checksum_{}", val % 4) // 0, 1, 2, 3
    })
}

/// Generates different pipeline descriptors.
fn limited_pipeline_descr() -> impl Strategy<Value = PipelineDescr> {
    any::<(
        PipelineNamePropVal,
        String,
        RuntimeConfigPropVal,
        String,
        String,
        String,
        ProgramConfigPropVal,
    )>()
    .prop_map(|val| PipelineDescr {
        name: map_val_to_limited_pipeline_name(val.0),
        description: val.1,
        tags: vec![],
        runtime_config: map_val_to_limited_runtime_config(val.2),
        program_code: val.3,
        udf_rust: val.4,
        udf_toml: val.5,
        program_config: map_val_to_limited_program_config(val.6),
    })
}

/// Generates client-metadata patches: each of description/tags may
/// independently be present or absent. The description is free-form. Tags are
/// usually drawn from the valid-tag character set (see `validate_tags`) so the
/// parity test mostly exercises the merge/replace path, but each tag has a
/// small chance of being invalid (empty, too long, or holding an illegal
/// character) so the validation/rejection path is exercised too. Both the model
/// and the implementation validate identically, so an invalid tag must be
/// rejected the same way on both sides.
fn limited_client_metadata_patch() -> impl Strategy<Value = PatchClientMetadata> {
    // Mirror the full valid-tag character set of `PATTERN_VALID_TAG` (note `:`
    // and `=`), so the parity test exercises every character the real validator
    // accepts, not a subset of it.
    let valid_tag =
        proptest::string::string_regex(r"[a-zA-Z0-9 ._/|\\:=-]{1,50}").expect("valid tag regex");
    let invalid_tag = prop_oneof![
        Just(String::new()),                      // empty is not allowed
        Just("x".repeat(MAXIMUM_TAG_LENGTH + 1)), // exceeds the length limit
        Just("invalid#tag".to_string()),          // illegal character
    ];
    // Roughly one tag in ten is invalid.
    let tag = prop_oneof![9 => valid_tag, 1 => invalid_tag];
    (
        any::<Option<String>>(),
        proptest::option::of(proptest::collection::vec(tag, 0..4)),
    )
        .prop_map(|(description, tags)| PatchClientMetadata { description, tags })
}

/// Generates different optional pipeline names.
fn limited_option_pipeline_name() -> impl Strategy<Value = Option<String>> {
    any::<Option<PipelineNamePropVal>>().prop_map(|val| val.map(map_val_to_limited_pipeline_name))
}

/// Generates different optional runtime configurations.
fn limited_option_runtime_config() -> impl Strategy<Value = Option<serde_json::Value>> {
    any::<Option<RuntimeConfigPropVal>>().prop_map(|val| val.map(map_val_to_limited_runtime_config))
}

/// Generates different optional program configurations.
fn limited_option_program_config() -> impl Strategy<Value = Option<serde_json::Value>> {
    any::<Option<ProgramConfigPropVal>>().prop_map(|val| val.map(map_val_to_limited_program_config))
}

/// Generates different deployment patches, valid and invalid.
fn limited_patch_pipeline_deployment() -> impl Strategy<Value = DynamicConfig> {
    let cpu = proptest::option::of(prop_oneof![Just(-1.0), Just(0.5), Just(1.0), Just(2.0)]);
    let megabytes = proptest::option::of(prop_oneof![Just(0u64), Just(1000), Just(2000)]);
    let class = proptest::option::of(prop_oneof![Just(""), Just("fast"), Just("slow")]);
    (
        cpu.clone(),
        cpu,
        megabytes.clone(),
        megabytes.clone(),
        megabytes.clone(),
        megabytes,
        class,
    )
        .prop_map(
            |(
                cpu_cores_min,
                cpu_cores_max,
                memory_mb_min,
                memory_mb_max,
                storage_mb_min,
                storage_mb_max,
                class,
            )| {
                DynamicConfig {
                    resources: DynamicResources {
                        cpu_cores_min,
                        cpu_cores_max,
                        memory_min: memory_mb_min.map(ConfigSize::from_mb),
                        memory_max: memory_mb_max.map(ConfigSize::from_mb),
                        storage_min: storage_mb_min.map(ConfigSize::from_mb),
                        storage_max: storage_mb_max.map(ConfigSize::from_mb),
                        volume_attributes_class: class.map(str::to_string),
                    },
                }
            },
        )
}

/// Generates different SQL compilation information.
fn limited_sql_compilation_info() -> impl Strategy<Value = SqlCompilationInfo> {
    any::<u8>().prop_map(|v| SqlCompilationInfo {
        exit_code: (v % 4) as i32,
        messages: vec![],
    })
}

/// Generates different Rust compilation information.
fn limited_rust_compilation_info() -> impl Strategy<Value = RustCompilationInfo> {
    any::<(u8, u8, u8)>().prop_map(|v| {
        RustCompilationInfo::from_process_output_streams(
            (v.0 % 4) as i32,
            format!("stdout-{}", v.1),
            format!("stderr-{}", v.1),
        )
    })
}

/// Generates different program information.
fn limited_program_info() -> impl Strategy<Value = serde_json::Value> {
    any::<ProgramInfoPropVal>().prop_map(map_val_to_limited_program_info)
}

/// Generates different pipeline configurations.
fn limited_pipeline_config() -> impl Strategy<Value = serde_json::Value> {
    any::<(u8, PipelineId, RuntimeConfigPropVal, ProgramInfoPropVal, u8)>().prop_map(|mut val| {
        if val.0 % 8 == 0 {
            json!({ "name": 222 }) // An invalid pipeline configuration
        } else {
            val.2.invalid0 = 1; // Prevent it from being invalid
            let runtime_config = map_val_to_limited_runtime_config(val.2);
            val.3.0 = 1; // Prevent it from being invalid
            let program_info: ProgramInfo =
                serde_json::from_value(map_val_to_limited_program_info(val.3)).unwrap();
            serde_json::to_value(PipelineConfig {
                global: serde_json::from_value(runtime_config).unwrap(),
                multihost: None,
                name: Some(format!("pipeline-{}", val.1)),
                given_name: Some(format!("given-name-{}", val.4)),
                storage_config: None,
                secrets_dir: None,
                inputs: program_info.input_connectors,
                outputs: program_info.output_connectors,
                program_ir: Some(Arc::new(ProgramIr {
                    mir: program_info
                        .dataflow
                        .as_ref()
                        .map(|dataflow| dataflow.mir.clone())
                        .unwrap_or_default(),
                    program_schema: program_info.schema.clone(),
                    circuit_ir: None,
                    udf_library: None,
                })),
            })
            .unwrap()
        }
    })
}

/// Generates different error responses.
fn limited_error_response() -> impl Strategy<Value = ErrorResponse> {
    any::<u8>().prop_map(|val| ErrorResponse {
        message: "This is an example error response".to_string(),
        error_code: Cow::from("SomeExampleError"),
        details: json!({
            "extra-info": val
        }),
    })
}

/// Generates different optional error responses.
fn limited_optional_error_response() -> impl Strategy<Value = Option<ErrorResponse>> {
    any::<(bool, u8)>().prop_map(|(is_some, val)| {
        if is_some {
            Some(ErrorResponse {
                message: "This is an example error response".to_string(),
                error_code: Cow::from("SomeExampleError"),
                details: json!({
                    "extra-info": val
                }),
            })
        } else {
            None
        }
    })
}

/// Generates deployment location limited to only 5 variants.
fn limited_deployment_location() -> impl Strategy<Value = String> {
    any::<u16>().prop_map(|val| format!("example-deployment-location-{}", val % 5))
}

/// Generates deployment identifier.
fn limited_deployment_id() -> impl Strategy<Value = Uuid> {
    any::<u128>().prop_map(Uuid::from_u128)
}

/// Generates a random runtime desired status based on the value.
fn map_val_to_runtime_desired_status(val: u64) -> RuntimeDesiredStatus {
    match val % 5 {
        0 => RuntimeDesiredStatus::Unavailable,
        1 => RuntimeDesiredStatus::Standby,
        2 => RuntimeDesiredStatus::Paused,
        3 => RuntimeDesiredStatus::Running,
        4 => RuntimeDesiredStatus::Suspended,
        _ => panic!("Should only go until 4"),
    }
}

/// Generates runtime desired status spanning all of its variants.
fn arbitrary_runtime_desired_status() -> impl Strategy<Value = RuntimeDesiredStatus> {
    any::<u64>().prop_map(map_val_to_runtime_desired_status)
}

/// Generates five different runtime status details.
fn limited_runtime_status_details() -> impl Strategy<Value = serde_json::Value> {
    any::<u64>().prop_map(|v| json!(format!("runtime-status-details-{}", v % 5)))
}

/// Generates different optional storage status details.
fn limited_optional_storage_status_details() -> impl Strategy<Value = Option<serde_json::Value>> {
    any::<(bool, u64)>().prop_map(|v| {
        if v.0 {
            None
        } else {
            let checkpoints = vec![CheckpointMetadata {
                uuid: Default::default(),
                identifier: None,
                fingerprint: 0,
                size: None,
                steps: Some(v.1),
                processed_records: None,
                multihost_uuid: None,
            }];
            Some(serde_json::to_value(&StorageStatusDetails { checkpoints }).unwrap())
        }
    })
}

/// Generates five different resources details.
fn limited_resources_details() -> impl Strategy<Value = serde_json::Value> {
    any::<u64>().prop_map(|v| json!(format!("resources-status-details-{}", v % 5)))
}

/// Generates new cluster monitor event with limited values.
fn limited_new_cluster_monitor_event() -> impl Strategy<Value = NewClusterMonitorEvent> {
    any::<(
        MonitorStatus,
        u8,
        u8,
        MonitorStatus,
        u8,
        u8,
        MonitorStatus,
        u8,
        u8,
    )>()
    .prop_map(
        |(v1, v2, v3, v4, v5, v6, v7, v8, v9)| NewClusterMonitorEvent {
            api_status: v1,
            api_self_info: format!("{}", v2 % 4),
            api_resources_info: format!("{}", v3 % 4),
            compiler_status: v4,
            compiler_self_info: format!("{}", v5 % 4),
            compiler_resources_info: format!("{}", v6 % 4),
            runner_status: v7,
            runner_self_info: format!("{}", v8 % 4),
            runner_resources_info: format!("{}", v9 % 4),
        },
    )
}

/// Limited number of retention.
fn limited_retention_num() -> impl Strategy<Value = u32> {
    any::<(u8, u32)>().prop_map(|(v1, v2)| {
        let v1 = v1 % 7;
        match v1 {
            0 => 0,
            1 => 1,
            2 => 2,
            3 => 5,
            4 => 50,
            5 => 720,
            _ => v2,
        }
    })
}

//////////////////////////////////////////////////////////////////////////////
/////                          MANUAL TESTS                              /////

/// Creation and retrieval of tenants: the name identifies the tenant, and the
/// provider recorded alongside it does not.
#[tokio::test]
async fn tenant_creation() {
    let handle = test_setup().await;
    let tenant_id_1 = handle
        .db
        .get_or_create_tenant_id(Uuid::now_v7(), "x".to_string(), "y".to_string())
        .await
        .unwrap();
    let tenant_id_2 = handle
        .db
        .get_or_create_tenant_id(Uuid::now_v7(), "x".to_string(), "y".to_string())
        .await
        .unwrap();
    let tenant_id_3 = handle
        .db
        .get_or_create_tenant_id(Uuid::now_v7(), "x".to_string(), "y".to_string())
        .await
        .unwrap();
    let tenant_id_4 = handle
        .db
        .get_or_create_tenant_id(Uuid::now_v7(), "z".to_string(), "y".to_string())
        .await
        .unwrap();
    let tenant_id_5 = handle
        .db
        .get_or_create_tenant_id(Uuid::now_v7(), "x".to_string(), "z".to_string())
        .await
        .unwrap();
    // Repeating a name resolves to the same tenant.
    assert_eq!(tenant_id_1, tenant_id_2);
    assert_eq!(tenant_id_2, tenant_id_3);
    // A different name is a different tenant.
    assert_ne!(tenant_id_3, tenant_id_4);
    assert_ne!(tenant_id_4, tenant_id_5);
    // The same name under another provider is still that tenant, so changing
    // the configured issuer does not fork it.
    assert_eq!(tenant_id_3, tenant_id_5);
}

/// Explicit tenant creation is idempotent: repeating a name returns the
/// existing tenant, unchanged, with `created = false`.
#[tokio::test]
async fn explicit_tenant_creation_is_idempotent() {
    let handle = test_setup().await;
    let new_id = Uuid::now_v7();
    let (first, created) = handle
        .db
        .get_or_create_tenant(new_id, "acme", "issuer-a")
        .await
        .unwrap();
    assert!(created);
    assert_eq!(first.id, TenantId(new_id));
    assert_eq!(first.name, "acme");
    assert_eq!(first.initial_provider, "issuer-a");

    // A repeat, even under another provider, returns the tenant unchanged.
    let (second, created) = handle
        .db
        .get_or_create_tenant(Uuid::now_v7(), "acme", "issuer-b")
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(second, first);
}

/// Single-tenant retrieval resolves a name or a UUID, and a miss is an error.
#[tokio::test]
async fn tenant_retrieval_by_name_or_id() {
    let handle = test_setup().await;
    let (tenant, _) = handle
        .db
        .get_or_create_tenant(Uuid::now_v7(), "acme", "issuer-a")
        .await
        .unwrap();
    assert_eq!(handle.db.get_tenant("acme").await.unwrap(), tenant);
    assert_eq!(
        handle.db.get_tenant(&tenant.id.to_string()).await.unwrap(),
        tenant
    );
    assert!(matches!(
        handle.db.get_tenant("absent").await.unwrap_err(),
        DBError::UnknownTenantName { .. }
    ));
    // A UUID selector is looked up by id only, never as a name: a tenant whose
    // name is a UUID string is not resolvable through that name, only its id.
    let uuid_name = Uuid::now_v7().to_string();
    let (uuid_named, _) = handle
        .db
        .get_or_create_tenant(Uuid::now_v7(), &uuid_name, "issuer-a")
        .await
        .unwrap();
    assert!(matches!(
        handle.db.get_tenant(&uuid_name).await.unwrap_err(),
        DBError::UnknownTenantName { .. }
    ));
    assert_eq!(
        handle
            .db
            .get_tenant(&uuid_named.id.to_string())
            .await
            .unwrap(),
        uuid_named
    );
}

/// Membership rows record how they came into existence, a role change keeps
/// the recorded origin, and a user's memberships are listable by identity.
#[tokio::test]
async fn membership_origin_is_recorded() {
    let handle = test_setup().await;
    let provider = "https://idp.test".to_string();
    let (tenant, _alice, _) = handle
        .db
        .resolve_login(
            Uuid::now_v7(),
            Uuid::now_v7(),
            "acme".to_string(),
            provider.clone(),
            "alice".to_string(),
            None,
            Role::Read,
            Role::Admin,
            MembershipOrigin::Claim,
        )
        .await
        .unwrap();
    let members = handle.db.list_tenant_members(tenant).await.unwrap();
    assert_eq!(members[0].origin, Some(MembershipOrigin::Claim));

    let bob = handle
        .db
        .preprovision_member(Uuid::now_v7(), tenant, &provider, "bob", None, Role::Read)
        .await
        .unwrap();
    handle
        .db
        .upsert_member_role(tenant, bob, Role::Admin, MembershipOrigin::Derived)
        .await
        .unwrap();
    let members = handle.db.list_tenant_members(tenant).await.unwrap();
    let bob_row = members.iter().find(|m| m.user_id == bob).unwrap();
    assert_eq!(bob_row.role, Role::Admin);
    assert_eq!(bob_row.origin, Some(MembershipOrigin::Api));

    let (memberships, _) = handle
        .db
        .list_user_memberships(&provider, "alice")
        .await
        .unwrap();
    assert_eq!(memberships.len(), 1);
    assert_eq!(memberships[0].tenant_id, tenant);
    assert_eq!(memberships[0].name, "acme");
    // Alice's login created the tenant, so she holds `first_user_role`.
    assert_eq!(memberships[0].role, Role::Admin);
    assert!(
        handle
            .db
            .list_user_memberships(&provider, "nobody")
            .await
            .unwrap()
            .0
            .is_empty()
    );
}

/// The creation time of a user is the time of the first tenant membership. A
/// user without memberships, and a user with a membership from before V36
/// (NULL), have none.
#[tokio::test]
async fn user_created_at_is_recorded() {
    let handle = test_setup().await;
    let provider = "https://idp.test";
    let created_at = async |subject: &str| {
        handle
            .db
            .list_user_memberships(provider, subject)
            .await
            .unwrap()
            .1
    };
    let login = async |tenant: &str| {
        handle
            .db
            .resolve_login(
                Uuid::now_v7(),
                Uuid::now_v7(),
                tenant.to_string(),
                provider.to_string(),
                "alice".to_string(),
                None,
                Role::Read,
                Role::Admin,
                MembershipOrigin::Derived,
            )
            .await
            .unwrap()
    };
    assert_eq!(created_at("alice").await, None);

    // A user record without a membership has no creation time.
    handle
        .db
        .get_or_create_user(Uuid::now_v7(), provider, "alice", None)
        .await
        .unwrap();
    assert_eq!(created_at("alice").await, None);

    // The clock that the database records with.
    let database_now = async || -> Timestamp {
        let client = handle.db.pool.get().await.unwrap();
        client.query_one("SELECT now()", &[]).await.unwrap().get(0)
    };
    let before = database_now().await;
    login("acme").await;
    let after = database_now().await;
    let first = created_at("alice")
        .await
        .expect("the first membership records the creation time");
    assert!((before..=after).contains(&first));

    // A later login and a later membership do not move the creation time.
    login("acme").await;
    let (beta, alice, _) = login("beta").await;
    assert_eq!(created_at("alice").await, Some(first));

    // Make the `acme` membership older than V36. The `beta` membership has a
    // time, but it is not the signup time.
    handle
        .db
        .pool
        .get()
        .await
        .unwrap()
        .execute(
            "UPDATE tenant_membership SET created_at = NULL \
             WHERE user_id = $1 AND tenant_id <> $2",
            &[&alice.0, &beta.0],
        )
        .await
        .unwrap();
    assert_eq!(created_at("alice").await, None);
}

/// The database gets the time of a support bundle cut to microseconds, not rounded.
#[tokio::test]
async fn support_bundle_time_is_cut_to_microseconds() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    let pipeline_id = PipelineId(Uuid::now_v7());
    handle
        .db
        .new_pipeline(tenant_id, pipeline_id.0, "v0", PipelineDescr::test_descr())
        .await
        .unwrap();
    let mut bundle = SupportBundleData::test_data();
    bundle.time = "2026-01-01T00:00:00.123456789Z".parse().unwrap();

    let mut client = handle.db.pool.get().await.unwrap();
    let txn = transaction::begin(&mut client).await.unwrap();
    store_support_data_collection(&txn, pipeline_id, tenant_id, &bundle)
        .await
        .unwrap();
    let collected_at: jiff::civil::DateTime = txn
        .query_one("SELECT collected_at FROM support_data_collections", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(collected_at, "2026-01-01T00:00:00.123456".parse().unwrap());
}

/// Creation, deletion and validation of API keys.
#[tokio::test]
async fn api_key_store_and_validation() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    // Attempt several key generations and validations
    for i in 1..10 {
        // Create API key
        let api_key = generate_api_key();
        let api_key_name = &format!("foo-{}", i);
        handle
            .db
            .store_api_key_hash(
                tenant_id,
                Uuid::now_v7(),
                api_key_name,
                &api_key,
                MintableKeyRole::Write,
            )
            .await
            .unwrap();
        let validated = handle.db.validate_api_key(&api_key).await.unwrap();
        assert_eq!(tenant_id, validated.0);
        assert_eq!(Role::Write, validated.1);

        // Delete API key
        handle
            .db
            .delete_api_key(tenant_id, api_key_name)
            .await
            .unwrap();

        // Deleted API key is no longer valid
        assert!(matches!(
            handle.db.validate_api_key(&api_key).await.unwrap_err(),
            DBError::InvalidApiKey
        ));

        // Deleting again results in an error
        assert!(
            matches!(handle.db.delete_api_key(tenant_id, api_key_name).await.unwrap_err(), DBError::UnknownApiKey { name } if &name == api_key_name)
        );

        // Non-existing API key
        let api_key_2 = generate_api_key();
        let err = handle.db.validate_api_key(&api_key_2).await.unwrap_err();
        assert!(matches!(err, DBError::InvalidApiKey));
    }
}

/// `V37` copies the CPU and memory of the runtime config into the stored deployment config of
/// stopped pipelines only, leaving every other field alone.
#[tokio::test]
async fn stopped_deployment_resources_are_synced_once() {
    let handle = test_setup().await;
    let client = handle.db.pool.get().await.unwrap();
    // Temp tables shadow the real one, so the migration runs unmodified.
    client
        .batch_execute(
            r#"CREATE TEMP TABLE pipeline (id int PRIMARY KEY, deployment_resources_status varchar,
                 runtime_config varchar, deployment_config varchar);
               INSERT INTO pipeline VALUES
                 (1, 'stopped', '{"resources": {"cpu_cores_min": 8, "memory_mb_max": 2000}}',
                  '{"workers": 4, "resources": {"cpu_cores_min": 4.0, "cpu_cores_max": 6.0, "memory_mb_max": 1000, "storage_mb_max": 50}}'),
                 (2, 'provisioned', '{"resources": {"cpu_cores_min": 8}}', '{"resources": {"cpu_cores_min": 2.0}}'),
                 (3, 'stopped', '{}', NULL);"#,
        )
        .await
        .unwrap();
    client
        .batch_execute(include_str!(
            "../../migrations/V37__sync_stopped_deployment_resources.sql"
        ))
        .await
        .unwrap();
    let deployment_config = |id: i32| {
        let client = &client;
        async move {
            client
                .query_one(
                    "SELECT deployment_config FROM pipeline WHERE id = $1",
                    &[&id],
                )
                .await
                .unwrap()
                .get::<_, Option<String>>(0)
                .map(|config| serde_json::from_str::<serde_json::Value>(&config).unwrap())
        }
    };
    assert_eq!(
        deployment_config(1).await,
        Some(json!({"workers": 4, "resources": {
            "cpu_cores_min": 8, "cpu_cores_max": null, "memory_mb_min": null,
            "memory_mb_max": 2000, "storage_mb_max": 50
        }}))
    );
    assert_eq!(
        deployment_config(2).await,
        Some(json!({"resources": {"cpu_cores_min": 2.0}}))
    );
    assert_eq!(deployment_config(3).await, None);
    client
        .batch_execute("DROP TABLE pg_temp.pipeline;")
        .await
        .unwrap();
}

/// The tenant-identity section of `V35__rbac.sql`, delimited in the file by
/// `BEGIN tenant identity` / `END tenant identity`.
fn tenant_identity_migration() -> &'static str {
    let migration = include_str!("../../migrations/V35__rbac.sql");
    let (_, after_begin) = migration
        .split_once("-- BEGIN tenant identity")
        .expect("V35__rbac.sql lost its `BEGIN tenant identity` marker");
    let (section, _) = after_begin
        .split_once("-- END tenant identity")
        .expect("V35__rbac.sql lost its `END tenant identity` marker");
    section
}

/// Upgrading a deployment that already has two tenants of one name renames
/// rather than fails, and the name stays with the tenant users already reach.
#[tokio::test]
async fn duplicate_tenant_names_are_renamed_not_rejected() {
    let handle = test_setup().await;
    let client = handle.db.pool.get().await.unwrap();

    let live = Uuid::parse_str("00000000-0000-0000-0000-0000000000a1").unwrap();
    let orphan = Uuid::parse_str("00000000-0000-0000-0000-0000000000a2").unwrap();
    let untouched = Uuid::parse_str("00000000-0000-0000-0000-0000000000a3").unwrap();
    let name_of = |id: Uuid| {
        let client = &client;
        async move {
            client
                .query_one("SELECT tenant FROM tenant WHERE id = $1", &[&id])
                .await
                .unwrap()
                .get::<_, String>(0)
        }
    };
    // Reproduce the shape from before this migration: a `tenant` table whose
    // name is not unique, and enough of `pipeline` to count. Temp tables shadow
    // the real ones, so the migration below can run against them unmodified.
    // `live` is registered under the currently configured issuer but holds
    // nothing, while the `orphan` left behind by an earlier issuer holds the
    // pipelines, so the two ranking criteria disagree.
    let build = "CREATE TEMP TABLE tenant (id uuid PRIMARY KEY, tenant varchar NOT NULL, provider varchar NOT NULL);
         CREATE TEMP TABLE pipeline (id uuid PRIMARY KEY, tenant_id uuid NOT NULL);
         INSERT INTO tenant VALUES
           ('00000000-0000-0000-0000-0000000000a1', 'acme', 'https://new-idp.example'),
           ('00000000-0000-0000-0000-0000000000a2', 'acme', 'https://old-idp.example'),
           ('00000000-0000-0000-0000-0000000000a3', 'beta', 'https://new-idp.example');
         INSERT INTO pipeline VALUES
           ('00000000-0000-0000-0000-0000000000b1', '00000000-0000-0000-0000-0000000000a2'),
           ('00000000-0000-0000-0000-0000000000b2', '00000000-0000-0000-0000-0000000000a2');";
    // Run the migration itself, not a copy, so the two cannot drift. Only the
    // tenant-identity section applies to these tables; the rest of V35 creates
    // the RBAC tables, which the test database already has. The ADD CONSTRAINT
    // that closes the section is part of the assertion: it only succeeds if the
    // rename left the names unique.
    let migration = tenant_identity_migration();
    // Qualified with pg_temp so a reset can never reach the real tables.
    let reset = "DROP TABLE pg_temp.tenant; DROP TABLE pg_temp.pipeline;";

    client.batch_execute(build).await.unwrap();
    client
        .execute(
            "SELECT set_config('feldera.auth_issuer', $1, false)",
            &[&"https://new-idp.example"],
        )
        .await
        .unwrap();
    client.batch_execute(migration).await.unwrap();

    // The tenant on the configured issuer keeps the name even though the other
    // holds the pipelines, so the upgrade does not move anyone.
    assert_eq!(name_of(live).await, "acme");
    // The orphan keeps its own pipelines under a name an owner can still reach.
    assert_eq!(name_of(orphan).await, format!("acme ({orphan})"));
    // A name that was never shared is untouched.
    assert_eq!(name_of(untouched).await, "beta");

    // With no issuer configured, as when authentication is off, the name falls
    // back to following the pipelines.
    client.batch_execute(reset).await.unwrap();
    client.batch_execute(build).await.unwrap();
    client
        .execute(
            "SELECT set_config('feldera.auth_issuer', $1, false)",
            &[&""],
        )
        .await
        .unwrap();
    client.batch_execute(migration).await.unwrap();
    assert_eq!(name_of(orphan).await, "acme");
    assert_eq!(name_of(live).await, format!("acme ({live})"));
}

/// A tenant is identified by its name alone, so changing the configured issuer
/// reuses the existing tenant instead of creating a second one of the same name.
#[tokio::test]
async fn tenant_survives_a_changed_issuer() {
    let handle = test_setup().await;

    let before = handle
        .db
        .get_or_create_tenant_id(
            Uuid::now_v7(),
            "acme".to_string(),
            "https://old-idp.example".to_string(),
        )
        .await
        .unwrap();

    // The same tenant name under a new issuer resolves to the same tenant, so
    // an IdP migration does not strand the pipelines on an unreachable one.
    let after = handle
        .db
        .get_or_create_tenant_id(
            Uuid::now_v7(),
            "acme".to_string(),
            "https://new-idp.example".to_string(),
        )
        .await
        .unwrap();
    assert_eq!(before, after);

    let named = handle.db.resolve_tenant_selector("acme").await.unwrap();
    assert_eq!(named, before);
    let tenants = handle.db.list_tenants().await.unwrap();
    assert_eq!(
        tenants.iter().filter(|t| t.name == "acme").count(),
        1,
        "the issuer change must not have created a second 'acme'"
    );

    // The old composite constraint is dropped, not just shadowed by the new one.
    let leftover = handle
        .db
        .pool
        .get()
        .await
        .unwrap()
        .query(
            "SELECT conname FROM pg_constraint \
             WHERE conrelid = 'tenant'::regclass AND contype = 'u' \
               AND pg_get_constraintdef(oid) LIKE 'UNIQUE (tenant, provider)%'",
            &[],
        )
        .await
        .unwrap();
    assert!(
        leftover.is_empty(),
        "the (tenant, provider) constraint should have been dropped"
    );
}

/// A tenant that no login resolves to is recovered by giving it the name that
/// logins do resolve, even though every request re-creates that name.
#[tokio::test]
async fn renaming_takes_a_name_that_logins_keep_recreating() {
    let handle = test_setup().await;
    let provider = "https://acme.idp.example".to_string();
    let asserted = "acme.idp.example".to_string();

    // Authentication goes on: the first login creates a tenant of its own, and
    // everything from before is left behind in `default`.
    let stranded = TenantRecord::default().id;
    let fresh = handle
        .db
        .get_or_create_tenant_id(Uuid::now_v7(), asserted.clone(), provider.clone())
        .await
        .unwrap();
    assert_ne!(stranded, fresh);

    // Freeing the name first cannot work: the next request re-creates it. So
    // the plain rename conflicts, and only taking the name succeeds.
    assert!(matches!(
        handle
            .db
            .rename_tenant(stranded, &asserted, false)
            .await
            .unwrap_err(),
        DBError::DuplicateName
    ));
    let displaced = handle
        .db
        .rename_tenant(stranded, &asserted, true)
        .await
        .unwrap()
        .expect("the tenant holding the name should have been displaced");
    assert_eq!(displaced.id, fresh);
    assert_eq!(displaced.name, format!("{asserted} ({fresh})"));

    // The next login lands on the recovered tenant, with its pipelines.
    let after = handle
        .db
        .get_or_create_tenant_id(Uuid::now_v7(), asserted.clone(), provider)
        .await
        .unwrap();
    assert_eq!(after, stranded);
}

/// A tenant is deleted only once it holds nothing, so a mistyped identifier
/// cannot cascade away a live tenant's resources.
#[tokio::test]
async fn deleting_a_tenant_requires_it_to_be_empty() {
    let handle = test_setup().await;
    let tenant = handle
        .db
        .get_or_create_tenant_id(
            Uuid::now_v7(),
            "leftover".to_string(),
            "https://idp.example".to_string(),
        )
        .await
        .unwrap();

    // A member alone does not block: a login re-creates its own membership.
    let user = handle
        .db
        .get_or_create_user(
            Uuid::now_v7(),
            "https://idp.example",
            "someone",
            Some("someone@idp.example"),
        )
        .await
        .unwrap();
    handle
        .db
        .upsert_member_role(tenant, user, Role::Write, MembershipOrigin::Api)
        .await
        .unwrap();

    // An API key does.
    handle
        .db
        .store_api_key_hash(
            tenant,
            Uuid::now_v7(),
            "key",
            &generate_api_key(),
            MintableKeyRole::Write,
        )
        .await
        .unwrap();
    assert!(matches!(
        handle.db.delete_tenant(tenant).await.unwrap_err(),
        DBError::TenantNotEmpty { api_keys: 1, .. }
    ));

    handle.db.delete_api_key(tenant, "key").await.unwrap();
    handle.db.delete_tenant(tenant).await.unwrap();
    assert!(
        !handle
            .db
            .list_tenants()
            .await
            .unwrap()
            .iter()
            .any(|t| t.id == tenant)
    );

    // Deleting it again reports the tenant as unknown.
    assert!(matches!(
        handle.db.delete_tenant(tenant).await.unwrap_err(),
        DBError::UnknownTenant { .. }
    ));
}

/// A tenant delete that overlaps the creation of a pipeline in the tenant keeps both.
#[tokio::test]
async fn delete_tenant_counts_a_concurrent_pipeline_creation() {
    let handle = test_setup().await;
    let db = &handle.db;
    let tenant = db
        .get_or_create_tenant_id(Uuid::now_v7(), "acme".to_string(), "p".to_string())
        .await
        .unwrap();

    // An open transaction creates a pipeline in the tenant.
    let mut creator = db.pool.get().await.unwrap();
    let creation = transaction::begin(&mut creator).await.unwrap();
    crate::db::operations::pipeline::new_pipeline(
        &creation,
        tenant,
        Uuid::now_v7(),
        "v0",
        staged_test_descr("p", ""),
    )
    .await
    .unwrap();
    let creator_pid: i32 = creation
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);

    // The creation commits only after Postgres reports that the delete waits for it.
    let delete = db.delete_tenant(tenant);
    tokio::pin!(delete);
    poll_until_blocked_by(db, creator_pid, delete.as_mut()).await;
    creation.commit().await.unwrap();

    assert!(matches!(
        delete.await.unwrap_err(),
        DBError::TenantNotEmpty { pipelines: 1, .. }
    ));
    db.get_pipeline(tenant, "p").await.unwrap();
}

/// Polls `waiter` until Postgres reports that a backend waits for a lock of the backend
/// `holder_pid`. Panics if `waiter` completes first.
async fn poll_until_blocked_by<F>(
    db: &StoragePostgres,
    holder_pid: i32,
    mut waiter: std::pin::Pin<&mut F>,
) where
    F: Future,
    F::Output: Debug,
{
    let observer = db.pool.get().await.unwrap();
    let count_backends_waiting_for_holder =
        "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))";
    loop {
        let is_waiting = async {
            let row = observer
                .query_one(count_backends_waiting_for_holder, &[&holder_pid])
                .await
                .unwrap();
            row.get::<_, i64>(0) > 0
        };
        tokio::select! {
            biased;
            output = &mut waiter => panic!("the call did not wait for the lock: {output:?}"),
            is_waiting = is_waiting => if is_waiting { break },
        }
    }
}

/// Two renames that take the name of each other both complete.
#[tokio::test]
async fn renames_that_swap_two_tenant_names_both_complete() {
    let handle = test_setup().await;
    let db = &handle.db;
    let mut tenants = Vec::new();
    for name in ["a", "b"] {
        let tenant = db
            .get_or_create_tenant_id(Uuid::now_v7(), name.to_string(), "p".to_string())
            .await
            .unwrap();
        tenants.push((tenant, name));
    }
    tenants.sort_by_key(|(tenant, _)| tenant.0);
    let [(low, low_name), (high, high_name)] = tenants[..] else {
        unreachable!("two tenants were created")
    };

    // An open transaction runs the first half of the rename of `high` to the name of `low`.
    let mut renamer = db.pool.get().await.unwrap();
    let rename_high = transaction::begin(&mut renamer).await.unwrap();
    let renamer_pid: i32 = rename_high
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    rename_high
        .execute(
            "UPDATE tenant SET tenant = tenant || ' (' || id || ')' WHERE id = $1",
            &[&low.0],
        )
        .await
        .unwrap();

    // Its second half runs only after Postgres reports that the rename of `low` waits for it.
    let rename_low = db.rename_tenant(low, high_name, true);
    tokio::pin!(rename_low);
    poll_until_blocked_by(db, renamer_pid, rename_low.as_mut()).await;
    let complete_rename_high = async {
        rename_high
            .execute(
                "UPDATE tenant SET tenant = $2 WHERE id = $1",
                &[&high.0, &low_name],
            )
            .await
            .unwrap();
        rename_high.commit().await.unwrap();
    };
    let (renamed_low, ()) = tokio::join!(rename_low, complete_rename_high);

    renamed_low.unwrap();
    assert_eq!(db.get_tenant_name(low).await.unwrap(), high_name);
    assert_eq!(db.get_tenant_name(high).await.unwrap(), low_name);
}

/// A profile refresh is claimed once per span, and again once the token says
/// the user authenticated anew.
#[tokio::test]
async fn profile_refresh_is_claimed_once_per_authentication() {
    let handle = test_setup().await;
    let day = 24 * 60 * 60;
    let claim = async |auth_time| {
        handle
            .db
            .claim_profile_refresh(Uuid::now_v7(), "https://idp.example", "ada", auth_time, day)
            .await
            .unwrap()
    };

    // The first claim also creates the identity, which is how a platform owner
    // (whose role comes from configuration, not a membership) gets a record.
    assert!(claim(Some(1000)).await);
    assert!(!claim(Some(1000)).await);
    // A token issued from the same authentication adds nothing, however often
    // it is refreshed.
    assert!(!claim(Some(1000)).await);
    assert!(claim(Some(2000)).await);
    assert!(!claim(Some(2000)).await);

    // A second identity is tracked on its own.
    assert!(
        handle
            .db
            .claim_profile_refresh(Uuid::now_v7(), "https://idp.example", "bob", Some(1), day)
            .await
            .unwrap()
    );

    // A zero-length span stands for one that has elapsed: the provider is asked
    // again even though nobody re-authenticated.
    assert!(
        handle
            .db
            .claim_profile_refresh(Uuid::now_v7(), "https://idp.example", "ada", None, 0)
            .await
            .unwrap()
    );
}

/// A stored profile keeps an email and the provider's verdict on it together,
/// and an unverified address never displaces a verified one.
#[tokio::test]
async fn a_verified_email_outranks_a_claimed_one() {
    let handle = test_setup().await;
    let provider = "https://idp.example";
    let tenant = handle
        .db
        .get_or_create_tenant_id(Uuid::now_v7(), "acme".to_string(), provider.to_string())
        .await
        .unwrap();
    let member_email = async || {
        let members = handle.db.list_tenant_members(tenant).await.unwrap();
        let member = members.first().cloned().expect("one member");
        (member.email, member.email_verified, member.display_name)
    };

    // An administrator pre-provisions the membership with the address they
    // believe belongs to this subject. Nobody has verified it.
    let user = handle
        .db
        .preprovision_member(
            Uuid::now_v7(),
            tenant,
            provider,
            "ada",
            Some("typo@example.com"),
            Role::Write,
        )
        .await
        .unwrap();
    assert_eq!(
        member_email().await,
        (Some("typo@example.com".to_string()), false, None)
    );

    // The provider then answers with the real address and vouches for it.
    handle
        .db
        .store_user_profile(
            provider,
            "ada",
            &UserProfile {
                email: Some("ada@example.com".to_string()),
                email_verified: true,
                display_name: Some("Ada Lovelace".to_string()),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        member_email().await,
        (
            Some("ada@example.com".to_string()),
            true,
            Some("Ada Lovelace".to_string())
        )
    );

    // Neither a later login's claim nor another pre-provisioning call may
    // displace it, which would leave the verified mark beside a different
    // address.
    handle
        .db
        .get_or_create_user(Uuid::now_v7(), provider, "ada", Some("spoof@example.com"))
        .await
        .unwrap();
    handle
        .db
        .preprovision_member(
            Uuid::now_v7(),
            tenant,
            provider,
            "ada",
            Some("other@example.com"),
            Role::Read,
        )
        .await
        .unwrap();
    assert_eq!(
        member_email().await,
        (
            Some("ada@example.com".to_string()),
            true,
            Some("Ada Lovelace".to_string())
        )
    );

    // A later answer that says nothing about the email leaves both it and the
    // verdict alone, and still records the name it does carry.
    handle
        .db
        .store_user_profile(
            provider,
            "ada",
            &UserProfile {
                email: None,
                email_verified: false,
                display_name: Some("A. Lovelace".to_string()),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        member_email().await,
        (
            Some("ada@example.com".to_string()),
            true,
            Some("A. Lovelace".to_string())
        )
    );

    // An answer the provider will not vouch for replaces both together.
    handle
        .db
        .store_user_profile(
            provider,
            "ada",
            &UserProfile {
                email: Some("ada@newdomain.test".to_string()),
                email_verified: false,
                display_name: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        member_email().await,
        (
            Some("ada@newdomain.test".to_string()),
            false,
            Some("A. Lovelace".to_string())
        )
    );
    assert_eq!(
        user,
        handle.db.list_tenant_members(tenant).await.unwrap()[0].user_id
    );
}

/// `first_user_role` sets the role of the login that creates a tenant: with
/// `write`, the creator is not made admin (e.g. a shared sandbox).
#[tokio::test]
async fn rbac_first_user_role_configurable() {
    let handle = test_setup().await;
    let provider = "https://idp.example".to_string();

    // Creator of a fresh tenant, with first_user_role = write, is admitted at
    // write rather than admin.
    let (tenant, _founder, role) = handle
        .db
        .resolve_login(
            Uuid::now_v7(),
            Uuid::now_v7(),
            "sandbox".to_string(),
            provider.clone(),
            "founder".to_string(),
            Some("founder@sandbox.test".to_string()),
            Role::Read,
            Role::Write,
            MembershipOrigin::Claim,
        )
        .await
        .unwrap();
    assert_eq!(role, Role::Write);

    // The freshly created tenant therefore has no admin member; only a platform
    // owner could administer it.
    let members = handle.db.list_tenant_members(tenant).await.unwrap();
    assert!(members.iter().all(|m| m.role != Role::Admin));
}

/// RBAC login resolution and membership: the first principal of a fresh tenant
/// becomes its admin, later principals default to read, roles are editable and
/// removable, and strict tenant lookup works.
#[tokio::test]
async fn rbac_login_resolution_and_membership() {
    let handle = test_setup().await;
    let provider = "https://idp.example".to_string();

    // First login into a fresh tenant: the creator becomes admin.
    let (tenant, alice, role) = handle
        .db
        .resolve_login(
            Uuid::now_v7(),
            Uuid::now_v7(),
            "acme".to_string(),
            provider.clone(),
            "alice".to_string(),
            Some("alice@acme.test".to_string()),
            Role::Read,
            Role::Admin,
            MembershipOrigin::Claim,
        )
        .await
        .unwrap();
    assert_eq!(role, Role::Admin);

    // Second login into the existing tenant defaults to read.
    let (tenant2, bob, role) = handle
        .db
        .resolve_login(
            Uuid::now_v7(),
            Uuid::now_v7(),
            "acme".to_string(),
            provider.clone(),
            "bob".to_string(),
            Some("bob@acme.test".to_string()),
            Role::Read,
            Role::Admin,
            MembershipOrigin::Claim,
        )
        .await
        .unwrap();
    assert_eq!(tenant2, tenant);
    assert_eq!(role, Role::Read);

    // A repeat login keeps the stored role (idempotent, not re-defaulted).
    let (_, alice_again, role) = handle
        .db
        .resolve_login(
            Uuid::now_v7(),
            Uuid::now_v7(),
            "acme".to_string(),
            provider.clone(),
            "alice".to_string(),
            None,
            Role::Read,
            Role::Admin,
            MembershipOrigin::Claim,
        )
        .await
        .unwrap();
    assert_eq!(alice_again, alice);
    assert_eq!(role, Role::Admin);

    // Membership listing reflects both users and their roles.
    let role_of = |members: &[crate::db::types::user::TenantMember], uid: UserId| {
        members.iter().find(|m| m.user_id == uid).map(|m| m.role)
    };
    let members = handle.db.list_tenant_members(tenant).await.unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(role_of(&members, alice), Some(Role::Admin));
    assert_eq!(role_of(&members, bob), Some(Role::Read));

    // An admin can change bob's role to write.
    handle
        .db
        .upsert_member_role(tenant, bob, Role::Write, MembershipOrigin::Api)
        .await
        .unwrap();
    let members = handle.db.list_tenant_members(tenant).await.unwrap();
    assert_eq!(role_of(&members, bob), Some(Role::Write));

    // Strict tenant selector resolves by name and by UUID, and rejects misses.
    assert_eq!(
        handle.db.resolve_tenant_selector("acme").await.unwrap(),
        tenant
    );
    assert_eq!(
        handle
            .db
            .resolve_tenant_selector(&tenant.0.to_string())
            .await
            .unwrap(),
        tenant
    );
    assert!(matches!(
        handle.db.resolve_tenant_selector("nope").await.unwrap_err(),
        DBError::UnknownTenantName { .. }
    ));

    // Removal drops the membership.
    handle.db.remove_member(tenant, bob).await.unwrap();
    assert_eq!(
        handle.db.list_tenant_members(tenant).await.unwrap().len(),
        1
    );
}

/// Federated-token resolution: the issuer gate rejects unregistered issuers
/// before any fetch, an optional audience narrows candidates, and a token
/// trusted by several tenants returns all of them (the caller disambiguates via
/// the Feldera-Tenant header, verified at the auth layer).
/// Every start recreates the default tenant if it is missing, and the default
/// tenant can be renamed, so that bootstrap must not insert a second row for it.
#[tokio::test]
async fn default_tenant_bootstrap_survives_a_rename() {
    let handle = test_setup().await;
    let default_id = TenantRecord::default().id;

    handle
        .db
        .rename_tenant(default_id, "renamed-away", false)
        .await
        .unwrap();

    // What the next start does.
    handle.db.ensure_default_tenant().await.unwrap();

    // Still one tenant, still under the name the rename gave it.
    let tenants = handle.db.list_tenants().await.unwrap();
    assert_eq!(tenants.len(), 1, "the bootstrap must not add a second row");
    assert_eq!(tenants[0].name, "renamed-away");
}

/// A registered issuer becomes a fetch destination before any signature is
/// verified, so registration refuses one that names an internal service unless
/// the operator permits it.
#[tokio::test]
async fn oidc_trust_rejects_an_unreachable_issuer() {
    let handle = test_setup().await;
    let tenant_id = handle
        .db
        .resolve_login(
            Uuid::now_v7(),
            Uuid::now_v7(),
            "acme".to_string(),
            "prov".to_string(),
            "admin".to_string(),
            None,
            Role::Read,
            Role::Admin,
            MembershipOrigin::Claim,
        )
        .await
        .unwrap()
        .0;

    let register = |name: &'static str, issuer: &'static str, policy: TenantIssuerPolicy| {
        let db = &handle.db;
        async move {
            db.create_oidc_trust(
                tenant_id,
                Uuid::now_v7(),
                name,
                None,
                issuer,
                "sub",
                None,
                Role::Read,
                policy,
            )
            .await
        }
    };

    for issuer in [
        "http://idp.example",             // not https
        "https://169.254.169.254/latest", // cloud metadata service
        "https://127.0.0.1:9876",         // loopback
        "https://10.0.0.5",               // private network
        "https://user:pw@idp.example",    // embedded credentials
        "idp.example",                    // not a URL
    ] {
        let created = register("refused", issuer, TenantIssuerPolicy::PublicHttpsOnly).await;
        assert!(
            matches!(created, Err(DBError::InvalidOidcIssuerUrl { .. })),
            "issuer '{issuer}' must be refused, got {created:?}"
        );
    }

    // The escape hatch admits an internal address and nothing else: the same
    // registration over http still fails.
    register(
        "internal",
        "https://10.0.0.5",
        TenantIssuerPolicy::AllowInternal,
    )
    .await
    .unwrap();
    let plaintext = register(
        "plaintext",
        "http://idp.example",
        TenantIssuerPolicy::AllowInternal,
    )
    .await;
    assert!(matches!(
        plaintext,
        Err(DBError::InvalidOidcIssuerUrl { .. })
    ));

    // A public https issuer is accepted either way.
    register(
        "public",
        "https://token.actions.githubusercontent.com",
        TenantIssuerPolicy::PublicHttpsOnly,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn oidc_trust_matching_and_issuer_gate() {
    let handle = test_setup().await;
    let iss = "https://oidc.example";

    let mk_tenant = |name: &'static str| {
        let db = &handle.db;
        async move {
            db.resolve_login(
                Uuid::now_v7(),
                Uuid::now_v7(),
                name.to_string(),
                "prov".to_string(),
                format!("admin-{name}"),
                None,
                Role::Read,
                Role::Admin,
                MembershipOrigin::Claim,
            )
            .await
            .unwrap()
            .0
        }
    };
    let tenant_a = mk_tenant("a").await;
    let tenant_b = mk_tenant("b").await;

    // Unregistered issuer: gate is closed and no trust matches.
    assert!(!handle.db.is_trusted_issuer(iss).await.unwrap());
    assert!(
        handle
            .db
            .match_oidc_trust(iss, "system:sa:app", &["a".to_string()])
            .await
            .unwrap()
            .is_empty()
    );

    // Two tenants trust the same issuer+subject, disambiguated by audience.
    let sub = "system:sa:app";
    handle
        .db
        .create_oidc_trust(
            tenant_a,
            Uuid::now_v7(),
            "ta",
            None,
            iss,
            sub,
            Some("a"),
            Role::Write,
            TenantIssuerPolicy::PublicHttpsOnly,
        )
        .await
        .unwrap();
    handle
        .db
        .create_oidc_trust(
            tenant_b,
            Uuid::now_v7(),
            "tb",
            None,
            iss,
            sub,
            Some("b"),
            Role::Write,
            TenantIssuerPolicy::PublicHttpsOnly,
        )
        .await
        .unwrap();

    assert!(handle.db.is_trusted_issuer(iss).await.unwrap());
    assert_eq!(
        handle
            .db
            .match_oidc_trust(iss, sub, &["a".to_string()])
            .await
            .unwrap(),
        vec![(tenant_a, Role::Write)]
    );
    assert_eq!(
        handle
            .db
            .match_oidc_trust(iss, sub, &["b".to_string()])
            .await
            .unwrap(),
        vec![(tenant_b, Role::Write)]
    );
    // A token whose audience matches neither trust does not resolve.
    assert!(
        handle
            .db
            .match_oidc_trust(iss, sub, &["c".to_string()])
            .await
            .unwrap()
            .is_empty()
    );

    // A third tenant trusts the same issuer+subject with NO audience, so it
    // matches any token. A token with audience "a" now resolves to two tenants
    // (a via its audience, c via the wildcard); both are returned so the auth
    // layer can pick one from the Feldera-Tenant header.
    let tenant_c = mk_tenant("c").await;
    handle
        .db
        .create_oidc_trust(
            tenant_c,
            Uuid::now_v7(),
            "tc",
            None,
            iss,
            sub,
            None,
            Role::Read,
            TenantIssuerPolicy::PublicHttpsOnly,
        )
        .await
        .unwrap();
    let mut got = handle
        .db
        .match_oidc_trust(iss, sub, &["a".to_string()])
        .await
        .unwrap();
    got.sort_by_key(|(t, _)| t.0);
    let mut want = vec![(tenant_a, Role::Write), (tenant_c, Role::Read)];
    want.sort_by_key(|(t, _)| t.0);
    assert_eq!(got, want);

    // `owner` is configuration only, so the schema refuses a row carrying it.
    assert!(
        handle
            .db
            .create_oidc_trust(
                tenant_a,
                Uuid::now_v7(),
                "bad-owner",
                None,
                "https://owner.example",
                "root",
                None,
                Role::Owner,
                TenantIssuerPolicy::PublicHttpsOnly,
            )
            .await
            .is_err()
    );
}

/// Pre-provisioning: an admin grants a role by identity before first login; the
/// grant appears in the member list and survives the user's first login instead
/// of being overwritten by the default role.
#[tokio::test]
async fn preprovision_member_survives_first_login() {
    let handle = test_setup().await;
    let (tenant, _admin, _) = handle
        .db
        .resolve_login(
            Uuid::now_v7(),
            Uuid::now_v7(),
            "acme".to_string(),
            "prov".to_string(),
            "admin".to_string(),
            None,
            Role::Read,
            Role::Admin,
            MembershipOrigin::Claim,
        )
        .await
        .unwrap();

    // Grant write to carol before she has ever logged in.
    let carol = handle
        .db
        .preprovision_member(
            Uuid::now_v7(),
            tenant,
            "prov",
            "carol",
            Some("carol@acme.test"),
            Role::Write,
        )
        .await
        .unwrap();
    let members = handle.db.list_tenant_members(tenant).await.unwrap();
    assert_eq!(
        members.iter().find(|m| m.user_id == carol).map(|m| m.role),
        Some(Role::Write)
    );

    // Carol's first login keeps the pre-provisioned write role (not defaulted).
    let (login_tenant, login_user, role) = handle
        .db
        .resolve_login(
            Uuid::now_v7(),
            Uuid::now_v7(),
            "acme".to_string(),
            "prov".to_string(),
            "carol".to_string(),
            Some("carol@acme.test".to_string()),
            Role::Read,
            Role::Admin,
            MembershipOrigin::Claim,
        )
        .await
        .unwrap();
    assert_eq!(login_tenant, tenant);
    assert_eq!(login_user, carol);
    assert_eq!(role, Role::Write);
}

/// Creation of pipelines.
#[tokio::test]
async fn pipeline_creation() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    let new_descriptor = PipelineDescr {
        name: "test1".to_string(),
        description: "Test description".to_string(),
        tags: vec![],
        runtime_config: json!({
            "workers": 123
        }),
        program_code: "".to_string(),
        udf_rust: "".to_string(),
        udf_toml: "".to_string(),
        program_config: json!({
            "profile": "unoptimized"
        }),
    };
    let new_result = handle
        .db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v0", new_descriptor.clone())
        .await
        .unwrap();
    let rows = handle
        .db
        .list_pipelines_without_large_program_fields(tenant_id)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    let actual = rows.first().unwrap();
    assert_eq!(new_result, actual.clone());

    // Core fields
    assert_eq!(actual.name, new_descriptor.name);
    assert_eq!(actual.client_metadata(), new_descriptor.client_metadata());
    assert_eq!(
        actual.runtime_config,
        serde_json::to_value(
            serde_json::from_value::<RuntimeConfig>(new_descriptor.runtime_config).unwrap()
        )
        .unwrap()
    );
    assert_eq!(actual.program_code, new_descriptor.program_code);
    assert_eq!(
        actual.program_config,
        serde_json::to_value(
            serde_json::from_value::<ProgramConfig>(new_descriptor.program_config).unwrap()
        )
        .unwrap()
    );

    // Core metadata fields
    // actual.id
    // actual.created_at
    assert_eq!(actual.version, Version(1));

    // System-decided program fields
    assert_eq!(actual.program_version, Version(1));
    assert_eq!(actual.program_status, ProgramStatus::Pending);
    // actual.program_status_since
    assert_eq!(actual.program_info, None);

    // System-decided deployment fields
    assert_eq!(actual.deployment_resources_status, ResourcesStatus::Stopped);
    // actual.deployment_status_since
    assert_eq!(
        actual.deployment_resources_desired_status,
        ResourcesDesiredStatus::Stopped
    );
    assert_eq!(actual.deployment_error, None);
    assert_eq!(actual.deployment_config, None);
    assert_eq!(actual.deployment_location, None);
}

/// Creation of a multihost pipeline with exactly-once fault tolerance fails.
#[cfg(feature = "feldera-enterprise")]
#[tokio::test]
async fn pipeline_creation_rejects_multihost_exactly_once() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    let descriptor = PipelineDescr {
        name: "test1".to_string(),
        description: "".to_string(),
        tags: vec![],
        runtime_config: json!({ "hosts": 2, "fault_tolerance": {} }),
        program_code: "".to_string(),
        udf_rust: "".to_string(),
        udf_toml: "".to_string(),
        program_config: json!({}),
    };
    let error = handle
        .db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v0", descriptor)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            DBError::InvalidRuntimeConfig {
                error: crate::db::types::utils::ValidationError::UnsupportedFaultTolerance(_),
                ..
            }
        ),
        "unexpected error: {error}"
    );
    assert!(
        handle
            .db
            .list_pipelines_without_large_program_fields(tenant_id)
            .await
            .unwrap()
            .is_empty()
    );
}

/// Retrieval of pipelines.
#[tokio::test]
async fn pipeline_retrieval() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;

    // Initially empty list
    let rows = handle
        .db
        .list_pipelines_without_large_program_fields(tenant_id)
        .await
        .unwrap();
    assert_eq!(rows.len(), 0);
    assert!(matches!(
        handle
            .db
            .get_pipeline(tenant_id, "test1")
            .await
            .unwrap_err(),
        DBError::UnknownPipelineName { pipeline_name } if pipeline_name == "test1"
    ));
    let non_existing_pipeline_id = PipelineId(Uuid::now_v7());
    assert!(matches!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, non_existing_pipeline_id)
            .await
            .unwrap_err(),
        DBError::UnknownPipeline { pipeline_id } if pipeline_id == non_existing_pipeline_id
    ));

    // Create one pipeline
    let pipeline1 = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "test1".to_string(),
                description: "d1".to_string(),
                tags: vec![],
                runtime_config: json!({}),
                program_code: "c1".to_string(),
                udf_rust: "r1".to_string(),
                udf_toml: "t1".to_string(),
                program_config: serde_json::to_value(ProgramConfig {
                    profile: Some(CompilationProfile::Unoptimized),
                    cache: true,
                    runtime_version: None,
                    use_platform_compiler: false,
                })
                .unwrap(),
            },
        )
        .await
        .unwrap();
    assert_eq!("test1", pipeline1.name);

    // Check pipeline1
    let rows = handle
        .db
        .list_pipelines_without_large_program_fields(tenant_id)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows.first().unwrap().name, "test1");
    assert_eq!(
        pipeline1,
        handle.db.get_pipeline(tenant_id, "test1").await.unwrap()
    );
    assert_eq!(
        pipeline1,
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
    );

    // Create another pipeline
    let pipeline2 = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "test2".to_string(),
                description: "d2".to_string(),
                tags: vec![],
                runtime_config: json!({}),
                program_code: "c2".to_string(),
                udf_rust: "r2".to_string(),
                udf_toml: "t2".to_string(),
                program_config: serde_json::to_value(ProgramConfig {
                    profile: Some(CompilationProfile::Unoptimized),
                    cache: false,
                    runtime_version: None,
                    use_platform_compiler: false,
                })
                .unwrap(),
            },
        )
        .await
        .unwrap();

    // Check list of two
    let rows = handle
        .db
        .list_pipelines_without_large_program_fields(tenant_id)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows.first().unwrap().name, "test1");
    assert_eq!(rows.get(1).unwrap().name, "test2");
    assert_eq!(rows, vec![pipeline1.clone(), pipeline2.clone()]);
    assert_eq!(
        pipeline2.clone(),
        handle.db.get_pipeline(tenant_id, "test2").await.unwrap()
    );
    assert_eq!(
        pipeline2.clone(),
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline2.id)
            .await
            .unwrap()
    );

    // Delete pipeline1
    handle.db.delete_pipeline(tenant_id, "test1").await.unwrap();
    let rows = handle
        .db
        .list_pipelines_without_large_program_fields(tenant_id)
        .await
        .unwrap();
    assert_eq!(rows, vec![pipeline2.clone()]);
    assert!(matches!(
        handle
            .db
            .get_pipeline(tenant_id, "test1")
            .await
            .unwrap_err(),
        DBError::UnknownPipelineName { pipeline_name } if pipeline_name == "test1"
    ));
    assert!(matches!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap_err(),
        DBError::UnknownPipeline { pipeline_id } if pipeline_id == pipeline1.id
    ));

    // Delete pipeline2
    handle.db.delete_pipeline(tenant_id, "test2").await.unwrap();
    let rows = handle
        .db
        .list_pipelines_without_large_program_fields(tenant_id)
        .await
        .unwrap();
    assert!(matches!(
        handle
            .db
            .get_pipeline(tenant_id, "test2")
            .await
            .unwrap_err(),
        DBError::UnknownPipelineName { pipeline_name } if pipeline_name == "test2"
    ));
    assert!(matches!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline2.id)
            .await
            .unwrap_err(),
        DBError::UnknownPipeline { pipeline_id } if pipeline_id == pipeline2.id
    ));
    assert_eq!(rows, vec![]);
}

/// Progression of versions across edits.
#[tokio::test]
async fn pipeline_versioning() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "example".to_string(),
                description: "d1".to_string(),
                tags: vec![],
                runtime_config: json!({}),
                program_code: "c1".to_string(),
                udf_rust: "r1".to_string(),
                udf_toml: "t1".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();

    // Initially, versions are 1
    let current = handle.db.get_pipeline(tenant_id, "example").await.unwrap();
    assert_eq!(current.version, Version(1));
    assert_eq!(current.program_version, Version(1));
    assert_eq!(current.refresh_version, Version(1));

    // Edit without changes should not affect versions
    handle
        .db
        .update_pipeline(
            tenant_id,
            "example",
            &None,
            &PatchClientMetadata::default(),
            "v0",
            false,
            &None,
            &None,
            &None,
            &None,
            &None,
        )
        .await
        .unwrap();
    let current = handle.db.get_pipeline(tenant_id, "example").await.unwrap();
    assert_eq!(current.version, Version(1));
    assert_eq!(current.program_version, Version(1));
    assert_eq!(current.refresh_version, Version(1));

    // Edit program with the same content should have no effect
    handle
        .db
        .update_pipeline(
            tenant_id,
            "example",
            &None,
            &PatchClientMetadata::default(),
            "v0",
            false,
            &None,
            &Some("c1".to_string()),
            &Some("r1".to_string()),
            &Some("t1".to_string()),
            &None,
        )
        .await
        .unwrap();
    let current = handle.db.get_pipeline(tenant_id, "example").await.unwrap();
    assert_eq!(current.version, Version(1));
    assert_eq!(current.program_version, Version(1));
    assert_eq!(current.refresh_version, Version(1));

    // Edit description with the same content should have no effect
    handle
        .db
        .update_pipeline(
            tenant_id,
            "example",
            &None,
            &PatchClientMetadata {
                description: Some("d1".to_string()),
                ..PatchClientMetadata::default()
            },
            "v0",
            false,
            &None,
            &None,
            &None,
            &None,
            &None,
        )
        .await
        .unwrap();
    let current = handle.db.get_pipeline(tenant_id, "example").await.unwrap();
    assert_eq!(current.version, Version(1));
    assert_eq!(current.program_version, Version(1));
    assert_eq!(current.refresh_version, Version(1));

    // Edit program -> increment version, program version and refresh_version
    handle
        .db
        .update_pipeline(
            tenant_id,
            "example",
            &None,
            &PatchClientMetadata::default(),
            "v0",
            false,
            &None,
            &Some("c2".to_string()),
            &None,
            &None,
            &None,
        )
        .await
        .unwrap();
    let current = handle.db.get_pipeline(tenant_id, "example").await.unwrap();
    assert_eq!(current.program_code, "c2".to_string());
    assert_eq!(current.version, Version(2));
    assert_eq!(current.program_version, Version(2));
    assert_eq!(current.refresh_version, Version(2));

    // Edit UDF -> increment version, program version and refresh_version
    handle
        .db
        .update_pipeline(
            tenant_id,
            "example",
            &None,
            &PatchClientMetadata::default(),
            "v0",
            false,
            &None,
            &None,
            &Some("r2".to_string()),
            &None,
            &None,
        )
        .await
        .unwrap();
    let current = handle.db.get_pipeline(tenant_id, "example").await.unwrap();
    assert_eq!(current.udf_rust, "r2".to_string());
    assert_eq!(current.version, Version(3));
    assert_eq!(current.program_version, Version(3));
    assert_eq!(current.refresh_version, Version(3));

    // Edit TOML -> increment version, program version and refresh_version
    handle
        .db
        .update_pipeline(
            tenant_id,
            "example",
            &None,
            &PatchClientMetadata::default(),
            "v0",
            false,
            &None,
            &None,
            &None,
            &Some("t2".to_string()),
            &None,
        )
        .await
        .unwrap();
    let current = handle.db.get_pipeline(tenant_id, "example").await.unwrap();
    assert_eq!(current.udf_toml, "t2".to_string());
    assert_eq!(current.version, Version(4));
    assert_eq!(current.program_version, Version(4));
    assert_eq!(current.refresh_version, Version(4));

    // Edit description -> client-metadata fast path: writes the new value but
    // does NOT bump `version` or `refresh_version` (description is now part of
    // client-generated data; see `db/operations/pipeline.rs::update_pipeline`).
    handle
        .db
        .update_pipeline(
            tenant_id,
            "example",
            &None,
            &PatchClientMetadata {
                description: Some("d2".to_string()),
                ..PatchClientMetadata::default()
            },
            "v0",
            false,
            &None,
            &None,
            &None,
            &None,
            &None,
        )
        .await
        .unwrap();
    let current = handle.db.get_pipeline(tenant_id, "example").await.unwrap();
    assert_eq!(current.description, "d2");
    assert_eq!(current.version, Version(4));
    assert_eq!(current.program_version, Version(4));
    assert_eq!(current.refresh_version, Version(4));

    // Edit program configuration -> increment version, program version and refresh_version
    let new_program_config = serde_json::to_value(ProgramConfig {
        profile: Some(CompilationProfile::Dev),
        cache: false,
        runtime_version: None,
        use_platform_compiler: false,
    })
    .unwrap();
    handle
        .db
        .update_pipeline(
            tenant_id,
            "example",
            &None,
            &PatchClientMetadata::default(),
            "v0",
            false,
            &None,
            &None,
            &None,
            &None,
            &Some(new_program_config.clone()),
        )
        .await
        .unwrap();
    let current = handle.db.get_pipeline(tenant_id, "example").await.unwrap();
    assert_eq!(current.program_config, new_program_config);
    assert_eq!(current.version, Version(5));
    assert_eq!(current.program_version, Version(5));
    assert_eq!(current.refresh_version, Version(5));

    // Edit name -> increment version and refresh_version
    handle
        .db
        .update_pipeline(
            tenant_id,
            "example",
            &Some("example2".to_string()),
            &PatchClientMetadata::default(),
            "v0",
            false,
            &None,
            &None,
            &None,
            &None,
            &None,
        )
        .await
        .unwrap();
    let current = handle.db.get_pipeline(tenant_id, "example2").await.unwrap();
    assert_eq!(current.name, "example2".to_string());
    assert_eq!(current.version, Version(6));
    assert_eq!(current.program_version, Version(5));
    assert_eq!(current.refresh_version, Version(6));

    // Edit runtime configuration -> increment version and refresh_version
    let new_runtime_config = serde_json::to_value(RuntimeConfig {
        workers: 100,
        max_rss: None,
        datafusion_memory: None,
        hosts: 1,
        storage: None,
        fault_tolerance: FtConfig::default(),
        cpu_profiler: false,
        tracing: false,
        tracing_endpoint_jaeger: "".to_string(),
        min_batch_size_records: 0,
        max_buffering_delay: None,
        resources: ResourceConfig {
            cpu_cores_min: None,
            cpu_cores_max: None,
            memory_min: None,
            memory_max: None,
            storage_min: None,
            storage_max: None,
            autoscaling: None,
            storage_class: None,
            volume_attributes_class: None,
            service_account_name: None,
            namespace: None,
        },
        clock_resolution: None,
        clock_timezone_offset: None,
        pin_cpus: Vec::new(),
        provisioning_timeout: None,
        max_parallel_connector_init: None,
        init_containers: None,
        checkpoint_during_suspend: true,
        http_workers: None,
        io_workers: None,
        env: BTreeMap::new(),
        dev_tweaks: DevTweaks::default(),
        logging: None,
        pipeline_template_configmap: None,
    })
    .unwrap();
    handle
        .db
        .update_pipeline(
            tenant_id,
            "example2",
            &None,
            &PatchClientMetadata::default(),
            "v0",
            false,
            &Some(new_runtime_config.clone()),
            &None,
            &None,
            &None,
            &None,
        )
        .await
        .unwrap();
    let current = handle.db.get_pipeline(tenant_id, "example2").await.unwrap();
    assert_eq!(current.runtime_config, new_runtime_config);
    assert_eq!(current.version, Version(7));
    assert_eq!(current.program_version, Version(5));
    assert_eq!(current.refresh_version, Version(7));
}

/// `storage_min` sizes the volume and cannot change while storage is in
/// use, like `storage_max`. The autoscaling policy can.
#[tokio::test]
async fn storage_mb_min_edit_restricted_to_cleared_storage() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    let pipeline = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "autoscaled".to_string(),
                description: "".to_string(),
                tags: vec![],
                runtime_config: json!({
                    "resources": { "storage_mb_min": 1000, "storage_mb_max": 8000 }
                }),
                program_code: "".to_string(),
                udf_rust: "".to_string(),
                udf_toml: "".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();

    // Compile and provision, which marks storage as in use.
    handle
        .db
        .transit_program_status_to_compiling_sql(tenant_id, pipeline.id, Version(1))
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline.id,
            Version(1),
            &SqlCompilationInfo {
                exit_code: 0,
                messages: vec![],
            },
            &serde_json::to_value(ProgramInfo {
                schema: serde_json::to_value(ProgramSchema {
                    inputs: vec![],
                    outputs: vec![],
                })
                .unwrap(),
                main_rust: "".to_string(),
                udf_stubs: "".to_string(),
                input_connectors: BTreeMap::new(),
                output_connectors: BTreeMap::new(),
                circuit_ir: None,
                dataflow: None,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_compiling_rust(tenant_id, pipeline.id, Version(1))
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_success(
            tenant_id,
            pipeline.id,
            Version(1),
            &RustCompilationInfo::from_process_output_streams(0, "".to_string(), "".to_string()),
            "def",
            "123",
            "456",
        )
        .await
        .unwrap();
    handle
        .db
        .set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "autoscaled",
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();
    handle
        .db
        .transit_deployment_resources_status_to_provisioning(
            tenant_id,
            pipeline.id,
            Version(1),
            Uuid::nil(),
            serde_json::to_value(generate_pipeline_config(
                pipeline.id,
                &pipeline.name,
                &serde_json::from_value(pipeline.runtime_config.clone()).unwrap(),
            ))
            .unwrap(),
        )
        .await
        .unwrap();

    // Stop it: edits need a stopped pipeline, and storage stays in use.
    handle
        .db
        .set_deployment_resources_desired_status_stopped(tenant_id, "autoscaled")
        .await
        .unwrap();
    handle
        .db
        .transit_deployment_resources_status_to_stopping(
            tenant_id,
            pipeline.id,
            Version(1),
            None,
            None,
        )
        .await
        .unwrap();
    handle
        .db
        .transit_deployment_resources_status_to_stopped(tenant_id, pipeline.id, Version(1))
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline(tenant_id, "autoscaled")
            .await
            .unwrap()
            .storage_status,
        StorageStatus::InUse
    );

    let update = |runtime_config: serde_json::Value| {
        let db = &handle.db;
        async move {
            db.update_pipeline(
                tenant_id,
                "autoscaled",
                &None,
                &PatchClientMetadata::default(),
                "v0",
                false,
                &Some(runtime_config),
                &None,
                &None,
                &None,
                &None,
            )
            .await
        }
    };

    // Changing the initial volume size is refused while storage is in use.
    let err = update(json!({
        "resources": { "storage_mb_min": 2000, "storage_mb_max": 8000 }
    }))
    .await
    .unwrap_err();
    assert!(
        matches!(
            &err,
            DBError::EditRestrictedToClearedStorage { not_allowed }
                if not_allowed == &["`runtime_config.resources.storage_min`".to_string()]
        ),
        "{err:?}"
    );

    // Changing the autoscaling policy is allowed. The policy goes in under the
    // older spelling and comes back stored under the current one.
    update(json!({
        "resources": {
            "storage_mb_min": 1000,
            "storage_mb_max": 8000,
            "autoscaling": {
                "storage": {
                    "scale_threshold": 0.9,
                    "scale_threshold_available_mb": 20000,
                    "scale_factor": 3.0
                }
            }
        }
    }))
    .await
    .unwrap();
    let stored = handle
        .db
        .get_pipeline(tenant_id, "autoscaled")
        .await
        .unwrap();
    assert_eq!(
        stored.runtime_config["resources"]["autoscaling"],
        json!({
            "storage": {
                "scale_threshold": 0.9,
                "scale_threshold_available": "20G",
                "scale_factor": 3.0
            }
        })
    );
}

/// If the name of a pipeline already exists, it should return an error.
#[tokio::test]
async fn pipeline_duplicate() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "example".to_string(),
                description: "d1".to_string(),
                tags: vec![],
                runtime_config: json!({}),
                program_code: "c1".to_string(),
                udf_rust: "r1".to_string(),
                udf_toml: "t1".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();

    let error = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "example".to_string(),
                description: "d2".to_string(),
                tags: vec![],
                runtime_config: json!({}),
                program_code: "c2".to_string(),
                udf_rust: "r2".to_string(),
                udf_toml: "t2".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .expect_err("Expecting unique violation");
    let expected = DBError::DuplicateName;
    assert_eq!(format!("{}", error), format!("{}", expected));
}

/// Program compilation by picking up the next program and transitioning the program status.
#[tokio::test]
async fn pipeline_program_compilation() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;

    let worker_id = 0;
    let total_workers = 1;

    // There is no program to compile
    assert_eq!(
        handle
            .db
            .get_next_sql_compilation("v0", worker_id, total_workers)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        handle
            .db
            .get_next_rust_compilation("v0", worker_id, total_workers)
            .await
            .unwrap(),
        None
    );

    // Create two pipelines
    let pipeline1 = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "example1".to_string(),
                description: "d1".to_string(),
                tags: vec![],
                runtime_config: json!({}),
                program_code: "c1".to_string(),
                udf_rust: "r1".to_string(),
                udf_toml: "t1".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();
    let pipeline2 = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "example2".to_string(),
                description: "d2".to_string(),
                tags: vec![],
                runtime_config: json!({}),
                program_code: "c2".to_string(),
                udf_rust: "r2".to_string(),
                udf_toml: "t2".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();

    // Initially, the next program to compile is the one with program status being pending the longest
    assert_eq!(
        handle
            .db
            .get_next_sql_compilation("v0", worker_id, total_workers)
            .await
            .unwrap(),
        Some((tenant_id, pipeline1.clone()))
    );

    // "Compile" the program of pipeline1
    handle
        .db
        .transit_program_status_to_compiling_sql(tenant_id, pipeline1.id, Version(1))
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline1.id,
            Version(1),
            &SqlCompilationInfo {
                exit_code: 0,
                messages: vec![],
            },
            &serde_json::to_value(ProgramInfo {
                schema: serde_json::to_value(ProgramSchema {
                    inputs: vec![],
                    outputs: vec![],
                })
                .unwrap(),
                main_rust: "".to_string(),
                udf_stubs: "".to_string(),
                input_connectors: BTreeMap::new(),
                output_connectors: BTreeMap::new(),
                circuit_ir: None,
                dataflow: None,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_next_rust_compilation("v0", worker_id, total_workers)
            .await
            .unwrap()
            .unwrap()
            .1
            .id,
        pipeline1.id
    );
    handle
        .db
        .transit_program_status_to_compiling_rust(tenant_id, pipeline1.id, Version(1))
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_success(
            tenant_id,
            pipeline1.id,
            Version(1),
            &RustCompilationInfo::from_process_output_streams(0, "".to_string(), "".to_string()),
            "abc",
            "123",
            "456",
        )
        .await
        .unwrap();

    // Next up, it should be pipeline2
    assert_eq!(
        handle
            .db
            .get_next_sql_compilation("v0", worker_id, total_workers)
            .await
            .unwrap(),
        Some((tenant_id, pipeline2.clone()))
    );

    // "Compile" the program of pipeline2, but end in error
    handle
        .db
        .transit_program_status_to_system_error(
            tenant_id,
            pipeline2.id,
            Version(1),
            "Some system error",
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline2.id)
            .await
            .unwrap()
            .refresh_version,
        Version(2)
    );

    // There should be nothing left to compile
    assert_eq!(
        handle
            .db
            .get_next_sql_compilation("v0", worker_id, total_workers)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        handle
            .db
            .get_next_rust_compilation("v0", worker_id, total_workers)
            .await
            .unwrap(),
        None
    );
}

/// Checks that `count_pipelines_needing_compilation` counts exactly the stopped
/// pipelines whose program status is pending, compiling_sql, sql_compiled or
/// compiling_rust.
#[tokio::test]
async fn count_pipelines_needing_compilation() {
    async fn new_test_pipeline(
        db: &StoragePostgres,
        tenant_id: TenantId,
        name: &str,
    ) -> ExtendedPipelineDescr {
        db.new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: name.to_string(),
                description: "".to_string(),
                tags: vec![],
                runtime_config: json!({}),
                program_code: "".to_string(),
                udf_rust: "".to_string(),
                udf_toml: "".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap()
    }

    async fn advance_program_status(
        db: &StoragePostgres,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        statuses: &[ProgramStatus],
        program_info: &serde_json::Value,
    ) {
        let sql_compilation = SqlCompilationInfo {
            exit_code: 0,
            messages: vec![],
        };
        let rust_compilation =
            RustCompilationInfo::from_process_output_streams(0, "".to_string(), "".to_string());
        for status in statuses {
            match status {
                ProgramStatus::Pending => db
                    .transit_program_status_to_pending(tenant_id, pipeline_id, Version(1))
                    .await
                    .unwrap(),
                ProgramStatus::CompilingSql => db
                    .transit_program_status_to_compiling_sql(tenant_id, pipeline_id, Version(1))
                    .await
                    .unwrap(),
                ProgramStatus::SqlCompiled => db
                    .transit_program_status_to_sql_compiled(
                        tenant_id,
                        pipeline_id,
                        Version(1),
                        &sql_compilation,
                        program_info,
                    )
                    .await
                    .unwrap(),
                ProgramStatus::CompilingRust => db
                    .transit_program_status_to_compiling_rust(tenant_id, pipeline_id, Version(1))
                    .await
                    .unwrap(),
                ProgramStatus::Success => db
                    .transit_program_status_to_success(
                        tenant_id,
                        pipeline_id,
                        Version(1),
                        &rust_compilation,
                        "abc",
                        "123",
                        "456",
                    )
                    .await
                    .unwrap(),
                ProgramStatus::SqlError => db
                    .transit_program_status_to_sql_error(
                        tenant_id,
                        pipeline_id,
                        Version(1),
                        &sql_compilation,
                    )
                    .await
                    .unwrap(),
                ProgramStatus::RustError => db
                    .transit_program_status_to_rust_error(
                        tenant_id,
                        pipeline_id,
                        Version(1),
                        &rust_compilation,
                    )
                    .await
                    .unwrap(),
                ProgramStatus::SystemError => db
                    .transit_program_status_to_system_error(
                        tenant_id,
                        pipeline_id,
                        Version(1),
                        "system error",
                    )
                    .await
                    .unwrap(),
            }
        }
    }

    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    let program_info = serde_json::to_value(ProgramInfo {
        schema: serde_json::to_value(ProgramSchema {
            inputs: vec![],
            outputs: vec![],
        })
        .unwrap(),
        main_rust: "".to_string(),
        udf_stubs: "".to_string(),
        input_connectors: BTreeMap::new(),
        output_connectors: BTreeMap::new(),
        circuit_ir: None,
        dataflow: None,
    })
    .unwrap();

    assert_eq!(
        handle
            .db
            .count_pipelines_needing_compilation()
            .await
            .unwrap(),
        0
    );

    // One counted pipeline per status with outstanding compilation work
    let p_pending = new_test_pipeline(&handle.db, tenant_id, "counted-pending").await;
    for (name, statuses) in [
        ("counted-compiling-sql", vec![ProgramStatus::CompilingSql]),
        (
            "counted-sql-compiled",
            vec![ProgramStatus::CompilingSql, ProgramStatus::SqlCompiled],
        ),
        (
            "counted-compiling-rust",
            vec![
                ProgramStatus::CompilingSql,
                ProgramStatus::SqlCompiled,
                ProgramStatus::CompilingRust,
            ],
        ),
    ] {
        let pipeline = new_test_pipeline(&handle.db, tenant_id, name).await;
        advance_program_status(&handle.db, tenant_id, pipeline.id, &statuses, &program_info).await;
    }
    assert_eq!(
        handle
            .db
            .count_pipelines_needing_compilation()
            .await
            .unwrap(),
        4
    );

    // Terminal statuses are counted while in flight, no longer once reached
    for (name, statuses) in [
        (
            "done-success",
            vec![
                ProgramStatus::CompilingSql,
                ProgramStatus::SqlCompiled,
                ProgramStatus::CompilingRust,
                ProgramStatus::Success,
            ],
        ),
        (
            "done-sql-error",
            vec![ProgramStatus::CompilingSql, ProgramStatus::SqlError],
        ),
        (
            "done-rust-error",
            vec![
                ProgramStatus::CompilingSql,
                ProgramStatus::SqlCompiled,
                ProgramStatus::CompilingRust,
                ProgramStatus::RustError,
            ],
        ),
        ("done-system-error", vec![ProgramStatus::SystemError]),
    ] {
        let pipeline = new_test_pipeline(&handle.db, tenant_id, name).await;
        assert_eq!(
            handle
                .db
                .count_pipelines_needing_compilation()
                .await
                .unwrap(),
            5
        );
        advance_program_status(&handle.db, tenant_id, pipeline.id, &statuses, &program_info).await;
        assert_eq!(
            handle
                .db
                .count_pipelines_needing_compilation()
                .await
                .unwrap(),
            4
        );
    }

    // A non-stopped deployment is not counted. Non-stopped resources with an
    // unfinished program is unreachable through the Storage API (provisioning
    // requires a compiled program), so force the state to pin the predicate.
    for (resources_status, expected_count) in [("provisioning", 3), ("stopped", 4)] {
        handle
            .db
            .pool
            .get()
            .await
            .unwrap()
            .execute(
                "UPDATE pipeline SET deployment_resources_status = $1 WHERE id = $2",
                &[&resources_status, &p_pending.id.0],
            )
            .await
            .unwrap();
        assert_eq!(
            handle
                .db
                .count_pipelines_needing_compilation()
                .await
                .unwrap(),
            expected_count
        );
    }
}

/// Tests the following sequence of events:
/// - Pipeline is compiled
/// - User calls /start
/// - Automaton starts with work to transition from Stopped to Provisioning/Stopping
/// - User call /stop
/// - Automaton finishes work to transition from Stopped to Provisioning/Stopping, and tries to
///   store this in the database
#[tokio::test]
async fn pipeline_transition_after_quick_stop() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    let pipeline1 = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "example1".to_string(),
                description: "d1".to_string(),
                tags: vec![],
                runtime_config: json!({}),
                program_code: "c1".to_string(),
                udf_rust: "r1".to_string(),
                udf_toml: "t2".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();

    // "Compile" the program of pipeline1
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(1)
    );
    handle
        .db
        .transit_program_status_to_compiling_sql(tenant_id, pipeline1.id, Version(1))
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(1)
    );
    handle
        .db
        .transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline1.id,
            Version(1),
            &SqlCompilationInfo {
                exit_code: 0,
                messages: vec![],
            },
            &serde_json::to_value(ProgramInfo {
                schema: serde_json::to_value(ProgramSchema {
                    inputs: vec![],
                    outputs: vec![],
                })
                .unwrap(),
                main_rust: "".to_string(),
                udf_stubs: "".to_string(),
                input_connectors: BTreeMap::new(),
                output_connectors: BTreeMap::new(),
                circuit_ir: None,
                dataflow: None,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(2)
    );
    handle
        .db
        .transit_program_status_to_compiling_rust(tenant_id, pipeline1.id, Version(1))
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(2)
    );
    handle
        .db
        .transit_program_status_to_success(
            tenant_id,
            pipeline1.id,
            Version(1),
            &RustCompilationInfo::from_process_output_streams(0, "".to_string(), "".to_string()),
            "def",
            "123",
            "456",
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(3)
    );

    // Start pipeline1
    handle
        .db
        .set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "example1",
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(3)
    );

    // Stop pipeline1
    handle
        .db
        .set_deployment_resources_desired_status_stopped_if_not_provisioned(tenant_id, "example1")
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(3)
    );

    // Automaton: attempt to proceed to Provisioning anyway
    assert!(matches!(
        handle
            .db
            .transit_deployment_resources_status_to_provisioning(
                tenant_id,
                pipeline1.id,
                Version(1),
                Uuid::nil(),
                serde_json::to_value(generate_pipeline_config(
                    pipeline1.id,
                    &pipeline1.name,
                    &serde_json::from_value(pipeline1.runtime_config.clone()).unwrap(),
                ))
                .unwrap(),
            )
            .await
            .unwrap_err(),
        DBError::UnnecessaryResourcesStatusTransition {
            current_status: ResourcesStatus::Stopped,
            new_status: ResourcesStatus::Provisioning,
            current_desired_status: ResourcesDesiredStatus::Stopped,
        }
    ));

    // Automaton: attempt to proceed to Stopping anyway
    assert!(matches!(
        handle
            .db
            .transit_deployment_resources_status_to_stopping(
                tenant_id,
                pipeline1.id,
                Version(1),
                Some(ErrorResponse {
                    message: "ABC".to_string(),
                    error_code: Default::default(),
                    details: Default::default(),
                }),
                None
            )
            .await
            .unwrap_err(),
        DBError::UnnecessaryResourcesStatusTransition {
            current_status: ResourcesStatus::Stopped,
            new_status: ResourcesStatus::Stopping,
            current_desired_status: ResourcesDesiredStatus::Stopped,
        }
    ));
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(3)
    );
}

/// Deployment patch of a running pipeline.
#[tokio::test]
async fn pipeline_deployment_patch() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    let pipeline = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "resized".to_string(),
                description: "".to_string(),
                tags: vec![],
                runtime_config: json!({
                    "workers": 4,
                    "resources": {"cpu_cores_min": 2, "cpu_cores_max": 3, "memory_mb_min": 4000, "memory_mb_max": 4000}
                }),
                program_code: "".to_string(),
                udf_rust: "".to_string(),
                udf_toml: "".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();
    let patch = parse_deployment_config_patch(
        &json!({"resources": {"cpu_cores_min": 1.0, "memory_mb_min": 3000, "memory_mb_max": 3000}}),
    )
    .unwrap();

    // Stopped
    assert!(matches!(
        handle
            .db
            .patch_pipeline_deployment(tenant_id, "resized", &patch)
            .await
            .unwrap_err(),
        DBError::DeploymentRestrictedToRunning
    ));

    // Compile
    handle
        .db
        .transit_program_status_to_compiling_sql(tenant_id, pipeline.id, Version(1))
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline.id,
            Version(1),
            &SqlCompilationInfo {
                exit_code: 0,
                messages: vec![],
            },
            &serde_json::to_value(ProgramInfo {
                schema: serde_json::to_value(ProgramSchema {
                    inputs: vec![],
                    outputs: vec![],
                })
                .unwrap(),
                main_rust: "".to_string(),
                udf_stubs: "".to_string(),
                input_connectors: BTreeMap::new(),
                output_connectors: BTreeMap::new(),
                circuit_ir: None,
                dataflow: None,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_compiling_rust(tenant_id, pipeline.id, Version(1))
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_success(
            tenant_id,
            pipeline.id,
            Version(1),
            &RustCompilationInfo {
                exit_code: 0,
                stdout: "".to_string(),
                stderr: "".to_string(),
                messages: vec![],
            },
            "def",
            "123",
            "456",
        )
        .await
        .unwrap();
    async fn start(db: &StoragePostgres, tenant_id: TenantId, version: Version) {
        let pipeline = db.get_pipeline(tenant_id, "resized").await.unwrap();
        db.set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "resized",
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();
        db.transit_deployment_resources_status_to_provisioning(
            tenant_id,
            pipeline.id,
            version,
            Uuid::nil(),
            serde_json::to_value(generate_pipeline_config(
                pipeline.id,
                &pipeline.name,
                &serde_json::from_value(pipeline.runtime_config.clone()).unwrap(),
            ))
            .unwrap(),
        )
        .await
        .unwrap();
        db.transit_deployment_resources_status_to_provisioned(
            tenant_id,
            pipeline.id,
            version,
            "location",
            json!({}),
            RuntimeStatus::Initializing,
            json!(""),
            RuntimeDesiredStatus::Paused,
        )
        .await
        .unwrap();
    }
    async fn stop(db: &StoragePostgres, tenant_id: TenantId, version: Version) {
        let pipeline = db.get_pipeline(tenant_id, "resized").await.unwrap();
        db.set_deployment_resources_desired_status_stopped(tenant_id, "resized")
            .await
            .unwrap();
        db.transit_deployment_resources_status_to_stopping(
            tenant_id,
            pipeline.id,
            version,
            None,
            None,
        )
        .await
        .unwrap();
        db.transit_deployment_resources_status_to_stopped(tenant_id, pipeline.id, version)
            .await
            .unwrap();
    }

    // Running: the patch writes the deployment configuration only
    start(&handle.db, tenant_id, Version(1)).await;
    let before = handle.db.get_pipeline(tenant_id, "resized").await.unwrap();
    let returned = handle
        .db
        .patch_pipeline_deployment(tenant_id, "resized", &patch)
        .await
        .unwrap();
    let after = handle.db.get_pipeline(tenant_id, "resized").await.unwrap();
    assert_eq!(returned, after);
    let resized = after.deployment_config.clone().unwrap();
    assert_eq!(resized["resources"]["cpu_cores_min"], json!(1.0));
    assert_eq!(resized["resources"]["memory_min"], json!("3G"));
    assert_eq!(after.runtime_config, before.runtime_config);
    assert_eq!(after.version, before.version);
    assert_eq!(after.refresh_version, Version(before.refresh_version.0 + 1));

    // Running: an invalid patch changes nothing
    let invalid =
        parse_deployment_config_patch(&json!({"resources": {"cpu_cores_min": 9.0}})).unwrap();
    assert!(matches!(
        handle
            .db
            .patch_pipeline_deployment(tenant_id, "resized", &invalid)
            .await
            .unwrap_err(),
        DBError::InvalidDeploymentPatch { .. }
    ));
    let unchanged = handle.db.get_pipeline(tenant_id, "resized").await.unwrap();
    assert_eq!(unchanged.deployment_config, after.deployment_config);
    assert_eq!(unchanged.refresh_version, after.refresh_version);

    // Stopping requested: refused although still provisioned
    handle
        .db
        .set_deployment_resources_desired_status_stopped(tenant_id, "resized")
        .await
        .unwrap();
    assert!(matches!(
        handle
            .db
            .patch_pipeline_deployment(tenant_id, "resized", &patch)
            .await
            .unwrap_err(),
        DBError::DeploymentRestrictedToRunning
    ));

    // Stopped: the resized deployment configuration is kept
    stop(&handle.db, tenant_id, Version(1)).await;
    let stopped = handle.db.get_pipeline(tenant_id, "resized").await.unwrap();
    assert_eq!(stopped.deployment_config, Some(resized.clone()));

    // Stopped: a full update (PUT) with the same runtime config keeps the resize
    let (is_new, put) = handle
        .db
        .new_or_update_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "resized",
            "v0",
            true,
            PipelineDescr {
                name: "resized".to_string(),
                description: "after a PUT".to_string(),
                tags: vec![],
                runtime_config: stopped.runtime_config.clone(),
                program_code: "".to_string(),
                udf_rust: "".to_string(),
                udf_toml: "".to_string(),
                program_config: stopped.program_config.clone(),
            },
            None,
        )
        .await
        .unwrap();
    assert!(!is_new);
    assert_eq!(put.deployment_config, Some(resized.clone()));

    // Stopped: an edit of other fields keeps the resize, a CPU or memory edit replaces it
    let edit = |runtime_config: serde_json::Value| {
        let db = &handle.db;
        async move {
            db.update_pipeline(
                tenant_id,
                "resized",
                &None,
                &PatchClientMetadata::default(),
                "v0",
                false,
                &Some(runtime_config),
                &None,
                &None,
                &None,
                &None,
            )
            .await
            .unwrap()
            .deployment_config
            .unwrap()
        }
    };
    let mut runtime_config = stopped.runtime_config.clone();
    runtime_config["min_batch_size_records"] = json!(7);
    assert_eq!(edit(runtime_config.clone()).await, resized);
    runtime_config["resources"]["cpu_cores_min"] = json!(2.5);
    let edited = edit(runtime_config).await;
    assert_eq!(edited["resources"]["cpu_cores_min"], json!(2.5));
    assert_eq!(edited["resources"]["memory_min"], json!("4G"));
}

#[tokio::test]
async fn pipeline_deployment() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    let pipeline1 = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "example1".to_string(),
                description: "d1".to_string(),
                tags: vec![],
                runtime_config: json!({}),
                program_code: "c1".to_string(),
                udf_rust: "r1".to_string(),
                udf_toml: "t2".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();

    // "Compile" the program of pipeline1
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(1)
    );
    handle
        .db
        .transit_program_status_to_compiling_sql(tenant_id, pipeline1.id, Version(1))
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(1)
    );
    handle
        .db
        .transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline1.id,
            Version(1),
            &SqlCompilationInfo {
                exit_code: 0,
                messages: vec![],
            },
            &serde_json::to_value(ProgramInfo {
                schema: serde_json::to_value(ProgramSchema {
                    inputs: vec![],
                    outputs: vec![],
                })
                .unwrap(),
                main_rust: "".to_string(),
                udf_stubs: "".to_string(),
                input_connectors: BTreeMap::new(),
                output_connectors: BTreeMap::new(),
                circuit_ir: None,
                dataflow: None,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(2)
    );
    handle
        .db
        .transit_program_status_to_compiling_rust(tenant_id, pipeline1.id, Version(1))
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(2)
    );
    handle
        .db
        .transit_program_status_to_success(
            tenant_id,
            pipeline1.id,
            Version(1),
            &RustCompilationInfo::from_process_output_streams(0, "".to_string(), "".to_string()),
            "def",
            "123",
            "456",
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(3)
    );

    // "Deploy" pipeline1
    handle
        .db
        .set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "example1",
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();
    handle
        .db
        .transit_deployment_resources_status_to_provisioning(
            tenant_id,
            pipeline1.id,
            Version(1),
            Uuid::nil(),
            serde_json::to_value(generate_pipeline_config(
                pipeline1.id,
                &pipeline1.name,
                &serde_json::from_value(pipeline1.runtime_config.clone()).unwrap(),
            ))
            .unwrap(),
        )
        .await
        .unwrap();
    handle
        .db
        .transit_deployment_resources_status_to_provisioned(
            tenant_id,
            pipeline1.id,
            Version(1),
            "location1",
            json!({}),
            RuntimeStatus::Initializing,
            json!(""),
            RuntimeDesiredStatus::Paused,
        )
        .await
        .unwrap();
    handle
        .db
        .remain_deployment_resources_status_provisioned(
            tenant_id,
            pipeline1.id,
            Version(1),
            json!({}),
            RuntimeStatus::Paused,
            json!(""),
            RuntimeDesiredStatus::Paused,
            Some(
                serde_json::to_value(&StorageStatusDetails {
                    checkpoints: Vec::new(),
                })
                .unwrap(),
            ),
        )
        .await
        .unwrap();
    handle
        .db
        .remain_deployment_resources_status_provisioned(
            tenant_id,
            pipeline1.id,
            Version(1),
            json!({ "a": "b" }),
            RuntimeStatus::Paused,
            json!(""),
            RuntimeDesiredStatus::Running,
            Some(
                serde_json::to_value(&StorageStatusDetails {
                    checkpoints: Vec::new(),
                })
                .unwrap(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(7)
    );
    let storage_status_details = Some(
        serde_json::to_value(&StorageStatusDetails {
            checkpoints: Vec::new(),
        })
        .unwrap(),
    );
    handle
        .db
        .remain_deployment_resources_status_provisioned(
            tenant_id,
            pipeline1.id,
            Version(1),
            json!({ "c": "d" }),
            RuntimeStatus::Paused,
            json!(""),
            RuntimeDesiredStatus::Running,
            storage_status_details.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .storage_status_details,
        storage_status_details
    );
    let storage_status_details = Some(
        serde_json::to_value(&StorageStatusDetails {
            checkpoints: vec![CheckpointMetadata {
                uuid: Default::default(),
                identifier: None,
                fingerprint: 456,
                size: None,
                steps: None,
                processed_records: None,
                multihost_uuid: None,
            }],
        })
        .unwrap(),
    );
    handle
        .db
        .remain_deployment_resources_status_provisioned(
            tenant_id,
            pipeline1.id,
            Version(1),
            json!({ "c": "d" }),
            RuntimeStatus::Running,
            json!(""),
            RuntimeDesiredStatus::Running,
            storage_status_details.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .storage_status_details,
        storage_status_details
    );
    handle
        .db
        .set_deployment_resources_desired_status_stopped(tenant_id, "example1")
        .await
        .unwrap();
    let storage_status_details = Some(
        serde_json::to_value(&StorageStatusDetails {
            checkpoints: vec![CheckpointMetadata {
                uuid: Default::default(),
                identifier: None,
                fingerprint: 123,
                size: None,
                steps: None,
                processed_records: None,
                multihost_uuid: None,
            }],
        })
        .unwrap(),
    );
    handle
        .db
        .transit_deployment_resources_status_to_stopping(
            tenant_id,
            pipeline1.id,
            Version(1),
            None,
            storage_status_details.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .storage_status_details,
        storage_status_details
    );
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(10)
    );
    let before_stop = handle
        .db
        .get_pipeline_by_id(tenant_id, pipeline1.id)
        .await
        .unwrap();
    assert!(before_stop.deployment_config.is_some());
    handle
        .db
        .transit_deployment_resources_status_to_stopped(tenant_id, pipeline1.id, Version(1))
        .await
        .unwrap();
    let stopped = handle
        .db
        .get_pipeline_by_id(tenant_id, pipeline1.id)
        .await
        .unwrap();
    assert_eq!(stopped.deployment_config, before_stop.deployment_config);
    assert_eq!(stopped.deployment_location, None);
    handle
        .db
        .set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "example1",
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();
    assert!(matches!(
        handle
            .db
            .transit_storage_status_to_clearing_if_not_cleared(tenant_id, "example1",)
            .await
            .unwrap_err(),
        DBError::StorageStatusImmutableUnlessStopped { .. }
    ));
    handle
        .db
        .transit_deployment_resources_status_to_provisioning(
            tenant_id,
            pipeline1.id,
            Version(1),
            Uuid::nil(),
            serde_json::to_value(generate_pipeline_config(
                pipeline1.id,
                &pipeline1.name,
                &serde_json::from_value(pipeline1.runtime_config.clone()).unwrap(),
            ))
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(12)
    );
    handle
        .db
        .transit_deployment_resources_status_to_provisioned(
            tenant_id,
            pipeline1.id,
            Version(1),
            "location1",
            json!({ "a": "1" }),
            RuntimeStatus::Initializing,
            json!(""),
            RuntimeDesiredStatus::Paused,
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(13)
    );
    handle
        .db
        .remain_deployment_resources_status_provisioned(
            tenant_id,
            pipeline1.id,
            Version(1),
            json!({ "a": "2" }),
            RuntimeStatus::Paused,
            json!(""),
            RuntimeDesiredStatus::Paused,
            Some(
                serde_json::to_value(&StorageStatusDetails {
                    checkpoints: Vec::new(),
                })
                .unwrap(),
            ),
        )
        .await
        .unwrap();
    handle
        .db
        .set_deployment_resources_desired_status_stopped(tenant_id, "example1")
        .await
        .unwrap();
    handle
        .db
        .transit_deployment_resources_status_to_stopping(
            tenant_id,
            pipeline1.id,
            Version(1),
            None,
            None,
        )
        .await
        .unwrap();
    handle
        .db
        .transit_deployment_resources_status_to_stopped(tenant_id, pipeline1.id, Version(1))
        .await
        .unwrap();
    handle
        .db
        .transit_storage_status_to_clearing_if_not_cleared(tenant_id, &pipeline1.name)
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(16)
    );
    assert!(matches!(
        handle
            .db
            .set_deployment_resources_desired_status_provisioned(
                tenant_id,
                "example1",
                RuntimeDesiredStatus::Paused,
                BootstrapConfig::default(),
                false,
            )
            .await
            .unwrap_err(),
        DBError::CannotStartWhileClearingStorage
    ));
    handle
        .db
        .transit_storage_status_to_cleared(tenant_id, pipeline1.id)
        .await
        .unwrap();
    assert!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .deployment_config
            .is_some()
    );
    handle
        .db
        .set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "example1",
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();
    handle
        .db
        .transit_deployment_resources_status_to_provisioning(
            tenant_id,
            pipeline1.id,
            Version(1),
            Uuid::nil(),
            serde_json::to_value(generate_pipeline_config(
                pipeline1.id,
                &pipeline1.name,
                &serde_json::from_value(pipeline1.runtime_config).unwrap(),
            ))
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(17)
    );
    handle
        .db
        .transit_deployment_resources_status_to_provisioned(
            tenant_id,
            pipeline1.id,
            Version(1),
            "location1",
            json!({ "a": "1" }),
            RuntimeStatus::Initializing,
            json!(""),
            RuntimeDesiredStatus::Paused,
        )
        .await
        .unwrap();
    handle
        .db
        .transit_deployment_resources_status_to_stopping(
            tenant_id,
            pipeline1.id,
            Version(1),
            Some(ErrorResponse {
                message: "abc".to_string(),
                error_code: Cow::from("Def"),
                details: json!("ghi"),
            }),
            None,
        )
        .await
        .unwrap();
    handle
        .db
        .transit_deployment_resources_status_to_stopped(tenant_id, pipeline1.id, Version(1))
        .await
        .unwrap();
    assert!(matches!(
        handle
            .db
            .set_deployment_resources_desired_status_provisioned(
                tenant_id,
                "example1",
                RuntimeDesiredStatus::Paused,
                BootstrapConfig::default(),
                false,
            )
            .await
            .unwrap_err(),
        DBError::CannotStartWithUndismissedError
    ));
    handle
        .db
        .dismiss_deployment_error(tenant_id, &pipeline1.name)
        .await
        .unwrap();
    handle
        .db
        .set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "example1",
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();
    handle
        .db
        .remain_deployment_resources_status_stopped(
            tenant_id,
            pipeline1.id,
            Version(1),
            ErrorResponse {
                message: "abc".to_string(),
                error_code: Cow::from("Def"),
                details: json!("ghi"),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(21)
    );
    assert!(matches!(
        handle
            .db
            .transit_deployment_resources_status_to_stopped(tenant_id, pipeline1.id, Version(1))
            .await
            .unwrap_err(),
        InvalidResourcesStatusNotRemain {
            current_status: ResourcesStatus::Stopped,
            new_status: ResourcesStatus::Stopped
        }
    ));
    handle
        .db
        .set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "example1",
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::default(),
            true,
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .refresh_version,
        Version(21)
    );
    assert_eq!(
        handle
            .db
            .list_pipeline_monitor_events_short(tenant_id, "example1".to_string())
            .await
            .unwrap()
            .len(),
        40
    );
    assert_eq!(
        handle
            .db
            .list_pipeline_monitor_events_extended(tenant_id, "example1".to_string())
            .await
            .unwrap()
            .len(),
        40
    );
    assert_eq!(
        handle
            .db
            .delete_pipeline_monitor_events_exceeding_retention(25)
            .await
            .unwrap(),
        15
    );
    assert_eq!(
        handle
            .db
            .list_pipeline_monitor_events_short(tenant_id, "example1".to_string())
            .await
            .unwrap()
            .len(),
        25
    );
}

/// Deployment of a pipeline that fails to move onward to `Provisioning`.
#[tokio::test]
async fn pipeline_start_fails() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    let pipeline1 = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "example1".to_string(),
                description: "d1".to_string(),
                tags: vec![],
                runtime_config: json!({}),
                program_code: "c1".to_string(),
                udf_rust: "r1".to_string(),
                udf_toml: "t2".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();
    handle
        .db
        .set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "example1",
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .deployment_resources_desired_status,
        ResourcesDesiredStatus::Provisioned
    );
    handle
        .db
        .remain_deployment_resources_status_stopped(
            tenant_id,
            pipeline1.id,
            Version(1),
            ErrorResponse {
                message: "example".to_string(),
                error_code: Default::default(),
                details: Default::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        handle
            .db
            .get_pipeline_by_id(tenant_id, pipeline1.id)
            .await
            .unwrap()
            .deployment_resources_desired_status,
        ResourcesDesiredStatus::Stopped
    );
}

/// Pipeline can only transition from `Stopped` to `Provisioning` if the version guard
/// presented matches.
#[tokio::test]
async fn sql_compilation_clear_recovers_every_stranded_program() {
    // A worker clears, before taking its next job, the rows in its shard that nothing else
    // will advance. `get_next_sql_compilation` claims only `Stopped` + `Pending` + this
    // platform version, so a row is stranded either because this worker died holding it, or
    // because it names a platform version no running worker matches.
    //
    // Behavioural, not a model-versus-implementation comparison: the predicate is written
    // twice, once in SQL and once in the model, and dropping a case from both at once would
    // leave those two agreeing with each other and wrong.
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;

    let descr = |name: &'static str| PipelineDescr {
        name: name.to_string(),
        description: "".to_string(),
        tags: vec![],
        runtime_config: json!({}),
        program_code: "".to_string(),
        udf_rust: "".to_string(),
        udf_toml: "".to_string(),
        program_config: json!({}),
    };

    // Interrupted by this worker's previous incarnation: same platform version.
    let ours = handle
        .db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v0", descr("ours"))
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_compiling_sql(tenant_id, ours.id, Version(1))
        .await
        .unwrap();

    // Claimed by a worker of a platform version that no longer runs.
    let stale_platform = handle
        .db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v_old", descr("stale_platform"))
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_compiling_sql(tenant_id, stale_platform.id, Version(1))
        .await
        .unwrap();

    // Waiting to be compiled, but on a platform version the claim query will not match.
    let stale_pending = handle
        .db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v_old", descr("stale_pending"))
        .await
        .unwrap();

    handle
        .db
        .clear_ongoing_sql_compilation_for_worker("v0", 0, 1)
        .await
        .unwrap();

    for (pipeline, name) in [
        (&ours, "ours"),
        (&stale_platform, "stale_platform"),
        (&stale_pending, "stale_pending"),
    ] {
        let after = handle.db.get_pipeline(tenant_id, name).await.unwrap();
        assert_eq!(
            after.program_status,
            ProgramStatus::Pending,
            "{name}: must be claimable again"
        );
        assert_eq!(
            after.platform_version, "v0",
            "{name}: must name the platform version the claim query matches"
        );
        let _ = pipeline;
    }
}

#[tokio::test]
async fn artifact_retention_covers_both_compiling_statuses() {
    // `runtime_version` is an unstable feature; without it `program_config`'s selector is
    // ignored and every program looks like a platform one.
    crate::enable_test_unstable_features();

    // Artifact cleanup keeps what this list names and removes the rest, so a program whose
    // artifacts are on disk must appear here even before its checksums are recorded. Both
    // compiling statuses cover such a window: `CompilingRust` for the binary and program
    // info a legacy program delivers, `CompilingSql` for the program info a Gen-2 program
    // delivers, which is its only artifact.
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;

    let make = |name: &'static str| PipelineDescr {
        name: name.to_string(),
        description: "".to_string(),
        tags: vec![],
        runtime_config: json!({}),
        program_code: "".to_string(),
        udf_rust: "".to_string(),
        udf_toml: "".to_string(),
        program_config: json!({ "runtime_version": "gen2" }),
    };

    // Left in `Pending`: nothing has been delivered, so nothing must be retained.
    let pending = handle
        .db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v0", make("pending"))
        .await
        .unwrap();
    // Moved to `CompilingSql`, the status a Gen-2 program is in when it delivers.
    let compiling = handle
        .db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v0", make("compiling"))
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_compiling_sql(tenant_id, compiling.id, Version(1))
        .await
        .unwrap();

    let listed = handle
        .db
        .list_pipeline_programs_across_all_tenants()
        .await
        .unwrap();
    let ids: Vec<PipelineId> = listed.iter().map(|p| p.pipeline_id).collect();
    assert!(
        ids.contains(&compiling.id),
        "a CompilingSql program must be retained: its program info is already on disk"
    );
    assert!(
        !ids.contains(&pending.id),
        "a Pending program has delivered nothing and must not hold artifacts"
    );

    let entry = listed
        .iter()
        .find(|p| p.pipeline_id == compiling.id)
        .unwrap();
    assert!(
        entry.is_gen2,
        "the runtime selector is read from program_config"
    );
    assert_eq!(
        entry.program_info_integrity_checksum, None,
        "the checksum is not recorded until the row reaches Success, which is why the \
         relaxed prefix has to cover this window"
    );
}

#[tokio::test]
async fn runner_descriptor_uses_runtime_compatibility_not_string_equality() {
    // A pipeline compiled for one platform version, asked for by a runner naming another.
    // Readiness is decided by `is_supported_runtime`, not by comparing the two strings, so
    // the runner gets the complete descriptor it needs to provision.
    //
    // Drives the model and the implementation through the same steps and compares them, the
    // way `db_impl_behaves_like_model` does, because the divergence was in the model alone:
    // asserting on the implementation would pass either way. Deterministic, where the
    // property test reaches this only when its generator happens to name a different
    // platform version.
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    let model = Mutex::new(DbModel {
        tenants: BTreeMap::from([(tenant_id, TenantRecord::default())]),
        api_keys: BTreeMap::new(),
        pipelines: BTreeMap::new(),
        pipeline_events: BTreeMap::new(),
        cluster_events: BTreeMap::new(),
        oidc_trusts: BTreeMap::new(),
        users: BTreeMap::new(),
        memberships: BTreeMap::new(),
    });

    let pipeline_id = Uuid::now_v7();
    let descr = PipelineDescr {
        name: "example1".to_string(),
        description: "".to_string(),
        tags: vec![],
        runtime_config: json!({}),
        program_code: "".to_string(),
        udf_rust: "".to_string(),
        udf_toml: "".to_string(),
        program_config: json!({}),
    };
    let program_info = serde_json::to_value(ProgramInfo {
        schema: serde_json::to_value(ProgramSchema {
            inputs: vec![],
            outputs: vec![],
        })
        .unwrap(),
        main_rust: "".to_string(),
        udf_stubs: "".to_string(),
        input_connectors: BTreeMap::new(),
        output_connectors: BTreeMap::new(),
        circuit_ir: None,
        dataflow: None,
    })
    .unwrap();
    let sql_info = SqlCompilationInfo {
        exit_code: 0,
        messages: vec![],
    };
    let rust_info =
        RustCompilationInfo::from_process_output_streams(0, "".to_string(), "".to_string());

    // Compile the pipeline to Success on platform version "v0", on both sides.
    for db in [&model as &dyn Storage, &handle.db as &dyn Storage] {
        db.new_pipeline(tenant_id, pipeline_id, "v0", descr.clone())
            .await
            .unwrap();
        let id = PipelineId(pipeline_id);
        db.transit_program_status_to_compiling_sql(tenant_id, id, Version(1))
            .await
            .unwrap();
        db.transit_program_status_to_sql_compiled(
            tenant_id,
            id,
            Version(1),
            &sql_info,
            &program_info,
        )
        .await
        .unwrap();
        db.transit_program_status_to_compiling_rust(tenant_id, id, Version(1))
            .await
            .unwrap();
        db.transit_program_status_to_success(
            tenant_id,
            id,
            Version(1),
            &rust_info,
            "def",
            "123",
            "456",
        )
        .await
        .unwrap();
        db.set_deployment_resources_desired_status_provisioned(
            tenant_id,
            &descr.name,
            RuntimeDesiredStatus::Running,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();
    }

    // Ask as a runner on "v1" for a pipeline compiled on "v0".
    let id = PipelineId(pipeline_id);
    let from_model = model
        .get_pipeline_by_id_for_runner(tenant_id, id, "v1", false)
        .await
        .unwrap();
    let from_impl = handle
        .db
        .get_pipeline_by_id_for_runner(tenant_id, id, "v1", false)
        .await
        .unwrap();

    assert!(
        matches!(from_impl, ExtendedPipelineDescrRunner::Complete(_)),
        "a differing platform version must not by itself withhold the complete descriptor"
    );
    assert_eq!(
        std::mem::discriminant(&from_model),
        std::mem::discriminant(&from_impl),
        "the model must decide runner readiness the way the implementation does"
    );
}

/// A stop request keeps the bootstrap configuration of a deployment the runner has started.
///
/// `deployment_initial` and `bootstrap_policy` both describe the current deployment. A stop
/// request clears them while the pipeline is still `Stopped`; otherwise it leaves them for the
/// transition to `Stopping` to clear. Drives the model and the implementation through the same
/// steps, with either stop request, and compares the two fields.
#[tokio::test]
async fn stop_request_keeps_bootstrap_config_of_started_deployment() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;
    let model = Mutex::new(DbModel {
        tenants: BTreeMap::from([(tenant_id, TenantRecord::default())]),
        api_keys: BTreeMap::new(),
        pipelines: BTreeMap::new(),
        pipeline_events: BTreeMap::new(),
        cluster_events: BTreeMap::new(),
        oidc_trusts: BTreeMap::new(),
        users: BTreeMap::new(),
        memberships: BTreeMap::new(),
    });
    let bootstrap_config = BootstrapConfig {
        bootstrap_policy: Some(BootstrapPolicy::Allow),
        silent_bootstrap: true,
        concurrent_bootstrap: false,
    };
    let rust_info =
        RustCompilationInfo::from_process_output_streams(0, "".to_string(), "".to_string());

    // Each case: the status the pipeline reaches after `/start`, and whether the stop request
    // is `set_deployment_resources_desired_status_stopped` (forced) or its `_if_not_provisioned`
    // variant, which leaves a `Provisioned` pipeline alone.
    let cases = [
        (ResourcesStatus::Stopped, false),
        (ResourcesStatus::Stopped, true),
        (ResourcesStatus::Provisioning, false),
        (ResourcesStatus::Provisioning, true),
        (ResourcesStatus::Provisioned, true),
    ];
    for (i, (status, forced)) in cases.into_iter().enumerate() {
        let name = format!("example{i}");
        let id = PipelineId(Uuid::now_v7());
        let deployment_config = serde_json::to_value(generate_pipeline_config(
            id,
            &name,
            &RuntimeConfig::default(),
        ))
        .unwrap();
        let mut observed = Vec::new();
        for db in [&model as &dyn Storage, &handle.db as &dyn Storage] {
            let descr = PipelineDescr {
                name: name.clone(),
                description: "".to_string(),
                tags: vec![],
                runtime_config: json!({}),
                program_code: "".to_string(),
                udf_rust: "".to_string(),
                udf_toml: "".to_string(),
                program_config: json!({}),
            };
            db.new_pipeline(tenant_id, id.0, "v0", descr).await.unwrap();
            db.transit_program_status_to_compiling_sql(tenant_id, id, Version(1))
                .await
                .unwrap();
            db.transit_program_status_to_success(
                tenant_id,
                id,
                Version(1),
                &rust_info,
                "def",
                "123",
                "456",
            )
            .await
            .unwrap();
            db.set_deployment_resources_desired_status_provisioned(
                tenant_id,
                &name,
                RuntimeDesiredStatus::Paused,
                bootstrap_config,
                false,
            )
            .await
            .unwrap();
            if status != ResourcesStatus::Stopped {
                db.transit_deployment_resources_status_to_provisioning(
                    tenant_id,
                    id,
                    Version(1),
                    Uuid::nil(),
                    deployment_config.clone(),
                )
                .await
                .unwrap();
            }
            if status == ResourcesStatus::Provisioned {
                db.transit_deployment_resources_status_to_provisioned(
                    tenant_id,
                    id,
                    Version(1),
                    "location1",
                    json!({}),
                    RuntimeStatus::Initializing,
                    json!(""),
                    RuntimeDesiredStatus::Paused,
                )
                .await
                .unwrap();
            }
            if forced {
                db.set_deployment_resources_desired_status_stopped(tenant_id, &name)
                    .await
                    .unwrap();
            } else {
                let (was_set, _) = db
                    .set_deployment_resources_desired_status_stopped_if_not_provisioned(
                        tenant_id, &name,
                    )
                    .await
                    .unwrap();
                assert!(was_set);
            }
            let pipeline = db.get_pipeline_by_id(tenant_id, id).await.unwrap();
            assert_eq!(pipeline.deployment_resources_status, status);
            observed.push((pipeline.deployment_initial, pipeline.bootstrap_policy));
        }

        let expected = if status == ResourcesStatus::Stopped {
            (None, None)
        } else {
            (Some(RuntimeDesiredStatus::Paused), Some(bootstrap_config))
        };
        assert_eq!(
            observed[1], expected,
            "implementation: stop request from {status:?} (forced: {forced})"
        );
        assert_eq!(
            observed[0], observed[1],
            "model (left) and implementation (right): stop request from {status:?} (forced: {forced})"
        );
    }
}

#[tokio::test]
async fn pipeline_provision_version_guard() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;

    // Create pipeline (v1)
    let pipeline = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "example1".to_string(),
                description: "d1".to_string(),
                tags: vec![],
                runtime_config: json!({}),
                program_code: "c1".to_string(),
                udf_rust: "r1".to_string(),
                udf_toml: "t2".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();

    // Transition the program_status of the pipeline to become Success
    handle
        .db
        .transit_program_status_to_compiling_sql(tenant_id, pipeline.id, Version(1))
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline.id,
            Version(1),
            &SqlCompilationInfo {
                exit_code: 0,
                messages: vec![],
            },
            &serde_json::to_value(ProgramInfo {
                schema: serde_json::to_value(ProgramSchema {
                    inputs: vec![],
                    outputs: vec![],
                })
                .unwrap(),
                main_rust: "".to_string(),
                udf_stubs: "".to_string(),
                input_connectors: BTreeMap::new(),
                output_connectors: BTreeMap::new(),
                circuit_ir: None,
                dataflow: None,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_compiling_rust(tenant_id, pipeline.id, Version(1))
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_success(
            tenant_id,
            pipeline.id,
            Version(1),
            &RustCompilationInfo::from_process_output_streams(0, "".to_string(), "".to_string()),
            "def",
            "123",
            "456",
        )
        .await
        .unwrap();

    // Set desired status to `Provisioned`
    handle
        .db
        .set_deployment_resources_desired_status_provisioned(
            tenant_id,
            &pipeline.name,
            RuntimeDesiredStatus::Running,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();

    // Set desired status to `Stopped`
    handle
        .db
        .set_deployment_resources_desired_status_stopped(tenant_id, &pipeline.name)
        .await
        .unwrap();

    // Update pipeline to v2
    handle
        .db
        .update_pipeline(
            tenant_id,
            &pipeline.name,
            &None,
            &PatchClientMetadata::default(),
            "v0",
            false,
            &Some({
                let config = RuntimeConfig {
                    workers: 10,
                    max_rss: None,
                    datafusion_memory: None,
                    hosts: 1,
                    storage: None,
                    fault_tolerance: FtConfig::default(),
                    cpu_profiler: false,
                    tracing: false,
                    tracing_endpoint_jaeger: "".to_string(),
                    min_batch_size_records: 0,
                    max_buffering_delay: None,
                    resources: Default::default(),
                    clock_resolution: None,
                    clock_timezone_offset: None,
                    pin_cpus: Vec::new(),
                    provisioning_timeout: None,
                    max_parallel_connector_init: None,
                    init_containers: None,
                    checkpoint_during_suspend: false,
                    dev_tweaks: DevTweaks::default(),
                    http_workers: None,
                    io_workers: None,
                    env: BTreeMap::new(),
                    logging: None,
                    pipeline_template_configmap: None,
                };
                serde_json::to_value(config).unwrap()
            }),
            &None,
            &None,
            &None,
            &None,
        )
        .await
        .unwrap();

    // Set desired status to `Provisioned`
    handle
        .db
        .set_deployment_resources_desired_status_provisioned(
            tenant_id,
            &pipeline.name,
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::from(BootstrapPolicy::Allow),
            false,
        )
        .await
        .unwrap();

    // Any deployment status transition happening on the incorrect version should fail
    assert!(matches!(
        handle.db
              .transit_deployment_resources_status_to_provisioning(
                  tenant_id,
                  pipeline.id,
                  Version(1),
                  Uuid::nil(),
                  serde_json::to_value(generate_pipeline_config(
                      pipeline.id,
                      &pipeline.name,
                      &serde_json::from_value(pipeline.runtime_config.clone()).unwrap(),
                  )).unwrap(),
              )
              .await.unwrap_err(),
        DBError::OutdatedPipelineVersion { outdated_version, latest_version } if outdated_version == Version(1) && latest_version == Version(2)));
    assert!(matches!(
        handle.db
              .transit_deployment_resources_status_to_provisioned(tenant_id, pipeline.id, Version(1), "location1", json!("123"),
            RuntimeStatus::Initializing,
            json!(""),
            RuntimeDesiredStatus::Paused,
        )
              .await.unwrap_err(),
        DBError::OutdatedPipelineVersion { outdated_version, latest_version } if outdated_version == Version(1) && latest_version == Version(2)
    ));
    assert!(matches!(
        handle.db
              .transit_deployment_resources_status_to_provisioned(tenant_id, pipeline.id, Version(1), "location1", json!("1"),
                RuntimeStatus::Paused,
                json!(""),
                RuntimeDesiredStatus::Paused,
        )
              .await.unwrap_err(),
        DBError::OutdatedPipelineVersion { outdated_version, latest_version } if outdated_version == Version(1) && latest_version == Version(2)
    ));
    assert!(matches!(
        handle.db
              .transit_deployment_resources_status_to_provisioned(tenant_id, pipeline.id, Version(1), "location1", json!("2"),
            RuntimeStatus::Paused,
            json!(""),
            RuntimeDesiredStatus::Paused,
        )
              .await.unwrap_err(),
        DBError::OutdatedPipelineVersion { outdated_version, latest_version } if outdated_version == Version(1) && latest_version == Version(2)
    ));
    assert!(matches!(
        handle.db
              .remain_deployment_resources_status_provisioned(tenant_id, pipeline.id, Version(1), json!("3"),
            RuntimeStatus::Paused,
            json!("a"),
            RuntimeDesiredStatus::Paused,
            Some(json!("b")),
        )
              .await.unwrap_err(),
        DBError::OutdatedPipelineVersion { outdated_version, latest_version } if outdated_version == Version(1) && latest_version == Version(2)
    ));
    assert!(matches!(
        handle.db
              .transit_deployment_resources_status_to_stopping(tenant_id, pipeline.id, Version(1), None, None)
              .await.unwrap_err(),
        DBError::OutdatedPipelineVersion { outdated_version, latest_version } if outdated_version == Version(1) && latest_version == Version(2)
    ));
    assert!(matches!(
        handle.db
              .transit_deployment_resources_status_to_stopped(tenant_id, pipeline.id, Version(1))
              .await.unwrap_err(),
        DBError::OutdatedPipelineVersion { outdated_version, latest_version } if outdated_version == Version(1) && latest_version == Version(2)
    ));

    // This is the correct version and should work
    handle
        .db
        .transit_deployment_resources_status_to_provisioning(
            tenant_id,
            pipeline.id,
            Version(2),
            Uuid::now_v7(),
            serde_json::to_value(generate_pipeline_config(
                pipeline.id,
                &pipeline.name,
                &serde_json::from_value(pipeline.runtime_config.clone()).unwrap(),
            ))
            .unwrap(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn pipeline_client_metadata_update_while_running() {
    // `client_metadata` (description, tags, ...) is API client-generated pipeline data
    // with no impact on the deployed pipeline, so it can be patched at any
    // time. Every other patchable field still requires the pipeline to be
    // fully stopped.
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;

    let pipeline = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "example".to_string(),
                description: "d1".to_string(),
                tags: vec!["initial".to_string()],
                runtime_config: json!({}),
                program_code: "c1".to_string(),
                udf_rust: "r1".to_string(),
                udf_toml: "t1".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();

    // Walk the program through to `Success` so we can set the deployment
    // desired status to `Provisioned`. Mirrors `pipeline_provision_version_guard`.
    handle
        .db
        .transit_program_status_to_compiling_sql(tenant_id, pipeline.id, Version(1))
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline.id,
            Version(1),
            &SqlCompilationInfo {
                exit_code: 0,
                messages: vec![],
            },
            &serde_json::to_value(ProgramInfo {
                schema: serde_json::to_value(ProgramSchema {
                    inputs: vec![],
                    outputs: vec![],
                })
                .unwrap(),
                main_rust: "".to_string(),
                udf_stubs: "".to_string(),
                input_connectors: BTreeMap::new(),
                output_connectors: BTreeMap::new(),
                circuit_ir: None,
                dataflow: None,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_compiling_rust(tenant_id, pipeline.id, Version(1))
        .await
        .unwrap();
    handle
        .db
        .transit_program_status_to_success(
            tenant_id,
            pipeline.id,
            Version(1),
            &RustCompilationInfo::from_process_output_streams(0, "".to_string(), "".to_string()),
            "def",
            "123",
            "456",
        )
        .await
        .unwrap();

    // Flip desired to `Provisioned`, the state in which most patches are
    // rejected with `UpdateRestrictedToStopped`.
    handle
        .db
        .set_deployment_resources_desired_status_provisioned(
            tenant_id,
            &pipeline.name,
            RuntimeDesiredStatus::Running,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();

    // Snapshot the pre-patch versions and monitor-event count so we can
    // assert that the client-metadata patch leaves them untouched.
    let before = handle.db.get_pipeline(tenant_id, "example").await.unwrap();
    let event_count_before = handle
        .db
        .list_pipeline_monitor_events_short(tenant_id, "example".to_string())
        .await
        .unwrap()
        .len();

    // A client-metadata-only patch (even one that mutates `description`) is
    // allowed while the pipeline is desired-provisioned, writes the new value,
    // and must NOT bump `version` / `refresh_version` nor emit a monitor
    // event. See the fast path in `db/operations/pipeline.rs::update_pipeline`.
    let updated = handle
        .db
        .update_pipeline(
            tenant_id,
            "example",
            &None,
            &PatchClientMetadata {
                description: Some("d2".to_string()),
                tags: Some(vec!["renamed".to_string()]),
            },
            "v0",
            false,
            &None,
            &None,
            &None,
            &None,
            &None,
        )
        .await
        .unwrap();
    assert_eq!(updated.description, "d2");
    assert_eq!(updated.tags, vec!["renamed".to_string()]);
    assert_eq!(updated.version, before.version);
    assert_eq!(updated.refresh_version, before.refresh_version);
    let event_count_after = handle
        .db
        .list_pipeline_monitor_events_short(tenant_id, "example".to_string())
        .await
        .unwrap()
        .len();
    assert_eq!(event_count_after, event_count_before);

    // Combining a client-metadata patch with any core-field change falls back
    // to the stopped gate.
    let err = handle
        .db
        .update_pipeline(
            tenant_id,
            "example",
            &None,
            &PatchClientMetadata {
                description: Some("d3".to_string()),
                ..PatchClientMetadata::default()
            },
            "v0",
            false,
            &None,
            &Some("c2".to_string()), // program_code change is a core field
            &None,
            &None,
            &None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, DBError::UpdateRestrictedToStopped));

    // No-op client-metadata patches (same values) are a no-op: nothing is
    // written, and version + monitor events still don't move.
    let unchanged = handle
        .db
        .update_pipeline(
            tenant_id,
            "example",
            &None,
            &PatchClientMetadata {
                description: Some("d2".to_string()),
                tags: Some(vec!["renamed".to_string()]),
            },
            "v0",
            false,
            &None,
            &None,
            &None,
            &None,
            &None,
        )
        .await
        .unwrap();
    assert_eq!(unchanged.version, before.version);
    assert_eq!(unchanged.refresh_version, before.refresh_version);
}

/// Reads the lock timeout that applies to `client`, in milliseconds. Zero is
/// the Postgres default and means a statement waits for a lock indefinitely.
async fn lock_timeout_ms(client: &impl GenericClient) -> i64 {
    client
        .query_one(
            "SELECT setting::bigint FROM pg_settings WHERE name = 'lock_timeout'",
            &[],
        )
        .await
        .unwrap()
        .get(0)
}

/// A failed statement has to report what the server said. `tokio_postgres`
/// displays the category the failure falls into and leaves the message itself to
/// the error it wraps, so a report of the outermost error alone is useless for
/// diagnosis.
#[tokio::test]
async fn postgres_error_reports_what_the_server_said() {
    let handle = test_setup().await;
    let mut client = handle.db.pool.get().await.unwrap();
    let txn = transaction::begin(&mut client).await.unwrap();

    let error: DBError = txn.batch_execute("SELECT 1/0").await.unwrap_err().into();
    let reported = error.to_string();
    assert!(
        reported.contains("division by zero"),
        "the server's message is missing from {reported:?}"
    );
}

/// The lock timeout has to be carried by each transaction rather than by the
/// connection: a pooler in between rejects the connection option that would
/// carry it, and a session-level setting does not follow the client to the
/// server connection its next transaction lands on.
#[tokio::test]
async fn transaction_lock_timeout_is_transaction_local() {
    let handle = test_setup().await;
    let mut client = handle.db.pool.get().await.unwrap();
    let expected_ms = handle.db.pool.lock_timeout.as_millis() as i64;

    // The session holds no timeout of its own: the test server leaves the
    // parameter at the Postgres default of waiting indefinitely.
    assert_eq!(
        lock_timeout_ms(&*client).await,
        0,
        "the connection carries the lock timeout instead of leaving it to each transaction"
    );

    let txn = transaction::begin(&mut client).await.unwrap();
    assert_eq!(lock_timeout_ms(&txn).await, expected_ms);
    txn.commit().await.unwrap();

    assert_eq!(
        lock_timeout_ms(&*client).await,
        0,
        "the lock timeout outlived its transaction, so it can leak to whichever \
         client uses this connection next"
    );

    // Read-only transactions are bounded as well: reading a row still waits for
    // any conflicting lock a schema change holds.
    let txn = transaction::begin_read_only(&mut client).await.unwrap();
    assert_eq!(lock_timeout_ms(&txn).await, expected_ms);
    txn.commit().await.unwrap();
}

/// Two transactions lock the row of a pipeline in turn: the second one gives up after the lock
/// timeout, which `transaction::begin` sets.
#[tokio::test]
async fn pipeline_concurrent_access_stall() {
    let mut handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;

    // Create pipeline
    let pipeline = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "example1".to_string(),
                description: "d1".to_string(),
                tags: vec!["t1".to_string()],
                runtime_config: json!({}),
                program_code: "c1".to_string(),
                udf_rust: "r1".to_string(),
                udf_toml: "t2".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();

    // Client to create transactions with
    let mut client1 = handle.db.pool.get().await.unwrap();
    let mut client2 = handle.db.pool.get().await.unwrap();

    // Non-conflicting
    for (row_lock1, row_lock2) in [(false, false), (true, false), (false, true)] {
        let txn1 = transaction::begin(&mut client1).await.unwrap();
        let txn2 = transaction::begin(&mut client2).await.unwrap();
        get_pipeline_by_id_for_monitoring(&txn1, tenant_id, pipeline.id, row_lock1)
            .await
            .unwrap();
        get_pipeline_by_id_for_monitoring(&txn2, tenant_id, pipeline.id, row_lock2)
            .await
            .unwrap();
        txn1.commit().await.unwrap();
        txn2.commit().await.unwrap();
    }

    // Conflicting
    handle.db.pool.lock_timeout = Duration::from_millis(1);
    let mut impatient_client = handle.db.pool.get().await.unwrap();
    let txn1 = transaction::begin(&mut client1).await.unwrap();
    let txn2 = transaction::begin(&mut impatient_client).await.unwrap();
    get_pipeline_by_id_for_monitoring(&txn1, tenant_id, pipeline.id, true)
        .await
        .unwrap();
    let locked = get_pipeline_by_id_for_monitoring(&txn2, tenant_id, pipeline.id, true);
    let error = completes("the end of the wait for the lock", locked)
        .await
        .unwrap_err();
    assert!(
        matches!(error, DBError::LockTookTooLong),
        "got {error:?} instead of {:?}",
        DBError::LockTookTooLong
    );
    txn1.commit().await.unwrap();
    txn2.commit().await.unwrap();
}

#[tokio::test]
async fn pipeline_concurrent_access_deadlock() {
    let handle = test_setup().await;
    let tenant_id = TenantRecord::default().id;

    // Create pipeline 1
    let pipeline1 = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "example1".to_string(),
                description: "d1".to_string(),
                tags: vec!["t1".to_string()],
                runtime_config: json!({}),
                program_code: "c1".to_string(),
                udf_rust: "r1".to_string(),
                udf_toml: "t2".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();

    // Create pipeline 2
    let pipeline2 = handle
        .db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            PipelineDescr {
                name: "example2".to_string(),
                description: "d1".to_string(),
                tags: vec!["t1".to_string(), "t2".to_string()],
                runtime_config: json!({}),
                program_code: "c1".to_string(),
                udf_rust: "r1".to_string(),
                udf_toml: "t2".to_string(),
                program_config: json!({}),
            },
        )
        .await
        .unwrap();

    // Deadlock:
    // - T2 locks pipeline 2
    // - T1 locks pipeline 1
    // - T1 tries to lock pipeline 2 -> waits or deadlock
    // - T2 tries to lock pipeline 1 -> waits or deadlock
    let mut client1 = handle.db.pool.get().await.unwrap();
    let mut client2 = handle.db.pool.get().await.unwrap();
    let txn2 = transaction::begin(&mut client2).await.unwrap();
    get_pipeline_by_id_for_monitoring(&txn2, tenant_id, pipeline2.id, true)
        .await
        .unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let join_handle = spawn(async move {
        let txn1 = transaction::begin(&mut client1).await.unwrap();
        get_pipeline_by_id_for_monitoring(&txn1, tenant_id, pipeline1.id, true)
            .await
            .unwrap();
        tx.send(()).unwrap();
        if let Err(e) =
            get_pipeline_by_id_for_monitoring(&txn1, tenant_id, pipeline2.id, true).await
        {
            return Some(e);
        }
        txn1.commit().await.unwrap();
        None
    });
    rx.await.unwrap();
    let t2_error = get_pipeline_by_id_for_monitoring(&txn2, tenant_id, pipeline1.id, true)
        .await
        .err();
    let t1_error = join_handle.await.unwrap();
    assert!(!(t1_error.is_some() && t2_error.is_some()));
    let error = t1_error.unwrap_or_else(|| {
        t2_error.expect("neither transaction errored whereas exactly one was expected to")
    });
    assert!(
        matches!(error, DBError::DeadlockDetected),
        "got {error:?} instead of {:?}",
        DBError::DeadlockDetected
    );
}

//////////////////////////////////////////////////////////////////////////////
/////                           PROP TESTS                               /////

/// Compare the model and the implementation for one OIDC trust or membership
/// action. Kept out of the main dispatch loop so its locals do not add to that
/// already very large future.
async fn check_rbac_action(
    i: usize,
    model: &Mutex<DbModel>,
    handle: &DbHandle,
    action: RbacAction,
) {
    match action {
        RbacAction::ListOidcTrust(tenant_id) => {
            create_tenants_if_not_exists(model, handle, tenant_id)
                .await
                .unwrap();
            let mut model_response = model.list_oidc_trust(tenant_id).await.unwrap();
            let mut impl_response = handle.db.list_oidc_trust(tenant_id).await.unwrap();
            model_response.sort_by(|a, b| a.name.cmp(&b.name));
            impl_response.sort_by(|a, b| a.name.cmp(&b.name));
            assert_eq!(model_response, impl_response);
        }
        RbacAction::GetOidcTrust(tenant_id, name) => {
            create_tenants_if_not_exists(model, handle, tenant_id)
                .await
                .unwrap();
            let model_response = model.get_oidc_trust(tenant_id, &name).await;
            let impl_response = handle.db.get_oidc_trust(tenant_id, &name).await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::DeleteOidcTrust(tenant_id, name) => {
            create_tenants_if_not_exists(model, handle, tenant_id)
                .await
                .unwrap();
            let model_response = model.delete_oidc_trust(tenant_id, &name).await;
            let impl_response = handle.db.delete_oidc_trust(tenant_id, &name).await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::CreateOidcTrust(
            tenant_id,
            name,
            description,
            issuer,
            subject,
            audience,
            role,
        ) => {
            create_tenants_if_not_exists(model, handle, tenant_id)
                .await
                .unwrap();
            let id = trust_id_for(&name);
            let role = role.role();
            let model_response = model
                .create_oidc_trust(
                    tenant_id,
                    id,
                    &name,
                    description.as_deref(),
                    &issuer,
                    &subject,
                    audience.as_deref(),
                    role,
                    TenantIssuerPolicy::PublicHttpsOnly,
                )
                .await;
            let impl_response = handle
                .db
                .create_oidc_trust(
                    tenant_id,
                    id,
                    &name,
                    description.as_deref(),
                    &issuer,
                    &subject,
                    audience.as_deref(),
                    role,
                    TenantIssuerPolicy::PublicHttpsOnly,
                )
                .await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::IsTrustedIssuer(issuer) => {
            let model_response = model.is_trusted_issuer(&issuer).await;
            let impl_response = handle.db.is_trusted_issuer(&issuer).await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::MatchOidcTrust(issuer, subject, audiences) => {
            let model_response = model.match_oidc_trust(&issuer, &subject, &audiences).await;
            let impl_response = handle
                .db
                .match_oidc_trust(&issuer, &subject, &audiences)
                .await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::RenameTenant(tenant_id, new_name, displace_existing) => {
            let model_response = model
                .rename_tenant(tenant_id, &new_name, displace_existing)
                .await;
            let impl_response = handle
                .db
                .rename_tenant(tenant_id, &new_name, displace_existing)
                .await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::DeleteTenant(tenant_id) => {
            let model_response = model.delete_tenant(tenant_id).await;
            let impl_response = handle.db.delete_tenant(tenant_id).await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::ListTenants => {
            let mut model_response = model.list_tenants().await.unwrap();
            let mut impl_response = handle.db.list_tenants().await.unwrap();
            model_response.sort_by_key(|a| a.id);
            impl_response.sort_by_key(|a| a.id);
            assert_eq!(model_response, impl_response);
        }
        RbacAction::GetTenantById(tenant_id) => {
            // Not seeded first, so the id-selector miss path is exercised too.
            let selector = tenant_id.0.to_string();
            let model_response = model.get_tenant(&selector).await;
            let impl_response = handle.db.get_tenant(&selector).await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::GetTenantByName(name) => {
            let model_response = model.get_tenant(&name).await;
            let impl_response = handle.db.get_tenant(&name).await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::CreateTenant(name, provider) => {
            // Both sides get the same fresh id; only a creation uses it. The
            // provider varies so that the exists path returning the stored
            // rather than the passed provider is observable.
            let new_id = Uuid::now_v7();
            let model_response = model.get_or_create_tenant(new_id, &name, &provider).await;
            let impl_response = handle
                .db
                .get_or_create_tenant(new_id, &name, &provider)
                .await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::GetOrCreateUser((provider, subject), email) => {
            let id = user_id_for_identity(&provider, &subject);
            let model_response = model
                .get_or_create_user(id, &provider, &subject, email.as_deref())
                .await;
            let impl_response = handle
                .db
                .get_or_create_user(id, &provider, &subject, email.as_deref())
                .await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::ListTenantMembers(tenant_id) => {
            create_tenants_if_not_exists(model, handle, tenant_id)
                .await
                .unwrap();
            let model_response = model.list_tenant_members(tenant_id).await;
            let impl_response = handle.db.list_tenant_members(tenant_id).await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::EnrollInExistingTenants((provider, subject), names, role) => {
            let new_user_id = user_id_for_identity(&provider, &subject);
            let model_response = model
                .enroll_in_existing_tenants(
                    new_user_id,
                    &provider,
                    &subject,
                    None,
                    &names,
                    role.role(),
                    MembershipOrigin::Api,
                )
                .await;
            let impl_response = handle
                .db
                .enroll_in_existing_tenants(
                    new_user_id,
                    &provider,
                    &subject,
                    None,
                    &names,
                    role.role(),
                    MembershipOrigin::Api,
                )
                .await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::ListUserMemberships((provider, subject)) => {
            // Sorted by id on both sides: Postgres collates names by locale,
            // Rust by bytes, and the order is not what this action checks.
            // The clocks differ, so only the presence of a creation time is
            // compared.
            let (mut model_memberships, model_created_at) = model
                .list_user_memberships(&provider, &subject)
                .await
                .unwrap();
            let (mut impl_memberships, impl_created_at) = handle
                .db
                .list_user_memberships(&provider, &subject)
                .await
                .unwrap();
            model_memberships.sort_by_key(|m| m.tenant_id);
            impl_memberships.sort_by_key(|m| m.tenant_id);
            assert_eq!(model_memberships, impl_memberships);
            assert_eq!(model_created_at.is_some(), impl_created_at.is_some());
        }
        RbacAction::UpsertMemberRole(tenant_id, (provider, subject), role) => {
            let user_id = user_id_for_identity(&provider, &subject);
            create_tenants_if_not_exists(model, handle, tenant_id)
                .await
                .unwrap();
            let model_response = model
                .upsert_member_role(
                    tenant_id,
                    UserId(user_id),
                    role.role(),
                    MembershipOrigin::Api,
                )
                .await;
            let impl_response = handle
                .db
                .upsert_member_role(
                    tenant_id,
                    UserId(user_id),
                    role.role(),
                    MembershipOrigin::Api,
                )
                .await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::RemoveMember(tenant_id, (provider, subject)) => {
            let user_id = user_id_for_identity(&provider, &subject);
            create_tenants_if_not_exists(model, handle, tenant_id)
                .await
                .unwrap();
            let model_response = model.remove_member(tenant_id, UserId(user_id)).await;
            let impl_response = handle.db.remove_member(tenant_id, UserId(user_id)).await;
            check_responses(i, model_response, impl_response);
        }
        RbacAction::PreprovisionMember(tenant_id, (provider, subject), email, role) => {
            let new_user_id = user_id_for_identity(&provider, &subject);
            create_tenants_if_not_exists(model, handle, tenant_id)
                .await
                .unwrap();
            let model_response = model
                .preprovision_member(
                    new_user_id,
                    tenant_id,
                    &provider,
                    &subject,
                    email.as_deref(),
                    role.role(),
                )
                .await;
            let impl_response = handle
                .db
                .preprovision_member(
                    new_user_id,
                    tenant_id,
                    &provider,
                    &subject,
                    email.as_deref(),
                    role.role(),
                )
                .await;
            check_responses(i, model_response, impl_response);
        }
    }
}

/// Actions covering OIDC trust relationships and tenant membership.
#[derive(Debug, Clone, Arbitrary)]
enum RbacAction {
    // OIDC trust relationships, which always belong to one tenant and carry an
    // assignable role: `owner` comes from configuration, never from a row.
    ListOidcTrust(TenantId),
    GetOidcTrust(
        TenantId,
        #[proptest(strategy = "limited_oidc_trust_name()")] String,
    ),
    DeleteOidcTrust(
        TenantId,
        #[proptest(strategy = "limited_oidc_trust_name()")] String,
    ),
    CreateOidcTrust(
        TenantId,
        #[proptest(strategy = "limited_oidc_trust_name()")] String,
        Option<String>,
        #[proptest(strategy = "limited_issuer()")] String,
        #[proptest(strategy = "limited_claim_pattern()")] String,
        #[proptest(strategy = "proptest::option::of(limited_claim_pattern())")] Option<String>,
        MemberRole,
    ),
    IsTrustedIssuer(#[proptest(strategy = "limited_issuer()")] String),
    MatchOidcTrust(
        #[proptest(strategy = "limited_issuer()")] String,
        #[proptest(strategy = "limited_claim_value()")] String,
        #[proptest(strategy = "prop::collection::vec(limited_claim_value(), 0..3)")] Vec<String>,
    ),
    RenameTenant(
        TenantId,
        #[proptest(strategy = "limited_tenant_name()")] String,
        bool,
    ),
    DeleteTenant(TenantId),
    // Users and tenant memberships
    ListTenants,
    GetTenantById(TenantId),
    GetTenantByName(#[proptest(strategy = "limited_tenant_name()")] String),
    CreateTenant(
        #[proptest(strategy = "limited_tenant_name()")] String,
        #[proptest(strategy = "limited_issuer()")] String,
    ),
    GetOrCreateUser(
        #[proptest(strategy = "limited_identity()")] (String, String),
        #[proptest(strategy = "limited_email()")] Option<String>,
    ),
    ListTenantMembers(TenantId),
    ListUserMemberships(#[proptest(strategy = "limited_identity()")] (String, String)),
    EnrollInExistingTenants(
        #[proptest(strategy = "limited_identity()")] (String, String),
        #[proptest(strategy = "prop::collection::vec(limited_tenant_name(), 0..3)")] Vec<String>,
        MemberRole,
    ),
    UpsertMemberRole(
        TenantId,
        #[proptest(strategy = "limited_identity()")] (String, String),
        MemberRole,
    ),
    RemoveMember(
        TenantId,
        #[proptest(strategy = "limited_identity()")] (String, String),
    ),
    PreprovisionMember(
        TenantId,
        #[proptest(strategy = "limited_identity()")] (String, String),
        #[proptest(strategy = "limited_email()")] Option<String>,
        MemberRole,
    ),
}

/// Actions we can do on the Storage trait.
#[derive(Debug, Clone, Arbitrary)]
enum StorageAction {
    // API keys
    ListApiKeys(TenantId),
    GetApiKey(TenantId, String),
    DeleteApiKey(TenantId, String),
    StoreApiKeyHash(
        TenantId,
        #[proptest(strategy = "limited_uuid()")] Uuid,
        String,
        String,
        MintableKeyRole,
    ),
    ValidateApiKey(TenantId, String),
    // Pipelines
    ListPipelines(TenantId),
    ListPipelinesForMonitoring(TenantId),
    GetPipeline(TenantId, String),
    GetPipelineForMonitoring(TenantId, String),
    GetPipelineById(TenantId, PipelineId),
    GetPipelineByIdForMonitoring(TenantId, PipelineId),
    GetPipelineByIdForRunner(
        TenantId,
        PipelineId,
        #[proptest(strategy = "limited_platform_version()")] String,
        bool,
    ),
    NewPipeline(
        TenantId,
        #[proptest(strategy = "limited_uuid()")] Uuid,
        #[proptest(strategy = "limited_platform_version()")] String,
        #[proptest(strategy = "limited_pipeline_descr()")] PipelineDescr,
    ),
    NewOrUpdatePipeline(
        TenantId,
        #[proptest(strategy = "limited_uuid()")] Uuid,
        #[proptest(strategy = "limited_pipeline_name()")] String,
        #[proptest(strategy = "limited_platform_version()")] String,
        bool,
        #[proptest(strategy = "limited_pipeline_descr()")] PipelineDescr,
    ),
    UpdatePipeline(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
        #[proptest(strategy = "limited_option_pipeline_name()")] Option<String>,
        #[proptest(strategy = "limited_client_metadata_patch()")] PatchClientMetadata,
        #[proptest(strategy = "limited_platform_version()")] String,
        bool,
        #[proptest(strategy = "limited_option_runtime_config()")] Option<serde_json::Value>,
        Option<String>,
        Option<String>,
        Option<String>,
        #[proptest(strategy = "limited_option_program_config()")] Option<serde_json::Value>,
    ),
    DeletePipeline(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
    ),
    StageProgram(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
        #[proptest(strategy = "limited_platform_version()")] String,
        Option<String>,
        Option<String>,
        Option<String>,
        #[proptest(strategy = "limited_option_program_config()")] Option<serde_json::Value>,
    ),
    DiscardStagedProgram(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
    ),
    /// Moves the n-th staged program up to this many steps towards `Success` with its own
    /// version. Random pipelines and versions rarely name a staged program.
    #[proptest(weight = 4)]
    CompileStagedProgram(
        u8,
        #[proptest(strategy = "1u8..=4")] u8,
        #[proptest(strategy = "limited_sql_compilation_info()")] SqlCompilationInfo,
        #[proptest(strategy = "limited_program_info()")] serde_json::Value,
        #[proptest(strategy = "limited_rust_compilation_info()")] RustCompilationInfo,
        #[proptest(strategy = "limited_program_binary_source_checksum()")] String,
        #[proptest(strategy = "limited_program_binary_integrity_checksum()")] String,
        #[proptest(strategy = "limited_program_info_integrity_checksum()")] String,
    ),
    /// With `Some(n)`, the pipeline and the version are those of the n-th staged program.
    #[proptest(weight = 4)]
    ApplyStagedProgramAndStart(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
        #[proptest(strategy = "(1i64..8).prop_map(Version)")] Version,
        #[proptest(strategy = "arbitrary_runtime_desired_status()")] RuntimeDesiredStatus,
        Option<u8>,
    ),
    TransitProgramStatusToPending(TenantId, PipelineId, Version),
    TransitProgramStatusToCompilingSql(TenantId, PipelineId, Version),
    TransitProgramStatusToSqlCompiled(
        TenantId,
        PipelineId,
        Version,
        #[proptest(strategy = "limited_sql_compilation_info()")] SqlCompilationInfo,
        #[proptest(strategy = "limited_program_info()")] serde_json::Value,
    ),
    TransitProgramStatusToCompilingRust(TenantId, PipelineId, Version),
    TransitProgramStatusToSuccess(
        TenantId,
        PipelineId,
        Version,
        #[proptest(strategy = "limited_rust_compilation_info()")] RustCompilationInfo,
        #[proptest(strategy = "limited_program_binary_source_checksum()")] String,
        #[proptest(strategy = "limited_program_binary_integrity_checksum()")] String,
        #[proptest(strategy = "limited_program_info_integrity_checksum()")] String,
    ),
    TransitProgramStatusToSuccessNoBinary(
        TenantId,
        PipelineId,
        Version,
        #[proptest(strategy = "limited_sql_compilation_info()")] SqlCompilationInfo,
        #[proptest(strategy = "limited_program_info()")] serde_json::Value,
        #[proptest(strategy = "limited_program_info_integrity_checksum()")] String,
    ),
    TransitProgramStatusToSqlError(
        TenantId,
        PipelineId,
        Version,
        #[proptest(strategy = "limited_sql_compilation_info()")] SqlCompilationInfo,
    ),
    TransitProgramStatusToRustError(
        TenantId,
        PipelineId,
        Version,
        #[proptest(strategy = "limited_rust_compilation_info()")] RustCompilationInfo,
    ),
    TransitProgramStatusToSystemError(TenantId, PipelineId, Version, String),
    SetDeploymentResourcesDesiredStatusProvisioned(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
        #[proptest(strategy = "arbitrary_runtime_desired_status()")] RuntimeDesiredStatus,
        bool,
    ),
    SetDeploymentResourcesDesiredStatusStoppedIfNotProvisioned(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
    ),
    TransitDeploymentResourcesStatusToProvisioning(
        TenantId,
        PipelineId,
        Version,
        #[proptest(strategy = "limited_deployment_id()")] Uuid,
        #[proptest(strategy = "limited_pipeline_config()")] serde_json::Value,
    ),
    RemainDeploymentResourcesStatusProvisioning(
        TenantId,
        PipelineId,
        Version,
        #[proptest(strategy = "limited_resources_details()")] serde_json::Value,
    ),
    PatchPipelineDeployment(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
        #[proptest(strategy = "limited_patch_pipeline_deployment()")] DynamicConfig,
    ),
    TransitDeploymentResourcesStatusToProvisioned(
        TenantId,
        PipelineId,
        Version,
        #[proptest(strategy = "limited_deployment_location()")] String,
        #[proptest(strategy = "limited_resources_details()")] serde_json::Value,
        RuntimeStatus,
        #[proptest(strategy = "limited_runtime_status_details()")] serde_json::Value,
        RuntimeDesiredStatus,
    ),
    RemainDeploymentResourcesStatusProvisioned(
        TenantId,
        PipelineId,
        Version,
        #[proptest(strategy = "limited_resources_details()")] serde_json::Value,
        RuntimeStatus,
        #[proptest(strategy = "limited_runtime_status_details()")] serde_json::Value,
        RuntimeDesiredStatus,
        #[proptest(strategy = "limited_optional_storage_status_details()")]
        Option<serde_json::Value>,
    ),
    TransitDeploymentResourcesStatusToStopping(
        TenantId,
        PipelineId,
        Version,
        #[proptest(strategy = "limited_optional_error_response()")] Option<ErrorResponse>,
        #[proptest(strategy = "limited_optional_storage_status_details()")]
        Option<serde_json::Value>,
    ),
    RemainDeploymentResourcesStatusStopping(
        TenantId,
        PipelineId,
        Version,
        #[proptest(strategy = "limited_resources_details()")] serde_json::Value,
    ),
    TransitDeploymentResourcesStatusToStopped(TenantId, PipelineId, Version),
    RemainDeploymentResourcesStatusStopped(
        TenantId,
        PipelineId,
        Version,
        #[proptest(strategy = "limited_error_response()")] ErrorResponse,
    ),
    TransitStorageStatusToClearing(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
    ),
    TransitStorageStatusToCleared(TenantId, PipelineId),
    IncrementNotifyCounter(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
    ),
    ListPipelineIdsAcrossAllTenants,
    ListPipelinesAcrossAllTenantsForMonitoring,
    ClearOngoingSqlCompilation(#[proptest(strategy = "limited_platform_version()")] String),
    GetNextSqlCompilation(#[proptest(strategy = "limited_platform_version()")] String),
    ClearOngoingRustCompilation(#[proptest(strategy = "limited_platform_version()")] String),
    GetNextRustCompilation(#[proptest(strategy = "limited_platform_version()")] String),
    CountPipelinesNeedingCompilation,
    ListPipelineProgramsAcrossAllTenants,
    ListClusterMonitorEvents,
    GetClusterMonitorEventShort(ClusterMonitorEventId),
    GetClusterMonitorEventExtended(ClusterMonitorEventId),
    GetLatestClusterMonitorEventShort,
    GetLatestClusterMonitorEventExtended,
    NewClusterMonitorEvent(
        #[proptest(strategy = "limited_uuid()")] Uuid,
        #[proptest(strategy = "limited_new_cluster_monitor_event()")] NewClusterMonitorEvent,
    ),
    DeleteClusterMonitorEventsBeyondRetention(u16, u16),
    DismissDeploymentError(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
    ),
    ListPipelineMonitorEventsShort(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
    ),
    ListPipelineMonitorEventsExtended(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
    ),
    GetPipelineMonitorEventShort(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
        PipelineMonitorEventId,
    ),
    GetPipelineMonitorEventExtended(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
        PipelineMonitorEventId,
    ),
    GetLatestPipelineMonitorEventShort(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
    ),
    GetLatestPipelineMonitorEventExtended(
        TenantId,
        #[proptest(strategy = "limited_pipeline_name()")] String,
    ),
    DeletePipelineMonitorEventsExceedingRetention(
        #[proptest(strategy = "limited_retention_num()")] u32,
    ),
}

/// Alias for a result from the database.
type DBResult<T> = Result<T, DBError>;

/// Converts the pipeline to a variant with constant timestamps, which
/// is useful for comparison between model and result which will generate
/// different timestamps.
fn convert_pipeline_with_constant_timestamps(
    mut pipeline: ExtendedPipelineDescr,
) -> ExtendedPipelineDescr {
    let timestamp = Timestamp::UNIX_EPOCH;
    pipeline.created_at = timestamp;
    pipeline.program_status_since = timestamp;
    pipeline.deployment_resources_status_since = timestamp;
    pipeline.deployment_resources_desired_status_since = timestamp;
    pipeline.deployment_runtime_status_since =
        pipeline.deployment_runtime_status_since.map(|_| timestamp);
    pipeline.deployment_runtime_desired_status_since = pipeline
        .deployment_runtime_desired_status_since
        .map(|_| timestamp);
    if let Some(staged) = pipeline.staged_program.as_mut() {
        staged.program_status_since = timestamp;
    }
    pipeline
}

/// Convert pipeline monitoring descriptor for test comparison.
/// See for explanation: [`convert_pipeline_with_constant_timestamps`].
fn convert_pipeline_for_monitoring_with_constant_timestamps(
    mut pipeline: ExtendedPipelineDescrMonitoring,
) -> ExtendedPipelineDescrMonitoring {
    let timestamp = Timestamp::UNIX_EPOCH;
    pipeline.created_at = timestamp;
    pipeline.program_status_since = timestamp;
    pipeline.deployment_resources_status_since = timestamp;
    pipeline.deployment_resources_desired_status_since = timestamp;
    pipeline.deployment_runtime_status_since =
        pipeline.deployment_runtime_status_since.map(|_| timestamp);
    pipeline.deployment_runtime_desired_status_since = pipeline
        .deployment_runtime_desired_status_since
        .map(|_| timestamp);
    if let Some(staged) = pipeline.staged_program.as_mut() {
        staged.program_status_since = timestamp;
    }
    pipeline
}

/// Convert cluster monitor event (short) for test comparison.
fn convert_cluster_monitor_event_short_with_constant_timestamps(
    mut event: ClusterMonitorEvent,
) -> ClusterMonitorEvent {
    let timestamp = Timestamp::UNIX_EPOCH;
    event.recorded_at = timestamp;
    event
}

/// Convert cluster monitor event (extended) for test comparison.
fn convert_cluster_monitor_event_extended_with_constant_timestamps(
    mut event: ExtendedClusterMonitorEvent,
) -> ExtendedClusterMonitorEvent {
    let timestamp = Timestamp::UNIX_EPOCH;
    event.recorded_at = timestamp;
    event
}

/// Convert pipeline monitor event (short) for test comparison.
fn convert_pipeline_monitor_event_short_with_constant_timestamps(
    mut event: PipelineMonitorEvent,
) -> PipelineMonitorEvent {
    let timestamp = Timestamp::UNIX_EPOCH;
    event.event_id = PipelineMonitorEventId(Uuid::nil());
    event.recorded_at = timestamp;
    event
}

/// Convert pipeline monitor event (extended) for test comparison.
fn convert_pipeline_monitor_event_extended_with_constant_timestamps(
    mut event: ExtendedPipelineMonitorEvent,
) -> ExtendedPipelineMonitorEvent {
    let timestamp = Timestamp::UNIX_EPOCH;
    event.event_id = PipelineMonitorEventId(Uuid::nil());
    event.recorded_at = timestamp;
    event
}

/// Convert pipeline runner descriptor for test comparison.
/// See for explanation: [`convert_pipeline_with_constant_timestamps`].
fn convert_pipeline_for_runner_with_constant_timestamps(
    pipeline: ExtendedPipelineDescrRunner,
) -> ExtendedPipelineDescrRunner {
    match pipeline {
        ExtendedPipelineDescrRunner::Monitoring(pipeline) => {
            ExtendedPipelineDescrRunner::Monitoring(
                convert_pipeline_for_monitoring_with_constant_timestamps(pipeline),
            )
        }
        ExtendedPipelineDescrRunner::Complete(pipeline) => ExtendedPipelineDescrRunner::Complete(
            convert_pipeline_with_constant_timestamps(pipeline),
        ),
    }
}

/// Check database responses by direct comparison.
fn check_responses<T: Debug + PartialEq>(
    step: usize,
    result_model: DBResult<T>,
    result_impl: DBResult<T>,
) {
    match (result_model, result_impl) {
        (Ok(val_model), Ok(val_impl)) => assert_eq!(
            val_model, val_impl,
            "mismatch detected with model (left) and impl (right)"
        ),
        (Err(err_model), Ok(val_impl)) => {
            panic!(
                "step({step}): model returned error: {err_model:?}, but impl returned result: {val_impl:?}"
            );
        }
        (Ok(val_model), Err(err_impl)) => {
            panic!(
                "step({step}): model returned result: {val_model:?}, but impl returned error: {err_impl:?}"
            );
        }
        (Err(err_model), Err(err_impl)) => {
            assert_eq!(
                err_model.to_string(),
                err_impl.to_string(),
                "step({step}): error return mismatch (left = model, right = impl)"
            );
        }
    }
}

/// Compares model response to that of the database implementation
/// when the type is `ExtendedPipelineDescr`.
fn check_response_pipeline(
    step: usize,
    mut result_model: DBResult<ExtendedPipelineDescr>,
    mut result_impl: DBResult<ExtendedPipelineDescr>,
) {
    result_model = result_model.map(convert_pipeline_with_constant_timestamps);
    result_impl = result_impl.map(convert_pipeline_with_constant_timestamps);
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `ExtendedPipelineDescrMonitoring`.
fn check_response_pipeline_for_monitoring(
    step: usize,
    mut result_model: DBResult<ExtendedPipelineDescrMonitoring>,
    mut result_impl: DBResult<ExtendedPipelineDescrMonitoring>,
) {
    result_model = result_model.map(convert_pipeline_for_monitoring_with_constant_timestamps);
    result_impl = result_impl.map(convert_pipeline_for_monitoring_with_constant_timestamps);
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `ExtendedPipelineDescrRunner`.
fn check_response_pipeline_for_runner(
    step: usize,
    mut result_model: DBResult<ExtendedPipelineDescrRunner>,
    mut result_impl: DBResult<ExtendedPipelineDescrRunner>,
) {
    result_model = result_model.map(convert_pipeline_for_runner_with_constant_timestamps);
    result_impl = result_impl.map(convert_pipeline_for_runner_with_constant_timestamps);
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is (created, `ExtendedPipelineDescrRunner`).
fn check_response_pipeline_with_created(
    step: usize,
    mut result_model: DBResult<(bool, ExtendedPipelineDescr)>,
    mut result_impl: DBResult<(bool, ExtendedPipelineDescr)>,
) {
    result_model = result_model
        .map(|(created, pipeline)| (created, convert_pipeline_with_constant_timestamps(pipeline)));
    result_impl = result_impl
        .map(|(created, pipeline)| (created, convert_pipeline_with_constant_timestamps(pipeline)));
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `Option<(TenantId, ExtendedPipelineDescr)>`.
fn check_response_optional_pipeline_with_tenant_id(
    step: usize,
    mut result_model: DBResult<Option<(TenantId, ExtendedPipelineDescr)>>,
    mut result_impl: DBResult<Option<(TenantId, ExtendedPipelineDescr)>>,
) {
    result_model = result_model.map(|v| {
        v.map(|(tenant_id, pipeline)| {
            (
                tenant_id,
                convert_pipeline_with_constant_timestamps(pipeline),
            )
        })
    });
    result_impl = result_impl.map(|v| {
        v.map(|(tenant_id, pipeline)| {
            (
                tenant_id,
                convert_pipeline_with_constant_timestamps(pipeline),
            )
        })
    });
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `Vec<ExtendedPipelineDescr>` (ignores order).
fn check_response_pipelines(
    step: usize,
    mut result_model: DBResult<Vec<ExtendedPipelineDescr>>,
    mut result_impl: DBResult<Vec<ExtendedPipelineDescr>>,
) {
    result_model = result_model.map(|mut v| {
        v.sort_by_key(|p1| p1.id);
        v.into_iter()
            .map(convert_pipeline_with_constant_timestamps)
            .collect()
    });
    result_impl = result_impl.map(|mut v| {
        v.sort_by_key(|p1| p1.id);
        v.into_iter()
            .map(convert_pipeline_with_constant_timestamps)
            .collect()
    });
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `Vec<ExtendedPipelineDescrMonitoring>` (ignores order).
fn check_response_pipelines_for_monitoring(
    step: usize,
    mut result_model: DBResult<Vec<ExtendedPipelineDescrMonitoring>>,
    mut result_impl: DBResult<Vec<ExtendedPipelineDescrMonitoring>>,
) {
    result_model = result_model.map(|mut v| {
        v.sort_by_key(|p1| p1.id);
        v.into_iter()
            .map(convert_pipeline_for_monitoring_with_constant_timestamps)
            .collect()
    });
    result_impl = result_impl.map(|mut v| {
        v.sort_by_key(|p1| p1.id);
        v.into_iter()
            .map(convert_pipeline_for_monitoring_with_constant_timestamps)
            .collect()
    });
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `Vec<(TenantId, ExtendedPipelineDescrMonitoring)>` (ignores order).
fn check_response_pipelines_for_monitoring_with_tenant_id(
    step: usize,
    mut result_model: DBResult<Vec<(TenantId, ExtendedPipelineDescrMonitoring)>>,
    mut result_impl: DBResult<Vec<(TenantId, ExtendedPipelineDescrMonitoring)>>,
) {
    result_model = result_model.map(|mut v| {
        v.sort_by(|(t1, p1), (t2, p2)| (t1, p1.id).cmp(&(t2, p2.id)));
        v.into_iter()
            .map(|(tenant_id, pipeline)| {
                (
                    tenant_id,
                    convert_pipeline_for_monitoring_with_constant_timestamps(pipeline),
                )
            })
            .collect()
    });
    result_impl = result_impl.map(|mut v| {
        v.sort_by(|(t1, p1), (t2, p2)| (t1, p1.id).cmp(&(t2, p2.id)));
        v.into_iter()
            .map(|(tenant_id, pipeline)| {
                (
                    tenant_id,
                    convert_pipeline_for_monitoring_with_constant_timestamps(pipeline),
                )
            })
            .collect()
    });
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `Vec<(TenantId, PipelineId)>` (ignores order).
fn check_response_pipeline_ids_with_tenant_id(
    step: usize,
    mut result_model: DBResult<Vec<(TenantId, PipelineId)>>,
    mut result_impl: DBResult<Vec<(TenantId, PipelineId)>>,
) {
    result_model = result_model.map(|mut v| {
        v.sort_by(|(t1, p1), (t2, p2)| (t1, p1).cmp(&(t2, p2)));
        v
    });
    result_impl = result_impl.map(|mut v| {
        v.sort_by(|(t1, p1), (t2, p2)| (t1, p1).cmp(&(t2, p2)));
        v
    });
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `Vec<ClusterMonitorEvent>`.
fn check_responses_cluster_monitor_events(
    step: usize,
    mut result_model: DBResult<Vec<ClusterMonitorEvent>>,
    mut result_impl: DBResult<Vec<ClusterMonitorEvent>>,
) {
    result_model = result_model.map(|mut v| {
        v.sort_by_key(|p1| p1.id);
        v.into_iter()
            .map(convert_cluster_monitor_event_short_with_constant_timestamps)
            .collect()
    });
    result_impl = result_impl.map(|mut v| {
        v.sort_by_key(|p1| p1.id);
        v.into_iter()
            .map(convert_cluster_monitor_event_short_with_constant_timestamps)
            .collect()
    });
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `ClusterMonitorEvent`.
fn check_response_cluster_monitor_event(
    step: usize,
    mut result_model: DBResult<ClusterMonitorEvent>,
    mut result_impl: DBResult<ClusterMonitorEvent>,
) {
    result_model = result_model.map(convert_cluster_monitor_event_short_with_constant_timestamps);
    result_impl = result_impl.map(convert_cluster_monitor_event_short_with_constant_timestamps);
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `ExtendedClusterMonitorEvent`.
fn check_response_cluster_monitor_event_extended(
    step: usize,
    mut result_model: DBResult<ExtendedClusterMonitorEvent>,
    mut result_impl: DBResult<ExtendedClusterMonitorEvent>,
) {
    result_model =
        result_model.map(convert_cluster_monitor_event_extended_with_constant_timestamps);
    result_impl = result_impl.map(convert_cluster_monitor_event_extended_with_constant_timestamps);
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `Vec<PipelineMonitorEvent>`.
fn check_responses_pipeline_monitor_events_short(
    step: usize,
    mut result_model: DBResult<Vec<PipelineMonitorEvent>>,
    mut result_impl: DBResult<Vec<PipelineMonitorEvent>>,
) {
    result_model = result_model.map(|mut v| {
        v.sort_by_key(|p1| p1.event_id);
        v.into_iter()
            .map(convert_pipeline_monitor_event_short_with_constant_timestamps)
            .collect()
    });
    result_impl = result_impl.map(|mut v| {
        v.sort_by_key(|p1| p1.event_id);
        v.into_iter()
            .map(convert_pipeline_monitor_event_short_with_constant_timestamps)
            .collect()
    });
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `Vec<ExtendedPipelineMonitorEvent>`.
fn check_responses_pipeline_monitor_events_extended(
    step: usize,
    mut result_model: DBResult<Vec<ExtendedPipelineMonitorEvent>>,
    mut result_impl: DBResult<Vec<ExtendedPipelineMonitorEvent>>,
) {
    result_model = result_model.map(|mut v| {
        v.sort_by_key(|p1| p1.event_id);
        v.into_iter()
            .map(convert_pipeline_monitor_event_extended_with_constant_timestamps)
            .collect()
    });
    result_impl = result_impl.map(|mut v| {
        v.sort_by_key(|p1| p1.event_id);
        v.into_iter()
            .map(convert_pipeline_monitor_event_extended_with_constant_timestamps)
            .collect()
    });
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `PipelineMonitorEvent`.
fn check_response_pipeline_monitor_event(
    step: usize,
    mut result_model: DBResult<PipelineMonitorEvent>,
    mut result_impl: DBResult<PipelineMonitorEvent>,
) {
    result_model = result_model.map(convert_pipeline_monitor_event_short_with_constant_timestamps);
    result_impl = result_impl.map(convert_pipeline_monitor_event_short_with_constant_timestamps);
    check_responses(step, result_model, result_impl);
}

/// Compares model response to that of the database implementation
/// when the type is `ExtendedPipelineMonitorEvent`.
fn check_response_pipeline_monitor_event_extended(
    step: usize,
    mut result_model: DBResult<ExtendedPipelineMonitorEvent>,
    mut result_impl: DBResult<ExtendedPipelineMonitorEvent>,
) {
    result_model =
        result_model.map(convert_pipeline_monitor_event_extended_with_constant_timestamps);
    result_impl = result_impl.map(convert_pipeline_monitor_event_extended_with_constant_timestamps);
    check_responses(step, result_model, result_impl);
}

async fn create_tenants_if_not_exists(
    model: &Mutex<DbModel>,
    handle: &DbHandle,
    tenant_id: TenantId,
) -> DBResult<()> {
    let mut m = model.lock().await;
    if let std::collections::btree_map::Entry::Vacant(e) = m.tenants.entry(tenant_id) {
        let rec = TenantRecord {
            id: tenant_id,
            tenant: Uuid::now_v7().to_string(),
            initial_provider: Uuid::now_v7().to_string(),
        };
        e.insert(rec.clone());
        handle
            .db
            .pool
            .get()
            .await
            .unwrap()
            .execute(
                "INSERT INTO tenant VALUES ($1, $2, $3)",
                &[&rec.id.0, &rec.tenant, &rec.initial_provider],
            )
            .await?;
    }
    Ok(())
}

/// The n-th pipeline of the model that has a staged program, modulo their count.
async fn nth_staged_program(
    model: &Mutex<DbModel>,
    n: u8,
) -> Option<(TenantId, String, PipelineId, StagedProgram)> {
    let state = model.lock().await;
    let staged: Vec<_> = state
        .pipelines
        .iter()
        .filter_map(|((tenant_id, pipeline_id), p)| {
            Some((
                *tenant_id,
                p.name.clone(),
                *pipeline_id,
                p.staged_program.clone()?,
            ))
        })
        .collect();
    if staged.is_empty() {
        return None;
    }
    let len = staged.len();
    staged.into_iter().nth(n as usize % len)
}

/// Compare the database storage implementation with our model using in-memory
/// data-structures. Ideally, the two behave the same.
#[test]
#[allow(clippy::field_reassign_with_default)]
fn db_impl_behaves_like_model() {
    let _ = tracing_subscriber::fmt::try_init();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let handle = runtime.block_on(async { test_setup().await });

    // We use the lower-level proptest API `TestRunner` here because if we use
    // `proptest!` it was very difficult to get drop() called on `handle` (I
    // tried putting it in Tokio OnceCell, std OnceCell, and static_init with
    // Finaly); none of those options called drop on handle when the program
    // ended which meant the DB would not shut down after this test.
    let mut config = Config::default();
    config.max_shrink_iters = u32::MAX;
    config.source_file = Some("src/db/test.rs");
    config.cases = 512; // Default is 256
    let mut runner = TestRunner::new(config);
    let case_counter: Arc<std::sync::Mutex<u64>> = Arc::new(std::sync::Mutex::new(0));
    let case_counter_clone = case_counter.clone();
    let res = runner
        .run(
            &prop::collection::vec(any::<StorageAction>(), 0..256),
            |actions: Vec<StorageAction>| {
                let model = Mutex::new(DbModel {
                    tenants: BTreeMap::new(),
                    api_keys: BTreeMap::new(),
                    pipelines: BTreeMap::new(),
                    pipeline_events: BTreeMap::new(),
                    cluster_events: BTreeMap::new(),
                    oidc_trusts: BTreeMap::new(),
                    users: BTreeMap::new(),
                    memberships: BTreeMap::new(),
                });
                runtime.block_on(async {
                    // We empty all tables in the database before each test
                    // (with TRUNCATE TABLE). We also reset the sequence ids
                    // (with RESTART IDENTITY)
                    if let Ok(mut c) = case_counter_clone.lock() {
                        *c += 1;
                        // println!("Case of fuzzer: {c}");
                    }
                    handle
                        .db
                        .pool.get().await.unwrap()
                        .execute("DO $$ DECLARE r RECORD;
                            BEGIN
                                FOR r IN (SELECT tablename FROM pg_tables WHERE schemaname =current_schema()) LOOP
                                EXECUTE 'TRUNCATE TABLE ' || quote_ident(r.tablename) || ' RESTART IDENTITY CASCADE';
                                END LOOP;
                            END $$;",
                            &[],
                        )
                        .await
                        .unwrap();
                    for (i, action) in actions.into_iter().enumerate() {
                        match action {
                            StorageAction::ListApiKeys(tenant_id) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.list_api_keys(tenant_id).await.unwrap();
                                let mut impl_response = handle.db.list_api_keys(tenant_id).await.unwrap();
                                impl_response.sort_by(|a, b| a.name.cmp(&b.name));
                                assert_eq!(model_response, impl_response);
                            },
                            StorageAction::GetApiKey(tenant_id, name) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.get_api_key(tenant_id, &name).await;
                                let impl_response = handle.db.get_api_key(tenant_id, &name).await;
                                check_responses(i, model_response, impl_response);
                            },
                            StorageAction::DeleteApiKey(tenant_id, name) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.delete_api_key(tenant_id, &name).await;
                                let impl_response = handle.db.delete_api_key(tenant_id, &name).await;
                                check_responses(i, model_response, impl_response);
                            },
                            StorageAction::StoreApiKeyHash(tenant_id, id, name, key, permissions) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.store_api_key_hash(tenant_id, id, &name, &key, permissions).await;
                                let impl_response = handle.db.store_api_key_hash(tenant_id, id, &name, &key, permissions).await;
                                check_responses(i, model_response, impl_response);
                            },
                            StorageAction::ValidateApiKey(tenant_id,key) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.validate_api_key(&key).await;
                                let impl_response = handle.db.validate_api_key(&key).await;
                                check_responses(i, model_response, impl_response);
                            }

                            StorageAction::ListPipelines(tenant_id) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.list_pipelines_without_large_program_fields(tenant_id).await;
                                let impl_response = handle.db.list_pipelines_without_large_program_fields(tenant_id).await;
                                check_response_pipelines(i, model_response, impl_response);
                            }
                            StorageAction::ListPipelinesForMonitoring(tenant_id) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.list_pipelines_for_monitoring(tenant_id).await;
                                let impl_response = handle.db.list_pipelines_for_monitoring(tenant_id).await;
                                check_response_pipelines_for_monitoring(i, model_response, impl_response);
                            }
                            StorageAction::GetPipeline(tenant_id, pipeline_name) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.get_pipeline(tenant_id, &pipeline_name).await;
                                let impl_response = handle.db.get_pipeline(tenant_id, &pipeline_name).await;
                                check_response_pipeline(i, model_response, impl_response);
                            }
                            StorageAction::GetPipelineForMonitoring(tenant_id, pipeline_name) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.get_pipeline_for_monitoring(tenant_id, &pipeline_name).await;
                                let impl_response = handle.db.get_pipeline_for_monitoring(tenant_id, &pipeline_name).await;
                                check_response_pipeline_for_monitoring(i, model_response, impl_response);
                            }
                            StorageAction::GetPipelineById(tenant_id, pipeline_id) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.get_pipeline_by_id(tenant_id, pipeline_id).await;
                                let impl_response = handle.db.get_pipeline_by_id(tenant_id, pipeline_id).await;
                                check_response_pipeline(i, model_response, impl_response);
                            }
                            StorageAction::GetPipelineByIdForMonitoring(tenant_id, pipeline_id) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.get_pipeline_by_id_for_monitoring(tenant_id, pipeline_id).await;
                                let impl_response = handle.db.get_pipeline_by_id_for_monitoring(tenant_id, pipeline_id).await;
                                check_response_pipeline_for_monitoring(i, model_response, impl_response);
                            }
                            StorageAction::GetPipelineByIdForRunner(tenant_id, pipeline_id, platform_version, provision_called) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.get_pipeline_by_id_for_runner(tenant_id, pipeline_id, &platform_version, provision_called).await;
                                let impl_response = handle.db.get_pipeline_by_id_for_runner(tenant_id, pipeline_id, &platform_version, provision_called).await;
                                check_response_pipeline_for_runner(i, model_response, impl_response);
                            }
                            StorageAction::NewPipeline(tenant_id, new_id, platform_version, pipeline_descr) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.new_pipeline(tenant_id, new_id, &platform_version, pipeline_descr.clone()).await;
                                let impl_response = handle.db.new_pipeline(tenant_id, new_id, &platform_version, pipeline_descr.clone()).await;
                                check_response_pipeline(i, model_response, impl_response);
                            }
                            StorageAction::NewOrUpdatePipeline(tenant_id, new_id, original_name, platform_version, bump_platform_version,pipeline_descr) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.new_or_update_pipeline(tenant_id, new_id, &original_name, &platform_version, bump_platform_version, pipeline_descr.clone(), None).await;
                                let impl_response = handle.db.new_or_update_pipeline(tenant_id, new_id, &original_name, &platform_version, bump_platform_version, pipeline_descr.clone(), None).await;
                                check_response_pipeline_with_created(i, model_response, impl_response);
                            }
                            StorageAction::UpdatePipeline(tenant_id, original_name, name, client_metadata, platform_version, bump_platform_version, runtime_config, program_code, udf_rust, udf_toml, program_config) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.update_pipeline(tenant_id, &original_name, &name, &client_metadata, &platform_version, bump_platform_version, &runtime_config, &program_code, &udf_rust, &udf_toml, &program_config).await;
                                let impl_response = handle.db.update_pipeline(tenant_id, &original_name, &name, &client_metadata, &platform_version, bump_platform_version, &runtime_config, &program_code, &udf_rust, &udf_toml, &program_config).await;
                                check_response_pipeline(i, model_response, impl_response);
                            }
                            StorageAction::DeletePipeline(tenant_id, pipeline_name) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.delete_pipeline(tenant_id, &pipeline_name).await;
                                let impl_response = handle.db.delete_pipeline(tenant_id, &pipeline_name).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::StageProgram(tenant_id, pipeline_name, platform_version, program_code, udf_rust, udf_toml, program_config) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.stage_program(tenant_id, &pipeline_name, &platform_version, &program_code, &udf_rust, &udf_toml, &program_config).await;
                                let impl_response = handle.db.stage_program(tenant_id, &pipeline_name, &platform_version, &program_code, &udf_rust, &udf_toml, &program_config).await;
                                check_response_pipeline(i, model_response, impl_response);
                            }
                            StorageAction::DiscardStagedProgram(tenant_id, pipeline_name) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.discard_staged_program(tenant_id, &pipeline_name).await;
                                let impl_response = handle.db.discard_staged_program(tenant_id, &pipeline_name).await;
                                check_response_pipeline(i, model_response, impl_response);
                            }
                            StorageAction::CompileStagedProgram(n, steps, sql_compilation, program_info, rust_compilation, program_binary_source_checksum, program_binary_integrity_checksum, program_info_integrity_checksum) => {
                                for _ in 0..steps {
                                    let Some((tenant_id, _, pipeline_id, staged)) = nth_staged_program(&model, n).await else {
                                        break;
                                    };
                                    let version = staged.program_version;
                                    let (model_response, impl_response) = match staged.program_status {
                                        ProgramStatus::Pending => (
                                            model.transit_program_status_to_compiling_sql(tenant_id, pipeline_id, version).await,
                                            handle.db.transit_program_status_to_compiling_sql(tenant_id, pipeline_id, version).await,
                                        ),
                                        ProgramStatus::CompilingSql => (
                                            model.transit_program_status_to_sql_compiled(tenant_id, pipeline_id, version, &sql_compilation, &program_info).await,
                                            handle.db.transit_program_status_to_sql_compiled(tenant_id, pipeline_id, version, &sql_compilation, &program_info).await,
                                        ),
                                        ProgramStatus::SqlCompiled => (
                                            model.transit_program_status_to_compiling_rust(tenant_id, pipeline_id, version).await,
                                            handle.db.transit_program_status_to_compiling_rust(tenant_id, pipeline_id, version).await,
                                        ),
                                        ProgramStatus::CompilingRust => (
                                            model.transit_program_status_to_success(tenant_id, pipeline_id, version, &rust_compilation, &program_binary_source_checksum, &program_binary_integrity_checksum, &program_info_integrity_checksum).await,
                                            handle.db.transit_program_status_to_success(tenant_id, pipeline_id, version, &rust_compilation, &program_binary_source_checksum, &program_binary_integrity_checksum, &program_info_integrity_checksum).await,
                                        ),
                                        _ => break,
                                    };
                                    check_responses(i, model_response, impl_response);
                                }
                            }
                            StorageAction::ApplyStagedProgramAndStart(tenant_id, pipeline_name, staged_program_version, initial, n) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let staged = match n {
                                    Some(n) => nth_staged_program(&model, n).await,
                                    None => None,
                                };
                                let (tenant_id, pipeline_name, staged_program_version) = match staged {
                                    Some((tenant_id, name, _, staged)) => (tenant_id, name, staged.program_version),
                                    None => (tenant_id, pipeline_name, staged_program_version),
                                };
                                let model_response = model.apply_staged_program_and_start(tenant_id, &pipeline_name, staged_program_version, initial, BootstrapConfig::default(), true).await;
                                let impl_response = handle.db.apply_staged_program_and_start(tenant_id, &pipeline_name, staged_program_version, initial, BootstrapConfig::default(), true).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitProgramStatusToPending(tenant_id, pipeline_id, program_version_guard) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_program_status_to_pending(tenant_id, pipeline_id, program_version_guard).await;
                                let impl_response = handle.db.transit_program_status_to_pending(tenant_id, pipeline_id, program_version_guard).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitProgramStatusToCompilingSql(tenant_id, pipeline_id, program_version_guard) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_program_status_to_compiling_sql(tenant_id, pipeline_id, program_version_guard).await;
                                let impl_response = handle.db.transit_program_status_to_compiling_sql(tenant_id, pipeline_id, program_version_guard).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitProgramStatusToSqlCompiled(tenant_id, pipeline_id, program_version_guard, sql_compilation, program_info) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_program_status_to_sql_compiled(tenant_id, pipeline_id, program_version_guard, &sql_compilation, &program_info).await;
                                let impl_response = handle.db.transit_program_status_to_sql_compiled(tenant_id, pipeline_id, program_version_guard, &sql_compilation, &program_info).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitProgramStatusToCompilingRust(tenant_id, pipeline_id, program_version_guard) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_program_status_to_compiling_rust(tenant_id, pipeline_id, program_version_guard).await;
                                let impl_response = handle.db.transit_program_status_to_compiling_rust(tenant_id, pipeline_id, program_version_guard).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitProgramStatusToSuccess(tenant_id, pipeline_id, program_version_guard, rust_compilation, program_binary_source_checksum, program_binary_integrity_checksum, program_info_integrity_checksum) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_program_status_to_success(tenant_id, pipeline_id, program_version_guard, &rust_compilation, &program_binary_source_checksum, &program_binary_integrity_checksum, &program_info_integrity_checksum).await;
                                let impl_response = handle.db.transit_program_status_to_success(tenant_id, pipeline_id, program_version_guard, &rust_compilation, &program_binary_source_checksum, &program_binary_integrity_checksum, &program_info_integrity_checksum).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitProgramStatusToSuccessNoBinary(tenant_id, pipeline_id, program_version_guard, sql_compilation, program_info, program_info_integrity_checksum) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_program_status_to_success_no_binary(tenant_id, pipeline_id, program_version_guard, &sql_compilation, &program_info, &program_info_integrity_checksum).await;
                                let impl_response = handle.db.transit_program_status_to_success_no_binary(tenant_id, pipeline_id, program_version_guard, &sql_compilation, &program_info, &program_info_integrity_checksum).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitProgramStatusToSqlError(tenant_id, pipeline_id, program_version_guard, sql_compilation) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_program_status_to_sql_error(tenant_id, pipeline_id, program_version_guard, &sql_compilation).await;
                                let impl_response = handle.db.transit_program_status_to_sql_error(tenant_id, pipeline_id, program_version_guard, &sql_compilation).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitProgramStatusToRustError(tenant_id, pipeline_id, program_version_guard, rust_compilation) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_program_status_to_rust_error(tenant_id, pipeline_id, program_version_guard, &rust_compilation).await;
                                let impl_response = handle.db.transit_program_status_to_rust_error(tenant_id, pipeline_id, program_version_guard, &rust_compilation).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitProgramStatusToSystemError(tenant_id, pipeline_id, program_version_guard, system_error) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_program_status_to_system_error(tenant_id, pipeline_id, program_version_guard, &system_error).await;
                                let impl_response = handle.db.transit_program_status_to_system_error(tenant_id, pipeline_id, program_version_guard, &system_error).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::SetDeploymentResourcesDesiredStatusProvisioned(tenant_id, pipeline_name, initial, dismiss_error) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.set_deployment_resources_desired_status_provisioned(tenant_id, &pipeline_name, initial, BootstrapConfig::default(), dismiss_error).await;
                                let impl_response = handle.db.set_deployment_resources_desired_status_provisioned(tenant_id, &pipeline_name, initial, BootstrapConfig::default(), dismiss_error).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::SetDeploymentResourcesDesiredStatusStoppedIfNotProvisioned(tenant_id, pipeline_name) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.set_deployment_resources_desired_status_stopped_if_not_provisioned(tenant_id, &pipeline_name).await;
                                let impl_response = handle.db.set_deployment_resources_desired_status_stopped_if_not_provisioned(tenant_id, &pipeline_name).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitDeploymentResourcesStatusToProvisioning(tenant_id, pipeline_id, version_guard, deployment_id, pipeline_config) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_deployment_resources_status_to_provisioning(tenant_id, pipeline_id, version_guard, deployment_id, pipeline_config.clone()).await;
                                let impl_response = handle.db.transit_deployment_resources_status_to_provisioning(tenant_id, pipeline_id, version_guard, deployment_id, pipeline_config.clone()).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::RemainDeploymentResourcesStatusProvisioning(tenant_id, pipeline_id, version_guard, deployment_resources_status_details) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.remain_deployment_resources_status_provisioning(tenant_id, pipeline_id, version_guard, deployment_resources_status_details.clone()).await;
                                let impl_response = handle.db.remain_deployment_resources_status_provisioning(tenant_id, pipeline_id, version_guard, deployment_resources_status_details.clone()).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::PatchPipelineDeployment(tenant_id, pipeline_name, patch) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.patch_pipeline_deployment(tenant_id, &pipeline_name, &patch).await;
                                let impl_response = handle.db.patch_pipeline_deployment(tenant_id, &pipeline_name, &patch).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitDeploymentResourcesStatusToProvisioned(tenant_id, pipeline_id, version_guard, deployment_location, deployment_resources_status_details, runtime_status, runtime_status_details, runtime_desired_status) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_deployment_resources_status_to_provisioned(tenant_id, pipeline_id, version_guard, &deployment_location, deployment_resources_status_details.clone(), runtime_status, runtime_status_details.clone(), runtime_desired_status).await;
                                let impl_response = handle.db.transit_deployment_resources_status_to_provisioned(tenant_id, pipeline_id, version_guard, &deployment_location, deployment_resources_status_details, runtime_status, runtime_status_details, runtime_desired_status).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::RemainDeploymentResourcesStatusProvisioned(tenant_id, pipeline_id, version_guard, deployment_resources_status_details, runtime_status, runtime_status_details, runtime_desired_status, storage_status_details) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.remain_deployment_resources_status_provisioned(tenant_id, pipeline_id, version_guard, deployment_resources_status_details.clone(), runtime_status, runtime_status_details.clone(), runtime_desired_status, storage_status_details.clone()).await;
                                let impl_response = handle.db.remain_deployment_resources_status_provisioned(tenant_id, pipeline_id, version_guard, deployment_resources_status_details.clone(), runtime_status, runtime_status_details, runtime_desired_status, storage_status_details).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitDeploymentResourcesStatusToStopping(tenant_id, pipeline_id, version_guard, deployment_error, storage_status_details) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_deployment_resources_status_to_stopping(tenant_id, pipeline_id, version_guard, deployment_error.clone(), storage_status_details.clone()).await;
                                let impl_response = handle.db.transit_deployment_resources_status_to_stopping(tenant_id, pipeline_id, version_guard, deployment_error, storage_status_details).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::RemainDeploymentResourcesStatusStopping(tenant_id, pipeline_id, version_guard, deployment_resources_status_details) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.remain_deployment_resources_status_stopping(tenant_id, pipeline_id, version_guard, deployment_resources_status_details.clone()).await;
                                let impl_response = handle.db.remain_deployment_resources_status_stopping(tenant_id, pipeline_id, version_guard, deployment_resources_status_details.clone()).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitDeploymentResourcesStatusToStopped(tenant_id, pipeline_id, version_guard) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_deployment_resources_status_to_stopped(tenant_id, pipeline_id, version_guard).await;
                                let impl_response = handle.db.transit_deployment_resources_status_to_stopped(tenant_id, pipeline_id, version_guard).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::RemainDeploymentResourcesStatusStopped(tenant_id, pipeline_id, version_guard, deployment_error) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.remain_deployment_resources_status_stopped(tenant_id, pipeline_id, version_guard, deployment_error.clone()).await;
                                let impl_response = handle.db.remain_deployment_resources_status_stopped(tenant_id, pipeline_id, version_guard, deployment_error).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitStorageStatusToClearing(tenant_id, pipeline_name) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_storage_status_to_clearing_if_not_cleared(tenant_id, &pipeline_name).await;
                                let impl_response = handle.db.transit_storage_status_to_clearing_if_not_cleared(tenant_id, &pipeline_name).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::TransitStorageStatusToCleared(tenant_id, pipeline_id) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.transit_storage_status_to_cleared(tenant_id, pipeline_id).await;
                                let impl_response = handle.db.transit_storage_status_to_cleared(tenant_id, pipeline_id).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::IncrementNotifyCounter(tenant_id, pipeline_name) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.increment_notify_counter(tenant_id, &pipeline_name).await;
                                let impl_response = handle.db.increment_notify_counter(tenant_id, &pipeline_name).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::ListPipelineIdsAcrossAllTenants => {
                                let model_response = model.list_pipeline_ids_across_all_tenants().await;
                                let impl_response = handle.db.list_pipeline_ids_across_all_tenants().await;
                                check_response_pipeline_ids_with_tenant_id(i, model_response, impl_response);
                            }
                            StorageAction::ListPipelinesAcrossAllTenantsForMonitoring => {
                                let model_response = model.list_pipelines_across_all_tenants_for_monitoring().await;
                                let impl_response = handle.db.list_pipelines_across_all_tenants_for_monitoring().await;
                                check_response_pipelines_for_monitoring_with_tenant_id(i, model_response, impl_response);
                            }
                            StorageAction::ClearOngoingSqlCompilation(platform_version) => {
                                let model_response = model.clear_ongoing_sql_compilation_for_worker(&platform_version, 0, 1).await;
                                let impl_response = handle.db.clear_ongoing_sql_compilation_for_worker(&platform_version, 0, 1).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::GetNextSqlCompilation(platform_version) => {
                                let model_response = model.get_next_sql_compilation(&platform_version, 0, 1).await;
                                let impl_response = handle.db.get_next_sql_compilation(&platform_version, 0, 1).await;
                                check_response_optional_pipeline_with_tenant_id(i, model_response, impl_response);
                            }
                            StorageAction::ClearOngoingRustCompilation(platform_version) => {
                                let model_response = model.clear_ongoing_rust_compilation_for_worker(&platform_version, 0, 1).await;
                                let impl_response = handle.db.clear_ongoing_rust_compilation_for_worker(&platform_version, 0, 1).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::GetNextRustCompilation(platform_version) => {
                                let model_response = model.get_next_rust_compilation(&platform_version, 0, 1).await;
                                let impl_response = handle.db.get_next_rust_compilation(&platform_version, 0, 1).await;
                                check_response_optional_pipeline_with_tenant_id(i, model_response, impl_response);
                            }
                            StorageAction::CountPipelinesNeedingCompilation => {
                                let model_response = model.count_pipelines_needing_compilation().await;
                                let impl_response = handle.db.count_pipelines_needing_compilation().await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::ListPipelineProgramsAcrossAllTenants => {
                                let model_response = model.list_pipeline_programs_across_all_tenants().await;
                                let impl_response = handle.db.list_pipeline_programs_across_all_tenants().await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::ListClusterMonitorEvents => {
                                let model_response = model.list_cluster_monitor_events().await;
                                let impl_response = handle.db.list_cluster_monitor_events().await;
                                check_responses_cluster_monitor_events(i, model_response, impl_response);

                            }
                            StorageAction::GetClusterMonitorEventShort(event_id) => {
                                let model_response = model.get_cluster_monitor_event_short(event_id).await;
                                let impl_response = handle.db.get_cluster_monitor_event_short(event_id).await;
                                check_response_cluster_monitor_event(i, model_response, impl_response);

                            }
                            StorageAction::GetClusterMonitorEventExtended(event_id) => {
                                let model_response = model.get_cluster_monitor_event_extended(event_id).await;
                                let impl_response = handle.db.get_cluster_monitor_event_extended(event_id).await;
                                check_response_cluster_monitor_event_extended(i, model_response, impl_response);

                            }
                            StorageAction::GetLatestClusterMonitorEventShort => {
                                let model_response = model.get_latest_cluster_monitor_event_short().await;
                                let impl_response = handle.db.get_latest_cluster_monitor_event_short().await;
                                check_response_cluster_monitor_event(i, model_response, impl_response);
                            }
                            StorageAction::GetLatestClusterMonitorEventExtended => {
                                let model_response = model.get_latest_cluster_monitor_event_extended().await;
                                let impl_response = handle.db.get_latest_cluster_monitor_event_extended().await;
                                check_response_cluster_monitor_event_extended(i, model_response, impl_response);

                            }
                            StorageAction::NewClusterMonitorEvent(new_id, new_event) => {
                                let model_response = model.new_cluster_monitor_event(new_id, new_event.clone()).await;
                                let impl_response = handle.db.new_cluster_monitor_event(new_id, new_event).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::DeleteClusterMonitorEventsBeyondRetention(retention_hours, retention_num) => {
                                let model_response = model.delete_cluster_monitor_events_beyond_retention(retention_hours, retention_num).await;
                                let impl_response = handle.db.delete_cluster_monitor_events_beyond_retention(retention_hours, retention_num).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::DismissDeploymentError(tenant_id, pipeline_name) => {
                                create_tenants_if_not_exists(&model, &handle, tenant_id).await.unwrap();
                                let model_response = model.dismiss_deployment_error(tenant_id, &pipeline_name).await;
                                let impl_response = handle.db.dismiss_deployment_error(tenant_id, &pipeline_name).await;
                                check_responses(i, model_response, impl_response);
                            }
                            StorageAction::ListPipelineMonitorEventsShort(tenant_id, pipeline_name) => {
                                let model_response = model.list_pipeline_monitor_events_short(tenant_id, pipeline_name.clone()).await;
                                let impl_response = handle.db.list_pipeline_monitor_events_short(tenant_id, pipeline_name).await;
                                check_responses_pipeline_monitor_events_short(i, model_response, impl_response);
                            }
                            StorageAction::ListPipelineMonitorEventsExtended(tenant_id, pipeline_name) => {
                                let model_response = model.list_pipeline_monitor_events_extended(tenant_id, pipeline_name.clone()).await;
                                let impl_response = handle.db.list_pipeline_monitor_events_extended(tenant_id, pipeline_name).await;
                                check_responses_pipeline_monitor_events_extended(i, model_response, impl_response);
                            }
                            StorageAction::GetPipelineMonitorEventShort(tenant_id, pipeline_name, event_id) => {
                                let model_response = model.get_pipeline_monitor_event_short(tenant_id, pipeline_name.clone(), event_id).await;
                                let impl_response = handle.db.get_pipeline_monitor_event_short(tenant_id, pipeline_name, event_id).await;
                                check_response_pipeline_monitor_event(i, model_response, impl_response);
                            }
                            StorageAction::GetPipelineMonitorEventExtended(tenant_id, pipeline_name, event_id) => {
                                let model_response = model.get_pipeline_monitor_event_extended(tenant_id, pipeline_name.clone(), event_id).await;
                                let impl_response = handle.db.get_pipeline_monitor_event_extended(tenant_id, pipeline_name, event_id).await;
                                check_response_pipeline_monitor_event_extended(i, model_response, impl_response);
                            }
                            StorageAction::GetLatestPipelineMonitorEventShort(tenant_id, pipeline_name) => {
                                let model_response = model.get_latest_pipeline_monitor_event_short(tenant_id, pipeline_name.clone()).await;
                                let impl_response = handle.db.get_latest_pipeline_monitor_event_short(tenant_id, pipeline_name).await;
                                check_response_pipeline_monitor_event(i, model_response, impl_response);
                            }
                            StorageAction::GetLatestPipelineMonitorEventExtended(tenant_id, pipeline_name) => {
                                let model_response = model.get_latest_pipeline_monitor_event_extended(tenant_id, pipeline_name.clone()).await;
                                let impl_response = handle.db.get_latest_pipeline_monitor_event_extended(tenant_id, pipeline_name).await;
                                check_response_pipeline_monitor_event_extended(i, model_response, impl_response);
                            }
                            StorageAction::DeletePipelineMonitorEventsExceedingRetention(retention_num) => {
                                let model_response = model.delete_pipeline_monitor_events_exceeding_retention(retention_num).await;
                                let impl_response = handle.db.delete_pipeline_monitor_events_exceeding_retention(retention_num).await;
                                check_responses(i, model_response, impl_response);
                            }

                        }
                    }
                });
                Ok(())
            },
        );
    println!("Cases run by fuzzer: {}", case_counter.lock().unwrap());
    if let Err(e) = res {
        panic!("{e:#}");
    }
}

/// Compares the OIDC trust and tenant-membership operations against the model.
///
/// Kept separate from `db_impl_behaves_like_model` rather than folded into
/// `StorageAction`. Adding these actions to that enum overflows the test
/// thread's stack: its dispatch builds one future holding every arm, which is
/// already close to the limit, and boxing the arms did not bring it back down.
#[test]
#[allow(clippy::field_reassign_with_default)]
fn rbac_db_impl_behaves_like_model() {
    let _ = tracing_subscriber::fmt::try_init();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let handle = runtime.block_on(async { test_setup().await });

    let mut config = Config::default();
    config.max_shrink_iters = u32::MAX;
    config.source_file = Some("src/db/test.rs");
    let mut runner = TestRunner::new(config);
    let res = runner.run(
        &prop::collection::vec(any::<RbacAction>(), 0..64),
        |actions: Vec<RbacAction>| {
            let model = Mutex::new(DbModel {
                tenants: BTreeMap::new(),
                api_keys: BTreeMap::new(),
                pipelines: BTreeMap::new(),
                pipeline_events: BTreeMap::new(),
                cluster_events: BTreeMap::new(),
                oidc_trusts: BTreeMap::new(),
                users: BTreeMap::new(),
                memberships: BTreeMap::new(),
            });
            runtime.block_on(async {
                handle
                    .db
                    .pool
                    .get()
                    .await
                    .unwrap()
                    .execute(
                        "DO $$ DECLARE r RECORD;
                            BEGIN
                                FOR r IN (SELECT tablename FROM pg_tables WHERE schemaname = current_schema()) LOOP
                                EXECUTE 'TRUNCATE TABLE ' || quote_ident(r.tablename) || ' RESTART IDENTITY CASCADE';
                                END LOOP;
                            END $$;",
                        &[],
                    )
                    .await
                    .unwrap();
                for (i, action) in actions.into_iter().enumerate() {
                    check_rbac_action(i, &model, &handle, action).await;
                }
            });
            Ok(())
        },
    );
    if let Err(e) = res {
        panic!("{e:#}");
    }
}

/// A user in the model: the identity's id, what the provider says about the
/// person, and what the last profile refresh covered.
#[derive(Clone, Debug)]
struct UserRecord {
    id: UserId,
    profile: UserProfile,
    refreshed_at: Option<Timestamp>,
    refreshed_auth_time: Option<i64>,
}

/// `program_status_since` of the active and the staged program of each pipeline.
type ProgramTimestamps = BTreeMap<(TenantId, PipelineId), (Timestamp, Option<Timestamp>)>;

/// The clock of [`DbModel`]. Each call returns a later time.
fn model_now() -> Timestamp {
    static MICROS: AtomicI64 = AtomicI64::new(0);
    Timestamp::from_microsecond(MICROS.fetch_add(1, Ordering::Relaxed)).unwrap()
}

/// Model of the database to which its operations are compared.
#[derive(Debug)]
struct DbModel {
    pub tenants: BTreeMap<TenantId, TenantRecord>,
    pub api_keys: BTreeMap<(TenantId, String), (ApiKeyId, String, Role)>,
    pub pipelines: BTreeMap<(TenantId, PipelineId), ExtendedPipelineDescr>,
    pub pipeline_events: BTreeMap<(TenantId, PipelineId), Vec<ExtendedPipelineMonitorEvent>>,
    pub cluster_events: BTreeMap<ClusterMonitorEventId, ExtendedClusterMonitorEvent>,
    /// Keyed by tenant and name, mirroring the table's uniqueness.
    pub oidc_trusts: BTreeMap<(TenantId, String), OidcTrustDescr>,
    /// Keyed by the `(provider, subject)` identity.
    pub users: BTreeMap<(String, String), UserRecord>,
    /// The role, the origin and the creation time of each membership.
    pub memberships: BTreeMap<(TenantId, UserId), (Role, MembershipOrigin, Timestamp)>,
}

impl DbModel {
    /// `program_status_since` of the active and the staged program of each pipeline.
    fn program_status_since(&self) -> ProgramTimestamps {
        self.pipelines
            .iter()
            .map(|(key, p)| {
                let staged = p.staged_program.as_ref().map(|s| s.program_status_since);
                (*key, (p.program_status_since, staged))
            })
            .collect()
    }

    /// Gives each program whose status changed after `before` the time `now`, as Postgres
    /// `now()` does for all rows of one transaction.
    fn restamp_changed_programs(&mut self, before: &ProgramTimestamps, now: Timestamp) {
        for (key, p) in self.pipelines.iter_mut() {
            let (active, staged) = before.get(key).copied().unwrap_or_default();
            if p.program_status_since != active {
                p.program_status_since = now;
            }
            if let Some(s) = p.staged_program.as_mut()
                && Some(s.program_status_since) != staged
            {
                s.program_status_since = now;
            }
        }
    }

    /// Model of `reset_staged_compilations_for_worker`.
    fn reset_staged_compilations_for_worker(
        &mut self,
        is_sql: bool,
        platform_version: &str,
        worker_id: usize,
        total_workers: usize,
    ) {
        let (compiling, requeued, other_platform) = if is_sql {
            (
                ProgramStatus::CompilingSql,
                ProgramStatus::Pending,
                [ProgramStatus::Pending, ProgramStatus::CompilingSql],
            )
        } else {
            (
                ProgramStatus::CompilingRust,
                ProgramStatus::SqlCompiled,
                [ProgramStatus::SqlCompiled, ProgramStatus::CompilingRust],
            )
        };
        for pipeline in self.pipelines.values_mut() {
            if !is_pipeline_assigned_to_worker(pipeline.id, worker_id as u64, total_workers as u64)
            {
                continue;
            }
            let next_version = pipeline.next_program_version();
            let Some(staged) = pipeline.staged_program.as_mut() else {
                continue;
            };
            if staged.platform_version == platform_version {
                if staged.program_status == compiling {
                    staged.program_status = requeued;
                    staged.program_status_since = model_now();
                    pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
                }
            } else if other_platform.contains(&staged.program_status) {
                staged.platform_version = platform_version.to_string();
                staged.program_version = next_version;
                staged.program_status = ProgramStatus::Pending;
                staged.program_status_since = model_now();
                staged.program_error = ProgramError {
                    sql_compilation: None,
                    rust_compilation: None,
                    system_error: None,
                };
                staged.program_info = None;
                staged.program_binary_source_checksum = None;
                staged.program_binary_integrity_checksum = None;
                staged.program_info_integrity_checksum = None;
                pipeline.max_program_version = next_version;
                pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
            }
        }
    }
}

/// What a read without the large program fields returns for `pipeline`.
fn without_large_program_fields(mut pipeline: ExtendedPipelineDescr) -> ExtendedPipelineDescr {
    let remove = |program_info: &mut Option<serde_json::Value>| {
        if let Some(serde_json::Value::Object(fields)) = program_info {
            for field in LARGE_PROGRAM_INFO_FIELDS {
                fields.shift_remove(field);
            }
        }
    };
    remove(&mut pipeline.program_info);
    if let Some(staged) = &mut pipeline.staged_program {
        remove(&mut staged.program_info);
    }
    pipeline
}

#[async_trait]
trait ModelHelpers {
    /// The pipelines of the tenant, complete.
    async fn model_pipelines(&self, tenant_id: TenantId) -> Vec<ExtendedPipelineDescr>;

    async fn new_pipeline_monitor_event(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
    ) -> Result<(), DBError>;

    #[allow(clippy::too_many_arguments)]
    async fn validate_and_apply_pipeline_update(
        &self,
        is_compiler_update: bool,
        tenant_id: TenantId,
        original_name: &str,
        name: &Option<String>,
        client_metadata: &PatchClientMetadata,
        platform_version: &str,
        bump_platform_version: bool,
        runtime_config: &Option<serde_json::Value>,
        program_code: &Option<String>,
        udf_rust: &Option<String>,
        udf_toml: &Option<String>,
        program_config: &Option<serde_json::Value>,
    ) -> Result<ExtendedPipelineDescr, DBError>;
}

#[async_trait]
impl ModelHelpers for Mutex<DbModel> {
    async fn model_pipelines(&self, tenant_id: TenantId) -> Vec<ExtendedPipelineDescr> {
        self.lock()
            .await
            .pipelines
            .iter()
            .filter(|(key, _)| key.0 == tenant_id)
            .map(|(_, pipeline)| pipeline.clone())
            .collect()
    }

    async fn new_pipeline_monitor_event(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
    ) -> Result<(), DBError> {
        let pipeline = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        self.lock()
            .await
            .pipeline_events
            .get_mut(&(tenant_id, pipeline.id))
            .unwrap()
            .push(ExtendedPipelineMonitorEvent {
                event_id: PipelineMonitorEventId(Uuid::now_v7()),
                recorded_at: model_now(),
                deployment_resources_status: pipeline.deployment_resources_status,
                deployment_resources_status_details: pipeline.deployment_resources_status_details,
                deployment_resources_desired_status: pipeline.deployment_resources_desired_status,
                deployment_runtime_status: pipeline.deployment_runtime_status,
                deployment_runtime_status_details: pipeline.deployment_runtime_status_details,
                deployment_runtime_desired_status: pipeline.deployment_runtime_desired_status,
                deployment_has_error: pipeline.deployment_error.is_some(),
                deployment_error: pipeline.deployment_error,
                program_status: pipeline.program_status,
                storage_status: pipeline.storage_status,
                storage_status_details: pipeline.storage_status_details,
            });
        Ok(())
    }

    /// Helps update the pipeline user fields by checking all the constraints and applying the
    /// relevant changes.
    async fn validate_and_apply_pipeline_update(
        &self,
        is_compiler_update: bool,
        tenant_id: TenantId,
        original_name: &str,
        name: &Option<String>,
        client_metadata: &PatchClientMetadata,
        platform_version: &str,
        bump_platform_version: bool,
        runtime_config: &Option<serde_json::Value>,
        program_code: &Option<String>,
        udf_rust: &Option<String>,
        udf_toml: &Option<String>,
        program_config: &Option<serde_json::Value>,
    ) -> Result<ExtendedPipelineDescr, DBError> {
        if let Some(name) = name {
            validate_pipeline_name(name)?;
        }
        if let Some(runtime_config) = runtime_config {
            validate_runtime_config(runtime_config, false).map_err(|e| {
                DBError::InvalidRuntimeConfig {
                    value: runtime_config.clone(),
                    error: e,
                }
            })?;
        }
        if let Some(program_config) = program_config {
            validate_program_config(program_config, false).map_err(|e| {
                DBError::InvalidProgramConfig {
                    value: program_config.clone(),
                    error: e,
                }
            })?;
        }

        // Fetch existing pipeline
        let mut pipeline = self.get_pipeline(tenant_id, original_name).await?;

        // Merge the patch into the current client metadata so we can detect
        // "did anything actually change?" *and* persist the value below. Mirror
        // logic in `db/operations/pipeline.rs::update_pipeline`.
        let current_client_metadata = pipeline.client_metadata();
        let mut new_client_metadata = current_client_metadata.clone();
        new_client_metadata.apply_patch(client_metadata);
        let client_metadata_changed = new_client_metadata != current_client_metadata;
        new_client_metadata.validate_changes(&current_client_metadata)?;

        let core_changed = name.as_ref().is_some_and(|v| *v != pipeline.name)
            || (bump_platform_version && platform_version != pipeline.platform_version.as_str())
            || runtime_config
                .as_ref()
                .is_some_and(|v| *v != pipeline.runtime_config)
            || program_code
                .as_ref()
                .is_some_and(|v| *v != pipeline.program_code)
            || udf_rust.as_ref().is_some_and(|v| *v != pipeline.udf_rust)
            || udf_toml.as_ref().is_some_and(|v| *v != pipeline.udf_toml)
            || program_config
                .as_ref()
                .is_some_and(|v| *v != pipeline.program_config);

        // Pipeline must be stopped when any core (version-bumping) field
        // changes. Client-metadata-only patches bypass the gate.
        if core_changed
            && !matches!(
                (
                    pipeline.deployment_resources_status,
                    pipeline.deployment_resources_desired_status,
                    is_compiler_update
                ),
                (ResourcesStatus::Stopped, ResourcesDesiredStatus::Stopped, _)
                    | (
                        ResourcesStatus::Stopped,
                        ResourcesDesiredStatus::Provisioned,
                        true
                    )
            )
        {
            return Err(DBError::UpdateRestrictedToStopped);
        }

        // No-op patch: nothing changed anywhere.
        if !core_changed && !client_metadata_changed {
            return Ok(pipeline);
        }

        // Client-metadata-only fast path: see
        // `db/operations/pipeline.rs::update_pipeline` for the rationale.
        // Invariants enforced here:
        // - `version` and `refresh_version` are not bumped.
        // - No `pipeline_monitor_event` is appended.
        if !core_changed {
            let ClientMetadata { description, tags } = new_client_metadata;
            pipeline.description = description;
            pipeline.tags = tags;
            self.lock()
                .await
                .pipelines
                .insert((tenant_id, pipeline.id), pipeline.clone());
            return Ok(pipeline);
        }

        // While stopped, certain fields are not allowed to be updated when storage is not cleared
        if pipeline.storage_status != StorageStatus::Cleared {
            let mut not_allowed = vec![];
            if name.as_ref().is_some_and(|v| *v != pipeline.name) {
                not_allowed.push("`name`")
            }
            // `platform_version` can be updated.
            // `client_metadata` (description, tags, ...) is unrestricted.
            // Some fields of `runtime_config` are not allowed to be updated
            if let Some(runtime_config) = &runtime_config {
                if runtime_config.get("workers") != pipeline.runtime_config.get("workers") {
                    not_allowed.push("`runtime_config.workers`");
                }
                let one = json!(1);
                if runtime_config.get("hosts").unwrap_or(&one)
                    != pipeline.runtime_config.get("hosts").unwrap_or(&one)
                {
                    not_allowed.push("`runtime_config.hosts`");
                }
                if runtime_config.get("fault_tolerance")
                    != pipeline.runtime_config.get("fault_tolerance")
                {
                    not_allowed.push("`runtime_config.fault_tolerance`");
                }
                let storage_size = |config: &serde_json::Value, key: &str, legacy: &str| {
                    config
                        .get("resources")
                        .map(|v| v.get(key).or(v.get(legacy)).cloned())
                };
                if storage_size(runtime_config, "storage_max", "storage_mb_max")
                    != storage_size(&pipeline.runtime_config, "storage_max", "storage_mb_max")
                {
                    not_allowed.push("`runtime_config.resources.storage_max`");
                }
                if storage_size(runtime_config, "storage_min", "storage_mb_min")
                    != storage_size(&pipeline.runtime_config, "storage_min", "storage_mb_min")
                {
                    not_allowed.push("`runtime_config.resources.storage_min`");
                }
                if runtime_config.get("resources").map(|v| v.get("namespace"))
                    != pipeline
                        .runtime_config
                        .get("resources")
                        .map(|v| v.get("namespace"))
                {
                    not_allowed.push("`runtime_config.resources.namespace`");
                }
                if runtime_config
                    .get("resources")
                    .map(|v| v.get("storage_class"))
                    != pipeline
                        .runtime_config
                        .get("resources")
                        .map(|v| v.get("storage_class"))
                {
                    not_allowed.push("`runtime_config.resources.storage_class`");
                }
                if runtime_config
                    .get("clock_timezone_offset")
                    .filter(|v| !v.is_null())
                    != pipeline
                        .runtime_config
                        .get("clock_timezone_offset")
                        .filter(|v| !v.is_null())
                {
                    not_allowed.push("`runtime_config.clock_timezone_offset`");
                }
            }
            if !not_allowed.is_empty() {
                return Err(DBError::EditRestrictedToClearedStorage {
                    not_allowed: not_allowed.iter_mut().map(|s| s.to_string()).collect(),
                });
            }
        }

        // Refuse a user edit of the program while a program is staged
        let program_edited = program_code
            .as_ref()
            .is_some_and(|v| *v != pipeline.program_code)
            || udf_rust.as_ref().is_some_and(|v| *v != pipeline.udf_rust)
            || udf_toml.as_ref().is_some_and(|v| *v != pipeline.udf_toml)
            || program_config
                .as_ref()
                .is_some_and(|v| *v != pipeline.program_config);
        if program_edited && pipeline.staged_program.is_some() {
            return Err(DBError::StagedProgramExists);
        }
        let next_program_version = pipeline.next_program_version();

        // Update the base fields
        let mut version_increment = false;
        let mut program_version_increment = false;
        if let Some(name) = name {
            // Constraint: name is unique
            if self
                .lock()
                .await
                .pipelines
                .iter()
                .filter(|((tid, _), _)| *tid == tenant_id)
                .map(|(_, p)| p)
                .any(|p| p.name == *name && p.id != pipeline.id)
            {
                return Err(DBError::DuplicateName);
            }

            if *name != pipeline.name {
                version_increment = true;
            }
            pipeline.name = name.clone();
        }
        // Apply the client-metadata patch. Changes here do *not* bump
        // `version`; that contract is shared with
        // `db/operations/pipeline.rs::update_pipeline`.
        let ClientMetadata { description, tags } = new_client_metadata;
        pipeline.description = description;
        pipeline.tags = tags;
        if *platform_version != pipeline.platform_version && bump_platform_version {
            version_increment = true;
            program_version_increment = true;
        }
        if let Some(runtime_config) = runtime_config {
            if *runtime_config != pipeline.runtime_config {
                version_increment = true;
            }
            if let Some(deployment_config) = &pipeline.deployment_config
                && let Some(edited) = merge_deployment_config_on_edit(
                    deployment_config,
                    &pipeline.runtime_config,
                    runtime_config,
                )
            {
                pipeline.deployment_config = Some(edited);
            }
            pipeline.runtime_config = runtime_config.clone();
        }
        if let Some(program_code) = program_code {
            if *program_code != pipeline.program_code {
                version_increment = true;
                program_version_increment = true;
            }
            pipeline.program_code = program_code.clone();
        }
        if let Some(udf_rust) = udf_rust {
            if *udf_rust != pipeline.udf_rust {
                version_increment = true;
                program_version_increment = true;
            }
            pipeline.udf_rust = udf_rust.clone();
        }
        if let Some(udf_toml) = udf_toml {
            if *udf_toml != pipeline.udf_toml {
                version_increment = true;
                program_version_increment = true;
            }
            pipeline.udf_toml = udf_toml.clone();
        }
        if let Some(program_config) = program_config {
            if *program_config != pipeline.program_config {
                version_increment = true;
                program_version_increment = true;
            }
            pipeline.program_config = program_config.clone();
        }

        // Next, update any fields that are a consequence of base field changes

        // Version changed: increment it
        if version_increment {
            pipeline.version = Version(pipeline.version.0 + 1);
            pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        }

        // Program changed
        if program_version_increment {
            assert!(version_increment); // Whenever program_version is incremented, version should also have been
            pipeline.program_version = next_program_version;
            pipeline.max_program_version = next_program_version;
            pipeline.program_status = ProgramStatus::Pending;
            pipeline.program_status_since = model_now();
            pipeline.program_error = ProgramError {
                sql_compilation: None,
                rust_compilation: None,
                system_error: None,
            };
            pipeline.program_info = None;
            pipeline.program_binary_source_checksum = None;
            pipeline.program_binary_integrity_checksum = None;
            pipeline.program_info_integrity_checksum = None;
            pipeline.platform_version = platform_version.to_string();
        }

        // Insert into state (will overwrite)
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());

        // A staged program from an older platform version is staged again on this one
        if program_version_increment
            && pipeline
                .staged_program
                .as_ref()
                .is_some_and(|staged| staged.platform_version != platform_version)
        {
            pipeline = self
                .stage_program(
                    tenant_id,
                    &pipeline.name,
                    platform_version,
                    &None,
                    &None,
                    &None,
                    &None,
                )
                .await?;
        }

        // Return the final extended pipeline descriptor
        if version_increment {
            self.new_pipeline_monitor_event(tenant_id, pipeline.id)
                .await?;
        }
        Ok(pipeline)
    }
}

/// Converts the complete extended descriptor to one with only fields relevant to monitoring.
fn convert_descriptor_to_monitoring(
    pipeline: ExtendedPipelineDescr,
) -> ExtendedPipelineDescrMonitoring {
    ExtendedPipelineDescrMonitoring {
        staged_program: pipeline
            .staged_program
            .as_ref()
            .map(|staged| staged.status()),
        id: pipeline.id,
        name: pipeline.name.clone(),
        description: pipeline.description.clone(),
        tags: pipeline.tags.clone(),
        created_at: pipeline.created_at,
        version: pipeline.version,
        platform_version: pipeline.platform_version.clone(),
        runtime_config: pipeline.runtime_config.clone(),
        program_config: pipeline.program_config.clone(),
        program_version: pipeline.program_version,
        program_status: pipeline.program_status,
        program_status_since: pipeline.program_status_since,
        deployment_error: pipeline.deployment_error.clone(),
        deployment_config: pipeline.deployment_config.clone(),
        deployment_location: pipeline.deployment_location.clone(),
        refresh_version: pipeline.refresh_version,
        storage_status: pipeline.storage_status,
        storage_status_details: pipeline.storage_status_details,
        deployment_id: pipeline.deployment_id,
        deployment_initial: pipeline.deployment_initial,
        deployment_resources_status: pipeline.deployment_resources_status,
        deployment_resources_status_since: pipeline.program_status_since,
        deployment_resources_desired_status: pipeline.deployment_resources_desired_status,
        deployment_resources_desired_status_since: pipeline
            .deployment_resources_desired_status_since,
        deployment_runtime_status: pipeline.deployment_runtime_status,
        deployment_runtime_status_details: pipeline.deployment_runtime_status_details,
        deployment_runtime_status_since: pipeline.deployment_runtime_status_since,
        deployment_runtime_desired_status: pipeline.deployment_runtime_desired_status,
        bootstrap_policy: pipeline.bootstrap_policy,
        deployment_runtime_desired_status_since: pipeline.deployment_runtime_desired_status_since,
    }
}

/// Model of the slot choice in `set_program_status`. The version guard selects the staged or the
/// active program. Returns true for the staged program, and the view with that program active.
fn program_slot(
    pipeline: &ExtendedPipelineDescr,
    program_version_guard: Version,
) -> (bool, ExtendedPipelineDescr) {
    match pipeline.staged_program.as_ref() {
        Some(staged) if staged.program_version == program_version_guard => (
            true,
            pipeline
                .with_staged_program_active()
                .expect("staged program exists"),
        ),
        _ => (false, pipeline.clone()),
    }
}

/// Writes the program fields of a view from `program_slot` back to the slot they came from.
fn merge_program_slot(
    original: ExtendedPipelineDescr,
    view: ExtendedPipelineDescr,
    staged: bool,
) -> ExtendedPipelineDescr {
    if !staged {
        return view;
    }
    let staged_program = original.staged_program.clone().map(|staged| StagedProgram {
        program_status: view.program_status,
        program_status_since: view.program_status_since,
        program_error: view.program_error.clone(),
        program_info: view.program_info.clone(),
        program_binary_source_checksum: view.program_binary_source_checksum.clone(),
        program_binary_integrity_checksum: view.program_binary_integrity_checksum.clone(),
        program_info_integrity_checksum: view.program_info_integrity_checksum.clone(),
        ..staged
    });
    ExtendedPipelineDescr {
        staged_program,
        refresh_version: view.refresh_version,
        ..original
    }
}

// Performs general validation of moving from one program status to the next.
fn validate_new_program_status(
    pipeline: &ExtendedPipelineDescr,
    staged: bool,
    program_version_guard: Version,
    new_status: ProgramStatus,
) -> Result<(), DBError> {
    // Check version guard
    if pipeline.program_version != program_version_guard {
        return Err(DBError::OutdatedProgramVersion {
            outdated_version: program_version_guard,
            latest_version: pipeline.program_version,
        });
    }

    // Check transition
    validate_program_status_transition(pipeline.program_status, new_status)?;

    // Pipeline must be stopped, except for a staged program
    if !staged && pipeline.deployment_resources_status != ResourcesStatus::Stopped {
        return Err(DBError::ProgramStatusUpdateRestrictedToStopped);
    }

    Ok(())
}

// Performs general validation of moving from one deployment resources status to the next.
fn validate_new_deployment_resources_status(
    pipeline: &ExtendedPipelineDescr,
    version_guard: Version,
    new_status: ResourcesStatus,
    remain: bool,
) -> Result<(), DBError> {
    // Version guard
    if pipeline.version != version_guard {
        return Err(DBError::OutdatedPipelineVersion {
            outdated_version: version_guard,
            latest_version: pipeline.version,
        });
    }

    // Check transition
    validate_resources_status_transition(
        pipeline.storage_status,
        pipeline.deployment_resources_status,
        new_status,
    )?;

    // Remain
    if remain && pipeline.deployment_resources_status != new_status {
        return Err(DBError::InvalidResourcesStatusRemain {
            current_status: pipeline.deployment_resources_status,
            new_status,
        });
    }
    if !remain && pipeline.deployment_resources_status == new_status {
        return Err(DBError::InvalidResourcesStatusNotRemain {
            current_status: pipeline.deployment_resources_status,
            new_status,
        });
    }

    // Check program is compiled if needed
    if !matches!(
        (pipeline.deployment_resources_status, new_status),
        (ResourcesStatus::Stopped, ResourcesStatus::Stopped)
    ) && pipeline.program_status != ProgramStatus::Success
    {
        return Err(DBError::TransitionRequiresCompiledProgram {
            current: pipeline.deployment_resources_status,
            transition_to: new_status,
        });
    }

    Ok(())
}

#[async_trait]
impl Storage for Mutex<DbModel> {
    async fn check_connection(&self) -> Result<(), DBError> {
        panic!("The connection check is not part of the proptest");
    }

    async fn get_or_create_tenant_id(
        &self,
        _new_id: Uuid,
        _tenant_name: String,
        _provider: String,
    ) -> DBResult<TenantId> {
        panic!(
            "For model-based tests, we generate the TenantID using proptest, as opposed to generating a claim that we then get or create an ID for"
        );
    }

    async fn find_tenant_id_by_name(&self, name: &str) -> DBResult<Option<TenantId>> {
        let s = self.lock().await;
        Ok(s.tenants
            .iter()
            .find(|(_, t)| t.tenant == name)
            .map(|(id, _)| *id))
    }

    async fn get_tenant(&self, selector: &str) -> DBResult<TenantInfo> {
        let s = self.lock().await;
        let matched = if let Ok(uuid) = Uuid::parse_str(selector) {
            s.tenants.get_key_value(&TenantId(uuid))
        } else {
            s.tenants.iter().find(|(_, t)| t.tenant == selector)
        };
        matched
            .map(|(id, t)| TenantInfo {
                id: *id,
                name: t.tenant.clone(),
                initial_provider: t.initial_provider.clone(),
            })
            .ok_or(DBError::UnknownTenantName {
                name: selector.to_string(),
            })
    }

    async fn get_or_create_tenant(
        &self,
        new_id: Uuid,
        name: &str,
        provider: &str,
    ) -> DBResult<(TenantInfo, bool)> {
        let mut s = self.lock().await;
        if let Some((id, t)) = s.tenants.iter().find(|(_, t)| t.tenant == name) {
            return Ok((
                TenantInfo {
                    id: *id,
                    name: t.tenant.clone(),
                    initial_provider: t.initial_provider.clone(),
                },
                false,
            ));
        }
        let id = TenantId(new_id);
        // Postgres would raise a primary-key violation here; callers mint a
        // fresh v7 id, so crash rather than diverge from it silently.
        assert!(
            !s.tenants.contains_key(&id),
            "get_or_create_tenant: id {id} already exists under another name"
        );
        s.tenants.insert(
            id,
            TenantRecord {
                id,
                tenant: name.to_string(),
                initial_provider: provider.to_string(),
            },
        );
        Ok((
            TenantInfo {
                id,
                name: name.to_string(),
                initial_provider: provider.to_string(),
            },
            true,
        ))
    }

    async fn get_tenant_name(&self, tenant_id: TenantId) -> Result<String, DBError> {
        let s = self.lock().await;
        s.tenants
            .get(&tenant_id)
            .map(|tenant| tenant.tenant.clone())
            .ok_or(DBError::UnknownTenant { tenant_id })
    }

    async fn list_api_keys(&self, tenant_id: TenantId) -> DBResult<Vec<ApiKeyDescr>> {
        let s = self.lock().await;
        Ok(s.api_keys
            .iter()
            .filter(|k| k.0.0 == tenant_id)
            .map(|k| ApiKeyDescr {
                id: k.1.0,
                name: k.0.1.clone(),
                role: k.1.2,
            })
            .collect())
    }

    async fn get_api_key(&self, tenant_id: TenantId, name: &str) -> DBResult<ApiKeyDescr> {
        let s = self.lock().await;
        s.api_keys.get(&(tenant_id, name.to_string())).map_or(
            Err(DBError::UnknownApiKey {
                name: name.to_string(),
            }),
            |k| {
                Ok(ApiKeyDescr {
                    id: k.0,
                    name: name.to_string(),
                    role: k.2,
                })
            },
        )
    }

    async fn delete_api_key(&self, tenant_id: TenantId, name: &str) -> DBResult<()> {
        let mut s = self.lock().await;
        s.api_keys
            .remove(&(tenant_id, name.to_string()))
            .map(|_| ())
            .ok_or(DBError::UnknownApiKey {
                name: name.to_string(),
            })
    }

    async fn store_api_key_hash(
        &self,
        tenant_id: TenantId,
        id: Uuid,
        name: &str,
        key: &str,
        role: MintableKeyRole,
    ) -> DBResult<()> {
        let mut s = self.lock().await;
        validate_api_key_name(name)?;
        let hash = BASE64_STANDARD.encode(digest::digest(&digest::SHA256, key.as_bytes()).as_ref());
        if s.api_keys.iter().any(|k| k.1.0 == ApiKeyId(id)) {
            return Err(DBError::unique_key_violation("api_key_pkey"));
        }
        if s.api_keys.contains_key(&(tenant_id, name.to_string())) {
            return Err(DBError::DuplicateName);
        }
        if s.api_keys.iter().any(|k| k.1.1 == hash) {
            return Err(DBError::duplicate_key());
        }
        s.api_keys.insert(
            (tenant_id, name.to_string()),
            (ApiKeyId(id), hash, role.role()),
        );
        Ok(())
    }

    async fn validate_api_key(&self, key: &str) -> DBResult<(TenantId, Role)> {
        let s = self.lock().await;
        let hash = BASE64_STANDARD.encode(digest::digest(&digest::SHA256, key.as_bytes()).as_ref());
        let record: Vec<(TenantId, Role)> = s
            .api_keys
            .iter()
            .filter(|k| k.1.1 == hash)
            .map(|k| (k.0.0, k.1.2))
            .collect();
        assert!(record.len() <= 1);
        match record.first() {
            Some(record) => Ok((record.0, record.1)),
            None => Err(DBError::InvalidApiKey),
        }
    }

    async fn list_oidc_trust(
        &self,
        tenant_id: TenantId,
    ) -> DBResult<Vec<crate::db::types::oidc_trust::OidcTrustDescr>> {
        let s = self.lock().await;
        Ok(s.oidc_trusts
            .iter()
            .filter(|((scope, _), _)| *scope == tenant_id)
            .map(|(_, descr)| descr.clone())
            .collect())
    }

    async fn get_oidc_trust(
        &self,
        tenant_id: TenantId,
        name: &str,
    ) -> DBResult<crate::db::types::oidc_trust::OidcTrustDescr> {
        let s = self.lock().await;
        s.oidc_trusts
            .get(&(tenant_id, name.to_string()))
            .cloned()
            .ok_or(DBError::UnknownOidcTrust {
                name: name.to_string(),
            })
    }

    async fn delete_oidc_trust(&self, tenant_id: TenantId, name: &str) -> DBResult<()> {
        let mut s = self.lock().await;
        s.oidc_trusts
            .remove(&(tenant_id, name.to_string()))
            .map(|_| ())
            .ok_or(DBError::UnknownOidcTrust {
                name: name.to_string(),
            })
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_oidc_trust(
        &self,
        tenant_id: TenantId,
        id: Uuid,
        name: &str,
        description: Option<&str>,
        issuer: &str,
        subject: &str,
        audience: Option<&str>,
        role: Role,
        issuer_policy: TenantIssuerPolicy,
    ) -> DBResult<()> {
        validate_oidc_trust_name(name)?;
        if issuer.is_empty() {
            return Err(DBError::EmptyOidcTrustField {
                field: "issuer".to_string(),
            });
        }
        validate_tenant_oidc_url(issuer, issuer_policy).map_err(|e| {
            DBError::InvalidOidcIssuerUrl {
                issuer: issuer.to_string(),
                reason: e.to_string(),
            }
        })?;
        if subject.is_empty() {
            return Err(DBError::EmptyOidcTrustField {
                field: "subject".to_string(),
            });
        }
        let mut s = self.lock().await;
        // Postgres checks the unique indexes (primary key and the name indexes)
        // during the insert and the foreign key only at the end of the
        // statement, so uniqueness is reported first. Both index violations map
        // to the same error, so their relative order does not matter.
        let duplicate_id = s.oidc_trusts.values().any(|d| d.id.0 == id);
        if duplicate_id || s.oidc_trusts.contains_key(&(tenant_id, name.to_string())) {
            return Err(DBError::DuplicateName);
        }
        if !s.tenants.contains_key(&tenant_id) {
            return Err(DBError::UnknownTenant { tenant_id });
        }
        s.oidc_trusts.insert(
            (tenant_id, name.to_string()),
            OidcTrustDescr {
                id: OidcTrustId(id),
                name: name.to_string(),
                description: description.map(str::to_string),
                issuer: issuer.to_string(),
                subject: subject.to_string(),
                audience: audience.map(str::to_string),
                role,
            },
        );
        Ok(())
    }

    async fn is_trusted_issuer(&self, issuer: &str) -> DBResult<bool> {
        let s = self.lock().await;
        Ok(s.oidc_trusts.values().any(|d| d.issuer == issuer))
    }

    async fn match_oidc_trust(
        &self,
        issuer: &str,
        subject: &str,
        audiences: &[String],
    ) -> DBResult<Vec<(TenantId, Role)>> {
        let s = self.lock().await;
        let mut matched: Vec<(TenantId, Role)> = Vec::new();
        for ((scope, _), descr) in s.oidc_trusts.iter() {
            if descr.issuer != issuer || !claim_matches(&descr.subject, subject) {
                continue;
            }
            if let Some(pattern) = &descr.audience
                && !audiences.iter().any(|a| claim_matches(pattern, a))
            {
                continue;
            }
            match matched.iter_mut().find(|(t, _)| t == scope) {
                Some(entry) => entry.1 = entry.1.max(descr.role),
                None => matched.push((*scope, descr.role)),
            }
        }
        matched.sort_by_key(|(t, _)| t.0);
        Ok(matched)
    }

    async fn resolve_tenant_selector(&self, selector: &str) -> DBResult<TenantId> {
        // Mirrors the production shape, where the selector semantics live in
        // one place: `resolve_tenant_selector` delegates to `get_tenant`.
        Ok(self.get_tenant(selector).await?.id)
    }

    async fn delete_tenant(&self, tenant_id: TenantId) -> DBResult<()> {
        let mut s = self.lock().await;
        if !s.tenants.contains_key(&tenant_id) {
            return Err(DBError::UnknownTenant { tenant_id });
        }
        let pipelines = s.pipelines.keys().filter(|(t, _)| *t == tenant_id).count() as i64;
        let api_keys = s.api_keys.keys().filter(|(t, _)| *t == tenant_id).count() as i64;
        let oidc_trusts = s
            .oidc_trusts
            .keys()
            .filter(|(scope, _)| *scope == tenant_id)
            .count() as i64;
        if pipelines > 0 || api_keys > 0 || oidc_trusts > 0 {
            return Err(DBError::TenantNotEmpty {
                tenant_id,
                pipelines,
                api_keys,
                oidc_trusts,
            });
        }
        s.tenants.remove(&tenant_id);
        s.memberships.retain(|(t, _), _| *t != tenant_id);
        s.pipeline_events.retain(|(t, _), _| *t != tenant_id);
        Ok(())
    }

    async fn rename_tenant(
        &self,
        tenant_id: TenantId,
        new_name: &str,
        displace_existing: bool,
    ) -> DBResult<Option<TenantInfo>> {
        let mut s = self.lock().await;
        if !s.tenants.contains_key(&tenant_id) {
            return Err(DBError::UnknownTenant { tenant_id });
        }
        let holder = s
            .tenants
            .iter()
            .find(|(id, t)| **id != tenant_id && t.tenant == new_name)
            .map(|(id, _)| *id);
        let displaced = match holder {
            Some(_) if !displace_existing => return Err(DBError::DuplicateName),
            Some(id) => {
                let holder = s.tenants.get_mut(&id).unwrap();
                holder.tenant = format!("{} ({})", holder.tenant, id);
                Some(TenantInfo {
                    id,
                    name: holder.tenant.clone(),
                    initial_provider: holder.initial_provider.clone(),
                })
            }
            None => None,
        };
        s.tenants.get_mut(&tenant_id).unwrap().tenant = new_name.to_string();
        Ok(displaced)
    }

    async fn list_tenants(&self) -> DBResult<Vec<TenantInfo>> {
        let s = self.lock().await;
        Ok(s.tenants
            .iter()
            .map(|(id, t)| TenantInfo {
                id: *id,
                name: t.tenant.clone(),
                initial_provider: t.initial_provider.clone(),
            })
            .collect())
    }

    /// `resolve_login` is left out of the model: it resolves a tenant by
    /// `(name, provider)` and creates it when absent, whereas the model takes
    /// tenant ids straight from proptest and so does not model tenant creation
    /// by name (see `get_or_create_tenant_id`). It is covered instead by the
    /// targeted tests `rbac_login_resolution_and_membership`,
    /// `rbac_first_user_role_configurable` and
    /// `preprovision_member_survives_first_login`.
    #[allow(clippy::too_many_arguments)]
    async fn resolve_login(
        &self,
        _new_tenant_id: Uuid,
        _new_user_id: Uuid,
        _tenant_name: String,
        _provider: String,
        _subject: String,
        _email: Option<String>,
        default_role: Role,
        _first_user_role: Role,
        _origin: MembershipOrigin,
    ) -> DBResult<(TenantId, UserId, Role)> {
        Ok((TenantId(Uuid::nil()), UserId(Uuid::nil()), default_role))
    }

    async fn get_or_create_user(
        &self,
        new_id: Uuid,
        provider: &str,
        subject: &str,
        email: Option<&str>,
    ) -> DBResult<UserId> {
        let mut s = self.lock().await;
        let key = (provider.to_string(), subject.to_string());
        match s.users.get_mut(&key) {
            Some(user) => {
                // COALESCE: a token without an email leaves the stored one be,
                // and an address the provider vouched for outranks this one.
                if let Some(email) = email
                    && !user.profile.email_verified
                {
                    user.profile.email = Some(email.to_string());
                }
                Ok(user.id)
            }
            None => {
                let id = UserId(new_id);
                s.users.insert(
                    key,
                    UserRecord {
                        id,
                        profile: UserProfile {
                            email: email.map(str::to_string),
                            ..UserProfile::default()
                        },
                        refreshed_at: None,
                        refreshed_auth_time: None,
                    },
                );
                Ok(id)
            }
        }
    }

    async fn claim_profile_refresh(
        &self,
        new_id: Uuid,
        provider: &str,
        subject: &str,
        auth_time: Option<i64>,
        ttl_seconds: i64,
    ) -> DBResult<bool> {
        let mut s = self.lock().await;
        let now = model_now();
        let key = (provider.to_string(), subject.to_string());
        let Some(user) = s.users.get_mut(&key) else {
            s.users.insert(
                key,
                UserRecord {
                    id: UserId(new_id),
                    profile: UserProfile::default(),
                    refreshed_at: Some(now),
                    refreshed_auth_time: auth_time,
                },
            );
            return Ok(true);
        };
        let aged_out = user
            .refreshed_at
            .is_none_or(|at| now - at > SignedDuration::from_secs(ttl_seconds));
        let reauthenticated = match (auth_time, user.refreshed_auth_time) {
            (Some(now), Some(then)) => now > then,
            (Some(_), None) => true,
            (None, _) => false,
        };
        if !aged_out && !reauthenticated {
            return Ok(false);
        }
        user.refreshed_at = Some(now);
        user.refreshed_auth_time = auth_time;
        Ok(true)
    }

    async fn store_user_profile(
        &self,
        provider: &str,
        subject: &str,
        profile: &UserProfile,
    ) -> DBResult<()> {
        let mut s = self.lock().await;
        let Some(user) = s
            .users
            .get_mut(&(provider.to_string(), subject.to_string()))
        else {
            return Ok(());
        };
        // An absent field leaves the stored one be, and the verdict travels
        // with the address it is about.
        if profile.email.is_some() {
            user.profile.email = profile.email.clone();
            user.profile.email_verified = profile.email_verified;
        }
        if profile.display_name.is_some() {
            user.profile.display_name = profile.display_name.clone();
        }
        Ok(())
    }

    async fn list_tenant_members(&self, tenant_id: TenantId) -> DBResult<Vec<TenantMember>> {
        let s = self.lock().await;
        let mut members: Vec<TenantMember> = s
            .memberships
            .iter()
            .filter(|((t, _), _)| *t == tenant_id)
            .filter_map(|((_, user_id), (role, origin, _))| {
                s.users.iter().find(|(_, user)| user.id == *user_id).map(
                    |((provider, subject), user)| TenantMember {
                        user_id: user.id,
                        provider: provider.clone(),
                        subject: subject.clone(),
                        email: user.profile.email.clone(),
                        email_verified: user.profile.email_verified,
                        display_name: user.profile.display_name.clone(),
                        role: *role,
                        origin: Some(*origin),
                    },
                )
            })
            .collect();
        // ORDER BY u.email, u.subject, u.provider. Postgres sorts NULLs last
        // ascending, whereas `Option::None` sorts first in Rust, so lead the
        // key with `email.is_none()` to match.
        members.sort_by(|a, b| {
            (a.email.is_none(), &a.email, &a.subject, &a.provider).cmp(&(
                b.email.is_none(),
                &b.email,
                &b.subject,
                &b.provider,
            ))
        });
        Ok(members)
    }

    async fn enroll_in_existing_tenants(
        &self,
        new_user_id: Uuid,
        provider: &str,
        subject: &str,
        email: Option<&str>,
        names: &[String],
        role: Role,
        origin: MembershipOrigin,
    ) -> DBResult<()> {
        let user_id = self
            .get_or_create_user(new_user_id, provider, subject, email)
            .await?;
        let mut s = self.lock().await;
        for name in names {
            let Some(tenant_id) = s
                .tenants
                .iter()
                .find(|(_, t)| t.tenant == *name)
                .map(|(id, _)| *id)
            else {
                continue;
            };
            // Enroll only where no membership exists; never touch a role.
            s.memberships
                .entry((tenant_id, user_id))
                .or_insert((role, origin, model_now()));
        }
        Ok(())
    }

    async fn list_user_memberships(
        &self,
        provider: &str,
        subject: &str,
    ) -> DBResult<(Vec<UserMembership>, Option<Timestamp>)> {
        let s = self.lock().await;
        let Some(user) = s.users.get(&(provider.to_string(), subject.to_string())) else {
            return Ok((vec![], None));
        };
        // The model has no memberships from before V36, so the creation time
        // is the time of the first membership.
        let created_at = s
            .memberships
            .iter()
            .filter(|((_, u), _)| *u == user.id)
            .map(|(_, (_, _, created_at))| *created_at)
            .min();
        let mut memberships: Vec<UserMembership> = s
            .memberships
            .iter()
            .filter(|((_, u), _)| *u == user.id)
            .filter_map(|((t, _), (role, _, _))| {
                s.tenants.get(t).map(|rec| UserMembership {
                    tenant_id: *t,
                    name: rec.tenant.clone(),
                    role: *role,
                })
            })
            .collect();
        memberships.sort_by(|a, b| a.name.cmp(&b.name));
        Ok((memberships, created_at))
    }

    async fn upsert_member_role(
        &self,
        tenant_id: TenantId,
        user_id: UserId,
        role: Role,
        origin: MembershipOrigin,
    ) -> DBResult<()> {
        let mut s = self.lock().await;
        if !s.tenants.contains_key(&tenant_id) {
            return Err(DBError::UnknownTenant { tenant_id });
        }
        if !s.users.values().any(|user| user.id == user_id) {
            return Err(DBError::UnknownUser {
                user_id: user_id.to_string(),
            });
        }
        // A conflict updates the role and keeps the recorded origin, as the
        // SQL upsert does.
        s.memberships
            .entry((tenant_id, user_id))
            .and_modify(|(r, _, _)| *r = role)
            .or_insert((role, origin, model_now()));
        Ok(())
    }

    async fn remove_member(&self, tenant_id: TenantId, user_id: UserId) -> DBResult<()> {
        let mut s = self.lock().await;
        s.memberships
            .remove(&(tenant_id, user_id))
            .map(|_| ())
            .ok_or(DBError::UnknownUser {
                user_id: user_id.to_string(),
            })
    }

    async fn preprovision_member(
        &self,
        new_user_id: Uuid,
        tenant_id: TenantId,
        provider: &str,
        subject: &str,
        email: Option<&str>,
        role: Role,
    ) -> DBResult<UserId> {
        let user_id = self
            .get_or_create_user(new_user_id, provider, subject, email)
            .await?;
        self.upsert_member_role(tenant_id, user_id, role, MembershipOrigin::Api)
            .await?;
        Ok(user_id)
    }

    async fn list_pipelines_without_large_program_fields(
        &self,
        tenant_id: TenantId,
    ) -> Result<Vec<ExtendedPipelineDescr>, DBError> {
        Ok(self
            .model_pipelines(tenant_id)
            .await
            .into_iter()
            .map(without_large_program_fields)
            .collect())
    }

    async fn list_pipelines_for_monitoring(
        &self,
        tenant_id: TenantId,
    ) -> Result<Vec<ExtendedPipelineDescrMonitoring>, DBError> {
        Ok(self
            .model_pipelines(tenant_id)
            .await
            .into_iter()
            .map(convert_descriptor_to_monitoring)
            .collect())
    }

    async fn get_pipeline(
        &self,
        tenant_id: TenantId,
        name: &str,
    ) -> Result<ExtendedPipelineDescr, DBError> {
        self.lock()
            .await
            .pipelines
            .iter()
            .filter(|((tid, _), _)| *tid == tenant_id)
            .map(|(_, pipeline)| pipeline.clone())
            .find(|pipeline| pipeline.name == name)
            .ok_or(DBError::UnknownPipelineName {
                pipeline_name: name.to_string(),
            })
    }

    async fn get_pipeline_without_large_program_fields(
        &self,
        tenant_id: TenantId,
        name: &str,
    ) -> Result<ExtendedPipelineDescr, DBError> {
        self.get_pipeline(tenant_id, name)
            .await
            .map(without_large_program_fields)
    }

    async fn get_pipeline_for_monitoring(
        &self,
        tenant_id: TenantId,
        name: &str,
    ) -> Result<ExtendedPipelineDescrMonitoring, DBError> {
        self.get_pipeline(tenant_id, name)
            .await
            .map(convert_descriptor_to_monitoring)
    }

    async fn get_pipeline_by_id(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
    ) -> Result<ExtendedPipelineDescr, DBError> {
        self.lock()
            .await
            .pipelines
            .get(&(tenant_id, pipeline_id))
            .cloned()
            .ok_or(DBError::UnknownPipeline { pipeline_id })
    }

    async fn get_pipeline_by_id_for_monitoring(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
    ) -> Result<ExtendedPipelineDescrMonitoring, DBError> {
        self.get_pipeline_by_id(tenant_id, pipeline_id)
            .await
            .map(convert_descriptor_to_monitoring)
    }

    async fn get_pipeline_by_id_for_runner(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        platform_version: &str,
        provision_called: bool,
    ) -> Result<ExtendedPipelineDescrRunner, DBError> {
        let pipeline = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        // Mirror the implementation: a pipeline compiled for a different platform version may
        // still be runnable, and `is_supported_runtime` is the one place that decides. Exact
        // string equality here made the model report Monitoring where the implementation
        // reported Complete, for any request naming a different platform version.
        let is_ready_compiled = pipeline.program_status == ProgramStatus::Success
            && crate::is_supported_runtime(platform_version, &pipeline.platform_version);
        match (
            pipeline.deployment_resources_status,
            pipeline.deployment_resources_desired_status,
            is_ready_compiled,
            provision_called,
        ) {
            (ResourcesStatus::Stopped, ResourcesDesiredStatus::Provisioned, true, _) => Ok(
                ExtendedPipelineDescrRunner::Complete(without_large_program_fields(pipeline)),
            ),
            (ResourcesStatus::Provisioning, ResourcesDesiredStatus::Provisioned, _, false) => {
                Ok(ExtendedPipelineDescrRunner::Complete(pipeline))
            }
            _ => Ok(ExtendedPipelineDescrRunner::Monitoring(
                convert_descriptor_to_monitoring(pipeline),
            )),
        }
    }

    async fn new_pipeline(
        &self,
        tenant_id: TenantId,
        new_id: Uuid,
        platform_version: &str,
        pipeline: PipelineDescr,
    ) -> Result<ExtendedPipelineDescr, DBError> {
        let mut state = self.lock().await;

        validate_pipeline_name(&pipeline.name)?;
        pipeline.client_metadata().validate()?;
        validate_runtime_config(&pipeline.runtime_config, false).map_err(|e| {
            DBError::InvalidRuntimeConfig {
                value: pipeline.runtime_config.clone(),
                error: e,
            }
        })?;
        validate_program_config(&pipeline.program_config, false).map_err(|e| {
            DBError::InvalidProgramConfig {
                value: pipeline.program_config.clone(),
                error: e,
            }
        })?;

        // Constraint: UUID is unique
        if state.pipelines.keys().any(|(_, pid)| pid.0 == new_id) {
            return Err(DBError::unique_key_violation("pipeline_pkey"));
        }

        // Constraint: name is unique
        if state
            .pipelines
            .iter()
            .filter(|((tid, _), _)| *tid == tenant_id)
            .map(|(_, p)| p)
            .any(|p| p.name == pipeline.name)
        {
            return Err(DBError::DuplicateName);
        }

        // Create extended descriptor
        let pipeline_id = PipelineId(new_id);
        let now = model_now();
        let extended_pipeline = ExtendedPipelineDescr {
            max_program_version: Version(0),
            staged_program: None,
            id: pipeline_id,
            name: pipeline.name,
            description: pipeline.description,
            tags: pipeline.tags,
            created_at: now,
            version: Version(1),
            platform_version: platform_version.to_string(),
            runtime_config: pipeline.runtime_config,
            program_code: pipeline.program_code,
            udf_rust: pipeline.udf_rust,
            udf_toml: pipeline.udf_toml,
            program_config: pipeline.program_config,
            program_version: Version(1),
            program_status: ProgramStatus::Pending,
            program_status_since: now,
            program_error: ProgramError {
                sql_compilation: None,
                rust_compilation: None,
                system_error: None,
            },
            program_info: None,
            program_binary_source_checksum: None,
            program_binary_integrity_checksum: None,
            program_info_integrity_checksum: None,
            deployment_error: None,
            deployment_config: None,
            deployment_location: None,
            refresh_version: Version(1),
            storage_status: StorageStatus::Cleared,
            storage_status_details: None,
            deployment_id: None,
            deployment_initial: None,
            deployment_resources_status: ResourcesStatus::Stopped,
            deployment_resources_status_details: None,
            deployment_resources_status_since: now,
            deployment_resources_desired_status: ResourcesDesiredStatus::Stopped,
            deployment_resources_desired_status_since: now,
            deployment_runtime_status: None,
            deployment_runtime_status_details: None,
            deployment_runtime_status_since: None,
            deployment_runtime_desired_status: None,
            deployment_runtime_desired_status_since: None,
            bootstrap_policy: None,
        };

        // Insert into state
        state
            .pipelines
            .insert((tenant_id, pipeline_id), extended_pipeline.clone());
        state
            .pipeline_events
            .insert((tenant_id, pipeline_id), vec![]);

        // Return the extended pipeline descriptor
        drop(state);
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(extended_pipeline)
    }

    async fn new_or_update_pipeline(
        &self,
        tenant_id: TenantId,
        new_id: Uuid,
        original_name: &str,
        platform_version: &str,
        bump_platform_version: bool,
        pipeline: PipelineDescr,
        deployment_config: Option<&serde_json::Value>,
    ) -> Result<(bool, ExtendedPipelineDescr), DBError> {
        match self.get_pipeline(tenant_id, original_name).await {
            Ok(current) => Ok((false, {
                if let Some(given) = deployment_config {
                    check_unchanged_deployment_config(current.deployment_config.as_ref(), given)?;
                }
                // POST/PUT replaces client metadata wholesale, expressed as a
                // patch that sets every field, rather than patching it on top
                // of the existing value.
                let client_metadata = pipeline.client_metadata().as_full_patch();
                self.validate_and_apply_pipeline_update(
                    false,
                    tenant_id,
                    original_name,
                    &Some(pipeline.name),
                    &client_metadata,
                    platform_version,
                    bump_platform_version,
                    &Some(pipeline.runtime_config),
                    &Some(pipeline.program_code),
                    &Some(pipeline.udf_rust),
                    &Some(pipeline.udf_toml),
                    &Some(pipeline.program_config),
                )
                .await?
            })),
            Err(e) => match e {
                DBError::UnknownPipelineName { .. } => {
                    if let Some(given) = deployment_config {
                        check_unchanged_deployment_config(None, given)?;
                    }
                    if original_name != pipeline.name {
                        return Err(DBError::CannotRenameNonExistingPipeline);
                    }
                    Ok((
                        true,
                        self.new_pipeline(tenant_id, new_id, platform_version, pipeline)
                            .await?,
                    ))
                }
                _ => Err(e),
            },
        }
    }

    async fn update_pipeline(
        &self,
        tenant_id: TenantId,
        original_name: &str,
        name: &Option<String>,
        client_metadata: &PatchClientMetadata,
        platform_version: &str,
        bump_platform_version: bool,
        runtime_config: &Option<serde_json::Value>,
        program_code: &Option<String>,
        udf_rust: &Option<String>,
        udf_toml: &Option<String>,
        program_config: &Option<serde_json::Value>,
    ) -> Result<ExtendedPipelineDescr, DBError> {
        self.validate_and_apply_pipeline_update(
            false,
            tenant_id,
            original_name,
            name,
            client_metadata,
            platform_version,
            bump_platform_version,
            runtime_config,
            program_code,
            udf_rust,
            udf_toml,
            program_config,
        )
        .await
    }

    async fn testing_force_update_platform_version(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
        new_platform_version: &str,
    ) -> Result<(), DBError> {
        let mut pipeline = self.get_pipeline(tenant_id, pipeline_name).await?;
        pipeline.platform_version = new_platform_version.to_string();
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        Ok(())
    }

    async fn patch_pipeline_deployment(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
        patch: &DynamicConfig,
    ) -> Result<ExtendedPipelineDescr, DBError> {
        let mut pipeline = self.get_pipeline(tenant_id, pipeline_name).await?;
        let patched = patch_deployment_config(running_deployment_config(&pipeline)?, patch)?;
        pipeline.deployment_config = Some(patched);
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        Ok(pipeline)
    }

    async fn stage_program(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
        platform_version: &str,
        program_code: &Option<String>,
        udf_rust: &Option<String>,
        udf_toml: &Option<String>,
        program_config: &Option<serde_json::Value>,
    ) -> Result<ExtendedPipelineDescr, DBError> {
        if let Some(program_config) = program_config {
            validate_program_config(program_config, false).map_err(|e| {
                DBError::InvalidProgramConfig {
                    value: program_config.clone(),
                    error: e,
                }
            })?;
        }
        let mut pipeline = self.get_pipeline(tenant_id, pipeline_name).await?;
        let base = pipeline
            .with_staged_program_active()
            .unwrap_or_else(|| pipeline.clone());
        let code = program_code.clone().unwrap_or(base.program_code);
        let udf_rust = udf_rust.clone().unwrap_or(base.udf_rust);
        let udf_toml = udf_toml.clone().unwrap_or(base.udf_toml);
        let config = program_config.clone().unwrap_or(base.program_config);
        let same = |p_code: &str, p_rust: &str, p_toml: &str, p_config: &serde_json::Value| {
            code == p_code && udf_rust == p_rust && udf_toml == p_toml && config == *p_config
        };
        if same(
            &pipeline.program_code,
            &pipeline.udf_rust,
            &pipeline.udf_toml,
            &pipeline.program_config,
        ) && pipeline.platform_version == platform_version
        {
            if pipeline.staged_program.is_some() {
                return self.discard_staged_program(tenant_id, pipeline_name).await;
            }
            return Ok(pipeline);
        }
        if let Some(staged) = &pipeline.staged_program
            && same(
                &staged.program_code,
                &staged.udf_rust,
                &staged.udf_toml,
                &staged.program_config,
            )
            && staged.platform_version == platform_version
        {
            return Ok(pipeline);
        }
        pipeline.max_program_version = pipeline.next_program_version();
        pipeline.staged_program = Some(StagedProgram {
            program_code: code,
            udf_rust,
            udf_toml,
            program_config: config,
            platform_version: platform_version.to_string(),
            program_version: pipeline.max_program_version,
            program_status: ProgramStatus::Pending,
            program_status_since: model_now(),
            program_error: ProgramError {
                sql_compilation: None,
                rust_compilation: None,
                system_error: None,
            },
            program_info: None,
            program_binary_source_checksum: None,
            program_binary_integrity_checksum: None,
            program_info_integrity_checksum: None,
        });
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        Ok(pipeline)
    }

    async fn discard_staged_program(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<ExtendedPipelineDescr, DBError> {
        let mut pipeline = self.get_pipeline(tenant_id, pipeline_name).await?;
        if pipeline.staged_program.take().is_none() {
            return Err(DBError::StagedProgramNotFound);
        }
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        Ok(pipeline)
    }

    async fn delete_pipeline(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<PipelineId, DBError> {
        // Validate
        let pipeline = self.get_pipeline(tenant_id, pipeline_name).await?;
        if pipeline.deployment_resources_status != ResourcesStatus::Stopped
            || pipeline.deployment_resources_desired_status != ResourcesDesiredStatus::Stopped
        {
            return Err(DBError::DeleteRestrictedToFullyStopped);
        }
        if pipeline.storage_status != StorageStatus::Cleared {
            return Err(DBError::DeleteRestrictedToClearedStorage);
        }

        // Apply changes: delete
        self.lock()
            .await
            .pipelines
            .remove(&(tenant_id, pipeline.id));
        self.lock()
            .await
            .pipeline_events
            .remove(&(tenant_id, pipeline.id));
        Ok(pipeline.id)
    }

    async fn transit_program_status_to_pending(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
    ) -> Result<(), DBError> {
        // Validate
        let original = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let (staged, mut pipeline) = program_slot(&original, program_version_guard);
        let new_status = ProgramStatus::Pending;
        validate_new_program_status(&pipeline, staged, program_version_guard, new_status)?;

        // Apply changes: update
        pipeline.program_status = new_status;
        pipeline.program_status_since = model_now();
        pipeline.program_error = ProgramError {
            sql_compilation: None,
            rust_compilation: None,
            system_error: None,
        };
        pipeline.program_info = None;
        pipeline.program_binary_source_checksum = None;
        pipeline.program_binary_integrity_checksum = None;
        pipeline.program_info_integrity_checksum = None;
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        let pipeline = merge_program_slot(original, pipeline, staged);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn transit_program_status_to_compiling_sql(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
    ) -> Result<(), DBError> {
        // Validate
        let original = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let (staged, mut pipeline) = program_slot(&original, program_version_guard);
        let new_status = ProgramStatus::CompilingSql;
        validate_new_program_status(&pipeline, staged, program_version_guard, new_status)?;

        // Apply changes: update
        pipeline.program_status = new_status;
        pipeline.program_status_since = model_now();
        // Only a Success program has a delivered-artifact checksum.
        pipeline.program_info_integrity_checksum = None;
        let pipeline = merge_program_slot(original, pipeline, staged);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn transit_program_status_to_sql_compiled(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
        sql_compilation: &SqlCompilationInfo,
        program_info: &serde_json::Value,
    ) -> Result<(), DBError> {
        // Validate
        let original = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let (staged, mut pipeline) = program_slot(&original, program_version_guard);
        let new_status = ProgramStatus::SqlCompiled;
        validate_new_program_status(&pipeline, staged, program_version_guard, new_status)?;
        validate_program_info(program_info).map_err(|e| DBError::InvalidProgramInfo {
            value: program_info.clone(),
            error: e,
        })?;

        // Apply changes: update
        pipeline.program_status = new_status;
        pipeline.program_status_since = model_now();
        pipeline.program_error = ProgramError {
            sql_compilation: Some(sql_compilation.clone()),
            rust_compilation: None,
            system_error: None,
        };
        pipeline.program_info = Some(program_info.clone());
        pipeline.program_info_integrity_checksum = None;
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        let pipeline = merge_program_slot(original, pipeline, staged);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn transit_program_status_to_compiling_rust(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
    ) -> Result<(), DBError> {
        // Validate
        let original = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let (staged, mut pipeline) = program_slot(&original, program_version_guard);
        let new_status = ProgramStatus::CompilingRust;
        validate_new_program_status(&pipeline, staged, program_version_guard, new_status)?;

        // Apply changes: update
        pipeline.program_status = new_status;
        pipeline.program_status_since = model_now();
        // Only a Success program has a delivered-artifact checksum.
        pipeline.program_info_integrity_checksum = None;
        let pipeline = merge_program_slot(original, pipeline, staged);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn transit_program_status_to_success(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
        rust_compilation: &RustCompilationInfo,
        program_binary_source_checksum: &str,
        program_binary_integrity_checksum: &str,
        program_info_integrity_checksum: &str,
    ) -> Result<(), DBError> {
        // Validate
        let original = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let (staged, mut pipeline) = program_slot(&original, program_version_guard);
        let new_status = ProgramStatus::Success;
        validate_new_program_status(&pipeline, staged, program_version_guard, new_status)?;

        // Apply changes: update
        pipeline.program_status = new_status;
        pipeline.program_status_since = model_now();
        pipeline.program_error = ProgramError {
            sql_compilation: pipeline.program_error.sql_compilation,
            rust_compilation: Some(rust_compilation.clone()),
            system_error: None,
        };
        pipeline.program_binary_source_checksum = Some(program_binary_source_checksum.to_string());
        pipeline.program_binary_integrity_checksum =
            Some(program_binary_integrity_checksum.to_string());
        pipeline.program_info_integrity_checksum =
            Some(program_info_integrity_checksum.to_string());
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        let pipeline = merge_program_slot(original, pipeline, staged);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn transit_program_status_to_success_no_binary(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
        sql_compilation: &SqlCompilationInfo,
        program_info: &serde_json::Value,
        program_info_integrity_checksum: &str,
    ) -> Result<(), DBError> {
        // Validate
        let original = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let (staged, mut pipeline) = program_slot(&original, program_version_guard);
        let new_status = ProgramStatus::Success;
        validate_new_program_status(&pipeline, staged, program_version_guard, new_status)?;
        validate_program_info(program_info).map_err(|e| DBError::InvalidProgramInfo {
            value: program_info.clone(),
            error: e,
        })?;

        // A Gen-2 program without Rust UDFs completes at the SQL stage: it carries its SQL log
        // and program info (CompilingSql stored neither), delivers no binary, and stores no
        // Rust log.
        pipeline.program_status = new_status;
        pipeline.program_status_since = model_now();
        pipeline.program_error = ProgramError {
            sql_compilation: Some(sql_compilation.clone()),
            rust_compilation: None,
            system_error: None,
        };
        pipeline.program_info = Some(program_info.clone());
        pipeline.program_binary_source_checksum = None;
        pipeline.program_binary_integrity_checksum = None;
        pipeline.program_info_integrity_checksum =
            Some(program_info_integrity_checksum.to_string());
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        let pipeline = merge_program_slot(original, pipeline, staged);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn transit_program_status_to_sql_error(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
        sql_compilation: &SqlCompilationInfo,
    ) -> Result<(), DBError> {
        // Validate
        let original = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let (staged, mut pipeline) = program_slot(&original, program_version_guard);
        let new_status = ProgramStatus::SqlError;
        validate_new_program_status(&pipeline, staged, program_version_guard, new_status)?;

        // Apply changes: update
        pipeline.program_status = new_status;
        pipeline.program_status_since = model_now();
        pipeline.program_error = ProgramError {
            sql_compilation: Some(sql_compilation.clone()),
            rust_compilation: None,
            system_error: None,
        };
        pipeline.program_info_integrity_checksum = None;
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        let pipeline = merge_program_slot(original, pipeline, staged);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn transit_program_status_to_rust_error(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
        rust_compilation: &RustCompilationInfo,
    ) -> Result<(), DBError> {
        // Validate
        let original = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let (staged, mut pipeline) = program_slot(&original, program_version_guard);
        let new_status = ProgramStatus::RustError;
        validate_new_program_status(&pipeline, staged, program_version_guard, new_status)?;

        // Apply changes: update
        pipeline.program_status = new_status;
        pipeline.program_status_since = model_now();
        pipeline.program_error = ProgramError {
            sql_compilation: pipeline.program_error.sql_compilation,
            rust_compilation: Some(rust_compilation.clone()),
            system_error: None,
        };
        pipeline.program_info_integrity_checksum = None;
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        let pipeline = merge_program_slot(original, pipeline, staged);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn transit_program_status_to_system_error(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
        system_error: &str,
    ) -> Result<(), DBError> {
        // Validate
        let original = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let (staged, mut pipeline) = program_slot(&original, program_version_guard);
        let new_status = ProgramStatus::SystemError;
        validate_new_program_status(&pipeline, staged, program_version_guard, new_status)?;

        // Apply changes: update
        pipeline.program_status = new_status;
        pipeline.program_status_since = model_now();
        pipeline.program_error = ProgramError {
            sql_compilation: pipeline.program_error.sql_compilation,
            rust_compilation: pipeline.program_error.rust_compilation,
            system_error: Some(system_error.to_string()),
        };
        pipeline.program_info_integrity_checksum = None;
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        let pipeline = merge_program_slot(original, pipeline, staged);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn apply_staged_program_and_start(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
        staged_program_version: Version,
        initial: RuntimeDesiredStatus,
        bootstrap_config: BootstrapConfig,
        dismiss_error: bool,
    ) -> Result<PipelineId, DBError> {
        let pipeline = self.get_pipeline(tenant_id, pipeline_name).await?;
        let Some(staged) = &pipeline.staged_program else {
            if pipeline.program_version == staged_program_version {
                return self
                    .set_deployment_resources_desired_status_provisioned(
                        tenant_id,
                        pipeline_name,
                        initial,
                        bootstrap_config,
                        dismiss_error,
                    )
                    .await;
            }
            return Err(DBError::StagedProgramNotFound);
        };
        if staged.program_version != staged_program_version {
            return Err(DBError::StagedProgramVersionMismatch {
                requested_version: staged_program_version,
                staged_version: staged.program_version,
            });
        }
        if staged.program_status != ProgramStatus::Success {
            return Err(DBError::StagedProgramNotReady {
                program_status: staged.program_status,
            });
        }
        if pipeline.deployment_resources_status != ResourcesStatus::Stopped
            || pipeline.deployment_resources_desired_status != ResourcesDesiredStatus::Stopped
        {
            return Err(DBError::StagedProgramApplyRestrictedToStopped);
        }

        // One transaction: a failed start keeps the staged program
        let key = (tenant_id, pipeline.id);
        let events_before = self.lock().await.pipeline_events.get(&key).cloned();
        let mut applied = pipeline
            .with_staged_program_active()
            .expect("staged program exists");
        applied.staged_program = None;
        applied.version = Version(applied.version.0 + 1);
        applied.refresh_version = Version(applied.refresh_version.0 + 1);
        self.lock().await.pipelines.insert(key, applied);
        self.new_pipeline_monitor_event(tenant_id, pipeline.id)
            .await?;
        let result = self
            .set_deployment_resources_desired_status_provisioned(
                tenant_id,
                pipeline_name,
                initial,
                bootstrap_config,
                dismiss_error,
            )
            .await;
        if result.is_err() {
            let mut model = self.lock().await;
            model.pipelines.insert(key, pipeline);
            if let Some(events) = events_before {
                model.pipeline_events.insert(key, events);
            }
        }
        result
    }

    async fn set_deployment_resources_desired_status_provisioned(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
        initial: RuntimeDesiredStatus,
        bootstrap_config: BootstrapConfig,
        dismiss_error: bool,
    ) -> Result<PipelineId, DBError> {
        // Validate
        let mut pipeline = self.get_pipeline(tenant_id, pipeline_name).await?;
        let new_deployment_error = if dismiss_error {
            None
        } else {
            pipeline.deployment_error.clone()
        };
        let new_resources_desired_status = ResourcesDesiredStatus::Provisioned;
        validate_resources_desired_status_transition(
            pipeline.storage_status,
            pipeline.deployment_resources_status,
            pipeline.deployment_resources_desired_status,
            pipeline.program_status,
            new_deployment_error.clone(),
            new_resources_desired_status,
        )?;
        if pipeline.deployment_initial.is_some_and(|v| v != initial) {
            return Err(DBError::InitialImmutableUnlessStopped);
        }
        if pipeline
            .bootstrap_policy
            .is_some_and(|v| v != bootstrap_config)
        {
            return Err(DBError::BootstrapPolicyImmutableUnlessStopped);
        }
        let is_file_backend = pipeline
            .runtime_config
            .get("storage")
            .and_then(|v| v.get("backend"))
            .and_then(|v| v.get("name"))
            .map(|v| v.as_str() == Some("file"))
            .unwrap_or(false);
        let is_sync_configured = pipeline
            .runtime_config
            .get("storage")
            .and_then(|v| v.get("backend"))
            .and_then(|v| v.get("config"))
            .and_then(|v| v.get("sync"))
            .map(|v| !v.is_null())
            .unwrap_or(false);
        if initial == RuntimeDesiredStatus::Standby && (!is_file_backend || !is_sync_configured) {
            return Err(DBError::InitialStandbyNotAllowed);
        }

        // Apply changes: update
        pipeline.deployment_initial = Some(initial);
        pipeline.bootstrap_policy = Some(bootstrap_config);
        pipeline.deployment_resources_desired_status = new_resources_desired_status;
        pipeline.deployment_resources_desired_status_since = model_now();
        pipeline.deployment_error = new_deployment_error;
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline.id)
            .await?;
        Ok(pipeline.id)
    }

    async fn set_deployment_resources_desired_status_stopped_if_not_provisioned(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<(bool, PipelineId), DBError> {
        // Validate
        let mut pipeline = self.get_pipeline(tenant_id, pipeline_name).await?;
        if pipeline.deployment_resources_status != ResourcesStatus::Provisioned {
            let new_resources_desired_status = ResourcesDesiredStatus::Stopped;
            validate_resources_desired_status_transition(
                pipeline.storage_status,
                pipeline.deployment_resources_status,
                pipeline.deployment_resources_desired_status,
                pipeline.program_status,
                pipeline.deployment_error.clone(),
                new_resources_desired_status,
            )?;

            // Apply changes: update
            if pipeline.deployment_resources_status == ResourcesStatus::Stopped {
                pipeline.deployment_initial = None;
                pipeline.bootstrap_policy = None;
            } else {
                // Retain: pipeline.deployment_initial
                // Retain: pipeline.bootstrap_policy
            }
            pipeline.deployment_resources_desired_status = new_resources_desired_status;
            pipeline.deployment_resources_desired_status_since = model_now();
            self.lock()
                .await
                .pipelines
                .insert((tenant_id, pipeline.id), pipeline.clone());
            self.new_pipeline_monitor_event(tenant_id, pipeline.id)
                .await?;
            Ok((true, pipeline.id))
        } else {
            Ok((false, pipeline.id))
        }
    }

    async fn set_deployment_resources_desired_status_stopped(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<PipelineId, DBError> {
        // Validate
        let mut pipeline = self.get_pipeline(tenant_id, pipeline_name).await?;
        let new_resources_desired_status = ResourcesDesiredStatus::Stopped;
        validate_resources_desired_status_transition(
            pipeline.storage_status,
            pipeline.deployment_resources_status,
            pipeline.deployment_resources_desired_status,
            pipeline.program_status,
            pipeline.deployment_error.clone(),
            new_resources_desired_status,
        )?;

        // Apply changes: update
        if pipeline.deployment_resources_status == ResourcesStatus::Stopped {
            pipeline.deployment_initial = None;
            pipeline.bootstrap_policy = None;
        } else {
            // Retain: pipeline.deployment_initial
            // Retain: pipeline.bootstrap_policy
        }
        pipeline.deployment_resources_desired_status = new_resources_desired_status;
        pipeline.deployment_resources_desired_status_since = model_now();
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline.id)
            .await?;
        Ok(pipeline.id)
    }

    async fn transit_deployment_resources_status_to_provisioning(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_id: Uuid,
        deployment_config: serde_json::Value,
    ) -> Result<(), DBError> {
        // Validate
        let mut pipeline = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        if pipeline.deployment_resources_status == ResourcesStatus::Stopped
            && pipeline.deployment_resources_desired_status == ResourcesDesiredStatus::Stopped
        {
            return Err(DBError::UnnecessaryResourcesStatusTransition {
                current_status: pipeline.deployment_resources_status,
                new_status: ResourcesStatus::Provisioning,
                current_desired_status: pipeline.deployment_resources_desired_status,
            });
        }
        validate_storage_status_transition(
            pipeline.deployment_resources_status,
            pipeline.deployment_resources_desired_status,
            pipeline.storage_status,
            StorageStatus::InUse,
        )?;
        let new_resources_status = ResourcesStatus::Provisioning;
        validate_new_deployment_resources_status(
            &pipeline,
            version_guard,
            new_resources_status,
            false,
        )?;
        validate_deployment_config(&deployment_config).map_err(|e| {
            DBError::InvalidDeploymentConfig {
                value: deployment_config.clone(),
                error: e,
            }
        })?;

        // Apply changes
        pipeline.storage_status = StorageStatus::InUse;
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        pipeline.deployment_id = Some(deployment_id);
        // Retain: pipeline.deployment_initial
        // Retain: pipeline.bootstrap_policy
        pipeline.deployment_config = Some(deployment_config);
        pipeline.deployment_location = None;
        pipeline.deployment_error = None;
        pipeline.deployment_resources_status = new_resources_status;
        pipeline.deployment_resources_status_details = None;
        pipeline.deployment_resources_status_since = model_now();
        // Retain: pipeline.deployment_resources_desired_status
        // Retain: pipeline.deployment_resources_desired_status_since
        pipeline.deployment_runtime_status = None;
        pipeline.deployment_runtime_status_since = None;
        pipeline.deployment_runtime_desired_status = None;
        pipeline.deployment_runtime_desired_status_since = None;
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);

        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn remain_deployment_resources_status_provisioning(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_resources_status_details: serde_json::Value,
    ) -> Result<(), DBError> {
        // Validate
        let mut pipeline = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let new_resources_status = ResourcesStatus::Provisioning;
        validate_new_deployment_resources_status(
            &pipeline,
            version_guard,
            new_resources_status,
            true,
        )?;

        // Apply changes
        pipeline.deployment_resources_status_details = Some(deployment_resources_status_details);
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn transit_deployment_resources_status_to_provisioned(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_location: &str,
        deployment_resources_status_details: serde_json::Value,
        deployment_runtime_status: RuntimeStatus,
        deployment_runtime_status_details: serde_json::Value,
        deployment_runtime_desired_status: RuntimeDesiredStatus,
    ) -> Result<(), DBError> {
        // Validate
        let mut pipeline = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let new_resources_status = ResourcesStatus::Provisioned;
        let new_runtime_status = deployment_runtime_status;
        let new_runtime_status_details = deployment_runtime_status_details;
        let new_runtime_desired_status = deployment_runtime_desired_status;
        validate_new_deployment_resources_status(
            &pipeline,
            version_guard,
            new_resources_status,
            false,
        )?;

        // Apply changes
        // Retain: pipeline.deployment_id
        // Retain: pipeline.deployment_initial
        // Retain: pipeline.bootstrap_policy
        // Retain: pipeline.deployment_config
        pipeline.deployment_location = Some(deployment_location.to_string());
        pipeline.deployment_error = None;
        pipeline.deployment_resources_status = new_resources_status;
        pipeline.deployment_resources_status_details = Some(deployment_resources_status_details);
        pipeline.deployment_resources_status_since = model_now();
        // Retain: pipeline.deployment_resources_desired_status
        // Retain: pipeline.deployment_resources_desired_status_since
        pipeline.deployment_runtime_status = Some(new_runtime_status);
        pipeline.deployment_runtime_status_details = Some(new_runtime_status_details);
        pipeline.deployment_runtime_status_since = Some(model_now());
        pipeline.deployment_runtime_desired_status = Some(new_runtime_desired_status);
        pipeline.deployment_runtime_desired_status_since = Some(model_now());
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn remain_deployment_resources_status_provisioned(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_resources_status_details: serde_json::Value,
        deployment_runtime_status: RuntimeStatus,
        deployment_runtime_status_details: serde_json::Value,
        deployment_runtime_desired_status: RuntimeDesiredStatus,
        storage_status_details: Option<serde_json::Value>,
    ) -> Result<(), DBError> {
        // Validate
        let mut pipeline = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let new_resources_status = ResourcesStatus::Provisioned;
        let new_runtime_status = deployment_runtime_status;
        let new_runtime_status_details = deployment_runtime_status_details;
        let new_runtime_desired_status = deployment_runtime_desired_status;
        validate_new_deployment_resources_status(
            &pipeline,
            version_guard,
            new_resources_status,
            true,
        )?;
        if let Some(storage_status_details) = storage_status_details.as_ref() {
            validate_storage_status_details(storage_status_details).map_err(|error| {
                DBError::InvalidStorageStatusDetails {
                    value: storage_status_details.clone(),
                    error,
                }
            })?;
        }

        // Apply changes
        pipeline.deployment_resources_status_details = Some(deployment_resources_status_details);
        pipeline.deployment_runtime_status = Some(new_runtime_status);
        pipeline.deployment_runtime_status_details = Some(new_runtime_status_details);
        pipeline.deployment_runtime_status_since = Some(model_now());
        pipeline.deployment_runtime_desired_status = Some(new_runtime_desired_status);
        pipeline.deployment_runtime_desired_status_since = Some(model_now());
        if storage_status_details.is_some() {
            pipeline.storage_status_details = storage_status_details;
        }
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn transit_deployment_resources_status_to_stopping(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_error: Option<ErrorResponse>,
        storage_status_details: Option<serde_json::Value>,
    ) -> Result<(), DBError> {
        // Validate
        let mut pipeline = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        if pipeline.deployment_resources_status == ResourcesStatus::Stopped
            && pipeline.deployment_resources_desired_status == ResourcesDesiredStatus::Stopped
        {
            return Err(DBError::UnnecessaryResourcesStatusTransition {
                current_status: pipeline.deployment_resources_status,
                new_status: ResourcesStatus::Stopping,
                current_desired_status: pipeline.deployment_resources_desired_status,
            });
        }
        let new_resources_status = ResourcesStatus::Stopping;
        validate_new_deployment_resources_status(
            &pipeline,
            version_guard,
            new_resources_status,
            false,
        )?;
        if let Some(storage_status_details) = storage_status_details.as_ref() {
            validate_storage_status_details(storage_status_details).map_err(|error| {
                DBError::InvalidStorageStatusDetails {
                    value: storage_status_details.clone(),
                    error,
                }
            })?;
        }

        // Apply changes

        // Set resources desired status to Stopped
        pipeline.deployment_initial = None;
        pipeline.bootstrap_policy = None;
        pipeline.deployment_resources_desired_status = ResourcesDesiredStatus::Stopped;
        pipeline.deployment_resources_desired_status_since = model_now();
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;

        // Set deployment resources status to Stopping
        if storage_status_details.is_some() {
            pipeline.storage_status_details = storage_status_details;
        }
        // Stopping keeps the deployment id: the deployment is still being torn down and
        // the runner needs to know which one. The implementation carries it through here
        // and clears it at Stopped.
        pipeline.deployment_initial = None;
        pipeline.bootstrap_policy = None;
        // Retain: pipeline.deployment_config
        pipeline.deployment_location = None;
        pipeline.deployment_error = deployment_error;
        pipeline.deployment_resources_status = new_resources_status;
        pipeline.deployment_resources_status_details = None;
        pipeline.deployment_resources_status_since = model_now();
        pipeline.deployment_runtime_status = None;
        pipeline.deployment_runtime_status_since = None;
        pipeline.deployment_runtime_desired_status = None;
        pipeline.deployment_runtime_desired_status_since = None;
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn remain_deployment_resources_status_stopped(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_error: ErrorResponse,
    ) -> Result<(), DBError> {
        // Validate
        let mut pipeline = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let new_resources_status = ResourcesStatus::Stopped;
        validate_new_deployment_resources_status(
            &pipeline,
            version_guard,
            new_resources_status,
            true,
        )?;

        // Apply changes

        // Set resources desired status to Stopped
        pipeline.deployment_initial = None;
        pipeline.bootstrap_policy = None;
        pipeline.deployment_resources_desired_status = ResourcesDesiredStatus::Stopped;
        pipeline.deployment_resources_desired_status_since = model_now();
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;

        // Set deployment resources status to Stopped
        pipeline.deployment_id = None;
        pipeline.deployment_initial = None;
        pipeline.bootstrap_policy = None;
        // Retain: pipeline.deployment_config
        pipeline.deployment_location = None;
        pipeline.deployment_error = Some(deployment_error);
        pipeline.deployment_resources_status = new_resources_status;
        pipeline.deployment_resources_status_details = None;
        // Retain: pipeline.deployment_resources_status_since
        pipeline.deployment_runtime_status = None;
        pipeline.deployment_runtime_status_since = None;
        pipeline.deployment_runtime_desired_status = None;
        pipeline.deployment_runtime_desired_status_since = None;
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn remain_deployment_resources_status_stopping(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_resources_status_details: serde_json::Value,
    ) -> Result<(), DBError> {
        // Validate
        let mut pipeline = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let new_resources_status = ResourcesStatus::Stopping;
        validate_new_deployment_resources_status(
            &pipeline,
            version_guard,
            new_resources_status,
            true,
        )?;

        // Apply changes
        pipeline.deployment_resources_status_details = Some(deployment_resources_status_details);
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn transit_deployment_resources_status_to_stopped(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
    ) -> Result<(), DBError> {
        // Validate
        let mut pipeline = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let new_resources_status = ResourcesStatus::Stopped;
        validate_new_deployment_resources_status(
            &pipeline,
            version_guard,
            new_resources_status,
            false,
        )?;

        // Apply changes
        pipeline.deployment_id = None;
        pipeline.deployment_initial = None;
        pipeline.bootstrap_policy = None;
        // Retain: pipeline.deployment_config
        pipeline.deployment_location = None;
        // Retain: pipeline.deployment_error
        pipeline.deployment_resources_status = new_resources_status;
        pipeline.deployment_resources_status_details = None;
        pipeline.deployment_resources_status_since = model_now();
        pipeline.deployment_resources_desired_status = ResourcesDesiredStatus::Stopped;
        pipeline.deployment_resources_desired_status_since = model_now();
        pipeline.deployment_runtime_status = None;
        pipeline.deployment_runtime_status_since = None;
        pipeline.deployment_runtime_desired_status = None;
        pipeline.deployment_runtime_desired_status_since = None;
        pipeline.refresh_version = Version(pipeline.refresh_version.0 + 1);
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn transit_storage_status_to_clearing_if_not_cleared(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<PipelineId, DBError> {
        // Validate
        let mut pipeline = self.get_pipeline(tenant_id, pipeline_name).await?;
        if pipeline.storage_status != StorageStatus::Cleared {
            let new_status = StorageStatus::Clearing;
            validate_storage_status_transition(
                pipeline.deployment_resources_status,
                pipeline.deployment_resources_desired_status,
                pipeline.storage_status,
                new_status,
            )?;

            // Apply changes
            pipeline.storage_status = new_status;
            pipeline.storage_status_details = None;
            self.lock()
                .await
                .pipelines
                .insert((tenant_id, pipeline.id), pipeline.clone());
            self.new_pipeline_monitor_event(tenant_id, pipeline.id)
                .await?;
        }
        Ok(pipeline.id)
    }

    async fn transit_storage_status_to_cleared(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
    ) -> Result<(), DBError> {
        // Validate
        let mut pipeline = self.get_pipeline_by_id(tenant_id, pipeline_id).await?;
        let new_status = StorageStatus::Cleared;
        validate_storage_status_transition(
            pipeline.deployment_resources_status,
            pipeline.deployment_resources_desired_status,
            pipeline.storage_status,
            new_status,
        )?;

        // Apply changes
        pipeline.storage_status = new_status;
        pipeline.storage_status_details = None;
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline_id)
            .await?;
        Ok(())
    }

    async fn increment_notify_counter(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<(), DBError> {
        let _pipeline = self.get_pipeline(tenant_id, pipeline_name).await?;
        // The notify_counter field in the database is used solely as a notification mechanism for
        // LISTEN calls on the pipeline table. As such, it should have no effect on the state of the
        // pipeline and the logic surrounding it. It is also not exposed to the user.
        Ok(())
    }

    async fn list_pipeline_ids_across_all_tenants(
        &self,
    ) -> Result<Vec<(TenantId, PipelineId)>, DBError> {
        let mut result: Vec<(TenantId, PipelineId)> = self
            .lock()
            .await
            .pipelines
            .iter()
            .map(|((tid, pid), _)| (*tid, *pid))
            .collect();
        result.sort_by_key(|(_, p1)| *p1);
        Ok(result)
    }

    async fn list_pipelines_across_all_tenants_for_monitoring(
        &self,
    ) -> Result<Vec<(TenantId, ExtendedPipelineDescrMonitoring)>, DBError> {
        let mut result: Vec<(TenantId, ExtendedPipelineDescrMonitoring)> = self
            .lock()
            .await
            .pipelines
            .iter()
            .map(|((tid, _), pipeline)| (*tid, convert_descriptor_to_monitoring(pipeline.clone())))
            .collect();
        result.sort_by_key(|(_, p1)| p1.id);
        Ok(result)
    }

    async fn clear_ongoing_sql_compilation_for_worker(
        &self,
        platform_version: &str,
        worker_id: usize,
        total_workers: usize,
    ) -> Result<(), DBError> {
        let now = model_now();
        let before = self.lock().await.program_status_since();
        let pipelines = self
            .list_pipelines_across_all_tenants_for_monitoring()
            .await?;
        for (tid, pipeline) in pipelines {
            // Skip pipelines not assigned to this worker
            if !is_pipeline_assigned_to_worker(pipeline.id, worker_id as u64, total_workers as u64)
            {
                continue;
            }
            if pipeline.deployment_resources_status == ResourcesStatus::Stopped {
                if pipeline.platform_version == platform_version {
                    if pipeline.program_status == ProgramStatus::CompilingSql {
                        self.transit_program_status_to_pending(
                            tid,
                            pipeline.id,
                            pipeline.program_version,
                        )
                        .await?;
                    }
                } else if pipeline.program_status == ProgramStatus::Pending
                    || pipeline.program_status == ProgramStatus::CompilingSql
                {
                    self.validate_and_apply_pipeline_update(
                        true,
                        tid,
                        &pipeline.name,
                        &None,
                        &PatchClientMetadata::default(),
                        platform_version,
                        true,
                        &None,
                        &None,
                        &None,
                        &None,
                        &None,
                    )
                    .await?;
                }
            }
        }
        let mut state = self.lock().await;
        state.reset_staged_compilations_for_worker(
            true,
            platform_version,
            worker_id,
            total_workers,
        );
        state.restamp_changed_programs(&before, now);
        Ok(())
    }

    async fn clear_ongoing_rust_compilation_for_worker(
        &self,
        platform_version: &str,
        worker_id: usize,
        total_workers: usize,
    ) -> Result<(), DBError> {
        let now = model_now();
        let before = self.lock().await.program_status_since();
        let pipelines = self
            .list_pipelines_across_all_tenants_for_monitoring()
            .await?;
        for (tid, pipeline) in pipelines {
            // Skip pipelines not assigned to this worker
            if !is_pipeline_assigned_to_worker(pipeline.id, worker_id as u64, total_workers as u64)
            {
                continue;
            }
            if pipeline.deployment_resources_status == ResourcesStatus::Stopped {
                if pipeline.platform_version == platform_version {
                    if pipeline.program_status == ProgramStatus::CompilingRust {
                        let pipeline_complete = self
                            .get_pipeline_by_id(tid, pipeline.id)
                            .await
                            .expect("Pipeline should already exist");
                        self.transit_program_status_to_sql_compiled(
                            tid,
                            pipeline.id,
                            pipeline.program_version,
                            &pipeline_complete
                                .program_error
                                .sql_compilation
                                .expect("Pipeline should have already had its SQL compiled"),
                            &pipeline_complete
                                .program_info
                                .expect("Pipeline should have already had its SQL compiled"),
                        )
                        .await?;
                    }
                } else if pipeline.program_status == ProgramStatus::SqlCompiled
                    || pipeline.program_status == ProgramStatus::CompilingRust
                {
                    self.validate_and_apply_pipeline_update(
                        true,
                        tid,
                        &pipeline.name,
                        &None,
                        &PatchClientMetadata::default(),
                        platform_version,
                        true,
                        &None,
                        &None,
                        &None,
                        &None,
                        &None,
                    )
                    .await?;
                }
            }
        }
        let mut state = self.lock().await;
        state.reset_staged_compilations_for_worker(
            false,
            platform_version,
            worker_id,
            total_workers,
        );
        state.restamp_changed_programs(&before, now);
        Ok(())
    }

    async fn get_next_sql_compilation(
        &self,
        platform_version: &str,
        worker_id: usize,
        total_workers: usize,
    ) -> Result<Option<(TenantId, ExtendedPipelineDescr)>, DBError> {
        let state = self.lock().await;
        // (tenant, view, is_staged): the longest waiting from either slot, the active one on a tie
        let active = state
            .pipelines
            .iter()
            .filter(|(_, p)| p.deployment_resources_status == ResourcesStatus::Stopped)
            .map(|((tid, _), p)| (*tid, p.clone(), false));
        let staged = state
            .pipelines
            .iter()
            .filter_map(|((tid, _), p)| Some((*tid, p.with_staged_program_active()?, true)));
        Ok(active
            .chain(staged)
            .filter(|(_, p, _)| {
                p.program_status == ProgramStatus::Pending
                    && p.platform_version == platform_version
                    && is_pipeline_assigned_to_worker(p.id, worker_id as u64, total_workers as u64)
            })
            .min_by_key(|(_, p, is_staged)| (p.program_status_since, p.id, *is_staged))
            .map(|(tid, p, _)| (tid, p)))
    }

    async fn get_next_rust_compilation(
        &self,
        platform_version: &str,
        worker_id: usize,
        total_workers: usize,
    ) -> Result<Option<(TenantId, ExtendedPipelineDescr)>, DBError> {
        let state = self.lock().await;
        // (tenant, view, is_staged): the longest waiting from either slot, the active one on a tie
        let active = state
            .pipelines
            .iter()
            .filter(|(_, p)| p.deployment_resources_status == ResourcesStatus::Stopped)
            .map(|((tid, _), p)| (*tid, p.clone(), false));
        let staged = state
            .pipelines
            .iter()
            .filter_map(|((tid, _), p)| Some((*tid, p.with_staged_program_active()?, true)));
        Ok(active
            .chain(staged)
            .filter(|(_, p, _)| {
                p.program_status == ProgramStatus::SqlCompiled
                    && p.platform_version == platform_version
                    && is_pipeline_assigned_to_worker(p.id, worker_id as u64, total_workers as u64)
            })
            .min_by_key(|(_, p, is_staged)| (p.program_status_since, p.id, *is_staged))
            .map(|(tid, p, _)| (tid, p)))
    }

    async fn count_pipelines_needing_compilation(&self) -> Result<u64, DBError> {
        Ok(self
            .lock()
            .await
            .pipelines
            .values()
            .filter(|p| {
                let compiling = |status| {
                    matches!(
                        status,
                        ProgramStatus::Pending
                            | ProgramStatus::CompilingSql
                            | ProgramStatus::SqlCompiled
                            | ProgramStatus::CompilingRust
                    )
                };
                (p.deployment_resources_status == ResourcesStatus::Stopped
                    && compiling(p.program_status))
                    || p.staged_program
                        .as_ref()
                        .is_some_and(|staged| compiling(staged.program_status))
            })
            .count() as u64)
    }

    async fn list_pipeline_programs_across_all_tenants(
        &self,
    ) -> Result<Vec<PipelineProgramArtifacts>, DBError> {
        let mut artifacts: Vec<PipelineProgramArtifacts> = self
            .lock()
            .await
            .pipelines
            .values()
            .filter(|pipeline| {
                pipeline.program_status == ProgramStatus::Success
                    || pipeline.program_status == ProgramStatus::CompilingRust
                    || pipeline.program_status == ProgramStatus::CompilingSql
            })
            .map(|pipeline| PipelineProgramArtifacts {
                pipeline_id: pipeline.id,
                program_version: pipeline.program_version,
                program_status: pipeline.program_status,
                program_binary_source_checksum: pipeline.program_binary_source_checksum.clone(),
                program_binary_integrity_checksum: pipeline
                    .program_binary_integrity_checksum
                    .clone(),
                program_info_integrity_checksum: pipeline.program_info_integrity_checksum.clone(),
                is_gen2: validate_program_config(&pipeline.program_config, true)
                    .map(|config| config.runtime_version().is_gen2())
                    .unwrap_or(false),
            })
            .collect();
        let staged: Vec<PipelineProgramArtifacts> = self
            .lock()
            .await
            .pipelines
            .values()
            .filter_map(|pipeline| pipeline.with_staged_program_active())
            .filter(|pipeline| {
                matches!(
                    pipeline.program_status,
                    ProgramStatus::Success
                        | ProgramStatus::CompilingRust
                        | ProgramStatus::CompilingSql
                )
            })
            .map(|pipeline| PipelineProgramArtifacts {
                pipeline_id: pipeline.id,
                program_version: pipeline.program_version,
                program_status: pipeline.program_status,
                program_binary_source_checksum: pipeline.program_binary_source_checksum.clone(),
                program_binary_integrity_checksum: pipeline
                    .program_binary_integrity_checksum
                    .clone(),
                program_info_integrity_checksum: pipeline.program_info_integrity_checksum.clone(),
                is_gen2: validate_program_config(&pipeline.program_config, true)
                    .map(|config| config.runtime_version().is_gen2())
                    .unwrap_or(false),
            })
            .collect();
        artifacts.extend(staged);
        artifacts.sort_by_key(|p1| (p1.pipeline_id, p1.program_version.0));
        Ok(artifacts)
    }

    async fn get_support_bundle_data(
        &self,
        _tenant_id: TenantId,
        _pipeline_name: &str,
        _how_many: u64,
    ) -> Result<(ExtendedPipelineDescrMonitoring, Vec<SupportBundleData>), DBError> {
        unimplemented!()
    }

    async fn list_cluster_monitor_events(&self) -> Result<Vec<ClusterMonitorEvent>, DBError> {
        let mut events: Vec<ClusterMonitorEvent> = self
            .lock()
            .await
            .cluster_events
            .values()
            .map(|e| ClusterMonitorEvent {
                id: e.id,
                recorded_at: e.recorded_at,
                api_status: e.api_status,
                compiler_status: e.compiler_status,
                runner_status: e.runner_status,
            })
            .collect();
        events.sort_by_key(|e| std::cmp::Reverse((e.recorded_at, e.id))); // Descending
        Ok(events)
    }

    async fn get_cluster_monitor_event_short(
        &self,
        event_id: ClusterMonitorEventId,
    ) -> Result<ClusterMonitorEvent, DBError> {
        self.lock()
            .await
            .cluster_events
            .get(&event_id)
            .cloned()
            .ok_or(DBError::UnknownClusterMonitorEvent { event_id })
            .map(|e| ClusterMonitorEvent {
                id: e.id,
                recorded_at: e.recorded_at,
                api_status: e.api_status,
                compiler_status: e.compiler_status,
                runner_status: e.runner_status,
            })
    }

    async fn get_cluster_monitor_event_extended(
        &self,
        event_id: ClusterMonitorEventId,
    ) -> Result<ExtendedClusterMonitorEvent, DBError> {
        self.lock()
            .await
            .cluster_events
            .get(&event_id)
            .cloned()
            .ok_or(DBError::UnknownClusterMonitorEvent { event_id })
    }

    async fn get_latest_cluster_monitor_event_short(&self) -> Result<ClusterMonitorEvent, DBError> {
        let mut events: Vec<ExtendedClusterMonitorEvent> =
            self.lock().await.cluster_events.values().cloned().collect();
        events.sort_by_key(|e| std::cmp::Reverse((e.recorded_at, e.id))); // Descending
        if events.is_empty() {
            Err(DBError::NoClusterMonitorEventsAvailable)
        } else {
            Ok(ClusterMonitorEvent {
                id: events[0].id,
                recorded_at: events[0].recorded_at,
                api_status: events[0].api_status,
                compiler_status: events[0].compiler_status,
                runner_status: events[0].runner_status,
            })
        }
    }

    async fn get_latest_cluster_monitor_event_extended(
        &self,
    ) -> Result<ExtendedClusterMonitorEvent, DBError> {
        let mut events: Vec<ExtendedClusterMonitorEvent> =
            self.lock().await.cluster_events.values().cloned().collect();
        events.sort_by_key(|e| std::cmp::Reverse((e.recorded_at, e.id))); // Descending
        if events.is_empty() {
            Err(DBError::NoClusterMonitorEventsAvailable)
        } else {
            Ok(events[0].clone())
        }
    }

    async fn new_cluster_monitor_event(
        &self,
        new_id: Uuid,
        event_descr: NewClusterMonitorEvent,
    ) -> Result<(), DBError> {
        if self
            .lock()
            .await
            .cluster_events
            .keys()
            .any(|id| id.0 == new_id)
        {
            return Err(DBError::unique_key_violation("cluster_monitor_event_pkey"));
        }
        self.lock().await.cluster_events.insert(
            ClusterMonitorEventId(new_id),
            ExtendedClusterMonitorEvent {
                id: ClusterMonitorEventId(new_id),
                recorded_at: model_now(),
                api_status: event_descr.api_status,
                api_self_info: event_descr.api_self_info,
                api_resources_info: event_descr.api_resources_info,
                compiler_status: event_descr.compiler_status,
                compiler_self_info: event_descr.compiler_self_info,
                compiler_resources_info: event_descr.compiler_resources_info,
                runner_status: event_descr.runner_status,
                runner_self_info: event_descr.runner_self_info,
                runner_resources_info: event_descr.runner_resources_info,
            },
        );
        Ok(())
    }

    async fn delete_cluster_monitor_events_beyond_retention(
        &self,
        retention_hours: u16,
        retention_num: u16,
    ) -> Result<(u64, u64), DBError> {
        let mut mutex = self.lock().await;
        let db_model = mutex.borrow_mut();
        let events = db_model.cluster_events.clone();
        let mut events: Vec<ExtendedClusterMonitorEvent> = events.values().cloned().collect();
        events.sort_by_key(|e| std::cmp::Reverse((e.recorded_at, e.id))); // Descending

        // Exceeding retention period
        let first_event_id = events.first().map(|e| e.id);
        let s1 = events.len() as u64;
        events.retain(|e| {
            first_event_id.is_some_and(|e1| e.id == e1)
                || e.recorded_at >= model_now() - Duration::from_secs(retention_hours as u64 * 3600)
        });

        // Exceeding retention number
        let s2 = events.len() as u64;
        events = events
            .into_iter()
            .take(std::cmp::max(1, retention_num as usize))
            .collect();
        let s3 = events.len() as u64;

        // Store reduced cluster events
        let mut new_cluster_events = BTreeMap::new();
        for e in events {
            new_cluster_events.insert(e.id, e);
        }
        db_model.cluster_events = new_cluster_events;

        Ok((s1 - s2, s2 - s3))
    }

    async fn dismiss_deployment_error(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<(), DBError> {
        let mut pipeline = self.get_pipeline(tenant_id, pipeline_name).await?;
        if (pipeline.deployment_resources_status != ResourcesStatus::Stopped
            || pipeline.deployment_resources_desired_status != ResourcesDesiredStatus::Stopped)
            && pipeline.deployment_error.is_some()
        {
            return Err(DBError::DismissErrorRestrictedToFullyStopped);
        }
        pipeline.deployment_error = None;
        self.lock()
            .await
            .pipelines
            .insert((tenant_id, pipeline.id), pipeline.clone());
        self.new_pipeline_monitor_event(tenant_id, pipeline.id)
            .await?;
        Ok(())
    }

    async fn list_pipeline_monitor_events_short(
        &self,
        tenant_id: TenantId,
        pipeline_name: String,
    ) -> Result<Vec<PipelineMonitorEvent>, DBError> {
        let pipeline_id = self.get_pipeline(tenant_id, &pipeline_name).await?.id;
        let mut events: Vec<PipelineMonitorEvent> = self
            .lock()
            .await
            .pipeline_events
            .get(&(tenant_id, pipeline_id))
            .expect("pipeline has just been retrieved by name so it exists")
            .clone()
            .into_iter()
            .map(|e| PipelineMonitorEvent {
                event_id: e.event_id,
                recorded_at: e.recorded_at,
                deployment_resources_status: e.deployment_resources_status,
                deployment_resources_desired_status: e.deployment_resources_desired_status,
                deployment_runtime_status: e.deployment_runtime_status,
                deployment_runtime_desired_status: e.deployment_runtime_desired_status,
                deployment_has_error: e.deployment_has_error,
                program_status: e.program_status,
                storage_status: e.storage_status,
            })
            .collect();
        events.sort_by_key(|e| std::cmp::Reverse((e.recorded_at, e.event_id))); // Descending
        Ok(events)
    }

    async fn list_pipeline_monitor_events_extended(
        &self,
        tenant_id: TenantId,
        pipeline_name: String,
    ) -> Result<Vec<ExtendedPipelineMonitorEvent>, DBError> {
        let pipeline_id = self.get_pipeline(tenant_id, &pipeline_name).await?.id;
        let mut events: Vec<ExtendedPipelineMonitorEvent> = self
            .lock()
            .await
            .pipeline_events
            .get(&(tenant_id, pipeline_id))
            .expect("pipeline has just been retrieved by name so it exists")
            .clone();
        events.sort_by_key(|e| std::cmp::Reverse((e.recorded_at, e.event_id))); // Descending
        Ok(events)
    }

    async fn get_pipeline_monitor_event_short(
        &self,
        tenant_id: TenantId,
        pipeline_name: String,
        event_id: PipelineMonitorEventId,
    ) -> Result<PipelineMonitorEvent, DBError> {
        let pipeline_id = self.get_pipeline(tenant_id, &pipeline_name).await?.id;
        self.lock()
            .await
            .pipeline_events
            .get(&(tenant_id, pipeline_id))
            .cloned()
            .expect("pipeline has just been retrieved by name so it exists")
            .iter()
            .find(|e| e.event_id == event_id)
            .ok_or(DBError::UnknownPipelineMonitorEvent { event_id })
            .map(|e| PipelineMonitorEvent {
                event_id: e.event_id,
                recorded_at: e.recorded_at,
                deployment_resources_status: e.deployment_resources_status,
                deployment_resources_desired_status: e.deployment_resources_desired_status,
                deployment_runtime_status: e.deployment_runtime_status,
                deployment_runtime_desired_status: e.deployment_runtime_desired_status,
                deployment_has_error: e.deployment_has_error,
                program_status: e.program_status,
                storage_status: e.storage_status,
            })
    }

    async fn get_pipeline_monitor_event_extended(
        &self,
        tenant_id: TenantId,
        pipeline_name: String,
        event_id: PipelineMonitorEventId,
    ) -> Result<ExtendedPipelineMonitorEvent, DBError> {
        let pipeline_id = self.get_pipeline(tenant_id, &pipeline_name).await?.id;
        self.lock()
            .await
            .pipeline_events
            .get(&(tenant_id, pipeline_id))
            .cloned()
            .expect("pipeline has just been retrieved by name so it exists")
            .iter()
            .find(|e| e.event_id == event_id)
            .cloned()
            .ok_or(DBError::UnknownPipelineMonitorEvent { event_id })
    }

    async fn get_latest_pipeline_monitor_event_short(
        &self,
        tenant_id: TenantId,
        pipeline_name: String,
    ) -> Result<PipelineMonitorEvent, DBError> {
        let pipeline_id = self.get_pipeline(tenant_id, &pipeline_name).await?.id;
        let mut events = self
            .lock()
            .await
            .pipeline_events
            .get(&(tenant_id, pipeline_id))
            .cloned()
            .expect("pipeline has just been retrieved by name so it exists");
        events.sort_by_key(|e| std::cmp::Reverse((e.recorded_at, e.event_id))); // Descending
        if events.is_empty() {
            Err(DBError::NoPipelineMonitorEventsAvailable)
        } else {
            Ok(PipelineMonitorEvent {
                event_id: events[0].event_id,
                recorded_at: events[0].recorded_at,
                deployment_resources_status: events[0].deployment_resources_status,
                deployment_resources_desired_status: events[0].deployment_resources_desired_status,
                deployment_runtime_status: events[0].deployment_runtime_status,
                deployment_runtime_desired_status: events[0].deployment_runtime_desired_status,
                deployment_has_error: events[0].deployment_has_error,
                program_status: events[0].program_status,
                storage_status: events[0].storage_status,
            })
        }
    }

    async fn get_latest_pipeline_monitor_event_extended(
        &self,
        tenant_id: TenantId,
        pipeline_name: String,
    ) -> Result<ExtendedPipelineMonitorEvent, DBError> {
        let pipeline_id = self.get_pipeline(tenant_id, &pipeline_name).await?.id;
        let mut events = self
            .lock()
            .await
            .pipeline_events
            .get(&(tenant_id, pipeline_id))
            .cloned()
            .expect("pipeline has just been retrieved by name so it exists");
        events.sort_by_key(|e| std::cmp::Reverse((e.recorded_at, e.event_id))); // Descending
        if events.is_empty() {
            Err(DBError::NoPipelineMonitorEventsAvailable)
        } else {
            Ok(events[0].clone())
        }
    }

    async fn delete_pipeline_monitor_events_exceeding_retention(
        &self,
        retention_num: u32,
    ) -> Result<u64, DBError> {
        let mut state = self.lock().await;
        let mut num_deleted: usize = 0;
        let keys: Vec<(TenantId, PipelineId)> = state.pipelines.keys().copied().collect();
        for (tenant_id, pipeline_id) in keys {
            let events = state
                .pipeline_events
                .get_mut(&(tenant_id, pipeline_id))
                .unwrap();
            let len_before: usize = events.len();
            if events.len() > (retention_num as usize) {
                events.drain(0..(events.len() - (retention_num as usize)));
            }
            num_deleted += len_before - events.len();
        }
        Ok(num_deleted as u64)
    }
}

/// Program information with an empty schema.
fn empty_program_info() -> serde_json::Value {
    serde_json::to_value(ProgramInfo {
        schema: serde_json::to_value(ProgramSchema {
            inputs: vec![],
            outputs: vec![],
        })
        .unwrap(),
        main_rust: "".to_string(),
        udf_stubs: "".to_string(),
        input_connectors: BTreeMap::new(),
        output_connectors: BTreeMap::new(),
        circuit_ir: None,
        dataflow: None,
    })
    .unwrap()
}

/// Compiles program `program_version` of a pipeline to `Success` with the given binary checksum.
async fn compile_program_to_success(
    db: &(impl Storage + ?Sized),
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    program_version: Version,
    binary_checksum: &str,
) -> Result<(), DBError> {
    let program_info = empty_program_info();
    compile_program_to_success_with(
        db,
        tenant_id,
        pipeline_id,
        program_version,
        binary_checksum,
        &program_info,
    )
    .await
}

/// Compiles program `program_version` of a pipeline to `Success` with the given program information.
async fn compile_program_to_success_with(
    db: &(impl Storage + ?Sized),
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    program_version: Version,
    binary_checksum: &str,
    program_info: &serde_json::Value,
) -> Result<(), DBError> {
    db.transit_program_status_to_compiling_sql(tenant_id, pipeline_id, program_version)
        .await?;
    db.transit_program_status_to_sql_compiled(
        tenant_id,
        pipeline_id,
        program_version,
        &SqlCompilationInfo {
            exit_code: 0,
            messages: vec![],
        },
        program_info,
    )
    .await?;
    db.transit_program_status_to_compiling_rust(tenant_id, pipeline_id, program_version)
        .await?;
    db.transit_program_status_to_success(
        tenant_id,
        pipeline_id,
        program_version,
        &RustCompilationInfo::from_process_output_streams(0, "".to_string(), "".to_string()),
        "source",
        binary_checksum,
        "info",
    )
    .await
}

fn staged_test_descr(name: &str, program_code: &str) -> PipelineDescr {
    PipelineDescr {
        name: name.to_string(),
        description: "".to_string(),
        tags: vec![],
        runtime_config: json!({}),
        program_code: program_code.to_string(),
        udf_rust: "".to_string(),
        udf_toml: "".to_string(),
        program_config: json!({}),
    }
}

async fn stage_code(
    db: &(impl Storage + ?Sized),
    tenant_id: TenantId,
    name: &str,
    platform_version: &str,
    program_code: &str,
) -> Result<ExtendedPipelineDescr, DBError> {
    db.stage_program(
        tenant_id,
        name,
        platform_version,
        &Some(program_code.to_string()),
        &None,
        &None,
        &None,
    )
    .await
}

/// The main flow of issue #3309: a program compiles while the pipeline runs its active
/// program, and replaces it at a start that needs no compilation.
#[tokio::test]
async fn staged_program_compiles_while_running_and_applies_on_start() {
    let handle = test_setup().await;
    let db = &handle.db;
    let tenant_id = TenantRecord::default().id;
    let pipeline = db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v0", staged_test_descr("p", "a"))
        .await
        .unwrap();
    compile_program_to_success(db, tenant_id, pipeline.id, Version(1), "bin1")
        .await
        .unwrap();
    db.set_deployment_resources_desired_status_provisioned(
        tenant_id,
        "p",
        RuntimeDesiredStatus::Running,
        BootstrapConfig::default(),
        false,
    )
    .await
    .unwrap();
    db.transit_deployment_resources_status_to_provisioning(
        tenant_id,
        pipeline.id,
        Version(1),
        Uuid::nil(),
        serde_json::to_value(generate_pipeline_config(
            pipeline.id,
            &pipeline.name,
            &serde_json::from_value(pipeline.runtime_config.clone()).unwrap(),
        ))
        .unwrap(),
    )
    .await
    .unwrap();

    // Staging while running only changes the client-visible counter.
    let before = db.get_pipeline(tenant_id, "p").await.unwrap();
    let staged = stage_code(db, tenant_id, "p", "v0", "b").await.unwrap();
    assert_eq!(
        staged.version, before.version,
        "the runner must not be disturbed"
    );
    assert_eq!(staged.refresh_version.0, before.refresh_version.0 + 1);
    let staged_program = staged.staged_program.clone().unwrap();
    assert_eq!(staged_program.program_version, Version(2));
    assert_eq!(staged_program.program_status, ProgramStatus::Pending);

    // The compiler picks the staged program and sees it as the program to compile.
    let (_, next) = db
        .get_next_sql_compilation("v0", 0, 1)
        .await
        .unwrap()
        .expect("staged program is queued while the pipeline runs");
    assert_eq!(next.id, pipeline.id);
    assert_eq!(next.program_code, "b");
    assert_eq!(next.program_version, Version(2));
    compile_program_to_success(db, tenant_id, pipeline.id, Version(2), "bin2")
        .await
        .unwrap();

    // The active program does not change, and the cleanup keeps both binaries.
    let running = db.get_pipeline(tenant_id, "p").await.unwrap();
    assert_eq!(running.program_code, "a");
    assert_eq!(running.program_version, Version(1));
    assert_eq!(running.program_status, ProgramStatus::Success);
    assert_eq!(
        running.staged_program.as_ref().unwrap().program_status,
        ProgramStatus::Success
    );
    let retained: Vec<(PipelineId, Version, Option<String>)> = db
        .list_pipeline_programs_across_all_tenants()
        .await
        .unwrap()
        .into_iter()
        .map(|p| {
            (
                p.pipeline_id,
                p.program_version,
                p.program_binary_integrity_checksum,
            )
        })
        .collect();
    assert_eq!(
        retained,
        vec![
            (pipeline.id, Version(1), Some("bin1".to_string())),
            (pipeline.id, Version(2), Some("bin2".to_string())),
        ]
    );

    // Applying needs a stopped pipeline.
    assert!(matches!(
        db.apply_staged_program_and_start(
            tenant_id,
            "p",
            Version(2),
            RuntimeDesiredStatus::Running,
            BootstrapConfig::default(),
            false
        )
        .await,
        Err(DBError::StagedProgramApplyRestrictedToStopped)
    ));
    db.set_deployment_resources_desired_status_stopped(tenant_id, "p")
        .await
        .unwrap();
    db.transit_deployment_resources_status_to_stopping(
        tenant_id,
        pipeline.id,
        Version(1),
        None,
        None,
    )
    .await
    .unwrap();
    db.transit_deployment_resources_status_to_stopped(tenant_id, pipeline.id, Version(1))
        .await
        .unwrap();

    // A direct program edit fails while a program is staged.
    assert!(matches!(
        db.update_pipeline(
            tenant_id,
            "p",
            &None,
            &PatchClientMetadata::default(),
            "v0",
            false,
            &None,
            &Some("c".to_string()),
            &None,
            &None,
            &None,
        )
        .await,
        Err(DBError::StagedProgramExists)
    ));

    // A different version means that the client read an older staged program.
    assert!(matches!(
        db.apply_staged_program_and_start(
            tenant_id,
            "p",
            Version(3),
            RuntimeDesiredStatus::Running,
            BootstrapConfig::default(),
            false
        )
        .await,
        Err(DBError::StagedProgramVersionMismatch { .. })
    ));

    db.apply_staged_program_and_start(
        tenant_id,
        "p",
        Version(2),
        RuntimeDesiredStatus::Running,
        BootstrapConfig::default(),
        false,
    )
    .await
    .unwrap();
    let started = db.get_pipeline(tenant_id, "p").await.unwrap();
    assert_eq!(started.program_code, "b");
    assert_eq!(started.program_version, Version(2));
    assert_eq!(started.program_status, ProgramStatus::Success);
    assert_eq!(
        started.program_binary_integrity_checksum,
        Some("bin2".to_string())
    );
    assert_eq!(started.staged_program, None);
    assert_eq!(
        started.version,
        Version(2),
        "the runner sees a new pipeline version"
    );
    assert_eq!(
        started.deployment_resources_desired_status,
        ResourcesDesiredStatus::Provisioned
    );

    // A retry of the request succeeds, as a retry of a plain start does.
    db.apply_staged_program_and_start(
        tenant_id,
        "p",
        Version(2),
        RuntimeDesiredStatus::Running,
        BootstrapConfig::default(),
        false,
    )
    .await
    .unwrap();
}

/// A start that fails leaves the staged program in place: apply and start are one transaction.
#[tokio::test]
async fn staged_program_apply_is_atomic_with_start() {
    let handle = test_setup().await;
    let db = &handle.db;
    let tenant_id = TenantRecord::default().id;
    let pipeline = db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v0", staged_test_descr("p", "a"))
        .await
        .unwrap();
    compile_program_to_success(db, tenant_id, pipeline.id, Version(1), "bin1")
        .await
        .unwrap();
    stage_code(db, tenant_id, "p", "v0", "b").await.unwrap();
    compile_program_to_success(db, tenant_id, pipeline.id, Version(2), "bin2")
        .await
        .unwrap();

    // Standby needs a file backend with sync, so the start step fails after the apply step.
    assert!(matches!(
        db.apply_staged_program_and_start(
            tenant_id,
            "p",
            Version(2),
            RuntimeDesiredStatus::Standby,
            BootstrapConfig::default(),
            false
        )
        .await,
        Err(DBError::InitialStandbyNotAllowed)
    ));
    let after = db.get_pipeline(tenant_id, "p").await.unwrap();
    assert_eq!(after.program_code, "a");
    assert_eq!(after.program_version, Version(1));
    assert_eq!(after.staged_program.unwrap().program_version, Version(2));
}

/// The program that waited longest compiles first, from either slot. Thus active programs that
/// keep arriving cannot hold back a staged program.
#[tokio::test]
async fn staged_program_compiles_in_order_of_waiting() {
    let handle = test_setup().await;
    let db = &handle.db;
    let tenant_id = TenantRecord::default().id;
    let p = db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v0", staged_test_descr("p", "a"))
        .await
        .unwrap();
    compile_program_to_success(db, tenant_id, p.id, Version(1), "c1")
        .await
        .unwrap();
    stage_code(db, tenant_id, "p", "v0", "b").await.unwrap();
    db.new_pipeline(tenant_id, Uuid::now_v7(), "v0", staged_test_descr("q", "c"))
        .await
        .unwrap();
    let (_, next) = db
        .get_next_sql_compilation("v0", 0, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((next.name.as_str(), next.program_code.as_str()), ("p", "b"));
}

/// Staging the active program at a new platform version compiles it ahead of the upgrade.
#[tokio::test]
async fn staged_program_precompiles_a_platform_upgrade() {
    let handle = test_setup().await;
    let db = &handle.db;
    let tenant_id = TenantRecord::default().id;
    db.new_pipeline(tenant_id, Uuid::now_v7(), "v0", staged_test_descr("p", "a"))
        .await
        .unwrap();
    let staged = stage_code(db, tenant_id, "p", "v1", "a")
        .await
        .unwrap()
        .staged_program
        .unwrap();
    assert_eq!(
        (
            staged.platform_version.as_str(),
            staged.program_code.as_str()
        ),
        ("v1", "a")
    );
}

/// A runtime upgrade of the active program stages a program from the older platform again.
#[tokio::test]
async fn staged_program_follows_a_runtime_upgrade() {
    let handle = test_setup().await;
    let db = &handle.db;
    let tenant_id = TenantRecord::default().id;
    let pipeline = db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v0", staged_test_descr("p", "a"))
        .await
        .unwrap();
    compile_program_to_success(db, tenant_id, pipeline.id, Version(1), "bin1")
        .await
        .unwrap();
    stage_code(db, tenant_id, "p", "v0", "b").await.unwrap();
    compile_program_to_success(db, tenant_id, pipeline.id, Version(2), "bin2")
        .await
        .unwrap();

    // POST /update_runtime on platform v1
    db.update_pipeline(
        tenant_id,
        "p",
        &None,
        &PatchClientMetadata::default(),
        "v1",
        true,
        &None,
        &None,
        &None,
        &None,
        &None,
    )
    .await
    .unwrap();
    let current = db.get_pipeline(tenant_id, "p").await.unwrap();
    let staged = current.staged_program.unwrap();
    assert_eq!(
        (
            current.platform_version.as_str(),
            staged.platform_version.as_str(),
            staged.program_code.as_str(),
            staged.program_status,
        ),
        ("v1", "v1", "b", ProgramStatus::Pending)
    );
    assert!(staged.program_version.0 > current.program_version.0);
}

/// Refusals and the merge rules of staging.
#[tokio::test]
async fn staged_program_rules() {
    let handle = test_setup().await;
    let db = &handle.db;
    let tenant_id = TenantRecord::default().id;
    let pipeline = db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v0", staged_test_descr("p", "a"))
        .await
        .unwrap();

    // The active program waited longer, so it compiles first.
    stage_code(db, tenant_id, "p", "v0", "b").await.unwrap();
    let (_, next) = db
        .get_next_sql_compilation("v0", 0, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (next.program_code.as_str(), next.program_version),
        ("a", Version(1))
    );

    // Not compiled yet.
    assert!(matches!(
        db.apply_staged_program_and_start(
            tenant_id,
            "p",
            Version(2),
            RuntimeDesiredStatus::Running,
            BootstrapConfig::default(),
            false
        )
        .await,
        Err(DBError::StagedProgramNotReady {
            program_status: ProgramStatus::Pending
        })
    ));

    // Staging the same program again changes nothing. A missing field keeps its staged value.
    let same = stage_code(db, tenant_id, "p", "v0", "b").await.unwrap();
    assert_eq!(
        same.staged_program.as_ref().unwrap().program_version,
        Version(2)
    );
    let toml = db
        .stage_program(
            tenant_id,
            "p",
            "v0",
            &None,
            &None,
            &Some("x".to_string()),
            &None,
        )
        .await
        .unwrap()
        .staged_program
        .unwrap();
    assert_eq!(
        (toml.program_code.as_str(), toml.udf_toml.as_str()),
        ("b", "x")
    );
    assert_eq!(toml.program_version, Version(3));

    // Staging the active program discards the staged one.
    let back = db
        .stage_program(
            tenant_id,
            "p",
            "v0",
            &Some("a".to_string()),
            &None,
            &Some("".to_string()),
            &None,
        )
        .await
        .unwrap();
    assert_eq!(back.staged_program, None);
    assert!(matches!(
        db.discard_staged_program(tenant_id, "p").await,
        Err(DBError::StagedProgramNotFound)
    ));

    // A discarded version never comes back, so a late compilation result for it fails.
    let staged = stage_code(db, tenant_id, "p", "v0", "c").await.unwrap();
    let discarded_version = staged.staged_program.unwrap().program_version;
    assert_eq!(discarded_version, Version(4));
    db.transit_program_status_to_compiling_sql(tenant_id, pipeline.id, discarded_version)
        .await
        .unwrap();
    db.discard_staged_program(tenant_id, "p").await.unwrap();
    let restaged = stage_code(db, tenant_id, "p", "v0", "d").await.unwrap();
    assert_eq!(restaged.staged_program.unwrap().program_version, Version(5));
    assert!(matches!(
        db.transit_program_status_to_pending(tenant_id, pipeline.id, discarded_version)
            .await,
        Err(DBError::OutdatedProgramVersion { .. })
    ));
    db.discard_staged_program(tenant_id, "p").await.unwrap();
    let edited = db
        .update_pipeline(
            tenant_id,
            "p",
            &None,
            &PatchClientMetadata::default(),
            "v0",
            false,
            &None,
            &Some("e".to_string()),
            &None,
            &None,
            &None,
        )
        .await
        .unwrap();
    assert_eq!(
        edited.program_version,
        Version(6),
        "an active program version also stays above every discarded staged version"
    );

    // A platform upgrade does not edit the program, so a PUT still works with a staged program.
    stage_code(db, tenant_id, "p", "v0", "f").await.unwrap();
    let upgraded = db
        .update_pipeline(
            tenant_id,
            "p",
            &None,
            &PatchClientMetadata::default(),
            "v1",
            true,
            &None,
            &None,
            &None,
            &None,
            &None,
        )
        .await
        .unwrap();
    assert_eq!(upgraded.platform_version, "v1");
    assert_eq!(upgraded.program_version, Version(8));
    // Staging the same program again on the new platform version compiles it again.
    let restaged = stage_code(db, tenant_id, "p", "v1", "f")
        .await
        .unwrap()
        .staged_program
        .unwrap();
    assert_eq!(restaged.platform_version, "v1");
    assert_eq!(restaged.program_version, Version(9));
}

/// A compiler reset puts every program it resets back in the queue at the same time, as
/// Postgres `now()` does in one transaction, so the next compilation is the same in the model.
#[tokio::test]
async fn staged_program_compilation_reset_ties_like_the_model() {
    let handle = test_setup().await;
    for is_sql in [true, false] {
        let tenant_id = TenantId(Uuid::now_v7());
        let model = Mutex::new(DbModel {
            tenants: BTreeMap::new(),
            api_keys: BTreeMap::new(),
            pipelines: BTreeMap::new(),
            pipeline_events: BTreeMap::new(),
            cluster_events: BTreeMap::new(),
            oidc_trusts: BTreeMap::new(),
            users: BTreeMap::new(),
            memberships: BTreeMap::new(),
        });
        // The staged program of `low` and the active program of `high` are both claimed. The
        // model resets active programs before staged ones, so the lower pipeline id must win
        // the tie in both.
        let low_id = Uuid::now_v7();
        let high_id = Uuid::now_v7();
        create_tenants_if_not_exists(&model, &handle, tenant_id)
            .await
            .unwrap();
        let mut next = vec![];
        for db in [&handle.db as &dyn Storage, &model as &dyn Storage] {
            let low = db
                .new_pipeline(tenant_id, low_id, "v0", staged_test_descr("low", "a"))
                .await
                .unwrap();
            compile_program_to_success(db, tenant_id, low.id, Version(1), "bin1")
                .await
                .unwrap();
            stage_code(db, tenant_id, "low", "v0", "b").await.unwrap();
            let high = db
                .new_pipeline(tenant_id, high_id, "v0", staged_test_descr("high", "c"))
                .await
                .unwrap();
            for (id, version) in [(low.id, Version(2)), (high.id, Version(1))] {
                db.transit_program_status_to_compiling_sql(tenant_id, id, version)
                    .await
                    .unwrap();
                if !is_sql {
                    db.transit_program_status_to_sql_compiled(
                        tenant_id,
                        id,
                        version,
                        &SqlCompilationInfo {
                            exit_code: 0,
                            messages: vec![],
                        },
                        &empty_program_info(),
                    )
                    .await
                    .unwrap();
                    db.transit_program_status_to_compiling_rust(tenant_id, id, version)
                        .await
                        .unwrap();
                }
            }

            let (_, p) = if is_sql {
                db.clear_ongoing_sql_compilation_for_worker("v0", 0, 1)
                    .await
                    .unwrap();
                db.get_next_sql_compilation("v0", 0, 1).await
            } else {
                db.clear_ongoing_rust_compilation_for_worker("v0", 0, 1)
                    .await
                    .unwrap();
                db.get_next_rust_compilation("v0", 0, 1).await
            }
            .unwrap()
            .unwrap();
            next.push((p.name, p.program_version));
        }
        assert_eq!(next[0], ("low".to_string(), Version(2)), "is_sql={is_sql}");
        assert_eq!(
            next[1], next[0],
            "is_sql={is_sql}: the model must pick what the database picks"
        );
    }
}

/// A compiler worker that restarts puts the staged programs it was compiling back in the queue.
/// A staged program of another platform version compiles again, as for active programs.
#[tokio::test]
async fn staged_program_compilation_reset_for_worker() {
    let handle = test_setup().await;
    let db = &handle.db;
    let tenant_id = TenantRecord::default().id;
    let ours = db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            staged_test_descr("ours", "a"),
        )
        .await
        .unwrap();
    let old = db
        .new_pipeline(
            tenant_id,
            Uuid::now_v7(),
            "v0",
            staged_test_descr("old", "a"),
        )
        .await
        .unwrap();
    for pipeline in [&ours, &old] {
        compile_program_to_success(db, tenant_id, pipeline.id, Version(1), "bin1")
            .await
            .unwrap();
    }
    stage_code(db, tenant_id, "ours", "v0", "b").await.unwrap();
    db.transit_program_status_to_compiling_sql(tenant_id, ours.id, Version(2))
        .await
        .unwrap();
    stage_code(db, tenant_id, "old", "v_old", "b")
        .await
        .unwrap();
    assert_eq!(db.count_pipelines_needing_compilation().await.unwrap(), 2);

    db.clear_ongoing_sql_compilation_for_worker("v0", 0, 1)
        .await
        .unwrap();

    let ours = db.get_pipeline(tenant_id, "ours").await.unwrap();
    let ours_staged = ours.staged_program.unwrap();
    assert_eq!(ours_staged.program_status, ProgramStatus::Pending);
    assert_eq!(ours_staged.program_version, Version(2));
    let old = db.get_pipeline(tenant_id, "old").await.unwrap();
    let old_staged = old.staged_program.unwrap();
    assert_eq!(old_staged.platform_version, "v0");
    assert_eq!(old_staged.program_status, ProgramStatus::Pending);
    assert_eq!(
        old_staged.program_version,
        Version(3),
        "a new version for a new compilation"
    );
    assert_eq!(
        old.program_version,
        Version(1),
        "the active program is untouched"
    );
}

const MIB: usize = 1024 * 1024;

/// The size of the circuit IR in the tests of large program information.
const LARGE_CIRCUIT_IR_BYTES: usize = 64 * MIB;

/// Creates pipeline `p`, compiled to `Success`, with a circuit IR of [`LARGE_CIRCUIT_IR_BYTES`].
async fn new_pipeline_with_large_circuit_ir(db: &StoragePostgres, tenant_id: TenantId) {
    let mut program_info = empty_program_info();
    program_info["circuit_ir"] = json!({"operators": "x".repeat(LARGE_CIRCUIT_IR_BYTES)});
    program_info["main_rust"] = json!("fn main() {}");
    let pipeline = db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v0", staged_test_descr("p", "a"))
        .await
        .unwrap();
    compile_program_to_success_with(
        db,
        tenant_id,
        pipeline.id,
        Version(1),
        "bin1",
        &program_info,
    )
    .await
    .unwrap();
    // The receive buffer of the connection reaches its final size after two reads. A test then
    // measures the read, and not the growth of the buffer.
    for _ in 0..2 {
        db.get_pipeline(tenant_id, "p").await.unwrap();
    }
}

/// A read without the large program fields returns the other fields and never holds the circuit IR.
#[tokio::test]
async fn read_without_large_program_fields_does_not_hold_the_circuit_ir() {
    use crate::test_alloc::peak_growth;

    let handle = test_setup().await;
    let db = &handle.db;
    let tenant_id = TenantRecord::default().id;
    new_pipeline_with_large_circuit_ir(db, tenant_id).await;

    let (partial, partial_growth) =
        peak_growth(db.get_pipeline_without_large_program_fields(tenant_id, "p")).await;
    let (listed, listed_growth) =
        peak_growth(db.list_pipelines_without_large_program_fields(tenant_id)).await;

    let complete = db.get_pipeline(tenant_id, "p").await.unwrap();
    assert_eq!(
        partial.unwrap(),
        without_large_program_fields(complete.clone())
    );
    assert_eq!(
        listed.unwrap(),
        vec![without_large_program_fields(complete)]
    );
    for growth in [partial_growth, listed_growth] {
        assert!(
            growth < LARGE_CIRCUIT_IR_BYTES / 2,
            "a read without the circuit IR used {} MiB for a circuit IR of {} MiB",
            growth / MIB,
            LARGE_CIRCUIT_IR_BYTES / MIB
        );
    }
}

/// A complete read holds the program information once: it makes no second copy to check it.
#[tokio::test]
async fn complete_read_holds_the_program_information_once() {
    use crate::test_alloc::peak_growth;

    let handle = test_setup().await;
    let db = &handle.db;
    let tenant_id = TenantRecord::default().id;
    new_pipeline_with_large_circuit_ir(db, tenant_id).await;

    let (pipeline, growth) = peak_growth(db.get_pipeline(tenant_id, "p")).await;
    pipeline.unwrap();
    assert!(
        growth < 2 * LARGE_CIRCUIT_IR_BYTES,
        "a complete read used {} MiB for a circuit IR of {} MiB",
        growth / MIB,
        LARGE_CIRCUIT_IR_BYTES / MIB
    );
}

/// A start request and a stop request do not read the program information.
#[tokio::test]
async fn start_and_stop_do_not_read_the_program_information() {
    use crate::test_alloc::peak_growth;

    let handle = test_setup().await;
    let db = &handle.db;
    let tenant_id = TenantRecord::default().id;
    new_pipeline_with_large_circuit_ir(db, tenant_id).await;

    let (started, start_growth) =
        peak_growth(db.set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "p",
            RuntimeDesiredStatus::Running,
            BootstrapConfig::default(),
            false,
        ))
        .await;
    started.unwrap();
    let (stopped, stop_growth) =
        peak_growth(db.set_deployment_resources_desired_status_stopped(tenant_id, "p")).await;
    stopped.unwrap();
    for growth in [start_growth, stop_growth] {
        assert!(
            growth < LARGE_CIRCUIT_IR_BYTES / 2,
            "a status change used {} MiB for a circuit IR of {} MiB",
            growth / MIB,
            LARGE_CIRCUIT_IR_BYTES / MIB
        );
    }
}

/// The program status changes of the Rust compiler, and its reset after a restart, keep the
/// stored program information and do not read it.
#[tokio::test]
async fn rust_compiler_status_changes_do_not_read_the_program_information() {
    use crate::test_alloc::peak_growth;

    let handle = test_setup().await;
    let db = &handle.db;
    let tenant_id = TenantRecord::default().id;
    let mut program_info = empty_program_info();
    program_info["circuit_ir"] = json!({"operators": "x".repeat(LARGE_CIRCUIT_IR_BYTES)});
    let sql_compilation = SqlCompilationInfo {
        exit_code: 0,
        messages: vec![],
    };
    let id = db
        .new_pipeline(tenant_id, Uuid::now_v7(), "v0", staged_test_descr("p", "a"))
        .await
        .unwrap()
        .id;
    db.transit_program_status_to_compiling_sql(tenant_id, id, Version(1))
        .await
        .unwrap();
    db.transit_program_status_to_sql_compiled(
        tenant_id,
        id,
        Version(1),
        &sql_compilation,
        &program_info,
    )
    .await
    .unwrap();

    let (claimed, claim_growth) =
        peak_growth(db.transit_program_status_to_compiling_rust(tenant_id, id, Version(1))).await;
    claimed.unwrap();
    let (reset, reset_growth) =
        peak_growth(db.clear_ongoing_rust_compilation_for_worker("v0", 0, 1)).await;
    reset.unwrap();
    let after_reset = db.get_pipeline(tenant_id, "p").await.unwrap();
    assert_eq!(after_reset.program_status, ProgramStatus::SqlCompiled);
    assert_eq!(after_reset.program_info.as_ref(), Some(&program_info));
    assert_eq!(
        after_reset.program_error.sql_compilation,
        Some(sql_compilation)
    );
    drop(after_reset);

    db.transit_program_status_to_compiling_rust(tenant_id, id, Version(1))
        .await
        .unwrap();
    let rust_compilation =
        RustCompilationInfo::from_process_output_streams(0, "".to_string(), "".to_string());
    let (finished, finish_growth) = peak_growth(db.transit_program_status_to_success(
        tenant_id,
        id,
        Version(1),
        &rust_compilation,
        "source",
        "binary",
        "info",
    ))
    .await;
    finished.unwrap();
    let complete = db.get_pipeline(tenant_id, "p").await.unwrap();
    assert_eq!(complete.program_status, ProgramStatus::Success);
    assert_eq!(complete.program_info, Some(program_info));

    for growth in [claim_growth, reset_growth, finish_growth] {
        assert!(
            growth < LARGE_CIRCUIT_IR_BYTES / 2,
            "a status change used {} MiB for a circuit IR of {} MiB",
            growth / MIB,
            LARGE_CIRCUIT_IR_BYTES / MIB
        );
    }
}

/// The program information for the pipeline configuration takes the circuit IR without a copy.
#[tokio::test]
async fn pipeline_config_program_info_takes_the_circuit_ir() {
    use crate::test_alloc::peak_growth;

    let mut value = empty_program_info();
    value["circuit_ir"] = json!({"operators": "x".repeat(LARGE_CIRCUIT_IR_BYTES)});
    let program_info = validate_program_info(&value).unwrap();

    let (config_info, growth) =
        peak_growth(async { program_info.into_pipeline_config_program_info() }).await;

    let program_ir = config_info.program_ir.unwrap();
    assert_eq!(program_ir.circuit_ir.as_ref(), Some(&value["circuit_ir"]));
    assert!(
        growth < LARGE_CIRCUIT_IR_BYTES / 2,
        "the conversion used {} MiB for a circuit IR of {} MiB",
        growth / MIB,
        LARGE_CIRCUIT_IR_BYTES / MIB
    );
}
