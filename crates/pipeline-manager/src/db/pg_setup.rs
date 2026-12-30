//! This code downloads and install postgres.
//!
//! It caches the downloaded binaries as well. Check the `pg_embed` crate for
//! more details.

use std::env;
use std::path::PathBuf;
use std::str::FromStr;

use postgresql_embedded::{
    Error as PostgreSQLError, PostgreSQL, Settings as PostgreSQLSettings, VersionReq,
};

/// The settings of an embedded postgres DB instance that keeps its files in `database_dir` after
/// the process exits, and that listens on `port`.
pub(crate) fn settings(
    database_dir: PathBuf,
    port: u16,
) -> Result<PostgreSQLSettings, PostgreSQLError> {
    Ok(PostgreSQLSettings {
        data_dir: database_dir,
        username: "postgres".to_string(),
        password: "postgres".to_string(),
        version: VersionReq::from_str(env!("POSTGRESQL_VERSION"))?,
        temporary: false,
        port,
        ..Default::default()
    })
}

/// Install and start an embedded postgres DB instance. This only runs if
/// the manager is started with postgres-embedded.
///
/// See [`settings`] for the arguments.
pub(crate) async fn install(
    database_dir: PathBuf,
    port: u16,
) -> Result<PostgreSQL, PostgreSQLError> {
    let mut postgresql = PostgreSQL::new(settings(database_dir, port)?);
    postgresql.setup().await?;
    postgresql.start().await?;

    Ok(postgresql)
}
