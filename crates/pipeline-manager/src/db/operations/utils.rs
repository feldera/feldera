use crate::db::error::DBError;
use crate::db::types::tenant::TenantId;
use crate::db::types::user::UserId;
use jiff::Timestamp;
use tokio_postgres::error::Error as PgError;

/// Cuts a time to the whole microseconds that Postgres stores. Every time that a query writes
/// goes through this function, so that the stored time does not depend on how the driver converts
/// a finer one.
pub(crate) fn cut_to_micros(time: Timestamp) -> Timestamp {
    Timestamp::from_microsecond(time.as_microsecond()).expect("a cut time stays in range")
}

/// Converts the Postgres error into our `DBError`.
/// If the underlying Postgres error is a unique constraint violation,
/// it is already mapped to the corresponding specific `DBError`.
pub(crate) fn maybe_unique_violation(err: PgError) -> DBError {
    if let Some(db_err) = err.as_db_error() {
        if db_err.code() == &tokio_postgres::error::SqlState::UNIQUE_VIOLATION {
            // Unique constraints
            match db_err.constraint() {
                Some("pipeline_pkey") => DBError::unique_key_violation("pipeline_pkey"),
                Some("api_key_pkey") => DBError::unique_key_violation("api_key_pkey"),
                Some("cluster_monitor_event_pkey") => {
                    DBError::unique_key_violation("cluster_monitor_event_pkey")
                }
                Some("pipeline_monitor_event_pkey") => {
                    DBError::unique_key_violation("pipeline_monitor_event_pkey")
                }
                Some("unique_hash") => DBError::duplicate_key(),
                Some(_constraint) => DBError::DuplicateName,
                None => DBError::DuplicateName,
            }
        } else {
            // Other database errors
            DBError::from(err)
        }
    } else {
        // It was a Postgres error which was not directly related to the database.
        // For example: network, parsing, serialization, TLS, I/O, timeouts etc.
        DBError::from(err)
    }
}

/// Checks whether the database error is because a foreign key constraint tenant_id to
/// the tenant table was not met. If this is the case, convert the error in a specialized
/// one which communicates clearly that the referenced tenant does not exist.
pub(crate) fn maybe_tenant_id_foreign_key_constraint_err(
    err: DBError,
    tenant_id: TenantId,
) -> DBError {
    if let DBError::PostgresError { error, .. } = &err {
        let db_err = error.as_db_error();
        if let Some(db_err) = db_err
            && db_err.code() == &tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION
            && let Some(constraint_name) = db_err.constraint()
            && constraint_name.ends_with("tenant_id_fkey")
        {
            return DBError::UnknownTenant { tenant_id };
        }
    }
    err
}

/// Maps a foreign-key violation on a `*user_id_fkey` constraint to a clear
/// `UnknownUser`, so assigning a role to a nonexistent user id names the cause
/// instead of surfacing a raw Postgres error. Other errors pass through
/// unchanged.
pub(crate) fn maybe_user_id_foreign_key_constraint_err(err: DBError, user_id: UserId) -> DBError {
    if let DBError::PostgresError { error, .. } = &err
        && let Some(db_err) = error.as_db_error()
        && db_err.code() == &tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION
        && let Some(constraint_name) = db_err.constraint()
        && constraint_name.ends_with("user_id_fkey")
    {
        return DBError::UnknownUser {
            user_id: user_id.to_string(),
        };
    }
    err
}
