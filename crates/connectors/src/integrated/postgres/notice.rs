//! Notices that the PostgreSQL server sends on a connection.
//!
//! The drivers log the text of each notice at `info`. A trigger can put record
//! values in that text (`RAISE NOTICE 'key %', NEW.id`), so the connectors log
//! notices with [`log_notice`] instead: the text goes to `debug` only.

use feldera_types::error::debug_detail;
use feldera_types::library_error::LibraryError;
use feldera_types::secret_redaction::secret_redactor;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_postgres::error::DbError;
use tokio_postgres::{AsyncMessage, Connection};
use tracing::{debug, info};

/// Logs a notice: its severity and SQLSTATE code at `info`, its text at `debug`.
pub(super) fn log_notice(endpoint_name: &str, notice: &DbError) {
    log_notice_parts(
        endpoint_name,
        notice.severity(),
        notice.code().code(),
        notice.message(),
    );
}

fn log_notice_parts(endpoint_name: &str, severity: &str, code: &str, message: &str) {
    info!(
        "postgres {endpoint_name}: the server sent a notice ({severity}, SQLSTATE {code}); \
         its text is in the log at the debug level"
    );
    debug!(
        target: feldera_types::constants::USER_DATA_LOG_TARGET,
        "postgres {endpoint_name}: notice: {}",
        debug_detail(&secret_redactor().redact(message))
    );
}

/// Drives `connection` as `connection.await` does, but logs each notice with
/// [`log_notice`].
pub(super) async fn drive_connection<S, T>(
    endpoint_name: &str,
    mut connection: Connection<S, T>,
) -> Result<(), LibraryError>
where
    S: AsyncRead + AsyncWrite + Unpin,
    T: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        match std::future::poll_fn(|cx| connection.poll_message(cx)).await {
            Some(Ok(AsyncMessage::Notice(notice))) => log_notice(endpoint_name, &notice),
            Some(Ok(_)) => {}
            Some(Err(error)) => return Err(LibraryError::wrap(error)),
            None => return Ok(()),
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use super::log_notice_parts;
    use crate::test::log_capture::Log;

    #[test]
    fn the_text_of_a_notice_is_at_debug_only() {
        let log = Log::default();
        let _guard = log.set_default();
        log_notice_parts("out", "NOTICE", "00000", "accepted key customer-2136");
        let (info, debug) = (log.info_and_above(), log.debug());
        assert!(info.contains("SQLSTATE 00000"), "{info}");
        assert!(!info.contains("customer-2136"), "{info}");
        assert!(debug.contains("customer-2136"), "{debug}");
    }
}
