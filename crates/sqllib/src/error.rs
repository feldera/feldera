use thiserror::Error;

/// Error that may be produced by a function at runtime.
///
/// The message of an error can quote a value of the data, for example the
/// string that a cast refused. An error can also have a summary, which says
/// the same without the values: where the message has a value, the summary
/// has [`VALUE_WITHHELD`], so that a reader sees that a value was left out. A
/// log of the pipeline uses the summary (see
/// [`feldera_types::panic_summary`]); the error of the pipeline has the
/// message.
///
/// | Constructor | Summary |
/// |---|---|
/// | [`Self::with_summary`] | The given summary |
/// | [`Self::without_values`], [`Self::fixed`] | The message: it has no value |
/// | [`Self::from_string`], [`Self::from_strng`] | None: the message can quote values |
#[derive(Clone, Error, Debug)]
pub enum SqlRuntimeError {
    /// An error whose message can quote values of the data.
    #[error("{0}")]
    CustomError(String),
    /// An error with a summary.
    #[error("{message}")]
    Summarized { message: String, summary: String },
}

/// What a summary has in the place of a value of the data.
pub const VALUE_WITHHELD: &str = "[value withheld]";

/// The summary of an error that has none, because its message can quote
/// values: [`SqlRuntimeError::from_string`] gives such an error. No error of
/// this library needs it.
pub const SUMMARY_UNKNOWN: &str = "SQL runtime error (the message can quote a value of the data)";

impl SqlRuntimeError {
    /// Create a Boxed SqlRuntimeError from a message string.  The message can
    /// quote values of the data, so the error has no summary.
    pub fn from_string(message: String) -> Box<Self> {
        Box::new(SqlRuntimeError::CustomError(message))
    }

    /// An error whose `message` quotes values of the data. `summary` says the
    /// same without the values, with [`VALUE_WITHHELD`] where a value was.
    pub fn with_summary(summary: impl Into<String>, message: String) -> Box<Self> {
        Box::new(SqlRuntimeError::Summarized {
            message,
            summary: summary.into(),
        })
    }

    /// An error whose `message` has no value of the data, only names of types
    /// and constants. It is its own summary.
    pub fn without_values(message: String) -> Box<Self> {
        Box::new(SqlRuntimeError::Summarized {
            summary: message.clone(),
            message,
        })
    }

    /// An error with a fixed message.
    pub fn fixed(message: &'static str) -> Box<Self> {
        Self::without_values(message.to_string())
    }

    /// The message without values of the data, if the error has one.
    pub fn summary(&self) -> Option<&str> {
        match self {
            SqlRuntimeError::CustomError(_) => None,
            SqlRuntimeError::Summarized { summary, .. } => Some(summary),
        }
    }

    /// Create a Boxed SqlRuntimeError from a message slice
    pub fn from_strng(message: &str) -> Box<Self> {
        Box::new(SqlRuntimeError::CustomError(message.to_string()))
    }
}

pub type SqlResult<T> = Result<T, Box<SqlRuntimeError>>;

#[doc(hidden)]
// Convert a SqlResult<T> into a SqlResult<Option<T>>
pub(crate) fn r2o<T>(result: SqlResult<T>) -> SqlResult<Option<T>> {
    match result {
        Err(e) => Err(e),
        Ok(value) => Ok(Some(value)),
    }
}

#[doc(hidden)]
// If the data is Ok(None), convert it to Err, otherwise leave it unchanged
pub fn unwrap_sql_result<T>(data: SqlResult<Option<T>>) -> SqlResult<T> {
    match data {
        Err(e) => Err(e),
        Ok(None) => Err(SqlRuntimeError::fixed("NULL result produced")),
        Ok(Some(data)) => Ok(data),
    }
}

#[doc(hidden)]
pub fn wrap_sql_result<T>(data: T) -> SqlResult<T> {
    Ok(data)
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use super::{SUMMARY_UNKNOWN, SqlRuntimeError};
    use crate::SqlString;
    use crate::casts::{cast_to_i32_s, handle_error};
    use feldera_types::panic_summary::catch_with_summary;

    /// The panic of a failed cast has the message with the value, as before,
    /// and a summary without it.
    #[test]
    fn a_failed_cast_panics_with_its_message_and_a_summary() {
        let (payload, summary) =
            catch_with_summary(|| handle_error(cast_to_i32_s(SqlString::from_ref("abc-2136"))))
                .unwrap_err();
        let message = payload.downcast_ref::<String>().unwrap();
        assert!(message.contains("abc-2136"), "{message}");
        let summary = summary.unwrap();
        assert!(!summary.contains("abc-2136"), "{summary}");
        assert!(summary.contains("[value withheld]"), "{summary}");
        assert!(summary.contains("INTEGER"), "{summary}");
    }

    /// The code that the SQL compiler generates gives the SQL position. The
    /// summary keeps it: it tells an operator which expression failed.
    #[test]
    fn the_summary_keeps_the_sql_position() {
        use crate::casts::handle_error_with_position;
        use crate::source::{SourceMap, SourcePosition};
        use std::sync::LazyLock;

        static MAP: LazyLock<SourceMap> = LazyLock::new(|| {
            let mut map = SourceMap::new();
            map.insert("op", 1, SourcePosition::new(3, 12));
            map
        });
        let (payload, summary) = catch_with_summary(|| {
            handle_error_with_position(
                "op",
                1,
                &MAP,
                cast_to_i32_s(SqlString::from_ref("abc-2136")),
            )
        })
        .unwrap_err();
        let message = payload.downcast_ref::<String>().unwrap();
        assert!(message.starts_with("line 3 column 12: "), "{message}");
        assert!(message.contains("abc-2136"), "{message}");
        let summary = summary.unwrap();
        assert!(summary.starts_with("line 3 column 12: "), "{summary}");
        assert!(!summary.contains("abc-2136"), "{summary}");
    }

    #[test]
    fn an_error_without_a_summary_has_a_fixed_one_in_the_panic() {
        let error = SqlRuntimeError::from_string("bad value abc-2136".to_string());
        assert_eq!(error.summary(), None);
        let (payload, summary) = catch_with_summary(|| handle_error::<()>(Err(error))).unwrap_err();
        let message = payload.downcast_ref::<String>().unwrap();
        assert_eq!(message, "bad value abc-2136");
        assert_eq!(summary.as_deref(), Some(SUMMARY_UNKNOWN));
    }

    #[test]
    fn the_constructors_give_their_summary() {
        let error = SqlRuntimeError::with_summary(
            "Cannot convert [value withheld] to INTEGER".to_string(),
            "Cannot convert 'x' to INTEGER".to_string(),
        );
        assert_eq!(error.to_string(), "Cannot convert 'x' to INTEGER");
        assert_eq!(
            error.summary(),
            Some("Cannot convert [value withheld] to INTEGER")
        );
        let error = SqlRuntimeError::fixed("NULL result produced");
        assert_eq!(error.summary(), Some("NULL result produced"));
        assert_eq!(error.to_string(), "NULL result produced");
    }

    /// Each failed cast keeps the value in its message and not in its summary.
    /// This also finds a call of `with_summary` with its two arguments swapped.
    #[test]
    fn a_summary_never_quotes_the_value() {
        use crate::SqlDecimal;
        use crate::casts::*;

        const SECRET: &str = "zz-secret-2136";
        let s = || SqlString::from_ref(SECRET);
        let cases = vec![
            (cast_to_b_s(s()).unwrap_err(), SECRET.to_string()),
            (cast_to_Date_s(s()).unwrap_err(), SECRET.to_string()),
            (cast_to_Time_s(s()).unwrap_err(), SECRET.to_string()),
            (cast_to_Timestamp_s(s()).unwrap_err(), SECRET.to_string()),
            (cast_to_d_s(s()).unwrap_err(), SECRET.to_string()),
            (cast_to_i8_s(s()).unwrap_err(), SECRET.to_string()),
            (cast_to_i32_s(s()).unwrap_err(), SECRET.to_string()),
            (cast_to_u64_s(s()).unwrap_err(), SECRET.to_string()),
            (
                cast_to_SqlDecimal_s::<10, 2>(s()).unwrap_err(),
                SECRET.to_string(),
            ),
            (cast_to_Uuid_s(s()).unwrap_err(), SECRET.to_string()),
            (
                cast_to_ShortInterval_DAYS_i64(i64::MAX).unwrap_err(),
                i64::MAX.to_string(),
            ),
            (
                cast_to_SqlDecimal_SqlDecimal::<3, 0, 38, 0>(
                    SqlDecimal::<38, 0>::try_from(123456i64).unwrap(),
                )
                .unwrap_err(),
                "123456".to_string(),
            ),
        ];
        for (error, value) in cases {
            let message = error.to_string();
            let summary = error.summary().unwrap();
            assert!(message.contains(&value), "{message}");
            assert!(!summary.contains(&value), "{summary}");
        }
    }
}
