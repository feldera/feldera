//! ClickHouse connectors, through the ClickHouse HTTP interface: [`input`]
//! reads a snapshot of a table, and [`output`] writes the changes to an
//! indexed view to a `ReplacingMergeTree` table.

use reqwest::RequestBuilder;

mod input;
mod output;
#[cfg(any(test, feature = "testing"))]
pub mod test;

pub use input::ClickHouseInputEndpoint;
pub use output::ClickHouseOutputEndpoint;

/// Quotes a ClickHouse identifier with backticks.
fn quote_identifier(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
}

/// `database`.`table`, with both identifiers quoted.
fn qualified_table(database: &str, table: &str) -> String {
    format!("{}.{}", quote_identifier(database), quote_identifier(table))
}

/// Adds the credentials of the ClickHouse user to `request`.
fn with_credentials(request: RequestBuilder, user: &str, password: Option<&str>) -> RequestBuilder {
    let request = request.header("X-ClickHouse-User", user);
    match password {
        Some(password) => request.header("X-ClickHouse-Key", password),
        None => request,
    }
}
