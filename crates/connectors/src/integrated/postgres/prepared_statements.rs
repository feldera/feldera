use super::error::BackoffError;
use crate::util::truncate_ellipse_middle;
use feldera_types::{
    program_schema::Relation,
    transport::postgres::{
        PostgresColumnInsert, PostgresColumnUpdate, PostgresExtraColumn, PostgresWriteMode,
        PostgresWriterConfig,
    },
};
use itertools::Itertools;
use postgres::Statement;

/// Maximum length of a generated query echoed back in an error message.
///
/// A query names every column of the target table, so a wide table yields a
/// query too long to keep in the error list served by `/stats`.
const MAX_QUERY_LEN_IN_ERRMSG: usize = 2048;

#[derive(Debug, Default)]
struct RawQueries {
    insert: String,
    upsert: String,
    delete: String,
}

impl RawQueries {
    fn new(key_schema: &Relation, value_schema: &Relation, config: &PostgresWriterConfig) -> Self {
        let table = &config.table;
        let keys: Vec<String> = key_schema
            .fields
            .iter()
            .map(|f| f.name.sql_name())
            .collect();

        let view_columns: Vec<String> = value_schema
            .fields
            .iter()
            .map(|f| f.name.sql_name())
            .collect();
        // The view supplies the same columns for both operations. Extra
        // columns can have different policies for INSERT and UPDATE.
        let mut insert_columns = view_columns.clone();
        let mut update_from_source = view_columns;
        let mut policy_assignments = Vec::new();
        for column in &config.extra_columns {
            let name = quote_identifier(column.name());
            match column {
                PostgresExtraColumn::RuntimeValue(_) => {
                    insert_columns.push(name.clone());
                    update_from_source.push(name);
                }
                PostgresExtraColumn::Policy(policy) => {
                    match policy.on_insert {
                        // Omit the column rather than selecting NULL (#6694).
                        PostgresColumnInsert::Default => (),
                    }
                    match policy.on_update {
                        None => (),
                        Some(PostgresColumnUpdate::Default) => {
                            policy_assignments.push(format!("{name} = DEFAULT"));
                        }
                    }
                }
            }
        }

        // CDC rows also carry the op/ts metadata columns.
        if matches!(config.mode, PostgresWriteMode::Cdc) {
            insert_columns.push(format!(r#""{}""#, config.cdc_op_column));
            insert_columns.push(format!(r#""{}""#, config.cdc_ts_column));
        }
        let insert_columns = insert_columns.join(", ");

        // UPDATE reads from the input row; ON CONFLICT reads from EXCLUDED.
        let update_assignments = |source: &str| {
            update_from_source
                .iter()
                .map(|name| format!("{name} = {source}.{name}"))
                .chain(policy_assignments.iter().cloned())
                .join(", ")
        };

        let mut raw_queries = RawQueries::default();

        // The conflict clause of a materialized INSERT. Unused in CDC mode.
        let on_conflict = if config.on_conflict_do_nothing {
            " DO NOTHING".to_owned()
        } else {
            let keys = keys.join(", ");

            let columns = update_assignments("EXCLUDED");

            format!(" ({keys}) DO UPDATE SET {columns}")
        };

        match config.mode {
            PostgresWriteMode::Cdc => {
                // In CDC mode, everything is an INSERT into the event log
                raw_queries.insert = format!(
                    r#"INSERT INTO "{table}" ({insert_columns}) SELECT {insert_columns} FROM jsonb_populate_recordset(NULL::"{table}", $1::jsonb)"#,
                );
                // For CDC mode, upsert and delete operations also use INSERT
                raw_queries.upsert = raw_queries.insert.clone();
                raw_queries.delete = raw_queries.insert.clone();
            }
            PostgresWriteMode::Materialized => {
                raw_queries.insert = format!(
                    r#"INSERT INTO "{table}" ({insert_columns}) SELECT {insert_columns} FROM jsonb_populate_recordset(NULL::"{table}", $1::jsonb) ON CONFLICT {on_conflict}"#,
                );
            }
        }

        // Only generate DELETE and UPDATE queries for normal mode
        if matches!(config.mode, PostgresWriteMode::Materialized) {
            {
                let (table_keys, d_keys): (Vec<_>, Vec<_>) = keys
                    .iter()
                    .map(|k| (format!(r#" "{table}".{k} "#), format!("d.{k}")))
                    .unzip();

                raw_queries.delete = format!(
                    r#"DELETE FROM "{table}" USING (SELECT {} FROM jsonb_populate_recordset(NULL::"{table}", $1::jsonb)) as d where ({}) = ({})"#,
                    keys.iter()
                        .map(|k| k.as_str())
                        .collect::<Vec<_>>()
                        .join(", "),
                    table_keys.join(", "),
                    d_keys.join(", "),
                );
            }

            {
                let table_alias = "t";
                let new_alias = "n";
                let columns = update_assignments(new_alias);

                let (table_fields, new_fields): (Vec<_>, Vec<_>) = keys
                    .iter()
                    .map(|f| (format!("{table_alias}.{f}"), format!("{new_alias}.{f}")))
                    .unzip();

                let table_fields = table_fields.join(", ");
                let new_fields = new_fields.join(", ");

                raw_queries.upsert = if config.on_conflict_do_nothing {
                    // The table can have no unique index on the key, and
                    // `ON CONFLICT (key)` needs one: a plain UPDATE.
                    format!(
                        r#"UPDATE "{table}" AS {table_alias} SET {columns} FROM (SELECT * FROM jsonb_populate_recordset(NULL::"{table}", $1::jsonb)) AS {new_alias} WHERE ({table_fields}) = ({new_fields})"#,
                    )
                } else {
                    // UPDATE the rows that are there, then INSERT only the rows
                    // that are not, for example a row that an earlier batch
                    // failed to write. An INSERT of a row that is there would check NOT
                    // NULL on columns the view does not write, and use a value
                    // of each sequence.
                    let updated_alias = "u";
                    let updated_fields = keys
                        .iter()
                        .map(|f| format!("{updated_alias}.{f}"))
                        .join(", ");
                    format!(
                        r#"WITH {new_alias} AS (SELECT * FROM jsonb_populate_recordset(NULL::"{table}", $1::jsonb)), {updated_alias} AS (UPDATE "{table}" AS {table_alias} SET {columns} FROM {new_alias} WHERE ({table_fields}) = ({new_fields}) RETURNING {table_fields}) INSERT INTO "{table}" ({insert_columns}) SELECT {insert_columns} FROM {new_alias} WHERE NOT EXISTS (SELECT 1 FROM {updated_alias} WHERE ({updated_fields}) = ({new_fields})) ON CONFLICT {on_conflict}"#,
                    )
                };
            }
        }

        raw_queries
    }
}

/// Quotes `name` as a PostgreSQL identifier, preserving its case.
fn quote_identifier(name: &str) -> String {
    format!(r#""{}""#, name.replace('"', r#""""#))
}

/// A connection that can prepare a statement of the connector.
pub(super) trait Prepare {
    /// Prepares `query`, which has one parameter of type `VARCHAR`.
    fn prepare(&mut self, query: &str) -> Result<Statement, BackoffError>;
}

#[derive(Debug)]
pub(super) struct PreparedStatements {
    pub insert: Statement,
    pub upsert: Statement,
    pub delete: Statement,
}

impl PreparedStatements {
    pub fn new<Guard>(
        key_schema: &Relation,
        value_schema: &Relation,
        config: &PostgresWriterConfig,
        client: &mut impl Prepare,
        start_call: impl Fn() -> Guard,
    ) -> Result<Self, BackoffError> {
        let raw_queries = RawQueries::new(key_schema, value_schema, config);

        let err_msg = "\nPlease ensure all field names that are quoted in PostgreSQL are quoted correctly in Feldera as well";

        let mut prepare = |name: &str, query: &str| {
            let result = {
                let _call = start_call();
                client.prepare(query)
            };
            result.map_err(|e| {
                e.context(format!(
                    "failed to prepare {name} statement: `{}`: {err_msg}",
                    truncate_ellipse_middle(query, MAX_QUERY_LEN_IN_ERRMSG)
                ))
            })
        };
        Ok(Self {
            insert: prepare("insert", &raw_queries.insert)?,
            upsert: prepare("update", &raw_queries.upsert)?,
            delete: prepare("delete", &raw_queries.delete)?,
        })
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use feldera_types::program_schema::{ColumnType, Field};
    use std::collections::BTreeMap;

    fn relation(name: &str, columns: &[&str]) -> Relation {
        Relation::new(
            name.into(),
            columns
                .iter()
                .map(|c| Field::new((*c).into(), ColumnType::varchar(true)))
                .collect(),
            false,
            BTreeMap::new(),
        )
    }

    fn writer_config(mode: PostgresWriteMode, extra_columns: &[&str]) -> PostgresWriterConfig {
        writer_config_from_json(mode, serde_json::json!(extra_columns))
    }

    fn writer_config_from_json(
        mode: PostgresWriteMode,
        extra_columns: serde_json::Value,
    ) -> PostgresWriterConfig {
        serde_json::from_value(serde_json::json!({
            "uri": "postgres://localhost",
            "table": "t",
            "mode": mode.to_string(),
            "extra_columns": extra_columns,
        }))
        .unwrap()
    }

    /// A materialized config with one runtime-value column, `audit`, and one
    /// column, `updated_at`, that resets to its default on update.
    fn config_with_update_default() -> PostgresWriterConfig {
        writer_config_from_json(
            PostgresWriteMode::Materialized,
            serde_json::json!(["audit", {"name": "updated_at", "on_update": "default"}]),
        )
    }

    #[test]
    fn insert_omits_columns_with_default_on_insert() {
        let queries = RawQueries::new(
            &relation("k", &["id"]),
            &relation("v", &["id", "name"]),
            &config_with_update_default(),
        );

        for query in [&queries.insert, &queries.upsert] {
            assert!(
                query.contains(
                    r#"INSERT INTO "t" (id, name, "audit") SELECT id, name, "audit" FROM"#
                ),
                "{query}"
            );
        }
    }

    #[test]
    fn updates_reset_columns_with_default_on_update() {
        let queries = RawQueries::new(
            &relation("k", &["id"]),
            &relation("v", &["id", "name"]),
            &config_with_update_default(),
        );

        let conflict_update = r#"DO UPDATE SET id = EXCLUDED.id, name = EXCLUDED.name, "audit" = EXCLUDED."audit", "updated_at" = DEFAULT"#;
        assert!(
            queries.insert.ends_with(conflict_update),
            "{}",
            queries.insert
        );
        assert!(
            queries.upsert.ends_with(conflict_update),
            "{}",
            queries.upsert
        );
        assert!(
            queries.upsert.contains(
                r#"UPDATE "t" AS t SET id = n.id, name = n.name, "audit" = n."audit", "updated_at" = DEFAULT FROM n"#
            ),
            "{}",
            queries.upsert
        );
        assert!(!queries.delete.contains("DEFAULT"), "{}", queries.delete);
    }

    // An insert that `on_conflict_do_nothing` ignores leaves the row alone,
    // but an update still resets the column.
    #[test]
    fn ignored_inserts_do_not_reset_columns() {
        let mut config = config_with_update_default();
        config.on_conflict_do_nothing = true;
        let queries = RawQueries::new(
            &relation("k", &["id"]),
            &relation("v", &["id", "name"]),
            &config,
        );

        assert!(queries.insert.ends_with("DO NOTHING"), "{}", queries.insert);
        assert!(!queries.insert.contains("DEFAULT"), "{}", queries.insert);
        assert!(
            queries.upsert.starts_with(r#"UPDATE "t" AS t SET"#)
                && queries.upsert.contains(r#""updated_at" = DEFAULT FROM"#),
            "{}",
            queries.upsert
        );
    }

    #[test]
    fn extra_column_names_are_quoted_and_escaped() {
        assert_eq!(quote_identifier("Updated At"), r#""Updated At""#);
        assert_eq!(quote_identifier(r#"a"b"#), r#""a""b""#);

        let queries = RawQueries::new(
            &relation("k", &["id"]),
            &relation("v", &["id"]),
            &writer_config_from_json(
                PostgresWriteMode::Materialized,
                serde_json::json!([
                    r#"Batch"Label"#,
                    {"name": r#"Updated"At"#, "on_update": "default"}
                ]),
            ),
        );
        assert!(
            queries.insert.contains(r#"(id, "Batch""Label")"#)
                && queries.insert.contains(r#""Updated""At" = DEFAULT"#),
            "{}",
            queries.insert
        );
    }

    // INSERT lists supplied columns, never SELECT * (#6694).
    #[test]
    fn materialized_insert_lists_supplied_columns() {
        let key = relation("k", &["id"]);
        let value = relation("v", &["id", "name"]);
        let queries = RawQueries::new(
            &key,
            &value,
            &writer_config(PostgresWriteMode::Materialized, &["audit"]),
        );

        assert!(!queries.insert.contains("SELECT *"), "{}", queries.insert);
        assert!(queries.insert.contains(r#"(id, name, "audit")"#));
        assert!(queries.insert.contains(r#"SELECT id, name, "audit" FROM"#));
        assert!(!queries.insert.contains("= DEFAULT"));
        assert!(!queries.upsert.contains("= DEFAULT"));
    }

    // Case-sensitive columns stay quoted.
    #[test]
    fn materialized_insert_quotes_case_sensitive_columns() {
        let key = relation("k", &[r#""Id""#]);
        let value = relation("v", &[r#""Id""#, r#""Name""#]);
        let queries = RawQueries::new(
            &key,
            &value,
            &writer_config(PostgresWriteMode::Materialized, &[]),
        );

        assert!(queries.insert.contains(r#"("Id", "Name")"#));
        assert!(queries.insert.contains(r#"SELECT "Id", "Name" FROM"#));
    }

    // CDC INSERT also lists the op/ts metadata columns.
    #[test]
    fn cdc_insert_lists_supplied_and_metadata_columns() {
        let key = relation("k", &["id"]);
        let value = relation("v", &["id", "name"]);
        let queries = RawQueries::new(&key, &value, &writer_config(PostgresWriteMode::Cdc, &[]));

        assert!(!queries.insert.contains("SELECT *"));
        assert!(
            queries
                .insert
                .contains(r#"(id, name, "__feldera_op", "__feldera_ts")"#)
        );
        assert!(
            queries
                .insert
                .contains(r#"SELECT id, name, "__feldera_op", "__feldera_ts" FROM"#)
        );
        assert_eq!(queries.insert, queries.upsert);
        assert_eq!(queries.insert, queries.delete);
    }

    #[test]
    fn materialized_update_writes_the_whole_row() {
        let key = relation("k", &["id"]);
        let value = relation("v", &["id", "name"]);
        let queries = RawQueries::new(
            &key,
            &value,
            &writer_config(PostgresWriteMode::Materialized, &[]),
        );
        // The rows that are there get an UPDATE, the others an INSERT.
        assert!(
            queries.upsert.starts_with("WITH n AS ")
                && queries.upsert.contains("u AS (UPDATE ")
                && queries
                    .upsert
                    .contains("WHERE NOT EXISTS (SELECT 1 FROM u ")
                && queries.upsert.contains("ON CONFLICT  (id) DO UPDATE SET"),
            "{}",
            queries.upsert
        );

        let mut config = writer_config(PostgresWriteMode::Materialized, &[]);
        config.on_conflict_do_nothing = true;
        let queries = RawQueries::new(&key, &value, &config);
        assert!(queries.upsert.starts_with("UPDATE "), "{}", queries.upsert);
    }
}
