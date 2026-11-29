//! Render SQL provenance for a chain of scans, filters, projections and groups.

use super::{
    projection::{self, Field, Projection},
    Error,
};
use feldera_sql_rel_model::catalog::CatalogSchema;
use serde_json::Value;

/// The relational SQL printer can inline a projection or a grouping into an
/// existing SELECT. Keep the expressions separate so a subsequent group can
/// refer to its input by ordinal even when expressions contain commas or AS.
#[derive(Clone)]
pub(super) struct SelectSql {
    expressions: Vec<SqlExpression>,
    from: String,
    grouped: bool,
    joined: bool,
    aliases: usize,
}

#[derive(Clone)]
struct SqlExpression {
    text: String,
    precedence: u8,
    qualified_column: Option<String>,
}

impl SelectSql {
    pub(super) fn scan(
        origin: &Value,
        schema: &CatalogSchema,
        filtered: bool,
    ) -> Result<Self, Error> {
        let from = origin["sql"]
            .as_str()
            .and_then(|s| s.strip_prefix("SELECT *\n"))
            .ok_or_else(|| Error("missing FROM clause for relational input".into()))?
            .to_owned();
        Ok(Self {
            expressions: names(schema),
            from,
            grouped: false,
            joined: false,
            aliases: usize::from(filtered),
        })
    }

    pub(super) fn joined(
        from: String,
        inputs: [(&CatalogSchema, &str); 2],
        aliases: usize,
    ) -> Self {
        let mut expressions = Vec::new();
        for (schema, alias) in inputs {
            for column in &schema.columns {
                expressions.push(SqlExpression {
                    text: format!("`{alias}`.{}", projection::quote(&column.name.name)),
                    precedence: u8::MAX,
                    qualified_column: Some(column.name.name.clone()),
                });
            }
        }
        Self {
            expressions,
            from,
            grouped: false,
            joined: true,
            // A join exposes its input aliases. It introduces no alias of its own.
            aliases: aliases - 1,
        }
    }

    pub(super) fn derived(sql: &str, schema: &CatalogSchema) -> Self {
        Self {
            expressions: names(schema),
            from: format!("FROM ({sql}) AS `t`"),
            grouped: false,
            joined: false,
            aliases: 1,
        }
    }

    pub(super) fn column_sql(&self, index: usize, precedence: u8) -> Result<String, Error> {
        let expr = self
            .expressions
            .get(index)
            .ok_or_else(|| Error("column outside SELECT list".into()))?;
        Ok(if expr.precedence < precedence {
            format!("({})", expr.text)
        } else {
            expr.text.clone()
        })
    }

    pub(super) fn filter_join(
        &mut self,
        schema: &CatalogSchema,
        predicate: &str,
    ) -> Result<String, Error> {
        self.from.push_str("\nWHERE ");
        self.from.push_str(predicate);
        self.aliases += 1;
        if schema.columns.len() != self.expressions.len() {
            return Err(Error("join width differs from filter schema".into()));
        }
        let renamed = self
            .expressions
            .iter()
            .zip(&schema.columns)
            .any(|(e, c)| e.qualified_column.as_ref() != Some(&c.name.name));
        let columns = if renamed {
            self.expressions
                .iter()
                .zip(&schema.columns)
                .map(|(e, c)| format!("{} AS {}", e.text, projection::quote(&c.name.name)))
                .collect::<Vec<_>>()
                .join(", ")
        } else {
            "*".into()
        };
        Ok(format!("SELECT {columns}\n{}", self.from))
    }

    fn alias(&self) -> String {
        // The hinted scan is itself a SELECT. Calcite assigns it the first
        // derived-table alias, t, before visiting the filter and projection.
        format!("t{}", self.aliases - 1)
    }

    fn wrap(&mut self, input: &CatalogSchema) -> Result<(), Error> {
        let alias = self.alias();
        self.from = format!("FROM ({}) AS `{alias}`", self.render(input, true)?);
        self.expressions = names(input);
        if self.joined {
            // Calcite qualifies references when wrapping a multi-input SELECT.
            for (expression, column) in self.expressions.iter_mut().zip(&input.columns) {
                expression.text = format!("`{alias}`.{}", expression.text);
                expression.qualified_column = Some(column.name.name.clone());
            }
            self.joined = false;
        }
        self.grouped = false;
        Ok(())
    }

    pub(super) fn project(&mut self, project: &Projection<'_>) -> Result<(), Error> {
        if self.grouped
            && project
                .fields
                .iter()
                .all(|f| matches!(f, Field::Literal(_) | Field::NullableLiteral(_)))
        {
            self.wrap(project.input)?;
        }
        let input = |index| {
            self.expressions
                .get(index)
                .ok_or_else(|| Error("projection outside grouped input".into()))
        };
        self.expressions = project
            .fields
            .iter()
            .map(|field| {
                Ok(match field {
                    Field::Column(i) => input(*i)?.clone(),
                    Field::ArraySlice(call) => SqlExpression {
                        text: call.sql(|i| Ok(input(i)?.text.clone()))?,
                        precedence: u8::MAX,
                        qualified_column: None,
                    },
                    Field::ArrayTransform(call) => SqlExpression {
                        text: call.sql(|i| Ok(input(i)?.text.clone()))?,
                        precedence: u8::MAX,
                        qualified_column: None,
                    },
                    Field::Computed(call) => SqlExpression {
                        text: call.sql(&|i, precedence| {
                            let expr = input(i)?;
                            Ok(if expr.precedence < precedence {
                                format!("({})", expr.text)
                            } else {
                                expr.text.clone()
                            })
                        })?,
                        precedence: call.precedence(),
                        qualified_column: None,
                    },
                    value => SqlExpression {
                        text: value.expression_sql(project.input)?,
                        precedence: u8::MAX,
                        qualified_column: None,
                    },
                })
            })
            .collect::<Result<_, Error>>()?;
        self.aliases += 1;
        Ok(())
    }

    pub(super) fn group(
        &mut self,
        keys: &[u32],
        aggregates: &[super::grouping::Call],
        input: &CatalogSchema,
        projected_input: bool,
    ) -> Result<(), Error> {
        // RelToSqlConverter can inline a global aggregate over a projected
        // grouped expression. Another GROUP BY needs a derived SELECT.
        if self.grouped && (!keys.is_empty() || !projected_input) {
            self.wrap(input)?;
        }
        let mut outputs: Vec<_> = keys
            .iter()
            .map(|&i| {
                self.expressions
                    .get(i as usize)
                    .cloned()
                    .ok_or_else(|| Error("grouping key outside input".into()))
            })
            .collect::<Result<_, _>>()?;
        if !keys.is_empty() {
            self.from.push_str("\nGROUP BY ");
            self.from.push_str(
                &outputs
                    .iter()
                    .map(|e| e.text.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
            );
        }
        for aggregate in aggregates {
            let text = aggregate.sql(|i| {
                self.expressions
                    .get(i as usize)
                    .map(|expr| expr.text.as_str())
                    .ok_or_else(|| Error("aggregate column outside input".into()))
            })?;
            outputs.push(SqlExpression {
                text,
                precedence: u8::MAX,
                qualified_column: None,
            });
        }
        self.expressions = outputs;
        self.grouped = true;
        self.aliases += 1;
        Ok(())
    }

    pub(super) fn sql(&self, schema: &CatalogSchema) -> Result<String, Error> {
        self.render(schema, false)
    }

    fn render(&self, schema: &CatalogSchema, derived_table: bool) -> Result<String, Error> {
        if schema.columns.len() != self.expressions.len() {
            return Err(Error("SELECT list width differs from relation".into()));
        }
        let list = self
            .expressions
            .iter()
            .zip(&schema.columns)
            .map(|(expr, col)| {
                let name = &col.name.name;
                let quoted = projection::quote(name);
                if expr.qualified_column.as_ref() == Some(name) {
                    expr.text.clone()
                } else if derived_table && expr.text != quoted {
                    format!("{} AS {quoted}", expr.text)
                } else {
                    projection::aliased(expr.text.clone(), name)
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        Ok(format!("SELECT {list}\n{}", self.from))
    }
}

fn names(schema: &CatalogSchema) -> Vec<SqlExpression> {
    schema
        .columns
        .iter()
        .map(|col| SqlExpression {
            text: projection::quote(&col.name.name),
            precedence: u8::MAX,
            qualified_column: None,
        })
        .collect()
}
