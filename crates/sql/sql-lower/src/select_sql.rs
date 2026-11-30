//! Render SQL provenance for a chain of scans, filters, projections and groups.

use super::{
    Error,
    projection::{self, Field, Projection},
};
use feldera_sql_rel_model::catalog::CatalogSchema;
use serde_json::Value;

/// The relational SQL printer can inline a projection or a grouping into an
/// existing SELECT. Keep the expressions separate so a subsequent group can
/// refer to its input by ordinal even when expressions contain commas or AS.
#[derive(Clone)]
pub(super) struct SelectSql {
    expressions: Vec<SqlExpression>,
    from: FromClause,
    grouped: bool,
    joined: bool,
    aliases: usize,
    offset: usize,
    has_join: bool,
    pub(super) has_lateral: bool,
}

/// A wrapped SELECT gets its alias from the enclosing SQL printer. Keep the
/// alias separate from identifiers and literals supplied by the SQL program.
#[derive(Clone)]
enum FromClause {
    Sql(String),
    Unnest {
        input: String,
        modifier: &'static str,
        aliases: String,
        suffix: String,
    },
    Wrapped {
        columns: String,
        input: Box<FromClause>,
        alias: usize,
        suffix: String,
    },
}

pub(super) fn table_alias(index: usize) -> String {
    match index.checked_sub(1) {
        Some(suffix) => format!("t{suffix}"),
        None => "t".into(),
    }
}

impl FromClause {
    fn render(&self, offset: usize) -> String {
        match self {
            Self::Sql(sql) => sql.clone(),
            Self::Unnest {
                input,
                modifier,
                aliases,
                suffix,
            } => format!(
                "FROM UNNEST(({input})){modifier} AS `{}` ({aliases}){suffix}",
                table_alias(1 + offset)
            ),
            Self::Wrapped {
                columns,
                input,
                alias,
                suffix,
            } => format!(
                "FROM (SELECT {columns}\n{}) AS `{}`{suffix}",
                input.render(offset),
                table_alias(alias + offset)
            ),
        }
    }

    fn push_str(&mut self, text: &str) {
        match self {
            Self::Sql(sql)
            | Self::Wrapped { suffix: sql, .. }
            | Self::Unnest { suffix: sql, .. } => sql.push_str(text),
        }
    }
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
            from: FromClause::Sql(from),
            grouped: false,
            joined: false,
            has_join: false,
            has_lateral: false,
            offset: 0,
            aliases: usize::from(filtered),
        })
    }

    pub(super) fn joined(
        from: String,
        columns: Vec<(String, String)>,
        aliases: usize,
        offset: usize,
        has_lateral: bool,
    ) -> Self {
        Self {
            expressions: columns
                .into_iter()
                .map(|(text, name)| SqlExpression {
                    text,
                    precedence: u8::MAX,
                    qualified_column: Some(name),
                })
                .collect(),
            from: FromClause::Sql(from),
            grouped: false,
            joined: true,
            has_join: true,
            has_lateral,
            offset,
            // Calcite allocates aliases for join operands but not the join itself.
            aliases: aliases - 1,
        }
    }

    pub(super) fn join_columns(&self) -> Result<Vec<(String, String)>, Error> {
        self.expressions
            .iter()
            .map(|col| {
                Ok((
                    col.text.clone(),
                    col.qualified_column
                        .clone()
                        .ok_or_else(|| Error("expected a named join column".into()))?,
                ))
            })
            .collect()
    }
    pub(super) fn unnest(input: &str, columns: &[&str], ordinality: bool) -> Self {
        let names = columns
            .iter()
            .copied()
            .chain(ordinality.then_some("ORDINALITY"));
        let expressions = names
            .clone()
            .map(|name| SqlExpression {
                text: projection::quote(name),
                precedence: u8::MAX,
                qualified_column: None,
            })
            .collect();
        Self {
            expressions,
            from: FromClause::Unnest {
                input: input.into(),
                modifier: if ordinality { " WITH ORDINALITY" } else { "" },
                aliases: names.map(projection::quote).collect::<Vec<_>>().join(", "),
                suffix: String::new(),
            },
            grouped: false,
            joined: false,
            has_join: false,
            has_lateral: false,
            offset: 0,
            aliases: 1,
        }
    }

    pub(super) fn lateral(
        from: String,
        columns: Vec<(&str, &str)>,
        aliases: usize,
        offset: usize,
    ) -> Self {
        let expressions = columns
            .into_iter()
            .map(|(alias, name)| SqlExpression {
                text: format!("{}.{}", projection::quote(alias), projection::quote(name)),
                precedence: u8::MAX,
                qualified_column: Some(name.into()),
            })
            .collect();
        Self {
            expressions,
            from: FromClause::Sql(from),
            grouped: false,
            joined: true,
            has_join: true,
            has_lateral: true,
            offset,
            aliases,
        }
    }

    pub(super) fn derived(sql: &str, schema: &CatalogSchema, alias: usize) -> Self {
        Self {
            expressions: names(schema),
            from: FromClause::Sql(format!("FROM ({sql}) AS `{}`", table_alias(alias))),
            grouped: false,
            joined: false,
            has_join: false,
            has_lateral: false,
            offset: 0,
            aliases: alias + 1,
        }
    }

    pub(super) fn filtered_values(origin: &Value, schema: &CatalogSchema) -> Result<Self, Error> {
        let mut select = Self::scan(origin, schema, false)?;
        select.from = FromClause::Wrapped {
            columns: "*".into(),
            input: Box::new(select.from),
            alias: 0,
            suffix: String::new(),
        };
        Ok(select)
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

    pub(super) fn filter(
        &mut self,
        schema: &CatalogSchema,
        predicate: &str,
        join_input: bool,
    ) -> Result<String, Error> {
        self.from.push_str("\nWHERE ");
        self.from.push_str(predicate);
        self.aliases += 1;
        if schema.columns.len() != self.expressions.len() {
            return Err(Error("join width differs from filter schema".into()));
        }
        let renamed = join_input
            && self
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
        Ok(format!(
            "SELECT {columns}\n{}",
            self.from.render(self.offset)
        ))
    }

    pub(super) fn add_window_column(&mut self, sql: String) {
        self.expressions.push(SqlExpression {
            text: sql,
            precedence: u8::MAX,
            qualified_column: None,
        });
        self.aliases += 1;
    }

    pub(super) fn alias_count(&self) -> usize {
        self.aliases
    }

    fn alias(&self) -> String {
        // The hinted scan is itself a SELECT. Calcite assigns it the first
        // derived-table alias, t, before visiting the filter and projection.
        table_alias(self.aliases + self.offset)
    }

    pub(super) fn wrap(&mut self, input: &CatalogSchema) -> Result<(), Error> {
        let alias = self.alias();
        let columns = self.columns(input, true)?;
        let inner = std::mem::replace(&mut self.from, FromClause::Sql(String::new()));
        self.from = FromClause::Wrapped {
            columns,
            input: Box::new(inner),
            alias: self.aliases,
            suffix: String::new(),
        };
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
        self.render_sql(schema, true)
    }

    pub(super) fn derived_projection(&self, schema: &CatalogSchema) -> Result<String, Error> {
        Ok(format!(
            "SELECT {}\n{}",
            self.columns(schema, true)?,
            self.from.render(self.offset)
        ))
    }

    pub(super) fn render_sql(
        &self,
        schema: &CatalogSchema,
        projected: bool,
    ) -> Result<String, Error> {
        let list = if projected {
            self.columns(schema, false)?
        } else {
            "*".into()
        };
        Ok(format!("SELECT {list}\n{}", self.from.render(self.offset)))
    }

    fn columns(&self, schema: &CatalogSchema, derived_table: bool) -> Result<String, Error> {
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
        Ok(list)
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

impl super::view::Query<'_> {
    /// Re-render generated identifiers in the parent's alias scope. User column
    /// names and literals can themselves be spelled like a generated alias.
    pub(super) fn select_in_scope(
        &self,
        root: u32,
        schema: &CatalogSchema,
        offset: usize,
    ) -> Result<SelectSql, Error> {
        use feldera_sql_rel_model::relation_properties::Properties;
        let original = self
            .producer(root)?
            .select
            .as_ref()
            .ok_or_else(|| Error("missing SELECT for join input".into()))?;
        if !original.has_lateral && (offset == 0 || !original.has_join) {
            let mut select = original.clone();
            select.offset = offset;
            return Ok(select);
        }
        let program = self.program;
        let properties = &program.properties.relations[root as usize].fields;
        if let Properties::Uncollect { .. } = properties {
            return Ok(super::uncollect::lateral_select(self, root, schema, offset)?.0);
        }
        if let Properties::Join { join_kind, .. } = properties {
            return super::join::select_in_scope(self, root, schema, *join_kind, offset);
        }
        let [child] = program.producers.relations[root as usize].inputs.as_slice() else {
            return Err(Error("expected one input above a join".into()));
        };
        let input = projection::input_schema(program, *child, schema)?;
        let mut select = self.select_in_scope(*child, &input, offset)?;
        let child_form = program.producers.relations[*child as usize].form;
        match properties {
            Properties::Project { .. } => {
                let (_, fields) = projection::projected_fields(program, root, schema)?;
                let fields = fields.ok_or_else(|| Error("missing projection fields".into()))?;
                select.project(&Projection {
                    input: &input,
                    output: schema,
                    fields: &fields,
                })?;
            }
            Properties::Filter { .. } => {
                let (_, predicate) = super::filter::Predicate::resolve(program, root)?;
                predicate
                    .ok_or_else(|| Error("missing filter predicate".into()))?
                    .select_sql(&mut select, schema, child_form)?;
            }
            Properties::Aggregate { group, calls, .. } => {
                let aggregates = calls
                    .iter()
                    .map(|c| super::grouping::Call::from_call(program, c))
                    .collect::<Result<Vec<_>, _>>()?;
                select.group(
                    group,
                    &aggregates,
                    &input,
                    child_form
                        == feldera_sql_rel_model::input_producers::RelationForm::LogicalProject,
                )?;
            }
            _ => return Err(Error("unsupported relational SELECT above a join".into())),
        }
        Ok(select)
    }
}
