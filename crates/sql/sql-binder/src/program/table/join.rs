//! Resolve the two input scopes of a binary table join. Its ON condition sees
//! the declared types. Its SELECT list sees the null extension of outer joins.
mod selection;

use super::{
    BoundQuery, DeclarationTokens, Failure, Projection, QueryText, TableColumn, append_table_scan,
    column_projection, declared_columns, filter::boolean, identity_projection, insert_row_fields,
    projection_item, render_column, render_projection, unsupported,
};
use crate::{
    Expr, Select, SelectItem, Spanned, TableFactor, TableInput, Value,
    frel::CALCITE,
    local_name,
    program::{
        OutputNames,
        graph::{
            ProjectInput, ProjectValue, TableOperand, append_join, append_project_on, insert_type,
        },
        projected_row, without_parentheses,
    },
};
use feldera_sql_rel_model::{
    TypeId, diagnostics::FrontendWarning, expression_objects::ObjectPosition,
    literals::LiteralValue, program::Program, relation_metadata::Hint,
    relation_properties::JoinKind, types::TypeKind,
};
use sqlparser_064::ast::{
    BinaryOperator, JoinConstraint, JoinOperator, SelectItemQualifiedWildcardKind, TableWithJoins,
    WildcardAdditionalOptions,
};

struct Input {
    table: TableInput,
    columns: Vec<TableColumn>,
    scan: u32,
}

impl Input {
    fn bind(
        program: &mut Program,
        factor: &TableFactor,
        tokens: &DeclarationTokens<'_>,
    ) -> Result<Self, Failure> {
        let table = crate::table_factor_input(factor, false)?;
        let (schema, columns) = declared_columns(program, &table)?;
        let row = insert_row_fields(
            program,
            columns.iter().map(|c| (c.name.name.as_str(), c.ty)),
        );
        let hint = Hint {
            name: "alias".into(),
            position: tokens.coordinates(factor.span())?,
            inherit_path: vec![],
            list: vec![table.qualifier.clone()],
            options: vec![],
        };
        let scan = append_table_scan(program, schema, row, table.name.clone(), hint)?;
        Ok(Self {
            table,
            columns,
            scan,
        })
    }

    fn sql(&self, quoted: bool) -> String {
        let table = &self.table.name;
        let alias = &self.table.qualifier;
        if quoted {
            format!("`schema`.`{table}` AS `{alias}`")
        } else {
            format!("schema.{table} AS {alias}")
        }
    }
}

struct Field<'a> {
    column: &'a TableColumn,
    qualifier: &'a str,
    index: usize,
    output: TypeId,
}

fn resolve<'a>(
    fields: &'a [Field<'a>],
    expr: &Expr,
    tokens: &DeclarationTokens<'_>,
) -> Result<&'a Field<'a>, Failure> {
    let (qualifier, id) = match without_parentheses(expr).0 {
        Expr::Identifier(id) => (None, id),
        Expr::CompoundIdentifier(ids) => match ids.as_slice() {
            [q, id] if q.quote_style.is_none() => (Some(q.value.to_lowercase()), id),
            _ => return Err(unsupported("expected a column of a join input")),
        },
        _ => return Err(unsupported("expected a join column")),
    };
    let name = super::name(&id.value);
    let mut matches = fields.iter().filter(|f| {
        id.quote_style.is_none()
            && f.column.name == name
            && qualifier.as_deref().is_none_or(|q| f.qualifier == q)
    });
    let field = matches
        .next()
        .ok_or_else(|| unsupported("unknown column in join"))?;
    if matches.next().is_some() {
        return Err(tokens.compilation_error(
            tokens.literal_position(expr)?,
            format!("Column '{}' is ambiguous", name.name),
        ));
    }
    Ok(field)
}

fn projection(
    select: &Select,
    fields: &[Field<'_>],
    tokens: &DeclarationTokens<'_>,
) -> Result<Vec<Projection>, Failure> {
    let mut names = OutputNames::default();
    let mut result = Vec::new();
    let project = |field: &Field, alias| {
        let mut p = column_projection(field.index, field.column, field.qualifier, alias);
        p.value = ProjectValue::Column(ProjectInput {
            field: field.index as u32,
            ty: field.output,
        });
        p
    };
    for item in &select.projection {
        let (qualifier, options) = match item {
            SelectItem::Wildcard(options) => (None, options),
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(q),
                options,
            ) => (Some(local_name(q)?.value.to_lowercase()), options),
            _ => {
                let (expr, alias) = projection_item(item)?;
                let p = project(resolve(fields, expr, tokens)?, alias);
                names.record(&p.name.name);
                result.push(p);
                continue;
            }
        };
        if options != &WildcardAdditionalOptions::default() {
            return Err(unsupported("modified wildcard over a join"));
        }
        let start = result.len();
        for field in fields
            .iter()
            .filter(|f| qualifier.as_deref().is_none_or(|q| q == f.qualifier))
        {
            let mut p = project(field, None);
            if let Some(name) = names.disambiguate(&p.name.name) {
                let mut output = p.name.clone();
                output.name = name;
                p.assign_output_name(output);
            }
            result.push(p);
        }
        if start == result.len() {
            return Err(unsupported("unknown qualifier in join wildcard"));
        }
    }
    Ok(result)
}

struct Condition {
    value: ProjectValue,
    sql: QueryText,
    warning: Option<FrontendWarning>,
}

fn condition(
    program: &mut Program,
    expr: Option<&Expr>,
    fields: &[Field<'_>],
    tokens: &DeclarationTokens<'_>,
) -> Result<Condition, Failure> {
    let types = &mut program.table.type_table;
    let mut unconditional = |text: &str| Condition {
        value: ProjectValue::Literal {
            ty: insert_type(types, boolean(false)),
            value: LiteralValue::Boolean { value: true },
        },
        sql: QueryText {
            pretty: text.into(),
            diagnostic: text.into(),
        },
        warning: None,
    };
    let (left, right, enclosing) = match expr.map(without_parentheses) {
        None => return Ok(unconditional("")),
        Some((Expr::Value(v), _)) if v.value == Value::Boolean(true) => {
            return Ok(unconditional(" ON TRUE"));
        }
        Some((
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            },
            enclosing,
        )) => (left, right, enclosing),
        _ => return Err(unsupported("expected equality between join columns")),
    };
    let lhs = resolve(fields, left, tokens)?;
    let rhs = resolve(fields, right, tokens)?;
    let a = &types.types[lhs.column.ty.0 as usize];
    let b = &types.types[rhs.column.ty.0 as usize];
    if lhs.qualifier == rhs.qualifier || a.kind != b.kind {
        return Err(unsupported(
            "join condition requires predicate pushdown or coercion",
        ));
    }
    let position = tokens.infix_literal_position(left, right, enclosing)?;
    if matches!(a.kind, TypeKind::Row { .. }) {
        let message = "ROW values cannot be compared using '='; consider using 'IS NOT DISTINCT FROM' (or its shorthand '<=>') instead.\nSee https://docs.feldera.com/sql/comparisons#comparing-row-values";
        let mut failure = tokens.located_error(position, "Unsupported comparison", message.into());
        failure.related_diagnostics.push(
            crate::CompilerDiagnostic::at(
                Default::default(),
                &[],
                false,
                "Compilation error",
                "Stopping compilation due to errors",
            )
            .map_err(unsupported)?,
        );
        return Err(failure);
    }
    let warning =
        crate::program::equality::key(types, lhs.column.ty, "=", tokens, || Ok(position.clone()))?;
    let ty = insert_type(types, boolean(a.nullable || b.nullable));
    let args = [lhs, rhs].map(|f| {
        TableOperand::Column(ProjectInput {
            field: f.index as u32,
            ty: f.column.ty,
        })
    });
    let (l, ld) = render_column(lhs.qualifier, &lhs.column.name.name);
    let (r, rd) = render_column(rhs.qualifier, &rhs.column.name.name);
    Ok(Condition {
        value: ProjectValue::Call {
            registry: CALCITE,
            key: "SqlStdOperatorTable.EQUALS",
            arguments: args.into(),
            ty,
            position: ObjectPosition::user(position),
        },
        sql: QueryText {
            pretty: format!(" ON {l} = {r}"),
            diagnostic: format!(" ON ({ld} = {rd})"),
        },
        warning,
    })
}

struct JoinClause<'a> {
    left: &'a TableFactor,
    right: &'a TableFactor,
    kind: JoinKind,
    separator: &'static str,
    on: Option<&'a Expr>,
}

fn join_clause(from: &[TableWithJoins]) -> Result<JoinClause<'_>, Failure> {
    let (left, right, kind, separator, on) = match from {
        [left, right] if left.joins.is_empty() && right.joins.is_empty() => (
            &left.relation,
            &right.relation,
            JoinKind::Inner,
            ",\n",
            None,
        ),
        [TableWithJoins { relation, joins }] => {
            let [join] = joins.as_slice() else {
                return Err(unsupported("expected two join inputs"));
            };
            if join.global {
                return Err(unsupported("global join modifier"));
            }
            let (kind, separator, condition) = match &join.join_operator {
                JoinOperator::Join(JoinConstraint::On(expr))
                | JoinOperator::Inner(JoinConstraint::On(expr)) => {
                    (JoinKind::Inner, "\nINNER JOIN ", Some(expr))
                }
                JoinOperator::Left(JoinConstraint::On(expr))
                | JoinOperator::LeftOuter(JoinConstraint::On(expr)) => {
                    (JoinKind::Left, "\nLEFT JOIN ", Some(expr))
                }
                JoinOperator::Right(JoinConstraint::On(expr))
                | JoinOperator::RightOuter(JoinConstraint::On(expr)) => {
                    (JoinKind::Right, "\nRIGHT JOIN ", Some(expr))
                }
                JoinOperator::FullOuter(JoinConstraint::On(expr)) => {
                    (JoinKind::Full, "\nFULL JOIN ", Some(expr))
                }
                JoinOperator::CrossJoin(JoinConstraint::None) => {
                    (JoinKind::Inner, "\nCROSS JOIN ", None)
                }
                _ => return Err(unsupported("unsupported join kind or constraint")),
            };
            (relation, &join.relation, kind, separator, condition)
        }
        _ => return Err(unsupported("expected two direct join inputs")),
    };
    Ok(JoinClause {
        left,
        right,
        kind,
        separator,
        on,
    })
}

pub(super) fn bind(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens<'_>,
) -> Result<BoundQuery, Failure> {
    crate::check_select_clauses(select, true)?;
    if !matches!(&select.group_by, sqlparser_064::ast::GroupByExpr::Expressions(groups, _) if groups.is_empty())
    {
        return Err(unsupported("GROUP BY over a join requires grouping"));
    }
    if matches!(
        select.distinct,
        Some(sqlparser_064::ast::Distinct::Distinct)
    ) {
        return Err(unsupported("DISTINCT over a join requires grouping"));
    }
    let JoinClause {
        left,
        right,
        kind,
        separator,
        on,
    } = join_clause(&select.from)?;
    // Calcite normalizes RIGHT to LEFT and projects the original column order.
    let swapped = kind == JoinKind::Right;
    let physical_kind = if swapped { JoinKind::Left } else { kind };
    let right_position = right.span();
    let left = Input::bind(program, left, tokens)?;
    let right = Input::bind(program, right, tokens)?;
    if left.table.qualifier == right.table.qualifier {
        return Err(tokens.compilation_error(
            tokens.coordinates(right_position)?,
            format!(
                "Duplicate relation name '{}' in FROM clause",
                right.table.qualifier
            ),
        ));
    }
    let inputs = if swapped {
        [&right, &left]
    } else {
        [&left, &right]
    };
    let mut fields = Vec::new();
    let mut nullable_types = Default::default();
    for (side, input) in inputs.iter().enumerate() {
        let extend =
            physical_kind == JoinKind::Full || physical_kind == JoinKind::Left && side == 1;
        for column in &input.columns {
            let ty = if extend {
                super::types::nullable_type(
                    &mut program.table.type_table,
                    column.ty,
                    &mut nullable_types,
                    feldera_sql_rel_model::ValidationLimits::default().depth,
                )?
            } else {
                column.ty
            };
            fields.push(Field {
                column,
                qualifier: &input.table.qualifier,
                index: fields.len(),
                output: ty,
            });
        }
    }
    let condition = condition(program, on, &fields, tokens)?;
    let selection = select
        .selection
        .as_ref()
        .map(|expr| {
            selection::PushedFilter::bind(program, expr, inputs, &fields, physical_kind, tokens)
        })
        .transpose()?;
    let mut relations = [inputs[0].scan, inputs[1].scan];
    if let Some(filter) = &selection {
        filter.attach(program, &mut relations)?;
    }
    let columns = fields
        .iter()
        .map(|f| (f.column.name.clone(), f.output))
        .collect::<Vec<_>>();
    let mut join_row = projected_row(program, &columns);
    let mut relation = append_join(
        program,
        relations,
        join_row,
        physical_kind,
        &condition.value,
    )?;
    if swapped {
        fields.rotate_left(inputs[0].columns.len());
        let columns = fields
            .iter()
            .map(|f| (f.column.name.clone(), f.output))
            .collect::<Vec<_>>();
        let row = projected_row(program, &columns);
        let reordered = fields
            .iter()
            .map(|f| {
                ProjectValue::Column(ProjectInput {
                    field: f.index as u32,
                    ty: f.output,
                })
            })
            .collect::<Vec<_>>();
        relation = append_project_on(program, relation, join_row, row, reordered.iter());
        join_row = row;
        for (index, field) in fields.iter_mut().enumerate() {
            field.index = index;
        }
    }
    let mut projection = projection(select, &fields, tokens)?;
    let rewritten_project = selection.as_ref().is_some_and(|filter| {
        let offset = if (filter.side == 1) != swapped {
            left.columns.len()
        } else {
            0
        };
        filter.substitute(program, &mut projection, offset)
    });
    let output = projection
        .iter()
        .map(|p| (p.name.clone(), p.value.ty()))
        .collect::<Vec<_>>();
    if !identity_projection(fields.len(), &projection) {
        let row = projected_row(program, &output);
        relation = append_project_on(
            program,
            relation,
            join_row,
            row,
            projection.iter().map(|p| &p.value),
        );
    }
    let sql = |quoted| {
        let columns = render_projection(&projection, quoted);
        let left = left.sql(quoted);
        let right = right.sql(quoted);
        let tail = if quoted {
            &condition.sql.pretty
        } else {
            &condition.sql.diagnostic
        };
        let mut sql = format!(
            "{} {columns}\nFROM {left}{separator}{right}{tail}",
            crate::program::select_keyword(select)
        );
        if let Some(filter) = &selection {
            let (pretty, diagnostic) = filter.predicate.render();
            sql.push_str("\nWHERE ");
            sql.push_str(if quoted { pretty } else { diagnostic });
        }
        sql
    };
    Ok(BoundQuery {
        rewritten_project,
        kind: "SELECT",
        fields: output,
        warnings: condition.warning.into_iter().collect(),
        relation,
        text: QueryText {
            pretty: sql(true),
            diagnostic: sql(false),
        },
    })
}
