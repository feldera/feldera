//! Evaluate aggregate calls over the input row, then bind HAVING and SELECT
//! over the resulting grouped row. The grouped columns retain the SQL spelling
//! of the expressions they replace.
use super::{BoundAggregate, Call};
use crate::program::table::{
    self, BoundQuery, ColumnReferences, DeclarationTokens, QueryText, TableColumn, filter,
    scope::Scope,
};
use crate::{
    Expr, Failure, Select, SelectItem,
    program::{graph, projected_row},
    unsupported,
};
use feldera_sql_rel_model::{program::Program, types::TypeKind};
use sqlparser_064::ast::{GroupByExpr, Ident, VisitMut, VisitorMut, visit_expressions};
use std::ops::ControlFlow;

pub(in crate::program::table) fn needed(select: &Select) -> bool {
    select.having.is_some()
        || (select
            .selection
            .as_ref()
            .is_some_and(table::membership::contains)
            && select
                .projection
                .iter()
                .any(|item| Call::from_item(item).is_some()))
        || select.projection.iter().any(|item| {
            let Ok((expr, _)) = table::projection_item(item) else {
                return false;
            };
            Call::from_expression(expr).is_none()
                && visit_expressions(expr, |part| {
                    if Call::from_expression(part).is_some() {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    }
                })
                .is_break()
        })
}

struct Slot {
    expr: Expr,
    symbol: Ident,
    output: Ident,
    anonymous: bool,
}

struct ExtractCalls<'a, 'sql> {
    slots: Vec<Slot>,
    base_names: &'a [TableColumn],
    tokens: &'a DeclarationTokens<'sql>,
    groups: usize,
    alias: Option<Ident>,
}

impl VisitorMut for ExtractCalls<'_, '_> {
    type Break = Failure;

    fn pre_visit_query(&mut self, _: &mut crate::Query) -> ControlFlow<Failure> {
        ControlFlow::Break(unsupported("subquery inside a grouped expression"))
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Failure> {
        let Some(call) = Call::from_expression(expr) else {
            return ControlFlow::Continue(());
        };
        if call.over.is_some() {
            return ControlFlow::Break(unsupported("window over grouped inputs"));
        }
        let mut nested = false;
        let _ = visit_expressions(&call.args, |arg| {
            nested |= Call::from_expression(arg).is_some();
            ControlFlow::<()>::Continue(())
        });
        if nested {
            return ControlFlow::Break(unsupported("nested aggregate call"));
        }
        // The replacement reference covers the SQL call, including its closing
        // parenthesis and any FILTER clause, even when two uses share a slot.
        let position = match self.tokens.literal_span(expr) {
            Ok(position) => position,
            Err(error) => return ControlFlow::Break(error),
        };
        let index = self
            .slots
            .iter()
            .position(|slot| slot.expr == *expr)
            .unwrap_or_else(|| {
                let i = self.slots.len();
                let mut symbol = format!("__feldera_grouped_{i}");
                while self.base_names.iter().any(|c| c.name.name == symbol) {
                    symbol.push('_');
                }
                let alias = self.alias.take();
                self.slots.push(Slot {
                    expr: expr.clone(),
                    symbol: Ident::new(symbol),
                    anonymous: alias.is_none(),
                    output: alias.unwrap_or_else(|| Ident::new(format!("$f{}", self.groups + i))),
                });
                i
            });
        *expr = Expr::Identifier(Ident::with_span(position, &self.slots[index].symbol.value));
        ControlFlow::Continue(())
    }
}

enum Input {
    Table(crate::TableInput, u32),
    Derived { relation: u32, from: QueryText },
}

pub(in crate::program::table) fn bind(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens,
    names: &mut table::QueryContext,
    depth: usize,
) -> Result<BoundQuery, Failure> {
    let GroupByExpr::Expressions(groups, modifiers) = &select.group_by else {
        return Err(unsupported("unsupported grouping set"));
    };
    if !modifiers.is_empty()
        || select.distinct.is_some()
        || groups
            .iter()
            .any(|key| !matches!(key, Expr::Identifier(_) | Expr::CompoundIdentifier(_)))
    {
        return Err(unsupported(
            "expected ordinary grouping columns before a post-aggregate expression",
        ));
    }
    let (source, qualifier, columns, mut input_warnings) =
        if table::subquery::has_query_input(select) {
            let (qualifier, from, mut child) = table::subquery::bind_input(
                program,
                &select.from[0].relation,
                tokens,
                names,
                depth,
            )?;
            child.projection_history.attach(program, child.relation);
            let hint = feldera_sql_rel_model::relation_metadata::Hint {
                name: "alias".into(),
                position: tokens.relation_position(&select.from[0].relation)?,
                inherit_path: vec![],
                list: vec![qualifier.clone()],
                options: vec![],
            };
            table::subquery::apply_derived_hint(
                program,
                child.relation,
                hint,
                table::subquery::selects_filtered_join(&select.from[0].relation),
            );
            let columns = child
                .fields
                .into_iter()
                .map(|(name, ty)| TableColumn { name, ty })
                .collect();
            (
                Input::Derived {
                    relation: child.relation,
                    from,
                },
                qualifier,
                columns,
                child.warnings,
            )
        } else {
            let (table, schema, columns) = table::resolve_table(program, select)?;
            let qualifier = table.qualifier.clone();
            (Input::Table(table, schema), qualifier, columns, vec![])
        };
    let mut extract = ExtractCalls {
        slots: Vec::new(),
        base_names: &columns,
        tokens,
        groups: groups.len(),
        alias: None,
    };
    let mut outputs = Vec::new();
    for (i, item) in select.projection.iter().enumerate() {
        let (expr, alias) = table::projection_item(item)?;
        extract.alias = Call::from_expression(expr).map(|_| {
            alias
                .cloned()
                .unwrap_or_else(|| Ident::with_quote('"', format!("EXPR${i}")))
        });
        let mut expr = expr.clone();
        if let ControlFlow::Break(e) = expr.visit(&mut extract) {
            return Err(e);
        }
        outputs.push((expr, alias));
    }
    extract.alias = None;
    let mut having = select.having.clone();
    if let ControlFlow::Break(e) = having.visit(&mut extract) {
        return Err(e);
    }
    let mut inner = select.clone();
    inner.having = None;
    inner.projection = groups
        .iter()
        .cloned()
        .map(SelectItem::UnnamedExpr)
        .chain(extract.slots.iter().map(|s| SelectItem::ExprWithAlias {
            expr: s.expr.clone(),
            alias: s.output.clone(),
        }))
        .collect();
    crate::check_select_clauses(&inner, true)?;
    let mut aggregate = BoundAggregate::bind(
        program,
        &inner,
        groups,
        Scope::Table(&columns, &qualifier),
        tokens,
    )?
    .ok_or_else(|| unsupported("expected aggregate calls in grouped SELECT or HAVING"))?;
    for (call, slot) in aggregate.calls.iter_mut().zip(&extract.slots) {
        call.anonymous = slot.anonymous;
    }
    let projection = std::mem::take(&mut aggregate.projection);
    let group_fields: Vec<_> = projection
        .iter()
        .map(|p| (p.name.clone(), p.value.ty()))
        .collect();
    let available: Vec<_> = projection
        .iter()
        .enumerate()
        .map(|(i, p)| {
            let mut name = p.name.clone();
            if i >= groups.len() {
                name.name
                    .clone_from(&extract.slots[i - groups.len()].symbol.value);
            }
            TableColumn {
                name,
                ty: p.value.ty(),
            }
        })
        .collect();
    let sql: Vec<_> = projection
        .iter()
        .map(|p| QueryText {
            pretty: p.pretty.clone(),
            diagnostic: p.diagnostic.clone(),
        })
        .collect();
    let grouped = ColumnReferences {
        output_sql: Some(&sql),
        ..ColumnReferences::validated(&available, &qualifier)
    };
    let fields = outputs
        .iter()
        .enumerate()
        .map(|(i, (expr, alias))| {
            let mut field = table::bind_field(program, expr, *alias, grouped, tokens, i)?;
            if alias.is_none()
                && let graph::ProjectValue::Column(c) = &field.value
                && c.field as usize >= groups.len()
            {
                field.name = projection[c.field as usize].name.clone();
            }
            Ok(field)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let having = having
        .as_ref()
        .map(|expr| table::bind_operand(program, expr, grouped, tokens))
        .transpose()?;
    let scope = ColumnReferences::validated(&columns, &qualifier);
    let membership = if select
        .selection
        .as_ref()
        .is_some_and(table::membership::contains)
    {
        let Input::Table(table, schema) = &source else {
            return Err(unsupported("membership over derived aggregate input"));
        };
        Some(table::membership::bind(
            program,
            select,
            table,
            *schema,
            &columns,
            tokens,
            (names, depth),
        )?)
    } else {
        None
    };
    let predicate = if membership.is_none() {
        select
            .selection
            .as_ref()
            .map(|expr| {
                filter::bind_columns(program, expr, scope.spelling(), tokens, |expr| {
                    scope.bind(expr)
                })
            })
            .transpose()?
    } else {
        None
    };
    let selection_text = membership
        .as_ref()
        .map(|input| input.text())
        .or_else(|| predicate.as_ref().map(filter::Predicate::render));
    let mut text = match &source {
        Input::Table(table, _) => {
            table::render_table_query(select, table, scope, &fields, selection_text)?
        }
        Input::Derived { from, .. } => {
            let items = table::render_select_items(select, &fields, &columns, &qualifier, false)?;
            let mut text = QueryText {
                pretty: format!("SELECT {}\nFROM {}", items.pretty, from.pretty),
                diagnostic: format!("SELECT {}\nFROM {}", items.diagnostic, from.diagnostic),
            };
            if let Some((pretty, diagnostic)) = selection_text {
                text.pretty.push_str(&format!("\nWHERE {pretty}"));
                text.diagnostic.push_str(&format!("\nWHERE {diagnostic}"));
            }
            text
        }
    };
    aggregate.render_grouping(&mut text);
    let scan_row = graph::insert_row_fields(
        program,
        columns
            .iter()
            .map(|column| (column.name.name.as_str(), column.ty)),
    );
    let row = projected_row(program, &group_fields);
    let input = match &membership {
        Some(input) => super::AggregateInput::relation(program, input.relation, columns.len()),
        None => match &source {
            Input::Table(..) => super::AggregateInput::table(scan_row, columns.len()),
            Input::Derived { relation, .. } => {
                let root = if let Some(filter::Predicate::Expression { value, .. }) = &predicate {
                    graph::append_filter_on(program, *relation, scan_row, value)
                } else {
                    *relation
                };
                super::AggregateInput::relation(program, root, columns.len())
            }
        },
    };
    let (mut relation, scan_required) =
        aggregate.append(program, input, row, &projection, predicate.as_ref())?;
    if scan_required
        && membership.is_none()
        && let Input::Table(_, schema) = source
    {
        if let Some(filter::Predicate::Expression { value, .. }) = &predicate {
            graph::append_table_filter(program, scan_row, value);
        }
        let hint = table::scan_hint(
            &program.catalog.schemas[schema as usize].name.name,
            &select.from[0].relation,
            tokens,
        )?;
        table::append_table_scan(program, schema, scan_row, hint)?;
    }
    if let Some(having) = having {
        let (value, q, d) = having.expression;
        if !matches!(
            program.table.type_table.types[value.ty().0 as usize].kind,
            TypeKind::Boolean {}
        ) {
            return Err(unsupported("HAVING requires a Boolean expression"));
        }
        relation = graph::append_filter_on(program, relation, row, &value);
        text.pretty.push_str(&format!("\nHAVING {q}"));
        text.diagnostic.push_str(&format!("\nHAVING {d}"));
    }
    let output: Vec<_> = fields
        .iter()
        .map(|p| (p.name.clone(), p.value.ty()))
        .collect();
    if !table::identity_projection(group_fields.len(), &fields) {
        let out_row = projected_row(program, &output);
        relation = graph::append_project_on(
            program,
            relation,
            row,
            out_row,
            fields.iter().map(|p| &p.value),
        );
    }
    aggregate
        .warnings
        .extend(crate::program::equality::comparisons(
            select,
            &program.table.type_table,
            tokens,
            |expr| scope.column_type(expr),
        )?);
    aggregate.warnings.append(&mut input_warnings);
    if let Some(input) = membership {
        aggregate.warnings.extend(input.warnings);
    }
    Ok(BoundQuery {
        relation,
        fields: output,
        text,
        warnings: aggregate.warnings,
        projection_history: Default::default(),
        kind: "SELECT",
    })
}
