//! Bind ROW_NUMBER against its input row. Computed sort keys are projected
//! before the window and removed from the visible SELECT list afterwards.
mod keys;
use super::{
    BoundQuery, ColumnReferences, DeclarationTokens, Failure, Program, ProjectInput, ProjectValue,
    ProjectionExpression, TableColumn, bind_operand, bind_projection, filter, identity_projection,
    projection_item, render_table_query, unsupported,
};
use crate::{
    Expr, Select, Spanned, TableInput,
    program::{graph, projected_row},
};
use feldera_sql_rel_model::{
    TypeId,
    catalog::Name,
    expression_objects::ObjectPosition,
    relation_metadata::{Direction, NullOrder, SortField},
    relation_properties::{WindowBound, WindowExclusion, WindowGroup},
    source::Origin,
    types::{IntegerWidth, SqlType, TypeKind},
};
use sqlparser_064::ast::{Function, GroupByExpr, OrderBySort, WindowSpec, WindowType};

pub(super) enum Input<'a> {
    Table {
        table: &'a TableInput,
        schema: u32,
    },
    Derived {
        relation: u32,
        qualifier: &'a str,
        from: super::QueryText,
        history: &'a mut super::subquery::ProjectionHistory,
    },
}

pub(super) struct RowNumber<'a> {
    index: usize,
    function: &'a Function,
    spec: &'a WindowSpec,
}

impl<'a> RowNumber<'a> {
    pub(super) fn find(select: &'a Select) -> Result<Option<Self>, Failure> {
        let mut window = None;
        for (index, item) in select.projection.iter().enumerate() {
            let Ok((Expr::Function(function), _)) = projection_item(item) else {
                continue;
            };
            let Some(over) = &function.over else { continue };
            let WindowType::WindowSpec(spec) = over else {
                return Err(unsupported("named window specification"));
            };
            let mut call = function.clone();
            call.over = None;
            let (name, args) = crate::scalar_args(&call)?;
            if !name.eq_ignore_ascii_case("ROW_NUMBER")
                || !args.is_empty()
                || window.is_some()
                || spec.window_name.is_some()
                || spec.window_frame.is_some()
            {
                return Err(unsupported(
                    "expected a single ROW_NUMBER window with an implicit frame",
                ));
            }
            window = Some(Self {
                index,
                function,
                spec,
            });
        }
        Ok(window)
    }

    pub(super) fn bind(
        &self,
        program: &mut Program,
        select: &Select,
        tokens: &DeclarationTokens,
        mut input: Input,
        columns: &[TableColumn],
        context: &mut super::QueryContext,
    ) -> Result<BoundQuery, Failure> {
        if select.distinct.is_some()
            || !matches!(&select.group_by, GroupByExpr::Expressions(keys, modifiers) if keys.is_empty() && modifiers.is_empty())
        {
            return Err(unsupported(
                "grouping or duplicate elimination over a ranking window",
            ));
        }
        let qualifier = match &input {
            Input::Table { table, .. } => &table.qualifier,
            Input::Derived { qualifier, .. } => *qualifier,
        };
        let scope = ColumnReferences::validated(columns, qualifier);
        let selection = select
            .selection
            .as_ref()
            .map(|expr| {
                filter::bind_columns(program, expr, scope.spelling(), tokens, |e| scope.bind(e))
            })
            .transpose()?;
        let mut fields: Vec<_> = columns.iter().map(|c| (c.name.clone(), c.ty)).collect();
        let mut inputs: Vec<_> = fields
            .iter()
            .enumerate()
            .map(|(i, (_, ty))| column(i, *ty))
            .collect();
        let mut bind_key = |expr| -> Result<_, Failure> {
            let (value, pretty, diagnostic) =
                bind_operand(program, expr, scope, tokens)?.expression;
            let index = if let ProjectValue::Column(input) = value {
                input.field
            } else {
                let index = inputs.len();
                fields.push((
                    Name {
                        name: format!("${index}"),
                        quoted: false,
                    },
                    value.ty(),
                ));
                inputs.push(value);
                index as u32
            };
            Ok((index, pretty, diagnostic))
        };
        let mut keys = Vec::new();
        let mut partition = [Vec::new(), Vec::new()];
        for expr in &self.spec.partition_by {
            let (index, pretty, diagnostic) = bind_key(expr)?;
            keys.push(index);
            partition[0].push(pretty);
            partition[1].push(diagnostic);
        }
        keys.sort_unstable();
        keys.dedup();
        let mut order = [Vec::new(), Vec::new()];
        let mut collation = Vec::new();
        for term in &self.spec.order_by {
            if term.with_fill.is_some() || matches!(term.options.sort, Some(OrderBySort::Using(_)))
            {
                return Err(unsupported("window sort modifier"));
            }
            let (field, pretty, diagnostic) = bind_key(&term.expr)?;
            let desc = matches!(term.options.sort, Some(OrderBySort::Desc));
            let first = term.options.nulls_first.unwrap_or(!desc);
            collation.push(SortField {
                field,
                direction: if desc {
                    Direction::Descending
                } else {
                    Direction::Ascending
                },
                null_direction: if first {
                    NullOrder::First
                } else {
                    NullOrder::Last
                },
            });
            let sort = if desc { " DESC" } else { "" };
            let nulls = match term.options.nulls_first {
                Some(true) => " NULLS FIRST",
                Some(false) => " NULLS LAST",
                None => "",
            };
            order[0].push(format!("{pretty}{sort}{nulls}"));
            order[1].push(format!("{diagnostic}{sort}{nulls}"));
        }
        let render = |i: usize| {
            let mut clauses = Vec::new();
            if !partition[i].is_empty() {
                clauses.push(format!("PARTITION BY {}", partition[i].join(", ")));
            }
            if !order[i].is_empty() {
                clauses.push(format!("ORDER BY {}", order[i].join(", ")));
            }
            format!("ROW_NUMBER() OVER ({})", clauses.join(" "))
        };
        let rank = graph::insert_type(
            &mut program.table.type_table,
            SqlType {
                kind: TypeKind::Integer {
                    width: IntegerWidth::I64,
                    signed: true,
                },
                nullable: false,
                origin: Origin::Absent {},
            },
        );
        let mut outputs = Vec::new();
        let mut rank_name = None;
        for (index, item) in select.projection.iter().enumerate() {
            if index == self.index {
                let (_, alias) = projection_item(item)?;
                let projection = ProjectionExpression::new((
                    column(fields.len(), rank),
                    render(0),
                    format!("({})", render(1)),
                ))
                .into_field(outputs.len(), alias);
                rank_name = Some(projection.name.clone());
                outputs.push(projection);
            } else if let Ok((expr, alias)) = projection_item(item) {
                outputs.push(super::bind_field(
                    program,
                    expr,
                    alias,
                    scope,
                    tokens,
                    outputs.len(),
                )?);
            } else {
                outputs.extend(bind_projection(
                    program,
                    std::slice::from_ref(item),
                    scope,
                    tokens,
                )?);
            }
        }
        keys::reuse_selected(&mut inputs, &mut fields, columns.len(), &mut outputs);
        let scan_row = match &input {
            Input::Table { .. } => graph::insert_row_fields(
                program,
                columns.iter().map(|c| (c.name.name.as_str(), c.ty)),
            ),
            Input::Derived { relation, .. } => program.producers.relations[*relation as usize].row,
        };
        let mut relation = match (&input, &selection) {
            (Input::Table { .. }, Some(filter::Predicate::Constant { value: false, .. })) => {
                graph::append_values(program, scan_row, 0, vec![])?
            }
            _ => {
                let root = match &input {
                    Input::Table { schema, .. } => super::append_table_scan(
                        program,
                        *schema,
                        scan_row,
                        super::scan_hint(
                            &program.catalog.schemas[*schema as usize].name.name,
                            &select.from[0].relation,
                            tokens,
                        )?,
                    )?,
                    Input::Derived { relation, .. } => *relation,
                };
                match &selection {
                    Some(filter::Predicate::Expression { value, .. }) => {
                        graph::append_filter_on(program, root, scan_row, value)
                    }
                    Some(filter::Predicate::Constant { value: false, .. }) => {
                        let value =
                            filter::conjunction::literal(&mut program.table.type_table, false);
                        graph::append_filter_on(program, root, scan_row, &value)
                    }
                    _ => root,
                }
            }
        };
        let mut group = WindowGroup {
            keys,
            collation,
            calls: 1,
            rows: true,
            lower: WindowBound::UnboundedPreceding,
            upper: WindowBound::CurrentRow,
            exclusion: WindowExclusion::ExcludeNoOther,
        };
        if fields.len() != columns.len() {
            let row = projected_row(program, &fields);
            let owns_projection = if let Input::Derived { history, .. } = &mut input
                && keys::can_merge(program, relation, &mut inputs[columns.len()..])
            {
                // Compute the sort keys alongside the derived columns. In particular,
                // every expression in this projection observes the same clock row.
                let producer = relation;
                relation = super::subquery::merge_projection(
                    program, relation, row, &inputs, context, history,
                )?;
                relation == producer
            } else {
                relation = graph::append_project_on(program, relation, scan_row, row, &inputs);
                true
            };
            if owns_projection {
                context.pruned_projects |= keys::narrow(
                    program,
                    relation,
                    columns.len(),
                    &mut fields,
                    &mut group,
                    &mut outputs,
                );
            }
        }
        fields.push((rank_name.expect("bound window output"), rank));
        let row = projected_row(program, &fields);
        let position = ObjectPosition::user(tokens.call_position(self.function.name.span(), 0)?);
        relation = graph::append_row_number(program, relation, row, rank, group, position)?;
        let output: Vec<_> = outputs
            .iter()
            .map(|field| (field.name.clone(), field.value.ty()))
            .collect();
        if !identity_projection(fields.len(), &outputs) {
            let result = projected_row(program, &output);
            relation = graph::append_project_on(
                program,
                relation,
                row,
                result,
                outputs.iter().map(|p| &p.value),
            );
        }
        let predicate = selection.as_ref().map(filter::Predicate::render);
        let text = match input {
            Input::Table { table, .. } => {
                render_table_query(select, table, scope, &outputs, predicate)?
            }
            Input::Derived {
                qualifier, from, ..
            } => {
                let projection =
                    super::render_select_items(select, &outputs, columns, qualifier, false)?;
                let keyword = crate::program::select_keyword(select);
                let mut text = super::QueryText {
                    pretty: format!("{keyword} {}\nFROM {}", projection.pretty, from.pretty),
                    diagnostic: format!(
                        "{keyword} {}\nFROM {}",
                        projection.diagnostic, from.diagnostic
                    ),
                };
                if let Some((pretty, diagnostic)) = predicate {
                    text.pretty.push_str(&format!("\nWHERE {pretty}"));
                    text.diagnostic.push_str(&format!("\nWHERE {diagnostic}"));
                }
                text
            }
        };
        Ok(BoundQuery {
            text,
            warnings: crate::program::equality::comparisons(
                select,
                &program.table.type_table,
                tokens,
                |expr| scope.column_type(expr),
            )?,
            relation,
            fields: output,
            kind: "SELECT",
            projection_history: Default::default(),
        })
    }
}

fn column(index: usize, ty: TypeId) -> ProjectValue {
    ProjectValue::Column(ProjectInput {
        field: index as u32,
        ty,
    })
}
