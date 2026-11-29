//! Bind aggregates with direct arguments over one table.

use super::{
    Failure, Projection, QueryText, TableColumn, bind_field, column_ordinal, filter,
    projection_item, render_column,
};
use crate::program::{
    graph::{
        ProjectInput, ProjectValue, TableOperand, append_aggregate, append_integer, append_literal,
        append_table_project, append_values, insert_operator, insert_row_fields, insert_type,
    },
    source::DeclarationTokens,
};
use crate::{Expr, SelectItem, Spanned, frel::CALCITE, local_name, unsupported};
use feldera_sql_rel_model::{
    TypeId,
    catalog::Name,
    expression_objects::ObjectPosition,
    operators::OperatorObject,
    program::Program,
    relation_metadata::Coordinates,
    relation_properties::{Aggregate, OptionalField, OptionalFields, OptionalName},
    source::Origin,
    types::{IntegerWidth, SqlType, TypeKind},
};
use sqlparser_064::ast::{DuplicateTreatment, FunctionArg, FunctionArgExpr, FunctionArguments};

pub(super) struct BoundAggregate {
    calls: Vec<Call>,
    pub(super) warnings: Vec<feldera_sql_rel_model::diagnostics::FrontendWarning>,
    inputs: Vec<Input>,
    group_clause: Vec<QueryText>,
    distinct: bool,
    direct_input: bool,
    pub projection: Vec<Projection>,
}

struct Call {
    key: &'static str,
    ty: TypeId,
    name: String,
    arguments: Vec<u32>,
    filter: OptionalField,
    position: Coordinates,
}

struct Input {
    name: String,
    value: ProjectValue,
    // Compare expressions before identity casts are removed from the relational projection.
    sql: String,
}

impl Input {
    fn field(&self) -> (&str, TypeId) {
        (&self.name, self.value.ty())
    }

    fn column(&self) -> Option<usize> {
        match self.value {
            ProjectValue::Column(input) => Some(input.field as usize),
            _ => None,
        }
    }
}

impl Call {
    fn transport(&self, program: &mut Program) -> Aggregate {
        let object = OperatorObject::Builtin {
            registry: CALCITE.into(),
            registry_version: "1".into(),
            key: self.key.into(),
        };
        Aggregate {
            operator: insert_operator(program, object),
            ty: self.ty,
            name: OptionalName::Present {
                name: self.name.clone(),
            },
            distinct: false,
            approximate: false,
            ignore_nulls: false,
            arguments: self.arguments.clone(),
            direct_arguments: 0,
            filter: self.filter.clone(),
            distinct_keys: OptionalFields::Absent {},
            collation: Vec::new(),
            position: self.position.clone(),
        }
    }
}

impl BoundAggregate {
    pub(super) fn bind(
        program: &mut Program,
        items: &[SelectItem],
        groups: &[Expr],
        columns: &[TableColumn],
        qualifier: &str,
        tokens: &DeclarationTokens<'_>,
    ) -> Result<Option<Self>, Failure> {
        let aggregate = |item: &SelectItem| {
            projection_item(item)
                .ok()
                .and_then(|(expr, _)| match expr {
                    Expr::Function(call) => Some(call.name.to_string().to_ascii_uppercase()),
                    _ => None,
                })
                .is_some_and(|name| {
                    matches!(name.as_str(), "SUM" | "AVG" | "COUNT" | "MIN" | "MAX")
                })
        };
        if !items.iter().any(aggregate) {
            return Ok(None);
        }
        let mut plan = Self {
            calls: Vec::with_capacity(items.len()),
            warnings: Vec::new(),
            inputs: Vec::new(),
            group_clause: Vec::new(),
            distinct: false,
            direct_input: false,
            projection: Vec::with_capacity(items.len()),
        };
        if groups.len() >= items.len() {
            return Err(unsupported(
                "aggregate requires at least one aggregate call",
            ));
        }
        let selected_keys = items[..groups.len()]
            .iter()
            .enumerate()
            .map(|(i, item)| {
                let (expr, alias) = projection_item(item)?;
                bind_field(program, expr, alias, columns, qualifier, tokens, i)
            })
            .collect::<Result<Vec<_>, Failure>>()?;
        for (group, output) in groups.iter().zip(&selected_keys) {
            let (key, selected) = super::grouping::group_expression(
                program,
                group,
                &selected_keys,
                columns,
                qualifier,
                tokens,
            )?;
            if key.pretty != output.pretty
                || plan.group_clause.iter().any(|k| k.pretty == key.pretty)
            {
                return Err(unsupported(
                    "expected projected grouping keys in group order",
                ));
            }
            plan.warnings.extend(crate::program::equality::key(
                &program.table.type_table,
                key.value.ty(),
                "GROUP BY",
                tokens,
                || {
                    let expr = match selected {
                        Some(i) => projection_item(&items[i])?.0,
                        None => group,
                    };
                    let (inner, enclosing) = crate::program::without_parentheses(expr);
                    match inner {
                        Expr::Function(call) => tokens.call_position(call.name.span(), enclosing),
                        _ => tokens.literal_position(expr),
                    }
                },
            )?);
            if plan
                .projection
                .iter()
                .any(|field| field.name == output.name)
            {
                return Err(unsupported("aggregate output name repeated"));
            }
            plan.inputs.push(Input {
                value: key.value,
                name: output.name.name.clone(),
                sql: key.pretty.clone(),
            });
            plan.group_clause.push(QueryText {
                pretty: key.pretty,
                diagnostic: key.diagnostic,
            });
            plan.projection.push(output.clone());
        }
        // SQL validation resolves each repeated expression to its last output
        // alias. Later COUNT normalization can merge different SQL expressions.
        let mut validated_calls = Vec::new();
        for (index, item) in items.iter().enumerate().skip(groups.len()) {
            let (expression, alias) = projection_item(item)?;
            let Expr::Function(call) = expression else {
                return Err(unsupported(
                    "expected aggregate calls after grouping columns",
                ));
            };
            if !matches!(call.parameters, FunctionArguments::None)
                || call.null_treatment.is_some()
                || call.over.is_some()
                || !call.within_group.is_empty()
                || !call.within_distinct.is_empty()
                || call.uses_odbc_syntax
            {
                return Err(unsupported(
                    "aggregate modifiers are outside the table slice",
                ));
            }
            let name = local_name(&call.name)?.value.to_ascii_uppercase();
            let FunctionArguments::List(list) = &call.args else {
                return Err(unsupported("expected an aggregate argument list"));
            };
            if !list.clauses.is_empty() || list.duplicate_treatment == Some(DuplicateTreatment::All)
            {
                return Err(unsupported(
                    "aggregate argument modifiers are outside the table slice",
                ));
            }
            let distinct = list.duplicate_treatment == Some(DuplicateTreatment::Distinct);
            if distinct && (name != "COUNT" || items.len() != 1 || call.filter.is_some()) {
                return Err(unsupported("expected COUNT(DISTINCT column) on its own"));
            }
            plan.distinct |= distinct;
            let column = match list.args.as_slice() {
                [FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))] => {
                    Some(column_ordinal(argument, columns, qualifier)?)
                }
                [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
                    if name == "COUNT" && !distinct =>
                {
                    None
                }
                _ => {
                    return Err(unsupported(
                        "expected a direct aggregate column or COUNT(*)",
                    ));
                }
            };
            if let Some(index) = column.filter(|_| distinct) {
                plan.warnings.extend(crate::program::equality::key(
                    &program.table.type_table,
                    columns[index].ty,
                    "COUNT(DISTINCT)",
                    tokens,
                    || tokens.call_position(call.name.span(), 0),
                )?);
            }
            let key = match name.as_str() {
                "SUM" => "SqlStdOperatorTable.SUM",
                "AVG" => "SqlStdOperatorTable.AVG",
                "COUNT" => "SqlStdOperatorTable.COUNT",
                "MIN" => "SqlStdOperatorTable.MIN",
                "MAX" => "SqlStdOperatorTable.MAX",
                _ => return Err(unsupported("aggregate is outside the table slice")),
            };
            let ty = result_type(
                program,
                &name,
                column.map(|index| columns[index].ty),
                groups.is_empty() || call.filter.is_some(),
            )?;
            let (pretty, diagnostic) = column
                .map(|index| render_column(qualifier, &columns[index].name.name))
                .unwrap_or_else(|| ("*".into(), "*".into()));
            let distinct_text = if distinct { "DISTINCT " } else { "" };
            let mut output = Projection {
                alias: None,
                name: Name {
                    name: format!("EXPR${index}"),
                    quoted: true,
                },
                value: ProjectValue::Column(ProjectInput {
                    field: index as u32,
                    ty,
                }),
                pretty: format!("{name}({distinct_text}{pretty})"),
                diagnostic: format!("{name}({distinct_text}{diagnostic})"),
            };
            // Calcite rewrites a non-distinct COUNT of a guaranteed non-null field to COUNT(*).
            // SQL-to-Rel assigns projection names before removing unused COUNT
            // arguments. A later FILTER keeps its original synthetic field name.
            let input = column.map(|index| plan.add_column(index, columns, qualifier));
            let arguments = column
                .zip(input)
                .filter(|&(index, _)| {
                    name != "COUNT"
                        || distinct
                        || program.table.type_table.types[columns[index].ty.0 as usize].nullable
                })
                .map(|(_, input)| input)
                .into_iter()
                .collect();
            let filter = if let Some(predicate) = &call.filter {
                let (mut value, pretty, diagnostic) =
                    match filter::bind(program, predicate, columns, qualifier, tokens)? {
                        filter::Predicate::Expression {
                            value,
                            pretty,
                            diagnostic,
                        } => (value, pretty, diagnostic),
                        filter::Predicate::Constant {
                            value,
                            pretty,
                            diagnostic,
                        } => (
                            ProjectValue::Literal {
                                ty: insert_type(
                                    &mut program.table.type_table,
                                    filter::boolean(false),
                                ),
                                value: feldera_sql_rel_model::literals::LiteralValue::Boolean {
                                    value,
                                },
                            },
                            pretty,
                            diagnostic,
                        ),
                    };
                if program.table.type_table.types[value.ty().0 as usize].nullable {
                    let position = match &value {
                        ProjectValue::Call {
                            key: "SqlStdOperatorTable.SEARCH",
                            position,
                            ..
                        } => position.clone(),
                        _ => ObjectPosition::Absent {},
                    };
                    value = ProjectValue::Call {
                        registry: CALCITE,
                        key: "SqlStdOperatorTable.IS_TRUE",
                        arguments: vec![match value {
                            ProjectValue::Column(col) => TableOperand::Column(col),
                            other => TableOperand::Computed(Box::new(other)),
                        }],
                        ty: insert_type(&mut program.table.type_table, filter::boolean(false)),
                        position,
                    };
                }
                output.pretty.push_str(&format!(" FILTER (WHERE {pretty})"));
                output
                    .diagnostic
                    .push_str(&format!(" FILTER (WHERE {diagnostic})"));
                OptionalField::Present {
                    field: match value {
                        ProjectValue::Column(col) => {
                            plan.add_column(col.field as usize, columns, qualifier)
                        }
                        expression => plan.add_input(pretty, expression, None),
                    },
                }
            } else {
                OptionalField::Absent {}
            };
            validated_calls.push(output.pretty.clone());
            output.apply_alias(alias);
            if plan.projection.iter().any(|item| item.name == output.name) {
                return Err(unsupported("aggregate output name repeated"));
            }
            plan.calls.push(Call {
                key,
                ty,
                name: output.name.name.clone(),
                arguments,
                filter,
                position: tokens.call_position(call.name.span(), 0)?,
            });
            plan.projection.push(output);
        }
        let last_names: std::collections::HashMap<_, _> = validated_calls
            .iter()
            .zip(&plan.projection[groups.len()..])
            .map(|(text, output)| (text, &output.name.name))
            .collect();
        for (call, text) in plan.calls.iter_mut().zip(&validated_calls) {
            call.name.clone_from(last_names[text]);
        }
        // PruneEmptyRules sees the input projection before unused COUNT columns
        // are removed. Only an identity projection has disappeared at this point.
        plan.direct_input = plan.direct_projection(columns);
        let mut names = std::collections::HashSet::new();
        for (index, input) in plan.inputs.iter_mut().enumerate() {
            if !names.insert(input.name.clone()) {
                input.name = (index..)
                    .map(|i| format!("$f{i}"))
                    .find(|name| names.insert(name.clone()))
                    .expect("unbounded field names");
            }
        }
        plan.trim_unused_inputs();
        if plan.direct_projection(columns) {
            for (input, column) in plan.inputs.iter_mut().zip(columns) {
                input.name.clone_from(&column.name.name);
            }
        }
        Ok(Some(plan))
    }

    fn direct_projection(&self, columns: &[TableColumn]) -> bool {
        self.inputs.len() == columns.len()
            && self
                .inputs
                .iter()
                .enumerate()
                .all(|(i, input)| input.column() == Some(i))
    }

    fn trim_unused_inputs(&mut self) {
        let mut used = vec![false; self.inputs.len()];
        used[..self.group_clause.len()].fill(true);
        for call in &self.calls {
            for &argument in &call.arguments {
                used[argument as usize] = true;
            }
            if let OptionalField::Present { field } = call.filter {
                used[field as usize] = true;
            }
        }
        if used.iter().all(|used| *used) {
            return;
        }
        let mut renumber = vec![0; used.len()];
        self.inputs = self
            .inputs
            .drain(..)
            .enumerate()
            .filter(|(i, _)| used[*i])
            .enumerate()
            .map(|(new, (old, input))| {
                renumber[old] = new as u32;
                input
            })
            .collect();
        for call in &mut self.calls {
            for argument in &mut call.arguments {
                *argument = renumber[*argument as usize];
            }
            if let OptionalField::Present { field } = &mut call.filter {
                *field = renumber[*field as usize];
            }
        }
    }

    fn add_column(&mut self, column: usize, columns: &[TableColumn], qualifier: &str) -> u32 {
        let (sql, _) = render_column(qualifier, &columns[column].name.name);
        self.add_input(
            sql,
            ProjectValue::Column(ProjectInput {
                field: column as u32,
                ty: columns[column].ty,
            }),
            Some(&columns[column].name.name),
        )
    }

    fn add_input(&mut self, sql: String, value: ProjectValue, name: Option<&str>) -> u32 {
        // FILTER wraps nullable predicates in IS TRUE. Its nonnullable result
        // needs a separate field when the same predicate is also a grouping key.
        if let Some(index) = self
            .inputs
            .iter()
            .position(|input| input.sql == sql && input.value.ty() == value.ty())
        {
            return index as u32;
        }
        let index = self.inputs.len() as u32;
        self.inputs.push(Input {
            name: name.map_or_else(|| format!("$f{index}"), str::to_owned),
            value,
            sql,
        });
        index
    }

    /// Equivalent calls share a result slot. An outer projection restores the
    /// names and order of the original SELECT list.
    fn project_unique_calls(
        &self,
        program: &mut Program,
        view_row: TypeId,
    ) -> (Vec<&Call>, TypeId) {
        let mut unique: Vec<&Call> = Vec::new();
        let mut fields: Vec<_> = self.inputs[..self.group_clause.len()]
            .iter()
            .map(Input::field)
            .collect();
        let mut indices: Vec<_> = (0..fields.len()).collect();
        for call in &self.calls {
            let same = unique.iter().position(|other| {
                other.key == call.key
                    && other.ty == call.ty
                    && other.arguments == call.arguments
                    && other.filter == call.filter
            });
            let index = same.unwrap_or_else(|| {
                fields.push((&call.name, call.ty));
                unique.push(call);
                unique.len() - 1
            });
            indices.push(self.group_clause.len() + index);
        }
        let row = insert_row_fields(program, fields.iter().copied());
        if unique.len() != self.calls.len() {
            let select: Vec<_> = indices
                .iter()
                .map(|&i| {
                    ProjectValue::Column(ProjectInput {
                        field: i as u32,
                        ty: fields[i].1,
                    })
                })
                .collect();
            append_table_project(program, view_row, row, &select);
        }
        (unique, row)
    }

    pub(super) fn append(
        &self,
        program: &mut Program,
        scan_row: TypeId,
        view_row: TypeId,
        columns: &[TableColumn],
        predicate: Option<&filter::Predicate>,
    ) -> Result<(u32, bool), Failure> {
        let empty = matches!(
            predicate,
            Some(filter::Predicate::Constant { value: false, .. })
        );
        let root = program.table.relations;
        let (unique, aggregate_row) = self.project_unique_calls(program, view_row);
        if empty && self.group_clause.is_empty() && (self.inputs.is_empty() || self.direct_input) {
            let values = unique
                .iter()
                .map(|call| {
                    if call.key == "SqlStdOperatorTable.COUNT" {
                        append_integer(program, call.ty, 0)
                    } else {
                        append_literal(
                            program,
                            call.ty,
                            feldera_sql_rel_model::literals::LiteralValue::Null {},
                        )
                    }
                })
                .collect();
            append_values(program, aggregate_row, 1, values)?;
            return Ok((root, false));
        }
        if empty && !self.group_clause.is_empty() {
            append_values(program, aggregate_row, 0, Vec::new())?;
            return Ok((root, false));
        }
        if self.inputs.is_empty() {
            let [call] = unique.as_slice() else {
                return Err(unsupported("expected an argument-free COUNT"));
            };
            let call = call.transport(program);
            append_aggregate(program, aggregate_row, scan_row, Vec::new(), vec![call]);
            return Ok((root, true));
        }
        let input_row = insert_row_fields(program, self.inputs.iter().map(Input::field));
        let calls = unique
            .into_iter()
            .map(|call| call.transport(program))
            .collect();
        let group = (0..self.group_clause.len() as u32).collect();
        append_aggregate(program, aggregate_row, input_row, group, calls);
        if self.distinct && !empty {
            append_aggregate(program, input_row, input_row, vec![0], Vec::new());
        }
        if empty {
            append_values(program, input_row, 0, Vec::new())?;
        } else if !self.direct_projection(columns) {
            let mut projection = self
                .inputs
                .iter()
                .map(|input| input.value.clone())
                .collect::<Vec<_>>();
            super::apply_filtered_projection(
                &mut program.table.type_table,
                &mut projection,
                predicate,
            );
            append_table_project(program, input_row, scan_row, projection.iter());
        }
        Ok((root, !empty))
    }

    pub(super) fn render_grouping(&self, source: &mut QueryText) {
        if self.group_clause.is_empty() {
            return;
        }
        let (pretty, diagnostic): (Vec<_>, Vec<_>) = self
            .group_clause
            .iter()
            .map(|key| (key.pretty.as_str(), key.diagnostic.as_str()))
            .unzip();
        source
            .pretty
            .push_str(&format!("\nGROUP BY {}", pretty.join(", ")));
        source
            .diagnostic
            .push_str(&format!("\nGROUP BY {}", diagnostic.join(", ")));
    }
}

fn result_type(
    program: &mut Program,
    name: &str,
    input: Option<TypeId>,
    global: bool,
) -> Result<TypeId, Failure> {
    let result = if name == "COUNT" {
        SqlType {
            nullable: false,
            origin: Origin::Absent {},
            kind: TypeKind::Integer {
                width: IntegerWidth::I64,
                signed: true,
            },
        }
    } else {
        let Some(input) = input else {
            return Err(unsupported("aggregate requires a numeric column"));
        };
        let mut result = program.table.type_table.types[input.0 as usize].clone();
        match (&mut result.kind, name) {
            (TypeKind::Integer { .. }, _) | (TypeKind::Decimal { .. }, "AVG") => {}
            (
                TypeKind::Decimal {
                    precision,
                    explicit_scale,
                    ..
                },
                "SUM",
            ) => {
                *precision = 38;
                *explicit_scale = true;
            }
            (
                TypeKind::Boolean {}
                | TypeKind::Character { .. }
                | TypeKind::Decimal { .. }
                | TypeKind::Float { .. }
                | TypeKind::Date {}
                | TypeKind::Time { .. }
                | TypeKind::Timestamp { .. },
                "MIN" | "MAX",
            ) => {}
            _ => return Err(unsupported("unsupported aggregate argument type")),
        }
        result.nullable |= global;
        result
    };
    Ok(insert_type(&mut program.table.type_table, result))
}
