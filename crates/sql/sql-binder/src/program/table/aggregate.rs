//! Bind aggregates over the validated columns of a SELECT input.

mod conditional;
mod derived;
pub(super) mod expressions;
mod keys;

use super::{Failure, Projection, QueryText, filter, projection_item, scope::Scope};
use crate::program::{
    graph::{
        ProjectInput, ProjectValue, TableOperand, append_aggregate_on, append_integer,
        append_literal, append_project_on, append_table_project, append_values, insert_operator,
        insert_row_fields, insert_type,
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
use sqlparser_064::ast::{
    DuplicateTreatment, Function, FunctionArg, FunctionArgExpr, FunctionArguments,
};

/// A base scan is emitted after the aggregate chain. A subquery or join has
/// already produced its input relation.
pub(super) struct AggregateInput {
    pub(super) row: TypeId,
    pub(super) width: usize,
    relation: Option<u32>,
}

impl AggregateInput {
    pub(super) fn table(row: TypeId, width: usize) -> Self {
        Self {
            row,
            width,
            relation: None,
        }
    }

    pub(super) fn relation(program: &Program, relation: u32, width: usize) -> Self {
        Self {
            row: program.producers.relations[relation as usize].row,
            width,
            relation: Some(relation),
        }
    }

    pub(super) fn id(&self, program: &Program) -> u32 {
        self.relation.unwrap_or(program.table.relations + 1)
    }
}

pub(super) struct BoundAggregate {
    calls: Vec<Call>,
    pub(super) warnings: Vec<feldera_sql_rel_model::diagnostics::FrontendWarning>,
    inputs: Vec<Input>,
    group_clause: Vec<QueryText>,
    group_count: usize,
    distinct_argument: bool,
    distinct_select: bool,
    direct_input: bool,
    argument_free: bool,
    pub projection: Vec<Projection>,
}

struct Call {
    anonymous: bool,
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
    sql: Option<String>,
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
    fn from_item(item: &SelectItem) -> Option<&Function> {
        Self::from_expression(projection_item(item).ok()?.0)
    }

    fn from_expression(expr: &Expr) -> Option<&Function> {
        let Expr::Function(call) = expr else {
            return None;
        };
        matches!(
            call.name.to_string().to_ascii_uppercase().as_str(),
            "SUM" | "AVG" | "COUNT" | "MIN" | "MAX" | "BOOL_OR" | "BOOL_AND" | "ARRAY_AGG"
        )
        .then_some(call)
    }

    fn transport(&self, program: &mut Program) -> Aggregate {
        let object = OperatorObject::Builtin {
            registry: if self.key == feldera_sql_rel_model::operators::ARRAY_AGG_KEY {
                feldera_sql_rel_model::operators::INTERNAL_REGISTRY
            } else {
                CALCITE
            }
            .into(),
            registry_version: "1".into(),
            key: self.key.into(),
        };
        Aggregate {
            operator: insert_operator(program, object),
            ty: self.ty,
            name: if self.anonymous {
                OptionalName::Absent {}
            } else {
                OptionalName::Present {
                    name: self.name.clone(),
                }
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
        select: &crate::Select,
        groups: &[Expr],
        scope: Scope<'_>,
        tokens: &DeclarationTokens<'_>,
    ) -> Result<Option<Self>, Failure> {
        let items = &select.projection;
        let mut calls = items.iter().filter_map(Call::from_item).peekable();
        if calls.peek().is_none() {
            return Ok(None);
        }
        // A window aggregate retains its input rows. Applying ordinary GROUP BY
        // validation to its SELECT list would reject valid window queries.
        for call in calls {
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
        }
        let input_names = scope.input_names();
        let keys = keys::GroupKeys::bind(program, items, groups, scope, &input_names, tokens)?;
        let mut plan = Self {
            calls: Vec::new(),
            warnings: keys.warnings,
            group_count: keys.inputs.len(),
            inputs: keys.inputs,
            group_clause: keys.clause,
            distinct_argument: false,
            distinct_select: matches!(
                select.distinct,
                Some(sqlparser_064::ast::Distinct::Distinct)
            ),
            direct_input: false,
            argument_free: false,
            projection: Vec::with_capacity(items.len()),
        };
        // SQL validation resolves each repeated expression to its last output
        // alias. Later COUNT normalization can merge different SQL expressions.
        let mut validated_calls = Vec::new();
        for (index, (item, scalar)) in items.iter().zip(keys.selected).enumerate() {
            if let Some(scalar) = scalar {
                plan.projection.push(scalar);
                continue;
            }
            let (expression, alias) = projection_item(item)?;
            let Expr::Function(call) = expression else {
                return Err(unsupported(
                    "expected aggregate calls after grouping columns",
                ));
            };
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
            if distinct
                && (name != "COUNT"
                    || items.len() != 1
                    || !groups.is_empty()
                    || call.filter.is_some())
            {
                return Err(unsupported("expected COUNT(DISTINCT column) on its own"));
            }
            plan.distinct_argument |= distinct;
            // SQL-to-Rel projects the argument once before aggregating. Keep
            // its validated spelling for the view and its type for overload
            // resolution, even when a later COUNT rewrite drops the input.
            let (input, pretty, diagnostic) = match list.args.as_slice() {
                [FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))] => {
                    if !matches!(
                        crate::program::without_parentheses(argument).0,
                        Expr::Identifier(_) | Expr::CompoundIdentifier(_)
                    ) {
                        let projection = scope.project(program, argument, None, tokens, index)?;
                        let ty = projection.value.ty();
                        let ordinal =
                            plan.add_input(projection.pretty.clone(), projection.value, None);
                        (
                            Some((ordinal, ty)),
                            projection.pretty,
                            projection.diagnostic,
                        )
                    } else {
                        let index = scope.ordinal(argument)?;
                        let field = scope.field(index);
                        let (pretty, diagnostic) = super::ColumnRef::parse(argument)?
                            .render(field.qualifier, &field.column.name.name);
                        (
                            Some((
                                plan.add_column(index, scope, &input_names[index]),
                                field.output,
                            )),
                            pretty,
                            diagnostic,
                        )
                    }
                }
                [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
                    if name == "COUNT" && !distinct =>
                {
                    (None, "*".into(), "*".into())
                }
                _ => return Err(unsupported("expected an aggregate argument or COUNT(*)")),
            };
            let argument_type = input.map(|(_, ty)| ty);
            if let Some(ty) = argument_type.filter(|_| distinct) {
                plan.warnings.extend(crate::program::equality::key(
                    &program.table.type_table,
                    ty,
                    "COUNT(DISTINCT)",
                    tokens,
                    || tokens.call_position(call.name.span(), 0),
                )?);
            }
            let key = match name.as_str() {
                "SUM" => "SqlStdOperatorTable.SUM",
                "AVG" => "SqlStdOperatorTable.AVG",
                "COUNT" => "SqlStdOperatorTable.COUNT",
                "ARRAY_AGG" => feldera_sql_rel_model::operators::ARRAY_AGG_KEY,
                "MIN" => "SqlStdOperatorTable.MIN",
                "MAX" => "SqlStdOperatorTable.MAX",
                "BOOL_OR" => "SqlLibraryOperators.BOOL_OR",
                "BOOL_AND" => "SqlLibraryOperators.BOOL_AND",
                _ => return Err(unsupported("aggregate is outside the table slice")),
            };
            let ty = result_type(
                program,
                &name,
                argument_type,
                groups.is_empty() || call.filter.is_some(),
            )?;
            let distinct_text = if distinct { "DISTINCT " } else { "" };
            let mut output = Projection {
                reduced: false,
                before_evaluation: None,
                evaluation_failed: false,
                alias: None,
                name: Name {
                    name: format!("EXPR${index}"),
                    quoted: true,
                },
                value: ProjectValue::Column(ProjectInput {
                    field: (plan.group_count + plan.calls.len()) as u32,
                    ty,
                }),
                pretty: format!("{name}({distinct_text}{pretty})"),
                diagnostic: format!("{name}({distinct_text}{diagnostic})"),
            };
            // Calcite rewrites a non-distinct COUNT of a guaranteed non-null field to COUNT(*).
            // SQL-to-Rel assigns projection names before removing unused COUNT
            // arguments. A later FILTER keeps its original synthetic field name.
            let arguments = input
                .filter(|(_, ty)| {
                    name != "COUNT"
                        || distinct
                        || program.table.type_table.types[ty.0 as usize].nullable
                })
                .map(|(ordinal, _)| ordinal)
                .into_iter()
                .collect();
            let filter = if let Some(predicate) = &call.filter {
                let (mut value, pretty, diagnostic) = match scope
                    .predicate(program, predicate, tokens)?
                {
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
                            ty: insert_type(&mut program.table.type_table, filter::boolean(false)),
                            value: feldera_sql_rel_model::literals::LiteralValue::Boolean { value },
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
                        ProjectValue::Column(col) => plan.add_column(
                            col.field as usize,
                            scope,
                            &input_names[col.field as usize],
                        ),
                        expression => plan.add_input(pretty, expression, None),
                    },
                }
            } else {
                OptionalField::Absent {}
            };
            output.apply_alias(alias);
            validated_calls.push((output.pretty.clone(), output.name.name.clone()));
            plan.calls.push(Call {
                anonymous: false,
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
            .map(|(sql, name)| (sql, name))
            .collect();
        for (call, (sql, _)) in plan.calls.iter_mut().zip(&validated_calls) {
            call.name.clone_from(last_names[sql]);
        }
        // PruneEmptyRules sees the input projection before unused COUNT columns
        // are removed. Only an identity projection has disappeared at this point.
        plan.argument_free = plan.inputs.is_empty();
        plan.direct_input = plan.direct_projection(scope.len());
        plan.filter_conditional_extrema(program, &input_names);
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
        if plan.direct_projection(scope.len()) {
            for (index, input) in plan.inputs.iter_mut().enumerate() {
                input.name.clone_from(&input_names[index]);
            }
        }
        Ok(Some(plan))
    }

    fn direct_projection(&self, width: usize) -> bool {
        self.inputs.len() == width
            && self
                .inputs
                .iter()
                .enumerate()
                .all(|(i, input)| input.column() == Some(i))
    }

    fn trim_unused_inputs(&mut self) {
        let mut used = vec![false; self.inputs.len()];
        used[..self.group_count].fill(true);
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

    fn add_column(&mut self, index: usize, scope: Scope<'_>, name: &str) -> u32 {
        let field = scope.field(index);
        let (sql, _) = field.render();
        self.add_input(
            sql,
            ProjectValue::Column(ProjectInput {
                field: index as u32,
                ty: field.output,
            }),
            Some(name),
        )
    }

    fn add_input(&mut self, sql: String, value: ProjectValue, name: Option<&str>) -> u32 {
        // FILTER wraps nullable predicates in IS TRUE. Its nonnullable result
        // needs a separate field when the same predicate is also a grouping key.
        if let Some(index) = self.inputs.iter().position(|input| {
            (input.sql.as_deref() == Some(sql.as_str()) && input.value.ty() == value.ty())
                || matches!(value, ProjectValue::Call { .. })
                    && filter::conjunction::same_value(&input.value, &value)
        }) {
            return index as u32;
        }
        let index = self.inputs.len() as u32;
        self.inputs.push(Input {
            name: name.map_or_else(|| format!("$f{index}"), str::to_owned),
            value,
            sql: Some(sql),
        });
        index
    }

    /// Equivalent calls share a result slot. An outer projection restores the
    /// names and order of the original SELECT list.
    fn project_unique_calls(
        &self,
        program: &mut Program,
        view_row: TypeId,
        projection: &[Projection],
        group_keys: &[ProjectValue],
        distinct_outputs: Option<super::grouping::DistinctOutputs>,
    ) -> Result<(Vec<&Call>, TypeId), Failure> {
        let mut unique: Vec<&Call> = Vec::new();
        let mut fields: Vec<_> = self.inputs[..self.group_count]
            .iter()
            .map(Input::field)
            .collect();
        let mut slots: std::collections::HashMap<u32, u32> =
            (0..self.group_count as u32).map(|i| (i, i)).collect();
        for (i, call) in self.calls.iter().enumerate() {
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
            slots.insert(
                (self.group_count + i) as u32,
                (self.group_count + index) as u32,
            );
        }
        let mut names = crate::program::OutputNames::default();
        let row = insert_row_fields(
            program,
            fields.iter().map(|&(name, ty)| {
                (
                    names
                        .disambiguate_with_separator(name, "_")
                        .unwrap_or_else(|| name.to_owned()),
                    ty,
                )
            }),
        );
        let mut outputs = projection
            .iter()
            .map(|p| p.value.clone())
            .collect::<Vec<_>>();
        for value in &mut outputs {
            super::grouping::remap_inputs(value, &slots)?;
        }
        let identity = outputs.len() == fields.len()
            && outputs.iter().enumerate().all(
                |(i, value)| matches!(value, ProjectValue::Column(col) if col.field as usize == i),
            );
        if !identity {
            super::constants::substitute(&mut program.table.type_table, &mut outputs, |i| {
                group_keys
                    .get(i as usize)
                    .and_then(super::constants::KnownValue::from_project)
            });
            for output in &mut outputs {
                if let ProjectValue::Column(column) = output
                    && let Some(literal @ ProjectValue::Literal { .. }) =
                        group_keys.get(column.field as usize)
                {
                    output.clone_from(literal);
                }
            }
            if let Some(distinct) = distinct_outputs {
                distinct.append_over_project(program, view_row, row, &outputs);
            } else {
                append_table_project(program, view_row, row, &outputs);
            }
        }
        Ok((unique, row))
    }

    fn projects_all_keys(&self, projection: &[Projection]) -> bool {
        (0..self.group_count).all(|i| {
            projection
                .iter()
                .any(|p| matches!(p.value, ProjectValue::Column(col) if col.field as usize == i))
        })
    }

    pub(super) fn append(
        &self,
        program: &mut Program,
        input: AggregateInput,
        view_row: TypeId,
        projection: &[Projection],
        predicate: Option<&filter::Predicate>,
    ) -> Result<(u32, bool), Failure> {
        let empty = matches!(
            predicate,
            Some(filter::Predicate::Constant { value: false, .. })
        );
        if !empty
            && let Some(relation) = input.relation
            && let Some(root) = self.project_singletons(program, relation, &input, projection)
        {
            return Ok((root, true));
        }
        let root = program.table.relations;
        let mut inputs: Vec<_> = self
            .inputs
            .iter()
            .map(|input| input.value.clone())
            .collect();
        super::apply_filtered_projection(program, &mut inputs, predicate);
        let distinct_outputs =
            (self.distinct_select && !empty && !self.projects_all_keys(projection))
                .then(|| super::grouping::DistinctOutputs::new(program, projection));
        let (unique, aggregate_row) = self.project_unique_calls(
            program,
            view_row,
            projection,
            &inputs[..self.group_count],
            distinct_outputs,
        )?;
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
            let relation = input.id(program);
            append_aggregate_on(
                program,
                relation,
                aggregate_row,
                input.row,
                Vec::new(),
                vec![call],
            );
            return Ok((root, true));
        }
        let input_row = insert_row_fields(program, self.inputs.iter().map(Input::field));
        let calls = unique
            .into_iter()
            .map(|call| call.transport(program))
            .collect();
        let group = (0..self.group_count as u32).collect();
        let project_inputs = !self.direct_projection(input.width);
        let distinct = self.distinct_argument && !empty;
        let next = program.table.relations + 1;
        let child = if distinct || project_inputs || empty {
            next
        } else {
            input.id(program)
        };
        append_aggregate_on(program, child, aggregate_row, input_row, group, calls);
        if distinct {
            let next = program.table.relations + 1;
            let input = if project_inputs {
                next
            } else {
                input.id(program)
            };
            append_aggregate_on(program, input, input_row, input_row, vec![0], Vec::new());
        }
        if empty {
            append_values(program, input_row, 0, Vec::new())?;
        } else if project_inputs {
            append_project_on(program, input.id(program), input.row, input_row, &inputs);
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
            (kind, "ARRAY_AGG") => {
                *kind = TypeKind::Array {
                    element: input,
                    cardinality: feldera_sql_rel_model::types::Cardinality::Unbounded,
                }
            }
            (TypeKind::Boolean {}, "BOOL_OR" | "BOOL_AND") => {}
            (TypeKind::Integer { .. }, "SUM" | "MIN" | "MAX" | "AVG")
            | (TypeKind::Decimal { .. }, "AVG") => {}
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
                | TypeKind::Array { .. }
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
