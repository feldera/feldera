//! Insert a bound scalar and its relation into the whole-program arenas.

mod closed;

use super::{Failure, USER, unsupported};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    catalog::{Scan, Table},
    expression_objects::{
        Environment, EnvironmentId, ExpressionObject, ObjectKind, ObjectPosition, RelationUse,
        SourceContext,
    },
    expressions::{ExprId, ExprKind, ExpressionTable, OperatorId, ResolvedOperator},
    input_producers::{InputProducer, RelationForm},
    input_uses::{
        InputEnvironment, InputEnvironmentId, InputOwner, InputReference, InputReferenceId,
        InputUse,
    },
    literals::{Literal, LiteralValue},
    operators::{OperatorObject, OperatorObjectId},
    program::Program,
    relation_metadata::{Coordinates, Hint, RelationMetadata},
    relation_properties::{Aggregate, Properties, RelationProperty},
    source::{Identifier, Origin},
    types::{Field, IntegerWidth, SqlType, StructKind, TypeKind},
};
use std::collections::BTreeSet;

/// Arena lengths before binding operands that constant reduction may replace.
pub(super) struct ExpressionCheckpoint {
    expressions: usize,
    operators: usize,
    objects: usize,
}

/// State added while trying an alternative binding that may be discarded.
pub(super) struct BindingCheckpoint {
    expressions: ExpressionCheckpoint,
    types: usize,
    type_roots: usize,
    warnings: usize,
}

impl BindingCheckpoint {
    pub(super) fn new(program: &Program) -> Self {
        Self {
            expressions: ExpressionCheckpoint::new(program),
            types: program.table.type_table.types.len(),
            type_roots: program.table.type_table.roots.len(),
            warnings: program.diagnostics.before[0].messages.len(),
        }
    }

    pub(super) fn discard(self, program: &mut Program) {
        self.expressions.restore(program);
        program.table.type_table.types.truncate(self.types);
        program.table.type_table.roots.truncate(self.type_roots);
        program.diagnostics.before[0]
            .messages
            .truncate(self.warnings);
    }
}

impl ExpressionCheckpoint {
    pub(super) fn new(program: &Program) -> Self {
        let table = &program.expressions;
        Self {
            expressions: table.expressions.len(),
            operators: table.operators.len(),
            objects: table.operator_objects.len(),
        }
    }
    pub(super) fn restore(self, program: &mut Program) {
        let table = &mut program.expressions;
        table.expressions.truncate(self.expressions);
        table.operators.truncate(self.operators);
        table.operator_objects.truncate(self.objects);
    }
}

/// The Java registries provide singleton builtins. Constructors and user
/// functions keep their individual declaration identities.
pub(super) fn insert_operator(program: &mut Program, object: OperatorObject) -> OperatorObjectId {
    let objects = &mut program.expressions.operator_objects;
    if matches!(object, OperatorObject::Builtin { .. })
        && let Some(index) = objects.iter().position(|candidate| *candidate == object)
    {
        return OperatorObjectId(index as u32);
    }
    let id = OperatorObjectId(objects.len() as u32);
    objects.push(object);
    id
}

pub(super) fn append_expression(
    program: &mut Program,
    fragment: ExpressionTable,
) -> Result<(ExprId, TypeId, bool), Failure> {
    let [root] = fragment.roots.as_slice() else {
        return Err(unsupported("expected one bound projection root"));
    };
    let root_expr = &fragment.expressions[root.0 as usize];
    let folded = matches!(root_expr.kind, ExprKind::Literal { .. });
    let type_map: Vec<_> = fragment
        .type_table
        .types
        .into_iter()
        .map(|ty| insert_type(&mut program.table.type_table, ty))
        .collect();
    let ty = |id: TypeId| type_map[id.0 as usize];
    let objects: Vec<_> = fragment
        .operator_objects
        .into_iter()
        .map(|object| insert_operator(program, object))
        .collect();
    let operator_offset = program.expressions.operators.len() as u32;
    let expression_offset = program.expressions.expressions.len() as u32;
    program
        .expressions
        .operators
        .extend(
            fragment
                .operators
                .into_iter()
                .map(|operator| ResolvedOperator {
                    object: objects[operator.object.0 as usize],
                    result: ty(operator.result),
                    parameters: operator.parameters.into_iter().map(ty).collect(),
                }),
        );
    let scalar = ty(root_expr.ty);
    for expression in fragment.expressions {
        let position = match expression.origin {
            Origin::Absent {} => ObjectPosition::Absent {},
            Origin::Source {
                source: USER,
                start,
                end,
            } => ObjectPosition::Present {
                position: Coordinates {
                    line: start.line,
                    column: start.column,
                    end_line: end.line,
                    end_column: end.column,
                    quoted: false,
                },
                internal: Some(false),
            },
            _ => return Err(unsupported("unexpected constant expression source")),
        };
        let kind = match expression.kind {
            ExprKind::Literal { mut literal } => {
                literal.ty = ty(literal.ty);
                ObjectKind::Literal { literal }
            }
            ExprKind::Call {
                operator,
                arguments,
            } => ObjectKind::Call {
                operator: OperatorId(operator_offset + operator.0),
                arguments: arguments
                    .into_iter()
                    .map(|id| ExprId(expression_offset + id.0))
                    .collect(),
            },
            _ => return Err(unsupported("expected a literal or a checked constant call")),
        };
        program.expressions.expressions.push(ExpressionObject {
            ty: ty(expression.ty),
            position,
            kind,
        });
    }
    Ok((ExprId(expression_offset + root.0), scalar, folded))
}

pub(super) fn insert_row(program: &mut Program, name: &str, scalar: TypeId) -> TypeId {
    insert_row_fields(program, [(name, scalar)])
}

pub(super) fn insert_row_fields<S: Into<String>>(
    program: &mut Program,
    fields: impl IntoIterator<Item = (S, TypeId)>,
) -> TypeId {
    let kind = row_kind(fields);
    insert_type(
        &mut program.table.type_table,
        SqlType {
            nullable: false,
            origin: Origin::Absent {},
            kind,
        },
    )
}

pub(super) fn row_kind<S: Into<String>>(fields: impl IntoIterator<Item = (S, TypeId)>) -> TypeKind {
    let fields = fields
        .into_iter()
        .map(|(name, ty)| Field {
            name: Identifier {
                name: name.into(),
                quoted: true,
                origin: Origin::Absent {},
            },
            ty,
        })
        .collect();
    TypeKind::Row {
        struct_kind: StructKind::PeekFieldsNoExpand,
        fields,
    }
}

#[derive(Clone, Copy)]
pub(super) struct ProjectInput {
    pub(super) field: u32,
    pub(super) ty: TypeId,
}

#[derive(Clone)]
pub(super) enum ProjectValue {
    Constant(std::rc::Rc<closed::ClosedScalar>),
    Literal {
        ty: TypeId,
        value: LiteralValue,
    },
    Null(TypeId),
    Column(ProjectInput),
    Integer {
        ty: TypeId,
        value: i64,
    },
    Function {
        object: OperatorObjectId,
        arguments: Vec<TableOperand>,
        ty: TypeId,
        position: ObjectPosition,
    },
    Call {
        registry: &'static str,
        key: &'static str,
        arguments: Vec<TableOperand>,
        ty: TypeId,
        position: ObjectPosition,
    },
}

#[derive(Clone)]
pub(super) enum TableOperand {
    /// The body's column zero denotes its own parameter in a fresh scope.
    Lambda {
        parameter: String,
        element: TypeId,
        body: Box<ProjectValue>,
    },
    /// A rewrite can use one SQL operand more than once, as in BETWEEN.
    /// Its uses share the same S1 input-reference object.
    RepeatedColumn {
        column: ProjectInput,
        location: crate::Location,
    },
    Null(TypeId),
    Column(ProjectInput),
    Integer {
        ty: TypeId,
        value: i64,
    },
    SearchRanges {
        ty: TypeId,
        null_as: feldera_sql_rel_model::search::UnknownAs,
        ranges: Vec<feldera_sql_rel_model::search::SearchRange>,
    },
    Computed(Box<ProjectValue>),
}

impl From<ProjectValue> for TableOperand {
    fn from(value: ProjectValue) -> Self {
        match value {
            ProjectValue::Column(input) => Self::Column(input),
            ProjectValue::Integer { ty, value } => Self::Integer { ty, value },
            ProjectValue::Null(ty) => Self::Null(ty),
            other => Self::Computed(Box::new(other)),
        }
    }
}

impl TableOperand {
    pub(super) fn time_unit(types: &mut TypeTable, field: String) -> Self {
        let (ty, value) = time_unit_flag(types, field);
        Self::Computed(Box::new(ProjectValue::Literal { ty, value }))
    }

    pub(super) fn ty(&self) -> TypeId {
        match self {
            Self::Null(ty) => *ty,
            Self::Column(input) | Self::RepeatedColumn { column: input, .. } => input.ty,
            Self::Integer { ty, .. } | Self::SearchRanges { ty, .. } => *ty,
            Self::Computed(expression) => expression.ty(),
            Self::Lambda { body, .. } => body.ty(),
        }
    }
}

impl ProjectValue {
    pub(super) fn visit_columns(&mut self, visit: &mut impl FnMut(&mut ProjectInput)) {
        match self {
            Self::Column(c) => visit(c),
            Self::Call { arguments, .. } | Self::Function { arguments, .. } => {
                for operand in arguments {
                    match operand {
                        TableOperand::Column(c)
                        | TableOperand::RepeatedColumn { column: c, .. } => visit(c),
                        TableOperand::Computed(value) => value.visit_columns(visit),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }

    /// Calcite wraps a decimal call in a CAST to retain its inferred precision and scale.
    pub(super) fn annotate_decimal(self, position: ObjectPosition) -> Self {
        Self::Call {
            registry: crate::frel::CALCITE,
            key: "SqlStdOperatorTable.CAST",
            ty: self.ty(),
            arguments: vec![TableOperand::Computed(Box::new(self))],
            position,
        }
    }

    pub(super) fn ty(&self) -> TypeId {
        match self {
            Self::Null(ty) => *ty,
            Self::Column(input) => input.ty,
            Self::Constant(scalar) => scalar.ty,
            Self::Call { ty, .. }
            | Self::Function { ty, .. }
            | Self::Integer { ty, .. }
            | Self::Literal { ty, .. } => *ty,
        }
    }
}

pub(super) fn append_table_project<'a>(
    program: &mut Program,
    output_row: TypeId,
    scan_row: TypeId,
    projection: impl IntoIterator<Item = &'a ProjectValue>,
) -> u32 {
    // A direct table SELECT allocates its projection before its input.
    let input = program.table.relations + 1;
    append_project_on(program, input, scan_row, output_row, projection)
}

pub(super) fn append_project_on<'a>(
    program: &mut Program,
    input: u32,
    input_row: TypeId,
    output_row: TypeId,
    projection: impl IntoIterator<Item = &'a ProjectValue>,
) -> u32 {
    let relation = program.table.relations;
    let inputs = vec![input];
    let (input, environment) = table_input(program, input_row, &inputs);
    let roots = projection
        .into_iter()
        .map(|value| append_table_expression(program, input, value))
        .collect::<Vec<_>>();
    append_relation(
        program,
        InputProducer {
            form: RelationForm::LogicalProject,
            row: output_row,
            inputs,
            constants: Vec::new(),
        },
        Properties::Project {
            expressions: roots.len() as u32,
            variables: Vec::new(),
        },
        environment,
        roots,
        Vec::new(),
    );
    relation
}

/// A window evaluates its aggregate in a dedicated environment containing
/// the input columns followed by any frame constants.
pub(super) fn append_row_number(
    program: &mut Program,
    child: u32,
    row: TypeId,
    result: TypeId,
    group: feldera_sql_rel_model::relation_properties::WindowGroup,
    position: ObjectPosition,
) -> Result<u32, Failure> {
    let relation = program.table.relations;
    let types = &mut program.table.type_table;
    let mut input_row =
        types.types[program.producers.relations[child as usize].row.0 as usize].clone();
    let TypeKind::Row { struct_kind, .. } = &mut input_row.kind else {
        return Err(unsupported("expected window input row"));
    };
    *struct_kind = StructKind::FullyQualified;
    let input_row = insert_type(types, input_row);
    let owner = InputEnvironmentId(program.table.environments.len() as u32);
    program.table.environments.push(InputEnvironment {
        owner: InputOwner::Window {
            relation,
            inputs: vec![child],
        },
        row: input_row,
    });
    let environment = add_environment(program, owner);
    let object = insert_operator(
        program,
        OperatorObject::Builtin {
            registry: crate::frel::CALCITE.to_owned(),
            registry_version: "1".to_owned(),
            key: "SqlStdOperatorTable.ROW_NUMBER".to_owned(),
        },
    );
    let graph = &mut program.expressions;
    let operator = OperatorId(graph.operators.len() as u32);
    graph.operators.push(ResolvedOperator {
        object,
        parameters: vec![],
        result,
    });
    let root = ExprId(graph.expressions.len() as u32);
    graph.expressions.push(ExpressionObject {
        ty: result,
        position,
        kind: ObjectKind::WindowAggregate {
            operator,
            arguments: vec![],
            ordinal: 0,
            distinct: false,
            ignore_nulls: false,
        },
    });
    append_relation(
        program,
        InputProducer {
            form: RelationForm::LogicalWindow,
            inputs: vec![child],
            row,
            constants: vec![],
        },
        Properties::Window {
            groups: vec![group],
        },
        environment,
        vec![root],
        vec![],
    );
    Ok(relation)
}

pub(super) fn append_uncollect(
    program: &mut Program,
    input: u32,
    row: TypeId,
    ordinality: bool,
    passthrough: std::ops::Range<u32>,
    collection: u32,
) -> u32 {
    let relation = program.table.relations;
    let input_row = program.producers.relations[input as usize].row;
    let (_, environment) = table_input(program, input_row, &[input]);
    append_relation(
        program,
        InputProducer {
            form: RelationForm::Uncollect,
            row,
            inputs: vec![input],
            constants: Vec::new(),
        },
        Properties::Uncollect {
            ordinality,
            outer: false,
            expand_struct_fields: true,
            aliases: Vec::new(),
            passthrough: passthrough.collect(),
            collections: vec![collection],
        },
        environment,
        Vec::new(),
        Vec::new(),
    );
    relation
}

pub(super) fn append_table_filter(
    program: &mut Program,
    row: TypeId,
    predicate: &ProjectValue,
) -> u32 {
    append_filter_on(program, program.table.relations + 1, row, predicate)
}

pub(super) fn append_filter_on(
    program: &mut Program,
    input: u32,
    row: TypeId,
    predicate: &ProjectValue,
) -> u32 {
    let (owner, environment) = table_input(program, row, &[input]);
    let root = append_table_expression(program, owner, predicate);
    append_filter_root(program, input, row, environment, root)
}

fn append_filter_root(
    program: &mut Program,
    input: u32,
    row: TypeId,
    environment: EnvironmentId,
    root: ExprId,
) -> u32 {
    let relation = program.table.relations;
    append_relation(
        program,
        InputProducer {
            form: RelationForm::LogicalFilter,
            row,
            inputs: vec![input],
            constants: Vec::new(),
        },
        Properties::Filter {
            variables: Vec::new(),
        },
        environment,
        vec![root],
        Vec::new(),
    );
    relation
}

/// A derived SELECT can compute a Boolean solely for the outer WHERE.
/// Move that expression into the filter when every other field is a column
/// reference. This preserves its single evaluation and the order of fallible calls.
pub(super) fn filter_projected_boolean<'a>(
    program: &mut Program,
    project: u32,
    predicate: &ProjectValue,
    mut output: impl Iterator<Item = &'a ProjectValue>,
) -> Option<u32> {
    let ProjectValue::Column(test) = predicate else {
        return None;
    };
    let index = project as usize;
    let producer = &program.producers.relations[index];
    if producer.form != RelationForm::LogicalProject {
        return None;
    }
    let &[source] = producer.inputs.as_slice() else {
        return None;
    };
    let site = &program.expressions.relation_uses[index];
    let condition = site.roots[test.field as usize];
    let is_column = |id: ExprId| {
        matches!(
            program.expressions.expressions[id.0 as usize].kind,
            ObjectKind::InputRef { .. }
        )
    };
    if is_column(condition)
        || site
            .roots
            .iter()
            .enumerate()
            .any(|(i, &id)| i != test.field as usize && !is_column(id))
        || !output.all(|value| matches!(value, ProjectValue::Column(c) if c.field != test.field))
    {
        return None;
    }
    let mut projection = producer.clone();
    let property = program.properties.relations[index].clone();
    let mut columns = site.roots.clone();
    let source_row = program.producers.relations[source as usize].row;
    let filtered = append_filter_root(program, source, source_row, site.environment, condition);
    // The filter only passes TRUE. Retain the derived row and its alias
    // without evaluating a potentially fallible or volatile predicate twice.
    let ty = &program.table.type_table.types[test.ty.0 as usize];
    let literal_type = if ty.nullable {
        let required = SqlType {
            nullable: false,
            ..ty.clone()
        };
        insert_type(&mut program.table.type_table, required)
    } else {
        test.ty
    };
    let truth = append_literal(program, literal_type, LiteralValue::Boolean { value: true });
    columns[test.field as usize] = if literal_type == test.ty {
        truth
    } else {
        append_calcite_call(
            program,
            "SqlStdOperatorTable.CAST",
            vec![truth],
            test.ty,
            ObjectPosition::Absent {},
        )
    };
    projection.inputs = vec![filtered];
    let (_, environment) = table_input(program, source_row, &projection.inputs);
    let projected = program.table.relations;
    append_relation(
        program,
        projection,
        property.fields,
        environment,
        columns,
        property.metadata.hints,
    );
    Some(projected)
}

/// A rank projection can hide computed sort keys or move the rank column.
/// Evaluate the predicate against the window's original row, then restore
/// the projected names and column order for the join.
pub(super) fn filter_window_columns(
    program: &mut Program,
    project: u32,
    predicate: &ProjectValue,
) -> Option<u32> {
    let index = project as usize;
    let producer = &program.producers.relations[index];
    if producer.form != RelationForm::LogicalProject {
        return None;
    }
    let &[window] = producer.inputs.as_slice() else {
        return None;
    };
    let window = &program.producers.relations[window as usize];
    if window.form != RelationForm::LogicalWindow {
        return None;
    }
    let row = window.row;
    let site = &program.expressions.relation_uses[index];
    let columns = &site.roots;
    if !columns.iter().all(|id| {
        matches!(
            program.expressions.expressions[id.0 as usize].kind,
            ObjectKind::InputRef { .. }
        )
    }) {
        return None;
    }
    let columns = columns.clone();
    let environment = site.environment;
    let filter = InputProducer {
        form: RelationForm::LogicalFilter,
        row,
        inputs: producer.inputs.clone(),
        constants: Vec::new(),
    };
    // Other readers may still need the unfiltered projection.
    let mut projection = producer.clone();
    let properties = program.properties.relations[index].clone();
    let root = compose_expression(program, predicate, &columns);
    let filtered = program.table.relations;
    append_relation(
        program,
        filter,
        Properties::Filter {
            variables: Vec::new(),
        },
        environment,
        vec![root],
        Vec::new(),
    );
    projection.inputs = vec![filtered];
    let (_, environment) = table_input(program, row, &projection.inputs);
    let result = program.table.relations;
    append_relation(
        program,
        projection,
        properties.fields,
        environment,
        columns,
        properties.metadata.hints,
    );
    Some(result)
}

/// A projection preserves a grouping column if it passes the column through.
/// Filters can remove groups but cannot duplicate any of them.
pub(super) fn groups_are_unique(
    program: &Program,
    mut relation: u32,
    mut keys: BTreeSet<u32>,
) -> bool {
    loop {
        let i = relation as usize;
        match &program.properties.relations[i].fields {
            Properties::Aggregate { group, groups, .. } => {
                // Distinct grouping sets can produce the same row of null keys.
                return groups.len() == 1
                    && (0..group.len() as u32).all(|field| keys.contains(&field));
            }
            Properties::Project { .. } => {
                let roots = &program.expressions.relation_uses[i].roots;
                keys = keys
                    .into_iter()
                    .filter_map(|field| {
                        let root = roots[field as usize];
                        match program.expressions.expressions[root.0 as usize].kind {
                            ObjectKind::InputRef { object } => {
                                Some(program.table.objects[object.0 as usize].field)
                            }
                            _ => None,
                        }
                    })
                    .collect();
            }
            Properties::Filter { .. } => {}
            _ => return false,
        }
        relation = program.producers.relations[i].inputs[0];
    }
}

/// A simple GROUP BY of every input column is a DISTINCT on the entire row.
pub(super) fn distinct_input(program: &Program, relation: u32) -> Option<u32> {
    let i = relation as usize;
    let Properties::Aggregate {
        group,
        groups,
        calls,
    } = &program.properties.relations[i].fields
    else {
        return None;
    };
    let [input] = program.producers.relations[i].inputs[..] else {
        return None;
    };
    let row = program.producers.relations[input as usize].row;
    let TypeKind::Row { fields, .. } = &program.table.type_table.types[row.0 as usize].kind else {
        return None;
    };
    (calls.is_empty()
        && groups.as_slice() == [group.as_slice()]
        && !group.is_empty()
        && group.iter().copied().eq(0..fields.len() as u32))
    .then_some(input)
}

pub(super) fn append_aggregate(
    program: &mut Program,
    output_row: TypeId,
    input_row: TypeId,
    group: Vec<u32>,
    calls: Vec<Aggregate>,
) -> u32 {
    append_aggregate_on(
        program,
        program.table.relations + 1,
        output_row,
        input_row,
        group,
        calls,
    )
}

pub(super) fn append_aggregate_on(
    program: &mut Program,
    input: u32,
    output_row: TypeId,
    input_row: TypeId,
    group: Vec<u32>,
    calls: Vec<Aggregate>,
) -> u32 {
    let relation = program.table.relations;
    let inputs = vec![input];
    let (_, environment) = table_input(program, input_row, &inputs);
    append_relation(
        program,
        InputProducer {
            form: RelationForm::LogicalAggregate,
            row: output_row,
            inputs,
            constants: Vec::new(),
        },
        Properties::Aggregate {
            groups: vec![group.clone()],
            group,
            calls,
        },
        environment,
        Vec::new(),
        Vec::new(),
    );
    relation
}

pub(super) fn append_join(
    program: &mut Program,
    inputs: [u32; 2],
    row: TypeId,
    kind: feldera_sql_rel_model::relation_properties::JoinKind,
    condition: &ProjectValue,
) -> Result<u32, Failure> {
    let context = combined_input_row(program, &inputs)?;
    let (input, environment) = table_input(program, context, &inputs);
    let root = append_table_expression(program, input, condition);
    let relation = program.table.relations;
    append_relation(
        program,
        InputProducer {
            form: RelationForm::LogicalJoin,
            row,
            inputs: inputs.to_vec(),
            constants: vec![],
        },
        Properties::Join {
            join_kind: kind,
            variables: vec![],
            semi_join_done: false,
            system_fields: vec![],
        },
        environment,
        vec![root],
        vec![],
    );
    Ok(relation)
}

/// Set operations expose the concatenated physical input rows to Rex. The
/// relation itself inherits the first physical row when no coercion is needed.
pub(super) fn append_set(
    program: &mut Program,
    form: RelationForm,
    all: bool,
    row: TypeId,
    inputs: Vec<u32>,
) -> Result<u32, Failure> {
    let context = combined_input_row(program, &inputs)?;
    let (_, environment) = table_input(program, context, &inputs);
    let relation = program.table.relations;
    append_relation(
        program,
        InputProducer {
            form,
            row,
            inputs,
            constants: vec![],
        },
        Properties::Set { all },
        environment,
        vec![],
        vec![],
    );
    Ok(relation)
}

fn combined_input_row(program: &mut Program, inputs: &[u32]) -> Result<TypeId, Failure> {
    let mut fields = Vec::new();
    for &input in inputs {
        let ty = program.producers.relations[input as usize].row;
        let TypeKind::Row { fields: child, .. } =
            &program.table.type_table.types[ty.0 as usize].kind
        else {
            return Err(unsupported("relation input requires a row type"));
        };
        fields.extend_from_slice(child);
    }
    Ok(insert_type(
        &mut program.table.type_table,
        SqlType {
            nullable: false,
            origin: Origin::Absent {},
            kind: TypeKind::Row {
                struct_kind: StructKind::FullyQualified,
                fields,
            },
        },
    ))
}

/// A shared set branch evaluates the same expression against its first
/// equivalent child. Expression reachability reconstructs its input uses.
pub(super) fn replace_inputs(
    program: &mut Program,
    relation: u32,
    children: Vec<u32>,
) -> Result<(), Failure> {
    let i = relation as usize;
    let row = match children.as_slice() {
        [child] => program.producers.relations[*child as usize].row,
        inputs => combined_input_row(program, inputs)?,
    };
    let (_, environment) = table_input(program, row, &children);
    program.producers.relations[i].inputs = children;
    program.expressions.relation_uses[i].environment = environment;
    Ok(())
}

fn table_input(
    program: &mut Program,
    row: TypeId,
    inputs: &[u32],
) -> (InputEnvironmentId, EnvironmentId) {
    let owner = InputOwner::Relations {
        inputs: inputs.to_vec(),
    };
    if let Some(index) = program.table.environments.position(&owner) {
        let input = InputEnvironmentId(index as u32);
        return (input, add_environment(program, input));
    }
    let input = InputEnvironmentId(program.table.environments.len() as u32);
    program
        .table
        .environments
        .push(InputEnvironment { owner, row });
    (input, add_environment(program, input))
}

pub(super) fn append_table_expression(
    program: &mut Program,
    input: InputEnvironmentId,
    value: &ProjectValue,
) -> ExprId {
    write_table_expression(
        program,
        value,
        &mut Default::default(),
        &|program, column| append_input_ref(program, input, column),
    )
}

/// Compose projections by resolving every outer column in the inner
/// projection's original evaluation environment. Duplicated columns share a root.
pub(super) fn compose_expression(
    program: &mut Program,
    value: &ProjectValue,
    inputs: &[ExprId],
) -> ExprId {
    write_table_expression(program, value, &mut Default::default(), &|_, column| {
        inputs[column.field as usize]
    })
}

fn write_table_expression(
    program: &mut Program,
    value: &ProjectValue,
    repeated: &mut std::collections::HashMap<crate::Location, ExprId>,
    resolve: &impl Fn(&mut Program, ProjectInput) -> ExprId,
) -> ExprId {
    match value {
        ProjectValue::Constant(scalar) => scalar.append(program),
        ProjectValue::Literal { ty, value } => append_literal(program, *ty, value.clone()),
        ProjectValue::Null(ty) => append_literal(program, *ty, LiteralValue::Null {}),
        ProjectValue::Column(column) => resolve(program, *column),
        ProjectValue::Integer { ty, value } => append_integer(program, *ty, *value),
        ProjectValue::Call {
            arguments,
            ty,
            position,
            ..
        }
        | ProjectValue::Function {
            arguments,
            ty,
            position,
            ..
        } => {
            let object = match value {
                ProjectValue::Function { object, .. } => *object,
                ProjectValue::Call { registry, key, .. } => insert_operator(
                    program,
                    OperatorObject::Builtin {
                        registry: (*registry).into(),
                        registry_version: "1".into(),
                        key: (*key).into(),
                    },
                ),
                _ => unreachable!(),
            };
            let operator = OperatorId(program.expressions.operators.len() as u32);
            program.expressions.operators.push(ResolvedOperator {
                object,
                result: *ty,
                parameters: arguments.iter().map(TableOperand::ty).collect(),
            });
            let root = ExprId(program.expressions.expressions.len() as u32);
            program.expressions.expressions.push(ExpressionObject {
                ty: *ty,
                position: position.clone(),
                kind: ObjectKind::Call {
                    operator,
                    arguments: Vec::new(),
                },
            });
            let mut operands = Vec::with_capacity(arguments.len());
            for argument in arguments {
                operands.push(match argument {
                    TableOperand::Lambda {
                        parameter,
                        element,
                        body,
                    } => {
                        let param = ExprId(program.expressions.expressions.len() as u32);
                        program.expressions.expressions.push(ExpressionObject {
                            ty: *element,
                            position: ObjectPosition::Absent {},
                            kind: ObjectKind::LambdaRef {
                                index: 0,
                                name: parameter.clone(),
                            },
                        });
                        let result = compose_expression(program, body, &[param]);
                        let id = ExprId(program.expressions.expressions.len() as u32);
                        program.expressions.expressions.push(ExpressionObject {
                            ty: body.ty(),
                            position: ObjectPosition::Absent {},
                            kind: ObjectKind::Lambda {
                                parameters: vec![param],
                                body: result,
                            },
                        });
                        id
                    }
                    TableOperand::Null(ty) => append_literal(program, *ty, LiteralValue::Null {}),
                    TableOperand::RepeatedColumn { column, location } => *repeated
                        .entry(*location)
                        .or_insert_with(|| resolve(program, *column)),
                    TableOperand::Column(column) => resolve(program, *column),
                    TableOperand::Integer { ty, value } => append_integer(program, *ty, *value),
                    TableOperand::SearchRanges {
                        ty,
                        null_as,
                        ranges,
                    } => {
                        let id = ExprId(program.expressions.expressions.len() as u32);
                        program.expressions.expressions.push(ExpressionObject {
                            ty: *ty,
                            position: ObjectPosition::Absent {},
                            kind: ObjectKind::SearchArgument {
                                null_as: *null_as,
                                ranges: ranges.clone(),
                            },
                        });
                        id
                    }
                    TableOperand::Computed(expression) => {
                        write_table_expression(program, expression, repeated, resolve)
                    }
                });
            }
            program.expressions.expressions[root.0 as usize].kind = ObjectKind::Call {
                operator,
                arguments: operands,
            };
            root
        }
    }
}

fn append_input_ref(
    program: &mut Program,
    owner: InputEnvironmentId,
    column: ProjectInput,
) -> ExprId {
    let ProjectInput { field, ty } = column;
    let object = InputReferenceId(program.table.objects.len() as u32);
    program.table.objects.push(InputReference { ty, field });
    program.table.uses.push(InputUse {
        object,
        environment: owner,
    });
    let expression = ExprId(program.expressions.expressions.len() as u32);
    program.expressions.expressions.push(ExpressionObject {
        ty,
        position: ObjectPosition::Absent {},
        kind: ObjectKind::InputRef { object },
    });
    expression
}

pub(super) fn append_project(
    program: &mut Program,
    row: TypeId,
    expressions: Vec<ExprId>,
) -> Result<(), Failure> {
    let (integer, zero_row) = zero_row(program);
    let values = program.table.relations + 1;
    ConstantInput::new(program, values, zero_row).project(program, row, expressions);
    let zero = append_integer(program, integer, 0);
    append_values(program, zero_row, 1, vec![zero])?;
    Ok(())
}

pub(super) fn integer_type(program: &mut Program) -> TypeId {
    insert_type(
        &mut program.table.type_table,
        SqlType::signed_integer(IntegerWidth::I32, false),
    )
}

/// One integer row supplies the input to a constant projection.
fn zero_row(program: &mut Program) -> (TypeId, TypeId) {
    let integer = integer_type(program);
    let zero_row = insert_row(program, "ZERO", integer);
    (integer, zero_row)
}

#[derive(Clone, Copy)]
pub(super) struct ConstantInput {
    relation: u32,
    owner: InputEnvironmentId,
}

impl ConstantInput {
    /// Allocate one singleton relation that several constant projections can read.
    pub(super) fn singleton(program: &mut Program) -> Result<Self, Failure> {
        let (integer, row) = zero_row(program);
        let zero = append_integer(program, integer, 0);
        let relation = append_values(program, row, 1, vec![zero])?;
        Ok(Self::new(program, relation, row))
    }

    pub(super) fn new(program: &mut Program, relation: u32, row: TypeId) -> Self {
        let owner = InputEnvironmentId(program.table.environments.len() as u32);
        program.table.environments.push(InputEnvironment {
            owner: InputOwner::Relations {
                inputs: vec![relation],
            },
            row,
        });
        Self { relation, owner }
    }

    pub(super) fn project(
        self,
        program: &mut Program,
        row: TypeId,
        expressions: Vec<ExprId>,
    ) -> u32 {
        let environment = add_environment(program, self.owner);
        let relation = program.table.relations;
        append_relation(
            program,
            InputProducer {
                form: RelationForm::LogicalProject,
                row,
                inputs: vec![self.relation],
                constants: Vec::new(),
            },
            Properties::Project {
                expressions: expressions.len() as u32,
                variables: Vec::new(),
            },
            environment,
            expressions,
            Vec::new(),
        );

        relation
    }
}

pub(super) fn append_calcite_call(
    program: &mut Program,
    key: &str,
    operands: Vec<ExprId>,
    ty: TypeId,
    position: ObjectPosition,
) -> ExprId {
    append_constant_call(
        program,
        OperatorObject::Builtin {
            registry: crate::frel::CALCITE.into(),
            registry_version: "1".into(),
            key: key.into(),
        },
        operands,
        ty,
        position,
    )
}

pub(super) fn append_constant_call(
    program: &mut Program,
    builtin: OperatorObject,
    arguments: Vec<ExprId>,
    result: TypeId,
    position: ObjectPosition,
) -> ExprId {
    let object = insert_operator(program, builtin);
    let table = &mut program.expressions;
    let operator = OperatorId(table.operators.len() as u32);
    table.operators.push(ResolvedOperator {
        object,
        result,
        parameters: arguments
            .iter()
            .map(|id| table.expressions[id.0 as usize].ty)
            .collect(),
    });
    let root = ExprId(table.expressions.len() as u32);
    table.expressions.push(ExpressionObject {
        ty: result,
        position,
        kind: ObjectKind::Call {
            operator,
            arguments,
        },
    });
    root
}

pub(super) fn time_unit_flag(types: &mut TypeTable, name: String) -> (TypeId, LiteralValue) {
    let ty = insert_type(
        types,
        SqlType {
            nullable: false,
            kind: TypeKind::Symbol {},
            origin: Origin::Absent {},
        },
    );
    (
        ty,
        LiteralValue::Symbol {
            domain: "time_unit_range".into(),
            name,
        },
    )
}

pub(super) fn append_integer(program: &mut Program, ty: TypeId, value: i64) -> ExprId {
    append_literal(
        program,
        ty,
        LiteralValue::Integer {
            value: value.to_string(),
        },
    )
}

pub(super) fn append_literal(program: &mut Program, ty: TypeId, value: LiteralValue) -> ExprId {
    let root = ExprId(program.expressions.expressions.len() as u32);
    program.expressions.expressions.push(ExpressionObject {
        ty,
        position: ObjectPosition::Absent {},
        kind: ObjectKind::Literal {
            literal: Literal {
                ty,
                origin: Origin::Absent {},
                value,
            },
        },
    });
    root
}

pub(super) fn append_values(
    program: &mut Program,
    row: TypeId,
    tuples: u32,
    roots: Vec<ExprId>,
) -> Result<u32, Failure> {
    let relation = program.table.relations;
    let environment = reserve_environment(
        program,
        |owner| matches!(owner, InputOwner::Relations { inputs } if inputs.is_empty()),
    )?;
    append_relation(
        program,
        InputProducer {
            form: RelationForm::LogicalValues,
            row,
            inputs: Vec::new(),
            constants: Vec::new(),
        },
        Properties::Values { tuples },
        environment,
        roots,
        Vec::new(),
    );
    Ok(relation)
}

pub(super) fn append_table_scan(
    program: &mut Program,
    schema: u32,
    row: TypeId,
    alias: Hint,
) -> Result<u32, Failure> {
    let relation = program.table.relations;
    let table_id = program.catalog.tables.len() as u32;
    let name = vec![
        "schema".into(),
        program.catalog.schemas[schema as usize].name.name.clone(),
    ];
    let environment = reserve_environment(
        program,
        |owner| matches!(owner, InputOwner::Relations { inputs } if inputs.is_empty()),
    )?;
    append_relation(
        program,
        InputProducer {
            form: RelationForm::LogicalTableScan,
            row,
            inputs: Vec::new(),
            constants: Vec::new(),
        },
        Properties::Scan { name: name.clone() },
        environment,
        Vec::new(),
        vec![alias],
    );
    program.catalog.tables.push(Table { schema, row, name });
    program.catalog.scans.push(Scan {
        relation,
        table: table_id,
    });
    program.table_scan_order.push(relation);
    Ok(relation)
}

fn append_relation(
    program: &mut Program,
    producer: InputProducer,
    fields: Properties,
    environment: EnvironmentId,
    roots: Vec<ExprId>,
    hints: Vec<Hint>,
) {
    let relation = program.table.relations;
    program.table.relations += 1;
    program.producers.relations.push(producer);
    program.properties.relations.push(RelationProperty {
        metadata: RelationMetadata {
            traits: Vec::new(),
            hints,
        },
        fields,
    });
    program.expressions.relation_uses.push(RelationUse {
        relation,
        environment,
        roots,
    });
}

pub(super) fn insert_type(types: &mut TypeTable, ty: SqlType) -> TypeId {
    if let Some(index) = types.types.position(&ty) {
        return TypeId(index as u32);
    }
    let id = TypeId(types.types.len() as u32);
    types.types.push(ty);
    types.roots.push(id);
    id
}

pub(super) fn reserve_environment(
    program: &mut Program,
    select_owner: impl Fn(&InputOwner) -> bool,
) -> Result<EnvironmentId, Failure> {
    let input = program
        .table
        .environments
        .iter()
        .position(|entry| select_owner(&entry.owner))
        .ok_or_else(|| unsupported("system prelude lacks the required input context"))?;
    Ok(add_environment(program, InputEnvironmentId(input as u32)))
}

fn add_environment(program: &mut Program, input: InputEnvironmentId) -> EnvironmentId {
    let result = EnvironmentId(program.expressions.environments.len() as u32);
    program.expressions.environments.push(Environment {
        input,
        source: SourceContext::Present { source: USER },
        correlations: Vec::new(),
    });
    result
}
