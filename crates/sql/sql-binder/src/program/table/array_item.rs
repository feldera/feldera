//! Bind an array subscript in the current row scope and retain its pre-reduction form.
use super::{
    ColumnReferences, ProjectValue, ProjectionExpression, TableOperand, bind_field,
    constants::{KnownValue, as_output},
};
use crate::{
    Expr, Failure,
    frel::CALCITE,
    program::{
        array, composite_null_cast, graph::insert_type, literal::Cell, source::DeclarationTokens,
        without_parentheses,
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectPosition,
    operators::{ARRAY_CONSTRUCTOR_KEY, ITEM_KEY, array_item_result},
    program::Program,
    types::TypeKind,
};

fn array_operand(
    program: &mut Program,
    expr: &Expr,
    references: ColumnReferences,
    tokens: &DeclarationTokens<'_>,
) -> Result<(TableOperand, String, String), Failure> {
    let (inner, enclosing) = without_parentheses(expr);
    if let Expr::Array(a) = inner
        && let Ok(literals) = array::LiteralArray::parse(a)
    {
        return literals.table_operand(
            &mut program.table.type_table,
            tokens.scalar_array_position(inner, enclosing)?,
        );
    }
    if let Some((ty, sql)) =
        composite_null_cast(&mut program.table.type_table, &Default::default(), inner)?
    {
        return Ok((TableOperand::Null(ty), sql.pretty, sql.diagnostic));
    }
    let (array, pretty, diagnostic) =
        super::bind_operand(program, expr, references, tokens)?.expression;
    Ok((array.into(), pretty, diagnostic))
}

fn index_operand(
    program: &mut Program,
    expr: &Expr,
    references: ColumnReferences,
    tokens: &DeclarationTokens<'_>,
    ordinal: usize,
) -> Result<ProjectionExpression, Failure> {
    let inner = without_parentheses(expr).0;
    if let Ok(cell) = Cell::numeric_operand(inner) {
        let (mut value, pretty, diagnostic) =
            cell.into_projection(&mut program.table.type_table, tokens, expr)?;
        let mut before_evaluation = None;
        if let Expr::Cast { expr: source, .. } = inner
            && let Ok(cell) = Cell::parse(source)
            && matches!(cell.kind, TypeKind::Character { .. })
        {
            let ty = value.ty();
            let (child, ..) =
                cell.into_projection(&mut program.table.type_table, tokens, source)?;
            let original = ProjectValue::Call {
                registry: CALCITE,
                key: "SqlStdOperatorTable.CAST",
                arguments: vec![child.into()],
                ty,
                position: ObjectPosition::user(tokens.coordinates(tokens.literal_span(expr)?)?),
            };
            if program.context.options.language.optimization_level >= 2 {
                before_evaluation = Some(original);
            } else {
                value = original;
            }
        }
        return Ok(ProjectionExpression {
            reduced: before_evaluation.is_some(),
            before_evaluation,
            evaluation_failed: false,
            expression: (value, pretty, diagnostic),
        });
    }
    let field = bind_field(program, expr, None, references, tokens, ordinal)?;
    Ok(ProjectionExpression {
        reduced: field.reduced,
        before_evaluation: field.before_evaluation,
        evaluation_failed: field.evaluation_failed,
        expression: (field.value, field.pretty, field.diagnostic),
    })
}

pub(super) fn selected(
    types: &TypeTable,
    array: &TableOperand,
    index: KnownValue,
    ty: TypeId,
) -> Option<ProjectValue> {
    if !array::can_fold_elements(&types.types[ty.0 as usize].kind) {
        return None;
    }
    let offset = match index {
        KnownValue::Null(_) => None,
        KnownValue::Integer { ty, value }
            if array::fold_index(&types.types[ty.0 as usize].kind)
                || matches!(array, TableOperand::Null(_)) =>
        {
            usize::try_from(value).ok().and_then(|n| n.checked_sub(1))
        }
        _ => return None,
    };
    let TableOperand::Computed(array) = array else {
        return matches!(array, TableOperand::Null(_)).then_some(ProjectValue::Null(ty));
    };
    let ProjectValue::Call {
        key: ARRAY_CONSTRUCTOR_KEY,
        arguments,
        ..
    } = array.as_ref()
    else {
        return None;
    };
    Some(match offset.and_then(|i| arguments.get(i)) {
        Some(element) => as_output(element, ty),
        None => ProjectValue::Null(ty),
    })
}

pub(super) fn projection(
    program: &mut Program,
    (array, index): (&Expr, &Expr),
    references: ColumnReferences,
    tokens: &DeclarationTokens<'_>,
    ordinal: usize,
    position: ObjectPosition,
) -> Result<ProjectionExpression, Failure> {
    let (source, pretty, diagnostic) = array_operand(program, array, references, tokens)?;
    let index = index_operand(program, index, references, tokens, ordinal)?;
    let (arg, index_sql, index_diag) = index.expression;
    let types = &mut program.table.type_table;
    let result = array_item_result(types, source.ty(), arg.ty())
        .ok_or_else(|| unsupported("expected an array and integer subscript"))?;
    let decimal = matches!(result.kind, TypeKind::Decimal { .. });
    let fold = program.context.options.language.optimization_level >= 2;
    let fails = matches!(source, TableOperand::Computed(_))
        && array::can_fold_elements(&result.kind)
        && matches!(KnownValue::from_project(&arg),Some(KnownValue::Integer {ty,..}) if !array::fold_index(&types.types[ty.0 as usize].kind));
    let ty = insert_type(types, result);
    let folded = KnownValue::from_project(&arg)
        .filter(|_| fold)
        .and_then(|index| selected(types, &source, index, ty));
    let call = |source, arg: ProjectValue| {
        let item = ProjectValue::Call {
            registry: CALCITE,
            key: ITEM_KEY,
            arguments: vec![source, arg.into()],
            ty,
            position: position.clone(),
        };
        if decimal {
            item.annotate_decimal(position.clone())
        } else {
            item
        }
    };
    let mut before = index.before_evaluation.map(|arg| call(source.clone(), arg));
    let original = call(source, arg);
    let value = if let Some(value) = folded {
        before.get_or_insert(original);
        value
    } else {
        original
    };
    Ok(ProjectionExpression {
        reduced: index.reduced || before.is_some(),
        before_evaluation: before,
        evaluation_failed: index.evaluation_failed || fails,
        expression: (
            value,
            format!("{pretty}[{index_sql}]"),
            format!("{diagnostic}[{index_diag}]"),
        ),
    })
}
