//! Set validation widens signed integer columns one binary SQL operation at a
//! time. The relational optimizer collapses successive widening casts into one.
use super::super::{Projection, column_ordinal, projection_item, resolve_table};
use crate::program::{
    graph::{ProjectValue, insert_type},
    source::DeclarationTokens,
};
use crate::{Failure, Select, SelectItem, SetExpr, Spanned, frel::CALCITE, unsupported};
use feldera_sql_rel_model::{
    TypeId,
    expression_objects::ObjectPosition,
    program::Program,
    types::{IntegerWidth, TypeKind},
};
use sqlparser_064::{ast::WildcardAdditionalOptions, tokenizer::Span};

pub(in crate::program::table) struct ColumnCast {
    source: TypeId,
    span: Span,
    widths: Vec<IntegerWidth>,
}

fn columns(program: &Program, select: &Select) -> Option<Vec<ColumnCast>> {
    let (input, _, fields) = resolve_table(program, select).ok()?;
    let mut output = Vec::new();
    for item in &select.projection {
        // The validator assigns the wildcard's source range to each expanded column.
        if let SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options) = item {
            if options != &WildcardAdditionalOptions::default() {
                return None;
            }
            output.extend(fields.iter().map(|field| ColumnCast {
                source: field.ty,
                span: item.span(),
                widths: Vec::new(),
            }));
        } else {
            let (expr, _) = projection_item(item).ok()?;
            let index = column_ordinal(expr, &fields, &input.qualifier).ok()?;
            output.push(ColumnCast {
                source: fields[index].ty,
                span: expr.span(),
                widths: Vec::new(),
            });
        }
    }
    Some(output)
}

pub(super) fn infer(program: &Program, inputs: &[&SetExpr]) -> Option<Vec<Vec<ColumnCast>>> {
    let mut arms = inputs
        .iter()
        .map(|input| columns(program, input.as_select()?))
        .collect::<Option<Vec<_>>>()?;
    let width = arms.first()?.len();
    if arms.iter().any(|arm| arm.len() != width) {
        return None;
    }
    let signed = |id: TypeId| match program.table.type_table.types[id.0 as usize].kind {
        TypeKind::Integer {
            width,
            signed: true,
        } => Some(width),
        _ => None,
    };
    let mut changed = false;
    for i in 0..width {
        let Some(mut common) = signed(arms[0][i].source) else {
            continue;
        };
        for n in 1..arms.len() {
            let next = signed(arms[n][i].source)?;
            match common.bits().cmp(&next.bits()) {
                std::cmp::Ordering::Less => {
                    for arm in &mut arms[..n] {
                        arm[i].widths.push(next);
                    }
                    common = next;
                    changed = true;
                }
                std::cmp::Ordering::Greater => {
                    arms[n][i].widths.push(common);
                    changed = true;
                }
                std::cmp::Ordering::Equal => {}
            }
        }
    }
    changed.then_some(arms)
}

pub(in crate::program::table) fn apply(
    program: &mut Program,
    fields: &mut [Projection],
    casts: &[ColumnCast],
    tokens: &DeclarationTokens<'_>,
    add_implicit_aliases: bool,
) -> Result<(), Failure> {
    if fields.len() != casts.len() {
        return Err(unsupported("set projection width differs from its input"));
    }
    for (field, cast) in fields.iter_mut().zip(casts) {
        if cast.widths.is_empty() {
            continue;
        }
        let ProjectValue::Column(input) = field.value else {
            return Err(unsupported("set widening requires an input column"));
        };
        if input.ty != cast.source {
            return Err(unsupported("set projection type differs from its input"));
        }
        let types = &mut program.table.type_table;
        let source = types.types[input.ty.0 as usize].clone();
        let position = ObjectPosition::user(tokens.coordinates(cast.span)?);
        let widths = if program.context.options.language.optimization_level < 2 {
            &cast.widths[..]
        } else {
            &cast.widths[cast.widths.len() - 1..]
        };
        let mut value = ProjectValue::Column(input);
        for &width in widths {
            let mut target = source.clone();
            target.kind = TypeKind::Integer {
                width,
                signed: true,
            };
            value = ProjectValue::Call {
                registry: CALCITE,
                key: "SqlStdOperatorTable.CAST",
                ty: insert_type(types, target),
                position: position.clone(),
                arguments: vec![value.into()],
            };
        }
        field.value = value;
        for width in &cast.widths {
            let sql = width.signed_sql_name();
            field.pretty = format!("CAST({} AS {sql})", field.pretty);
            field.diagnostic = format!("CAST({} AS {sql})", field.diagnostic);
        }
        if add_implicit_aliases && field.alias.is_none() {
            field.assign_output_name(field.name.clone());
        }
    }
    Ok(())
}
