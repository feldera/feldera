//! Bind an OR of equalities on a VARCHAR column to Calcite's ordered point set.

use super::{
    BinaryOperator, DeclarationTokens, Expr, Failure, Predicate, ProjectInput, ProjectValue,
    QueryText, TableOperand, Value, boolean, insert_type, render_terms, unsupported,
};
use crate::{frel::CALCITE, program::without_parentheses};
use feldera_sql_rel_model::{
    TypeTable,
    expression_objects::ObjectPosition,
    literals::{Literal, LiteralValue},
    relation_metadata::Coordinates,
    search::{SearchBound, SearchRange},
    source::Origin,
    types::{CharacterMetadata, Precision, TypeKind},
};

pub(super) fn bind(
    types: &mut TypeTable,
    expr: &Expr,
    tokens: &DeclarationTokens<'_>,
    resolve_column: impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
) -> Result<Predicate, Failure> {
    let mut values = std::collections::BTreeSet::new();
    let mut field: Option<ProjectInput> = None;
    let mut position: Option<Coordinates> = None;
    let sql = render_terms(expr, &BinaryOperator::Or, 0, &mut |term| {
        let (term, parens) = without_parentheses(term);
        let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = term
        else {
            return Err(unsupported(
                "expected equality in a set of character values",
            ));
        };
        let literal = |expr: &Expr| match without_parentheses(expr).0 {
            Expr::Value(lit) if let Value::SingleQuotedString(text) = &lit.value => {
                Some(text.clone())
            }
            _ => None,
        };
        let (column, text, reversed) = if let Some(text) = literal(right) {
            (left, text, false)
        } else if let Some(text) = literal(left) {
            (right, text, true)
        } else {
            return Err(unsupported("expected a character literal in OR"));
        };
        let (input, pretty, diagnostic) = resolve_column(column)?;
        if field.is_some_and(|f| f.field != input.field) {
            return Err(unsupported("OR reads more than one column"));
        }
        field = Some(input);
        if text.chars().any(|c| c.len_utf16() == 2) {
            return Err(unsupported(
                "supplementary character comparison requires a runtime string constructor",
            ));
        }
        let quoted = format!("'{}'", text.replace('\'', "''"));
        // Required comparisons are deduplicated before Calcite computes
        // the source range. Nullable comparisons retain the full range.
        if values.insert(text) || types.types[input.ty.0 as usize].nullable {
            let span = tokens.arithmetic_position(left, right, parens)?;
            if let Some(position) = &mut position {
                position.cover(&span);
            } else {
                position = Some(span);
            }
        }
        let render = |column| {
            if reversed {
                format!("{quoted} = {column}")
            } else {
                format!("{column} = {quoted}")
            }
        };
        Ok(QueryText {
            pretty: render(pretty),
            diagnostic: format!("({})", render(diagnostic)),
        })
    })?;
    let field = field.expect("a disjunction has at least one term");
    let ty = types.types[field.ty.0 as usize].clone();
    if !matches!(&ty.kind, TypeKind::Character { fixed:false, length:Precision::Unspecified, metadata }
          if *metadata == CharacterMetadata::implicit())
    {
        return Err(unsupported("character point set requires a VARCHAR column"));
    }
    if values.len() < 2 {
        return Err(unsupported(
            "singleton character point set requires equality simplification",
        ));
    }
    let bool_ty = insert_type(types, boolean(ty.nullable));
    let literal_ty = insert_type(
        types,
        feldera_sql_rel_model::types::SqlType {
            nullable: false,
            ..ty
        },
    );
    let ranges = values
        .into_iter()
        .map(|value| {
            let bound = SearchBound::Bounded {
                closed: true,
                literal: Literal {
                    ty: literal_ty,
                    origin: Origin::Absent {},
                    value: LiteralValue::Character { value },
                },
            };
            SearchRange {
                lower: bound.clone(),
                upper: bound,
            }
        })
        .collect();
    Ok(Predicate::Expression {
        value: ProjectValue::Call {
            registry: CALCITE,
            key: "SqlStdOperatorTable.SEARCH",
            ty: bool_ty,
            position: ObjectPosition::Present {
                position: position.expect("first comparison"),
                internal: None,
            },
            arguments: vec![
                TableOperand::Column(field),
                TableOperand::SearchRanges {
                    null_as: feldera_sql_rel_model::search::UnknownAs::Unknown,
                    ty: literal_ty,
                    ranges,
                },
            ],
        },
        pretty: sql.pretty,
        diagnostic: sql.diagnostic,
    })
}
