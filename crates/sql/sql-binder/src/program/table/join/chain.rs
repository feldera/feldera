//! Bind explicit joins from left to right. Each ON clause sees only the
//! preceding inputs and its own right input, with earlier null extensions.
use super::super::QueryContext;
use super::{
    BoundQuery, DeclarationTokens, Expr, Failure, Input, JoinKind, JoinSource, Program, Select,
    TableColumn, TableFactor, bind_pair, unnest, unsupported,
};
use crate::Spanned;
use sqlparser_064::ast::{Join, JoinConstraint, JoinOperator};

pub(super) struct JoinClause<'a> {
    pub(super) right: &'a TableFactor,
    pub(super) kind: JoinKind,
    pub(super) separator: &'static str,
    pub(super) on: Option<&'a Expr>,
}

impl<'a> JoinClause<'a> {
    fn explicit(join: &'a Join) -> Result<Self, Failure> {
        if join.global {
            return Err(unsupported("global join modifier"));
        }
        let (kind, separator, on) = match &join.join_operator {
            JoinOperator::Join(JoinConstraint::On(e))
            | JoinOperator::Inner(JoinConstraint::On(e)) => {
                (JoinKind::Inner, "\nINNER JOIN ", Some(e))
            }
            JoinOperator::Left(JoinConstraint::On(e))
            | JoinOperator::LeftOuter(JoinConstraint::On(e)) => {
                (JoinKind::Left, "\nLEFT JOIN ", Some(e))
            }
            JoinOperator::Right(JoinConstraint::On(e))
            | JoinOperator::RightOuter(JoinConstraint::On(e)) => {
                (JoinKind::Right, "\nRIGHT JOIN ", Some(e))
            }
            JoinOperator::FullOuter(JoinConstraint::On(e)) => {
                (JoinKind::Full, "\nFULL JOIN ", Some(e))
            }
            JoinOperator::CrossJoin(JoinConstraint::None) => {
                (JoinKind::Inner, "\nCROSS JOIN ", None)
            }
            _ => return Err(unsupported("unsupported join kind or constraint")),
        };
        Ok(Self {
            right: &join.relation,
            kind,
            separator,
            on,
        })
    }
}

pub(in crate::program) fn bind(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens<'_>,
    context: &mut QueryContext,
    depth: usize,
) -> Result<BoundQuery, Failure> {
    crate::check_select_clauses(select, true)?;
    let (first, clauses) = match select.from.as_slice() {
        [input] => (
            &input.relation,
            input
                .joins
                .iter()
                .map(JoinClause::explicit)
                .collect::<Result<Vec<_>, _>>()?,
        ),
        [left, right] if left.joins.is_empty() && right.joins.is_empty() => (
            &left.relation,
            vec![JoinClause {
                right: &right.relation,
                kind: JoinKind::Inner,
                separator: ",\n",
                on: None,
            }],
        ),
        _ => {
            return Err(unsupported(
                "expected an explicit join chain or a binary comma join",
            ));
        }
    };
    let (last, preceding) = clauses
        .split_last()
        .ok_or_else(|| unsupported("expected a join input"))?;
    if !preceding.is_empty() && clauses.iter().any(|clause| clause.kind == JoinKind::Right) {
        return Err(unsupported("normalizing a RIGHT JOIN in a join chain"));
    }
    let eager = matches!(clauses[0].right, TableFactor::Derived { .. });
    let first_relation = program.table.relations;
    let recursive_from = !context.forward_views.is_empty()
        && std::iter::once(first)
            .chain(clauses.iter().map(|clause| clause.right))
            .any(|factor| {
                crate::table_factor_input(factor, false)
                    .is_ok_and(|input| context.forward_views.contains_key(&input.name))
            });
    let mut left = Input::bind(
        program,
        first,
        tokens,
        context,
        depth,
        eager,
        recursive_from,
    )?;
    for clause in preceding {
        let right = bind_right(
            program,
            &left,
            clause,
            tokens,
            context,
            depth,
            recursive_from,
        )?;
        let query = bind_pair(program, None, tokens, context, [&left, &right], clause)?;
        let offset = left.columns.len();
        left.qualifiers.extend(
            right
                .qualifiers
                .into_iter()
                .map(|(name, end)| (name, end + offset)),
        );
        left.columns = query
            .fields
            .into_iter()
            .map(|(name, ty)| TableColumn { name, ty })
            .collect();
        left.row = program.producers.relations[query.relation as usize].row;
        left.source = JoinSource::Relation { id: query.relation };
        left.sql = query.text;
        left.warnings.extend(right.warnings);
        left.warnings.extend(query.warnings);
        left.allocated = first_relation..program.table.relations;
    }
    if crate::program::unnest::is_unnest(last.right) {
        return unnest::bind(program, select, tokens, context, left, last);
    }
    let right = bind_right(program, &left, last, tokens, context, depth, recursive_from)?;
    let mut query = bind_pair(
        program,
        Some(select),
        tokens,
        context,
        [&left, &right],
        last,
    )?;
    query.warnings.extend(left.warnings);
    query.warnings.extend(right.warnings);
    Ok(query)
}

fn bind_right(
    program: &mut Program,
    left: &Input,
    clause: &JoinClause<'_>,
    tokens: &DeclarationTokens<'_>,
    context: &mut QueryContext,
    depth: usize,
    recursive_from: bool,
) -> Result<Input, Failure> {
    let right = Input::bind(
        program,
        clause.right,
        tokens,
        context,
        depth,
        false,
        recursive_from,
    )?;
    let name = &right.qualifiers[0].0;
    if left.qualifiers.iter().any(|(alias, _)| alias == name) {
        return Err(tokens.compilation_error(
            tokens.coordinates(clause.right.span())?,
            format!("Duplicate relation name '{name}' in FROM clause"),
        ));
    }
    Ok(right)
}
