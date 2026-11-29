//! Bind character columns and literal patterns in projections and filters.

use super::PatternSyntax;
use crate::{
    Expr, Failure,
    frel::CALCITE,
    program::{
        QueryText,
        graph::{ProjectInput, ProjectValue, TableOperand, insert_type},
        literal::Cell,
        source::DeclarationTokens,
        without_parentheses,
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    source::Origin,
    types::{Precision, SqlType, TypeKind},
};

#[derive(Clone, Copy, PartialEq)]
pub(in crate::program) enum PatternUse {
    Projection,
    Filter,
}

impl PatternSyntax<'_> {
    pub(in crate::program) fn over_table(
        &self,
        types: &mut TypeTable,
        tokens: &DeclarationTokens<'_>,
        enclosing: usize,
        reduce: bool,
        usage: PatternUse,
        column: impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
    ) -> Result<(ProjectValue, QueryText), Failure> {
        let position = self.position(tokens, enclosing)?;
        let mut args: Vec<ProjectValue> = Vec::new();
        let mut spellings = Vec::new();
        for expr in self.arguments() {
            let inner = without_parentheses(expr).0;
            let (value, pretty, diagnostic) =
                if matches!(inner, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                    let (input, pretty, diagnostic) = column(inner)?;
                    (ProjectValue::Column(input), pretty, diagnostic)
                } else {
                    let mut cell = Cell::parse(inner)?;
                    if let Some(input) = args.first()
                        && matches!(cell.kind, TypeKind::Null {})
                    {
                        cell.kind = types.types[input.ty().0 as usize].kind.clone();
                    }
                    cell.into_projection(types, tokens, expr)?
                };
            if !matches!(
                types.types[value.ty().0 as usize].kind,
                TypeKind::Character { .. } | TypeKind::Null {}
            ) {
                return Err(unsupported("LIKE requires character operands"));
            }
            spellings.push((pretty, diagnostic));
            args.push(value);
        }
        if !args
            .iter()
            .any(|arg| matches!(arg, ProjectValue::Column(_)))
        {
            return Err(unsupported(
                "expected a column in a table pattern predicate",
            ));
        }
        let mut charsets = args
            .iter()
            .filter_map(|arg| types.types[arg.ty().0 as usize].kind.charset());
        if let Some(first) = charsets.next()
            && charsets.any(|next| first != next)
        {
            let values = spellings
                .iter()
                .map(|(_, diagnostic)| diagnostic.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            return Err(tokens.compilation_error(
                position,
                format!("Operands {values} not comparable to each other"),
            ));
        }
        let [text, pattern, escape @ ..] = spellings.as_slice() else {
            unreachable!("LIKE has two or three operands")
        };
        let pretty = self.render(&text.0, &pattern.0, escape.first().map(|e| e.0.as_str()));
        let diagnostic = self.render(&text.1, &pattern.1, escape.first().map(|e| e.1.as_str()));
        let value = self.predicate(types, args, ObjectPosition::user(position), reduce, usage);
        Ok((
            value,
            QueryText {
                pretty,
                diagnostic: format!("({diagnostic})"),
            },
        ))
    }

    fn predicate(
        &self,
        types: &mut TypeTable,
        mut args: Vec<ProjectValue>,
        position: ObjectPosition,
        reduce: bool,
        usage: PatternUse,
    ) -> ProjectValue {
        let nullable = args
            .iter()
            .any(|arg| types.types[arg.ty().0 as usize].nullable);
        let result = boolean(types, nullable);
        if reduce {
            if args.iter().any(|arg| matches!(arg, ProjectValue::Null(_))) {
                return ProjectValue::Null(result);
            }
            if character(&args[1]).is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b == b'%')) {
                return self.all_percent(types, args.remove(0), result, &position, usage);
            }
            let escape = match args.get(2) {
                None => Some('\\'),
                Some(value) => character(value)
                    .filter(|s| s.encode_utf16().count() == 1)
                    .and_then(|s| s.chars().next()),
            };
            if let Some(escape) = escape {
                normalize_literal(types, &mut args[1], escape);
            }
        }
        let value = call(
            self.key(),
            args.into_iter().map(Into::into).collect(),
            result,
            &position,
        );
        if self.negated {
            call(
                "SqlStdOperatorTable.NOT",
                vec![value.into()],
                result,
                &position,
            )
        } else {
            value
        }
    }

    /// Calcite rewrites an all-percent pattern as a self-comparison of the text.
    fn all_percent(
        &self,
        types: &mut TypeTable,
        text: ProjectValue,
        result: TypeId,
        position: &ObjectPosition,
        usage: PatternUse,
    ) -> ProjectValue {
        let required = boolean(types, false);
        if !types.types[text.ty().0 as usize].nullable
            || (self.negated && usage == PatternUse::Filter)
        {
            let value = ProjectValue::Literal {
                ty: required,
                value: LiteralValue::Boolean {
                    value: !self.negated,
                },
            };
            if result != required && usage == PatternUse::Projection {
                return call(
                    "SqlStdOperatorTable.CAST",
                    vec![value.into()],
                    result,
                    &ObjectPosition::Absent {},
                );
            }
            return value;
        }
        let (test, combine) = if self.negated {
            ("SqlStdOperatorTable.IS_NULL", "SqlStdOperatorTable.AND")
        } else {
            ("SqlStdOperatorTable.IS_NOT_NULL", "SqlStdOperatorTable.OR")
        };
        let test = call(test, vec![text.into()], required, position);
        if usage == PatternUse::Filter {
            test
        } else {
            call(
                combine,
                vec![TableOperand::Null(result), test.into()],
                result,
                position,
            )
        }
    }
}

fn call(
    key: &'static str,
    arguments: Vec<TableOperand>,
    ty: TypeId,
    position: &ObjectPosition,
) -> ProjectValue {
    ProjectValue::Call {
        registry: CALCITE,
        key,
        arguments,
        ty,
        position: position.clone(),
    }
}

fn boolean(types: &mut TypeTable, nullable: bool) -> TypeId {
    insert_type(
        types,
        SqlType {
            nullable,
            kind: TypeKind::Boolean {},
            origin: Origin::Absent {},
        },
    )
}

fn character(value: &ProjectValue) -> Option<&str> {
    match value {
        ProjectValue::Literal {
            value: LiteralValue::Character { value },
            ..
        } => Some(value),
        _ => None,
    }
}

fn normalize_literal(types: &mut TypeTable, pattern: &mut ProjectValue, escape: char) {
    let ProjectValue::Literal {
        value: LiteralValue::Character { value },
        ty,
    } = pattern
    else {
        return;
    };
    if !value.contains('%') {
        return;
    }

    // In a run of unescaped wildcards, keep each '_' and move a single '%' to the end.
    let mut chars = value.chars();
    let mut normalized = String::with_capacity(value.len());
    let mut percent = false;
    while let Some(c) = chars.next() {
        if c != escape && c == '%' {
            percent = true;
        } else if c != escape && c == '_' {
            normalized.push('_');
        } else {
            if percent {
                normalized.push('%');
                percent = false;
            }
            normalized.push(c);
            if c == escape
                && let Some(literal) = chars.next()
            {
                normalized.push(literal);
            }
        }
    }
    if percent {
        normalized.push('%');
    }
    if normalized != *value {
        let mut new_type = types.types[ty.0 as usize].clone();
        if let TypeKind::Character {
            fixed: true,
            length,
            ..
        } = &mut new_type.kind
        {
            *length = Precision::Specified(normalized.encode_utf16().count() as u32);
        }
        *ty = insert_type(types, new_type);
        *value = normalized;
    }
}
