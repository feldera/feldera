//! Resolve column ordinals, qualifiers, and validated types in a SELECT scope.
use super::{
    DeclarationTokens, Expr, Failure, Ident, Program, Projection, TableColumn, TypeId, bind_field,
    column_ordinal, column_projection, filter, render_column, unsupported,
};
use crate::program::{
    graph::{ProjectInput, ProjectValue},
    without_parentheses,
};

#[derive(Clone, Copy)]
pub(super) struct Field<'a> {
    pub(super) column: &'a TableColumn,
    pub(super) qualifier: &'a str,
    pub(super) index: usize,
    pub(super) output: TypeId,
}

pub(super) fn resolve<'a>(
    fields: &'a [Field<'a>],
    expr: &Expr,
    tokens: &DeclarationTokens<'_>,
) -> Result<&'a Field<'a>, Failure> {
    let (qualifier, id) = match without_parentheses(expr).0 {
        Expr::Identifier(id) => (None, id),
        Expr::CompoundIdentifier(ids) => match ids.as_slice() {
            [q, id] => (Some(crate::resolved_name(q)), id),
            _ => return Err(unsupported("expected a column of a join input")),
        },
        _ => return Err(unsupported("expected a join column")),
    };
    let name = crate::resolved_name(id);
    let mut matches = fields.iter().filter(|f| {
        f.column.name.name == name && qualifier.as_deref().is_none_or(|q| f.qualifier == q)
    });
    let field = matches
        .next()
        .ok_or_else(|| unsupported("unknown column in join"))?;
    if matches.next().is_some() {
        return Err(tokens.compilation_error(
            tokens.literal_position(expr)?,
            format!("Column '{}' is ambiguous", name),
        ));
    }
    Ok(field)
}

impl Field<'_> {
    pub(super) fn project(&self, alias: Option<&Ident>) -> Projection {
        let mut projection = column_projection(self.index, self.column, self.qualifier, alias);
        projection.value = ProjectValue::Column(self.input());
        projection
    }

    fn input(&self) -> ProjectInput {
        ProjectInput {
            field: self.index as u32,
            ty: self.output,
        }
    }

    pub(super) fn render(&self) -> (String, String) {
        render_column(self.qualifier, &self.column.name.name)
    }
}

#[derive(Clone, Copy)]
pub(super) enum Scope<'a> {
    Table(&'a [TableColumn], &'a str),
    Join(&'a [Field<'a>], &'a DeclarationTokens<'a>),
    /// Inner columns precede outer columns. An inner name shadows an outer name.
    Correlated(&'a [Field<'a>], usize, &'a DeclarationTokens<'a>),
}

impl<'a> Scope<'a> {
    pub(super) fn len(self) -> usize {
        match self {
            Self::Table(cols, _) => cols.len(),
            Self::Join(fields, _) | Self::Correlated(fields, ..) => fields.len(),
        }
    }

    pub(super) fn field(self, index: usize) -> Field<'a> {
        match self {
            Self::Table(columns, qualifier) => {
                let column = &columns[index];
                Field {
                    column,
                    index,
                    qualifier,
                    output: column.ty,
                }
            }
            Self::Join(fields, _) | Self::Correlated(fields, ..) => fields[index],
        }
    }

    /// SQL uses each table's original column names. The physical join row
    /// disambiguates names across both inputs when naming argument fields.
    pub(super) fn input_names(self) -> Vec<String> {
        let mut names = crate::program::OutputNames::default();
        (0..self.len())
            .map(|index| {
                let name = &self.field(index).column.name.name;
                names.disambiguate(name).unwrap_or_else(|| name.clone())
            })
            .collect()
    }

    pub(super) fn lookup(self, expr: &Expr) -> Result<Field<'a>, Failure> {
        match self {
            Self::Table(columns, qualifier) => {
                Ok(self.field(column_ordinal(expr, columns, qualifier)?))
            }
            Self::Join(fields, tokens) => Ok(*resolve(fields, expr, tokens)?),
            Self::Correlated(fields, width, tokens) => {
                let reference = super::ColumnRef::parse(expr)?;
                let (inner, outer) = fields.split_at(width);
                let local = match reference.qualifier {
                    Some(q) => inner.iter().any(|f| f.qualifier == crate::resolved_name(q)),
                    None => inner
                        .iter()
                        .any(|f| f.column.name.name == crate::resolved_name(reference.column)),
                };
                Ok(*resolve(if local { inner } else { outer }, expr, tokens)?)
            }
        }
    }

    pub(super) fn table(self) -> Result<(&'a [TableColumn], &'a str), Failure> {
        match self {
            Self::Table(columns, qualifier) => Ok((columns, qualifier)),
            Self::Join(..) | Self::Correlated(..) => {
                Err(unsupported("expected a single relation scope"))
            }
        }
    }

    pub(super) fn ordinal(self, expr: &Expr) -> Result<usize, Failure> {
        Ok(self.lookup(expr)?.index)
    }

    pub(super) fn project(
        self,
        program: &mut Program,
        expr: &Expr,
        alias: Option<&Ident>,
        tokens: &DeclarationTokens<'_>,
        ordinal: usize,
    ) -> Result<Projection, Failure> {
        if let Self::Join(fields, _) = self
            && matches!(
                without_parentheses(expr).0,
                Expr::Identifier(_) | Expr::CompoundIdentifier(_)
            )
            && !super::closed::is_scalar_keyword(without_parentheses(expr).0)
        {
            return Ok(resolve(fields, expr, tokens)?.project(alias));
        }
        bind_field(
            program,
            expr,
            alias,
            super::ColumnReferences::from_scope(self),
            tokens,
            ordinal,
        )
    }

    pub(super) fn predicate(
        self,
        program: &mut Program,
        expr: &Expr,
        tokens: &DeclarationTokens<'_>,
    ) -> Result<filter::Predicate, Failure> {
        filter::bind_columns(
            program,
            expr,
            filter::QuerySpelling::Validated,
            tokens,
            |expr| {
                let field = self.field(self.ordinal(expr)?);
                let (pretty, diagnostic) =
                    super::ColumnRef::parse(expr)?.render(field.qualifier, &field.column.name.name);
                Ok((field.input(), pretty, diagnostic))
            },
        )
    }
}
