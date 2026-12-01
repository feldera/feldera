//! Render the supported constant statements and recover their source positions.

use super::super::{BinaryOperator, CastKind, Expr, Failure, Value, parse_failure, unsupported};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition, operators::CollectionLength, relation_metadata::Coordinates,
};
use sqlparser_064::{
    keywords::Keyword,
    tokenizer::{Span, Token, TokenWithSpan},
};

/// The quoted-array parser already counted UTF-16 code units in its own input.
fn decoded_array_coordinates(span: Span) -> Result<Coordinates, Failure> {
    let range = feldera_sql_source::SourceRange::from_utf16_span(
        (span.start.line, span.start.column),
        (span.end.line, span.end.column),
    )
    .ok_or_else(|| unsupported("invalid source position in quoted array"))?;
    Ok(Coordinates {
        line: range.start_line_number as u32,
        column: range.start_column as u32,
        end_line: range.end_line_number as u32,
        end_column: range.end_column as u32,
        quoted: false,
    })
}

pub(super) struct SqlDisplay {
    pub(super) pretty: String,
    pub(super) diagnostic: String,
    precedence: u8,
}

impl SqlDisplay {
    pub(super) fn collection_length(
        function: CollectionLength,
        pretty: &str,
        diagnostic: &str,
    ) -> Self {
        let name = function.name;
        let call = format!("{name}({diagnostic})");
        Self {
            pretty: format!("{name}({pretty})"),
            diagnostic: if function == CollectionLength::CARDINALITY {
                call
            } else {
                format!("({call})")
            },
            precedence: u8::MAX,
        }
    }

    pub(super) fn binary(left: Self, op: &BinaryOperator, right: Self) -> Result<Self, Failure> {
        let precedence = match op {
            BinaryOperator::Plus | BinaryOperator::Minus => 1,
            BinaryOperator::Multiply | BinaryOperator::Divide => 2,
            _ => return Err(unsupported("operator outside the constant program slice")),
        };
        let diagnostic = format!("({} {op} {})", left.diagnostic, right.diagnostic);
        let operand = |display: SqlDisplay, minimum| {
            if display.precedence < minimum {
                format!("({})", display.pretty)
            } else {
                display.pretty
            }
        };
        let pretty = format!(
            "{} {op} {}",
            operand(left, precedence),
            operand(right, precedence + 1)
        );
        Ok(SqlDisplay {
            pretty,
            diagnostic,
            precedence,
        })
    }

    pub(super) fn literal(text: &super::literal::CellText) -> Self {
        Self {
            pretty: text.render(true).into_owned(),
            diagnostic: text.render(false).into_owned(),
            precedence: u8::MAX,
        }
    }

    pub(super) fn scalar(pretty: String, diagnostic: String) -> Self {
        Self {
            pretty,
            diagnostic,
            precedence: u8::MAX,
        }
    }

    pub(super) fn atom(text: String) -> Self {
        Self {
            diagnostic: text.clone(),
            pretty: text,
            precedence: u8::MAX,
        }
    }
}

pub(super) fn display_constant(expression: &Expr) -> Result<SqlDisplay, Failure> {
    match expression {
        Expr::Value(value) => match &value.value {
            Value::Boolean(value) => Ok(SqlDisplay::atom(
                if *value { "TRUE" } else { "FALSE" }.into(),
            )),
            Value::Null => Ok(SqlDisplay::atom("NULL".into())),
            _ => display_integer(&value.value).map(SqlDisplay::atom),
        },
        Expr::UnaryOp { .. } if let Some(value) = crate::signed_integer(expression) => {
            Ok(SqlDisplay::atom(value.to_string()))
        }
        Expr::Nested(expression) => display_constant(expression),
        Expr::BinaryOp { left, op, right } => {
            SqlDisplay::binary(display_constant(left)?, op, display_constant(right)?)
        }
        Expr::Cast {
            kind: CastKind::Cast,
            expr,
            data_type,
            format: None,
        } => {
            let operand = display_constant(expr)?;
            let ty = super::super::checked_type(data_type, false)?;
            let name = match ty.kind {
                super::super::Kind::Integer { bits: 8 } => "TINYINT",
                super::super::Kind::Integer { bits: 16 } => "SMALLINT",
                super::super::Kind::Integer { bits: 32 } => "INTEGER",
                super::super::Kind::Integer { bits: 64 } => "BIGINT",
                super::super::Kind::Boolean => "BOOLEAN",
                _ => return Err(unsupported("cast type outside the constant program slice")),
            };
            Ok(SqlDisplay::atom(format!(
                "CAST({} AS {name})",
                operand.pretty
            )))
        }
        Expr::Function(function) => {
            let (name, operands) = super::super::scalar_args(function)?;
            let [Expr::Value(value)] = operands.as_slice() else {
                return Err(unsupported(
                    "expected one constant numeric function argument",
                ));
            };
            if !name.eq_ignore_ascii_case("TAN") {
                return Err(unsupported(
                    "constant function is outside the program slice",
                ));
            }
            Ok(SqlDisplay::atom(format!(
                "TAN({})",
                display_integer(&value.value)?
            )))
        }
        _ => Err(unsupported(
            "constant expression is outside the program slice",
        )),
    }
}

fn display_integer(value: &Value) -> Result<String, Failure> {
    let Value::Number(value, _) = value else {
        return Err(unsupported("expected an integer literal"));
    };
    value
        .parse::<i64>()
        .map(|value| value.to_string())
        .map_err(|_| unsupported("expected an exact integer literal"))
}

fn significant_tokens(sql: &str) -> Result<Vec<TokenWithSpan>, Failure> {
    let tokens = feldera_sql_parser::source_tokens(sql).map_err(parse_failure)?;
    Ok(tokens
        .into_iter()
        .filter(|token| {
            !matches!(
                token.token,
                Token::Whitespace(_) | Token::SemiColon | Token::EOF
            )
        })
        .collect())
}

pub(super) struct ColumnRanges {
    pub declaration: Coordinates,
    pub ty: Coordinates,
    pub default: Option<Coordinates>,
}

struct Parenthesis {
    open: usize,
    close: Option<usize>,
}

fn parentheses(tokens: &[TokenWithSpan]) -> Vec<Parenthesis> {
    let mut pairs = Vec::new();
    let mut stack = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        match token.token {
            Token::LParen => {
                stack.push(pairs.len());
                pairs.push(Parenthesis {
                    open: index,
                    close: None,
                });
            }
            Token::RParen => {
                if let Some(pair) = stack.pop() {
                    pairs[pair].close = Some(index);
                }
            }
            _ => {}
        }
    }
    pairs
}

pub(super) struct DeclarationTokens<'a> {
    pub(super) sql: &'a str,
    pub(super) source: &'a crate::IndexedSource<'a>,
    tokens: Vec<TokenWithSpan>,
    parentheses: std::cell::OnceCell<Vec<Parenthesis>>,
}

impl<'a> DeclarationTokens<'a> {
    pub(super) fn has_ill_formed_string(&self) -> bool {
        self.tokens
            .iter()
            .any(|t| matches!(t.token, Token::IllFormedStringLiteral(_)))
    }

    pub(super) fn single(
        sql: &'a str,
        source: &'a crate::IndexedSource<'a>,
    ) -> Result<Self, Failure> {
        Ok(Self {
            sql,
            source,
            tokens: significant_tokens(sql)?,
            parentheses: Default::default(),
        })
    }

    pub(super) fn split(
        sql: &'a str,
        source: &'a crate::IndexedSource<'a>,
        starts: &[crate::Location],
    ) -> Result<Vec<Self>, Failure> {
        let mut declarations = Vec::new();
        let mut starts = starts.iter().copied().peekable();
        for token in significant_tokens(sql)? {
            if starts.next_if_eq(&token.span.start).is_some() {
                declarations.push(Self {
                    sql,
                    source,
                    tokens: Vec::new(),
                    parentheses: Default::default(),
                });
            }
            declarations
                .last_mut()
                .ok_or_else(|| unsupported("missing statement start"))?
                .tokens
                .push(token);
        }
        Ok(declarations)
    }

    /// Parser columns count characters. The Java compiler publishes inclusive
    /// UTF-16 positions for statements, table metadata, and expression sites.
    pub(super) fn coordinates(&self, span: Span) -> Result<Coordinates, Failure> {
        let range = feldera_sql_source::SourceRange::from_character_span(
            &self.source.positions,
            (span.start.line, span.start.column),
            (span.end.line, span.end.column),
        )
        .ok_or_else(|| unsupported("invalid SQL source range"))?;
        Ok(Coordinates {
            line: range.start_line_number as u32,
            column: range.start_column as u32,
            end_line: range.end_line_number as u32,
            end_column: range.end_column as u32,
            quoted: false,
        })
    }

    pub(super) fn compilation_error(&self, position: Coordinates, message: String) -> Failure {
        self.located_error(position, "Compilation error", message)
    }

    pub(super) fn located_error(
        &self,
        position: Coordinates,
        class: &str,
        message: String,
    ) -> Failure {
        let range = feldera_sql_source::SourceRange {
            start_line_number: position.line as i32,
            start_column: position.column as i32,
            end_line_number: position.end_line as i32,
            end_column: position.end_column as i32,
        };
        let diagnostic = match crate::CompilerDiagnostic::at(
            range,
            self.source.positions.lines(),
            false,
            class,
            &message,
        ) {
            Ok(diagnostic) => diagnostic,
            Err(error) => return unsupported(error),
        };
        Failure {
            category: "type_error",
            compiler_diagnostic: Some(Box::new(diagnostic)),
            ..unsupported(message)
        }
    }

    pub(super) fn relation_position(
        &self,
        relation: &crate::TableFactor,
    ) -> Result<Coordinates, Failure> {
        use sqlparser_064::ast::Spanned;
        let mut span = relation.span();
        let crate::TableFactor::Derived {
            subquery, alias, ..
        } = relation
        else {
            return self.coordinates(span);
        };
        // sqlparser starts a VALUES span at its first row. Calcite includes
        // the constructor keyword in the alias position.
        if subquery.with.is_none() && matches!(*subquery.body, crate::SetExpr::Values(_)) {
            let first = self
                .tokens
                .partition_point(|token| token.span.start < span.start);
            let mut before_row = self.tokens[..first].iter().rev();
            let keyword = before_row.next().and_then(|token| match &token.token {
                Token::Word(word) if word.keyword == Keyword::ROW => before_row.next(),
                _ => Some(token),
            });
            if let Some(token) = keyword
                && matches!(&token.token, Token::Word(word) if word.keyword == Keyword::VALUES)
            {
                span.start = token.span.start;
            }
        }
        if alias
            .as_ref()
            .is_some_and(|alias| !alias.columns.is_empty())
        {
            let next = self.tokens.partition_point(|t| t.span.start < span.end);
            let close = self
                .tokens
                .get(next)
                .filter(|t| t.token == Token::RParen)
                .ok_or_else(|| unsupported("missing end of subquery column list"))?;
            span.end = close.span.end;
        } else if alias.is_none() {
            // The generated alias covers the query inside the FROM parentheses.
            // Calcite positions a WITH at its declaration list.
            let first = self.tokens.partition_point(|t| t.span.start < span.start);
            let end = if subquery.with.is_some() {
                self.tokens
                    .partition_point(|t| t.span.start < subquery.body.span().start)
            } else {
                let mut depth = 0;
                first
                    + self.tokens[first..]
                        .iter()
                        .position(|t| match t.token {
                            Token::LParen => {
                                depth += 1;
                                false
                            }
                            Token::RParen if depth == 0 => true,
                            Token::RParen => {
                                depth -= 1;
                                false
                            }
                            _ => false,
                        })
                        .ok_or_else(|| unsupported("missing closing parenthesis of subquery"))?
            };
            span.end = self
                .tokens
                .get(first..end)
                .and_then(|s| s.last())
                .ok_or_else(|| unsupported("empty derived query"))?
                .span
                .end;
        }
        self.coordinates(span)
    }

    pub(super) fn distinct_position(&self, select: Span) -> Result<Coordinates, Failure> {
        let next = self.tokens.partition_point(|t| t.span.start < select.end);
        let token = self
            .tokens
            .get(next)
            .filter(|t| matches!(&t.token, Token::Word(w) if w.keyword == Keyword::DISTINCT))
            .ok_or_else(|| unsupported("missing DISTINCT modifier"))?;
        self.coordinates(token.span)
    }

    /// Calcite includes explicit parentheses in a literal's parser position.
    pub(super) fn literal_position(&self, expr: &Expr) -> Result<Coordinates, Failure> {
        use sqlparser_064::ast::Spanned;
        let (inner, enclosing) = super::without_parentheses(expr);
        self.coordinates(self.parenthesized_span(inner.span(), enclosing)?)
    }

    /// Calcite attributes an implicit cast to its operand.
    pub(super) fn implicit_cast_position(&self, expr: &Expr) -> Result<ObjectPosition, Failure> {
        let span = self.literal_span(expr)?;
        Ok(ObjectPosition::Present {
            position: self.coordinates(span)?,
            internal: None,
        })
    }

    pub(super) fn literal_span(&self, expr: &Expr) -> Result<Span, Failure> {
        use sqlparser_064::ast::Spanned;
        let (inner, enclosing) = super::without_parentheses(expr);
        if let Expr::Interval(interval) = inner {
            return self.parenthesized_span(self.interval_span(interval)?, enclosing);
        }
        if let Expr::TypedString(literal) = inner
            && !literal.uses_odbc_syntax
            && matches!(
                literal.data_type,
                crate::DataType::Date
                    | crate::DataType::Time(..)
                    | crate::DataType::Timestamp(..)
                    | crate::DataType::Uuid
            )
        {
            let value = literal.value.span;
            let keyword = self.prefix_keyword(
                value,
                &[
                    Keyword::DATE,
                    Keyword::TIME,
                    Keyword::TIMESTAMP,
                    Keyword::UUID,
                ],
            )?;
            return self.parenthesized_span(keyword.union(&value), enclosing);
        }
        if let Some((test, operand)) = super::null_test::NullTest::parse(inner) {
            return self.postfix_predicate_span(operand, test.suffix(), enclosing);
        }
        if let Expr::Floor { expr, .. } | Expr::Ceil { expr, .. } = inner {
            let keyword = self.prefix_keyword(
                self.literal_span(expr)?,
                &[Keyword::FLOOR, Keyword::CEIL, Keyword::CEILING],
            )?;
            return self.call_span(keyword, enclosing);
        }
        if let Expr::Extract { expr, .. } = inner {
            let keyword = self.prefix_keyword(self.literal_span(expr)?, &[Keyword::EXTRACT])?;
            return self.call_span(keyword, enclosing);
        }
        if let Expr::Substring {
            expr, shorthand, ..
        } = inner
        {
            let keyword = self.prefix_keyword(
                self.literal_span(expr)?,
                &[if *shorthand {
                    Keyword::SUBSTR
                } else {
                    Keyword::SUBSTRING
                }],
            )?;
            return self.call_span(keyword, enclosing);
        }
        if let Expr::BinaryOp { .. } = inner {
            let (span, _) = self.infix_operand(inner, 0)?;
            return self.parenthesized_span(span, enclosing);
        }
        if let Expr::Array(array) = inner {
            return match &array.quoted_spans {
                Some(spans) => self.parenthesized_span(spans.source, enclosing),
                None => self.array_span(array, enclosing),
            };
        }
        if let Some((array, index)) = super::array::subscript(inner) {
            let left = self.literal_span(array)?;
            let (index, _) = self.infix_operand(index, 0)?;
            let next = self.tokens.partition_point(|t| t.span.start < index.end);
            let close = self
                .tokens
                .get(next)
                .filter(|t| t.token == Token::RBracket)
                .ok_or_else(|| unsupported("missing closing array subscript bracket"))?;
            return self.parenthesized_span(left.union(&close.span), enclosing);
        }
        if let Expr::Function(call) = inner
            && matches!(call.args, sqlparser_064::ast::FunctionArguments::List(_))
        {
            if call.filter.is_some() {
                let args = self.call_span(call.name.span(), 0)?;
                let next = self.tokens.partition_point(|t| t.span.start < args.end);
                let filter = self.tokens.get(next).filter(
                    |t| matches!(&t.token, Token::Word(word) if word.keyword == Keyword::FILTER),
                ).ok_or_else(|| unsupported("missing aggregate FILTER clause"))?;
                let clause = self.call_span(filter.span, 0)?;
                return self.parenthesized_span(args.union(&clause), enclosing);
            }
            return self.call_span(call.name.span(), enclosing);
        }
        if let Expr::Cast {
            kind: kind @ (CastKind::Cast | CastKind::SafeCast | CastKind::DoubleColon),
            expr,
            ..
        } = inner
        {
            if *kind == CastKind::DoubleColon {
                return self.parenthesized_span(self.postfix_cast_span(expr)?, enclosing);
            }
            let keyword = self.prefix_keyword(
                self.literal_span(expr)?,
                &[Keyword::CAST, Keyword::SAFE_CAST],
            )?;
            return self.call_span(keyword, enclosing);
        }
        let span = match inner {
            Expr::UnaryOp {
                op:
                    sqlparser_064::ast::UnaryOperator::Plus
                    | sqlparser_064::ast::UnaryOperator::Minus
                    | sqlparser_064::ast::UnaryOperator::Not,
                expr,
            } => self.include_preceding(self.literal_span(expr)?),
            _ => inner.span(),
        };
        self.parenthesized_span(span, enclosing)
    }

    pub(super) fn parenthesized_span(&self, span: Span, enclosing: usize) -> Result<Span, Failure> {
        if enclosing == 0 {
            return Ok(span);
        }
        let first = self.tokens.partition_point(|t| t.span.start < span.start);
        let last = self.tokens.partition_point(|t| t.span.start < span.end);
        let left = first
            .checked_sub(enclosing)
            .and_then(|i| self.tokens.get(i..first));
        let right = self.tokens.get(last..last + enclosing);
        match (left, right) {
            (Some(left), Some(right))
                if left.iter().all(|t| t.token == Token::LParen)
                    && right.iter().all(|t| t.token == Token::RParen) =>
            {
                Ok(left[0].span.union(&right[enclosing - 1].span))
            }
            _ => Err(unsupported("missing parentheses around expression")),
        }
    }

    pub(super) fn infix_literal_position(
        &self,
        left: &Expr,
        right: &Expr,
        enclosing: usize,
    ) -> Result<Coordinates, Failure> {
        let operands = self.literal_span(left)?.union(&self.literal_span(right)?);
        self.coordinates(self.parenthesized_span(operands, enclosing)?)
    }

    /// Recover infix operands from tokens. sqlparser's expression span can
    /// omit a postfix cast target, even inside a signed or compound operand.
    fn infix_operand(&self, expr: &Expr, depth: usize) -> Result<(Span, bool), Failure> {
        if depth >= feldera_sql_rel_model::ValidationLimits::default().depth {
            return Err(unsupported("infix operand exceeds expression depth limit"));
        }
        let (inner, parens) = super::without_parentheses(expr);
        let (span, bare_postfix) = match inner {
            Expr::Cast {
                kind: CastKind::DoubleColon,
                expr,
                ..
            } => (self.postfix_cast_span(expr)?, true),
            Expr::UnaryOp {
                op:
                    sqlparser_064::ast::UnaryOperator::Plus | sqlparser_064::ast::UnaryOperator::Minus,
                expr,
            } => {
                let (operand, bare) = self.infix_operand(expr, depth + 1)?;
                (self.literal_span(inner)?.union(&operand), bare)
            }
            Expr::BinaryOp { left, right, .. } => {
                let (lhs, left_cast) = self.infix_operand(left, depth + 1)?;
                let (rhs, right_cast) = self.infix_operand(right, depth + 1)?;
                (lhs.union(&rhs), left_cast || right_cast)
            }
            _ => (self.literal_span(inner)?, false),
        };
        Ok((
            self.parenthesized_span(span, parens)?,
            bare_postfix && parens == 0,
        ))
    }

    /// LIKE starts a new expression list for its pattern and escape. Only
    /// a bare postfix cast in the text operand can reach before the predicate.
    pub(super) fn pattern_position(
        &self,
        text: &Expr,
        last: &Expr,
        enclosing: usize,
    ) -> Result<Coordinates, Failure> {
        let (start, postfix) = self.infix_operand(text, 0)?;
        let (end, _) = self.infix_operand(last, 0)?;
        let span = self.parenthesized_span(start.union(&end), enclosing)?;
        self.coordinates(if enclosing == 0 && postfix {
            self.include_preceding(span)
        } else {
            span
        })
    }

    /// Calcite parses an unparenthesized chain in one expression list. A
    /// postfix cast in a later comparison inherits the start of that list.
    pub(super) fn infix_chain_position(
        &self,
        first: &Expr,
        term: &Expr,
    ) -> Result<Option<Coordinates>, Failure> {
        let (span, extends_to_start) = self.infix_operand(term, 0)?;
        if !extends_to_start {
            return Ok(None);
        }
        let (start, _) = self.infix_operand(first, 0)?;
        self.coordinates(self.include_preceding(start.union(&span)))
            .map(Some)
    }

    /// A bare postfix cast extends Calcite's infix range to the
    /// preceding token. Parentheses around the cast or call delimit it.
    pub(super) fn arithmetic_position(
        &self,
        left: &Expr,
        right: &Expr,
        enclosing: usize,
    ) -> Result<Coordinates, Failure> {
        let (lhs, left_postfix) = self.infix_operand(left, 0)?;
        let (rhs, right_postfix) = self.infix_operand(right, 0)?;
        let span = self.parenthesized_span(lhs.union(&rhs), enclosing)?;
        self.coordinates(if enclosing == 0 && (left_postfix || right_postfix) {
            self.include_preceding(span)
        } else {
            span
        })
    }

    /// Recover ordinary array brackets from the SQL. Quoted arrays carry
    /// positions from Calcite's separate input stream for the literal.
    pub(super) fn scalar_array_position(
        &self,
        expr: &Expr,
        enclosing: usize,
    ) -> Result<Coordinates, Failure> {
        let Expr::Array(array) = expr else {
            return Err(unsupported("expected an ARRAY constructor"));
        };
        if let Some(spans) = &array.quoted_spans {
            if enclosing == 0 {
                return decoded_array_coordinates(spans.braces);
            }
            // Calcite clones the call at the parentheses and includes its
            // operands, whose positions refer to the decoded string.
            let mut range = self.coordinates(self.parenthesized_span(spans.source, enclosing)?)?;
            if spans.operands != Span::empty() {
                range.cover(&decoded_array_coordinates(spans.operands)?);
            }
            return Ok(range);
        }
        self.coordinates(self.array_span(array, enclosing)?)
    }

    fn array_span(
        &self,
        array: &sqlparser_064::ast::Array,
        enclosing: usize,
    ) -> Result<Span, Failure> {
        let brackets = array
            .brackets
            .as_deref()
            .ok_or_else(|| unsupported("missing ARRAY source brackets"))?;
        let brackets = brackets.open.0.span.union(&brackets.close.0.span);
        let span = if array.named {
            self.prefix_keyword(brackets, &[Keyword::ARRAY])?
                .union(&brackets)
        } else {
            brackets
        };
        self.parenthesized_span(span, enclosing)
    }

    fn token_range(&self, tokens: &[TokenWithSpan]) -> Result<Coordinates, Failure> {
        let first = tokens
            .first()
            .ok_or_else(|| unsupported("missing SQL source"))?;
        let last = tokens
            .last()
            .ok_or_else(|| unsupported("incomplete SQL source"))?;
        self.coordinates(first.span.union(&last.span))
    }

    pub(super) fn cast_position(
        &self,
        child: Span,
        enclosing: usize,
    ) -> Result<Coordinates, Failure> {
        self.call_position(
            self.prefix_keyword(child, &[Keyword::CAST, Keyword::SAFE_CAST])?,
            enclosing,
        )
    }

    /// The postfix CAST span omits its target in sqlparser. Calcite starts a bare
    /// postfix cast at the preceding token. Wrapping parentheses supply their own range.
    pub(super) fn postfix_cast_position(
        &self,
        operand: &Expr,
        enclosing: usize,
    ) -> Result<Coordinates, Failure> {
        let span = self.postfix_cast_span(operand)?;
        let span = self.parenthesized_span(span, enclosing)?;
        self.coordinates(if enclosing == 0 {
            self.include_preceding(span)
        } else {
            span
        })
    }

    pub(super) fn include_preceding(&self, span: Span) -> Span {
        let first = self.tokens.partition_point(|t| t.span.start < span.start);
        first
            .checked_sub(1)
            .map_or(span, |i| self.tokens[i].span.union(&span))
    }

    pub(super) fn postfix_cast_span(&self, operand: &Expr) -> Result<Span, Failure> {
        let source = self.literal_span(operand)?;
        let colon = self.tokens.partition_point(|t| t.span.start < source.end);
        let target = self
            .tokens
            .get(colon..)
            .ok_or_else(|| unsupported("missing cast target"))?;
        let [cast, name, rest @ ..] = target else {
            return Err(unsupported("incomplete postfix cast"));
        };
        if cast.token != Token::DoubleColon || !matches!(name.token, Token::Word(_)) {
            return Err(unsupported("missing postfix cast target"));
        }
        let (last, rest) = match rest {
            [modifier, rest @ ..] if matches!(&modifier.token, Token::Word(w) if matches!(w.keyword, Keyword::VARYING | Keyword::UNSIGNED)) => {
                (modifier, rest)
            }
            _ => (name, rest),
        };
        let (last, rest) = match rest {
            [open, _, comma, _, close, rest @ ..]
                if open.token == Token::LParen
                    && comma.token == Token::Comma
                    && close.token == Token::RParen =>
            {
                (close, rest)
            }
            [open, _, close, rest @ ..]
                if open.token == Token::LParen && close.token == Token::RParen =>
            {
                (close, rest)
            }
            _ => (last, rest),
        };
        let last = match rest {
            [without, time, zone, ..]
                if matches!(&without.token, Token::Word(w) if w.keyword == Keyword::WITHOUT)
                    && matches!(&time.token, Token::Word(w) if w.keyword == Keyword::TIME)
                    && matches!(&zone.token, Token::Word(w) if w.keyword == Keyword::ZONE) =>
            {
                zone
            }
            _ => last,
        };
        Ok(source.union(&last.span))
    }

    /// The interval AST covers its magnitude. Include the keyword and both
    /// qualified units, including any parenthesized precision.
    pub(super) fn interval_span(
        &self,
        interval: &sqlparser_064::ast::Interval,
    ) -> Result<Span, Failure> {
        use sqlparser_064::ast::Spanned;
        let value = interval.value.span();
        let keyword = self.prefix_keyword(value, &[Keyword::INTERVAL])?;
        let after = self.tokens.partition_point(|t| t.span.start < value.end);
        let mut units = self.tokens[after..]
            .iter()
            .filter(|t| matches!(t.token, Token::Word(_)));
        let first = units
            .next()
            .ok_or_else(|| unsupported("missing interval unit"))?;
        let last = if interval.last_field.is_some() {
            units
                .next()
                .filter(|t| matches!(&t.token, Token::Word(w) if w.keyword == Keyword::TO))
                .and_then(|_| units.next())
                .ok_or_else(|| unsupported("missing trailing interval unit"))?
        } else {
            first
        };
        let has_precision = interval.fractional_seconds_precision.is_some()
            || interval.leading_precision.is_some() && interval.last_field.is_none();
        let end = if has_precision {
            self.call_span(last.span, 0)?
        } else {
            last.span
        };
        Ok(keyword.union(&end))
    }

    /// Some AST operators record only their operand span. Find the keyword
    /// before that operand to recover the original call's delimiters.
    pub(super) fn prefix_keyword(
        &self,
        child: Span,
        keywords: &[Keyword],
    ) -> Result<Span, Failure> {
        let end = self.tokens.partition_point(|t| t.span.start < child.start);
        self.tokens[..end]
            .iter()
            .rev()
            .find(|t| matches!(&t.token, Token::Word(w) if w.quote_style.is_none() && keywords.contains(&w.keyword)))
            .map(|t| t.span)
            .ok_or_else(|| unsupported("missing function keyword before its literal operand"))
    }

    /// The AST for a negated postfix cast omits the sign and target type.
    pub(super) fn first_argument_position(&self, function: Span) -> Result<Coordinates, Failure> {
        let start = self
            .tokens
            .partition_point(|t| t.span.start < function.start)
            + 2;
        let tokens = self
            .tokens
            .get(start..)
            .ok_or_else(|| unsupported("missing call argument"))?;
        let mut depth = 0;
        let mut bare_postfix = false;
        for (index, token) in tokens.iter().enumerate() {
            match token.token {
                Token::DoubleColon if depth == 0 => bare_postfix = true,
                Token::Comma | Token::RParen if depth == 0 => {
                    // Calcite starts an unparenthesized postfix cast at the
                    // preceding delimiter, including when a unary sign wraps it.
                    let first = start - usize::from(bare_postfix);
                    return self.token_range(&self.tokens[first..start + index]);
                }
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                _ => {}
            }
        }
        Err(unsupported("missing end of call argument"))
    }

    /// Function spans in sqlparser can omit their closing delimiters. Calcite
    /// includes the whole call as well as parentheses around the expression.
    pub(super) fn call_position(
        &self,
        name: Span,
        enclosing: usize,
    ) -> Result<Coordinates, Failure> {
        self.coordinates(self.call_span(name, enclosing)?)
    }

    /// sqlparser gives EXISTS the span of its query. The negation in the
    /// generated IS NULL condition covers NOT through the closing delimiter.
    pub(super) fn not_exists_position(
        &self,
        query: Span,
        enclosing: usize,
    ) -> Result<Coordinates, Failure> {
        use sqlparser_064::keywords::Keyword;
        let start = self.tokens.partition_point(|t| t.span.start < query.start);
        let prefix = start.checked_sub(3).and_then(|i| self.tokens.get(i..start));
        let Some([not, exists, open]) = prefix else {
            return Err(unsupported("missing NOT EXISTS prefix"));
        };
        if !matches!(&not.token, Token::Word(w) if w.keyword == Keyword::NOT)
            || !matches!(&exists.token, Token::Word(w) if w.keyword == Keyword::EXISTS)
            || open.token != Token::LParen
        {
            return Err(unsupported("missing NOT EXISTS prefix"));
        }
        let predicate = not.span.union(&self.call_span(exists.span, 0)?);
        self.coordinates(self.parenthesized_span(predicate, enclosing)?)
    }

    pub(super) fn call_span(&self, name: Span, enclosing: usize) -> Result<Span, Failure> {
        let name_index = self.tokens.partition_point(|t| t.span.start < name.start);
        let first = name_index
            .checked_sub(enclosing)
            .ok_or_else(|| unsupported("missing parentheses around scalar call"))?;
        let pairs = self.parentheses.get_or_init(|| parentheses(&self.tokens));
        let call = pairs
            .binary_search_by_key(&(name_index + 1), |p| p.open)
            .map_err(|_| unsupported("missing scalar call arguments"))?;
        let mut pair = &pairs[call];
        if enclosing != 0 {
            // The enclosing opens must occupy every token immediately before the name.
            pair = call
                .checked_sub(enclosing)
                .map(|i| &pairs[i])
                .filter(|p| p.open == first && pairs[call - 1].open < name_index)
                .ok_or_else(|| unsupported("missing scalar call arguments"))?;
        }
        let close = pair
            .close
            .ok_or_else(|| unsupported("missing closing parenthesis of scalar call"))?;
        Ok(self.tokens[first].span.union(&self.tokens[close].span))
    }

    /// The parser spans the operand. Calcite includes the postfix predicate
    /// and the parentheses around both the operand and the complete test.
    pub(super) fn postfix_predicate(
        &self,
        operand: &Expr,
        suffix: &[Keyword],
        enclosing: usize,
    ) -> Result<Coordinates, Failure> {
        self.coordinates(self.postfix_predicate_span(operand, suffix, enclosing)?)
    }

    fn postfix_predicate_span(
        &self,
        operand: &Expr,
        suffix: &[Keyword],
        enclosing: usize,
    ) -> Result<Span, Failure> {
        use sqlparser_064::ast::Spanned;
        let (field, inner) = super::without_parentheses(operand);
        let span = match field {
            Expr::Function(call) => self.call_span(call.name.span(), inner)?,
            Expr::Array(array) => match &array.quoted_spans {
                Some(spans) => self.parenthesized_span(spans.source, inner)?,
                None => self.array_span(array, inner)?,
            },
            field if let Some((test, arg)) = super::null_test::NullTest::parse(field) => {
                self.postfix_predicate_span(arg, test.suffix(), inner)?
            }
            _ => {
                let (span, bare_postfix) = self.infix_operand(operand, 0)?;
                if bare_postfix && enclosing == 0 {
                    self.include_preceding(span)
                } else {
                    span
                }
            }
        };
        let suffix_start = self.tokens.partition_point(|t| t.span.start < span.end);
        let suffix_end = suffix_start + suffix.len();
        if self
            .tokens
            .get(suffix_start..suffix_end)
            .is_none_or(|tokens| {
                !tokens
                    .iter()
                    .zip(suffix)
                    .all(|(t, k)| matches!(&t.token, Token::Word(w) if w.keyword == *k))
            })
        {
            return Err(unsupported("missing predicate suffix"));
        }
        let span = span.union(&self.tokens[suffix_end - 1].span);
        self.parenthesized_span(span, enclosing)
    }

    /// The implicit CAST of a one-column VALUES row covers its entire operand.
    pub(super) fn row_operand(
        &self,
        row: &sqlparser_064::ast::Parens<Vec<Expr>>,
    ) -> Result<Coordinates, Failure> {
        let first = self
            .tokens
            .partition_point(|t| t.span.start < row.opening_token.0.span.end);
        let last = self
            .tokens
            .partition_point(|t| t.span.start < row.closing_token.0.span.start);
        self.token_range(&self.tokens[first..last])
    }

    pub(super) fn range(&self) -> Result<Coordinates, Failure> {
        self.token_range(&self.tokens)
    }

    /// Preserve the user's expression in the separate SQL function body source.
    pub(super) fn function_body_text(&self) -> Result<String, Failure> {
        let body = self
            .tokens
            .iter()
            .skip_while(|t| !matches!(&t.token, Token::Word(w) if w.keyword == Keyword::RETURNS))
            .skip_while(|t| !matches!(&t.token, Token::Word(w) if w.keyword == Keyword::AS))
            .nth(1)
            .ok_or_else(|| unsupported("missing SQL function body"))?;
        let start = body.span.start;
        let end = self.tokens.last().expect("function body").span.end;
        let byte_offset = |location: crate::Location| {
            let line = self
                .source
                .positions
                .lines()
                .get(location.line.checked_sub(1)? as usize)?;
            let column = line
                .char_indices()
                .map(|(offset, _)| offset)
                .chain(std::iter::once(line.len()))
                .nth(location.column.checked_sub(1)? as usize)?;
            // Each line borrows this submission; slice the original to preserve CR and CRLF.
            line.as_ptr()
                .addr()
                .checked_sub(self.sql.as_ptr().addr())?
                .checked_add(column)
        };
        byte_offset(start)
            .zip(byte_offset(end))
            .and_then(|(first, last)| self.sql.get(first..last))
            .map(str::to_owned)
            .ok_or_else(|| unsupported("invalid SQL function body range"))
    }

    /// Locate the target type after AS or :: in a cast of a literal.
    pub(super) fn cast_type_position(&self, operand: &Expr) -> Result<Coordinates, Failure> {
        let span = self.literal_span(operand)?;
        let index = self.tokens.partition_point(|t| t.span.start < span.end);
        let Some([separator, ty, ..]) = self.tokens.get(index..) else {
            return Err(unsupported("missing cast type"));
        };
        if separator.token != Token::DoubleColon
            && !matches!(&separator.token, Token::Word(w) if w.keyword == Keyword::AS)
        {
            return Err(unsupported("missing cast type separator"));
        }
        self.coordinates(ty.span)
    }

    pub(super) fn column_type_position(&self, name: Span) -> Result<Coordinates, Failure> {
        let next = self
            .tokens
            .partition_point(|token| token.span.start < name.end);
        self.tokens
            .get(next)
            .map(|token| self.coordinates(token.span))
            .ok_or_else(|| unsupported("missing column type after its name"))?
    }

    pub(super) fn alias_type_position(&self) -> Result<Coordinates, Failure> {
        self.tokens
            .windows(2)
            .find_map(|pair| {
                matches!(&pair[0].token, Token::Word(w) if w.keyword == Keyword::AS)
                    .then(|| self.coordinates(pair[1].span))
            })
            .ok_or_else(|| unsupported("missing type after AS"))?
    }

    /// Find the table constraint between columns. An inline PRIMARY KEY
    /// follows the column's type or nullability marker.
    pub(super) fn table_key_span(&self) -> Option<Span> {
        let start = self.tokens.windows(2).position(|pair| {
            matches!(pair[0].token, Token::Comma | Token::LParen)
                && matches!(&pair[1].token, Token::Word(w) if w.keyword == Keyword::PRIMARY)
        })? + 1;
        let end = self.tokens[start..]
            .iter()
            .find(|t| t.token == Token::RParen)?;
        Some(Span {
            start: self.tokens[start].span.start,
            end: end.span.end,
        })
    }

    /// Calcite locates a declared view column from its preceding delimiter through its type.
    pub(super) fn declared_view_column(
        &self,
        name: Span,
        next_name: Option<Span>,
    ) -> Result<Coordinates, Failure> {
        let first = self.tokens.partition_point(|t| t.span.start < name.start);
        let end = next_name.map_or(self.tokens.len(), |next| {
            self.tokens.partition_point(|t| t.span.start < next.start)
        });
        let range = first
            .checked_sub(1)
            .zip(end.checked_sub(1))
            .and_then(|(begin, end)| self.tokens.get(begin..end))
            .ok_or_else(|| unsupported("missing declared view column position"))?;
        self.token_range(range)
    }

    pub(super) fn column_ranges(
        &self,
        definitions: &[sqlparser_064::ast::ColumnDef],
    ) -> Result<Vec<ColumnRanges>, Failure> {
        // WITH belongs to the table, outside the column list.
        let end = self.tokens.windows(3).rposition(|w|
            w[0].token == Token::RParen
                && matches!(&w[1].token, Token::Word(word) if word.keyword == Keyword::WITH && word.quote_style.is_none())
                && w[2].token == Token::LParen
        ).map_or(self.tokens.len(), |i| i + 1);
        let Some((closing, columns)) = self.tokens[..end].split_last() else {
            return Err(unsupported("missing table column source"));
        };
        if closing.token != Token::RParen {
            return Err(unsupported("unexpected statement boundary in table source"));
        }
        let column_indices = definitions
            .iter()
            .map(|definition| {
                columns
                    .binary_search_by_key(&definition.name.span.start, |token| token.span.start)
                    .map_err(|_| unsupported("missing position of the declared column"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut ranges = Vec::with_capacity(column_indices.len());
        let mut starts = column_indices.into_iter().peekable();
        while let Some(start) = starts.next() {
            let end = match starts.peek() {
                Some(&next) if columns[next - 1].token == Token::Comma => next - 1,
                Some(_) => return Err(unsupported("missing column separator")),
                None => columns.len(),
            };
            let definition = &definitions[ranges.len()];
            // The diagnostic origin covers the column name, type and
            // nullability. PRIMARY KEY contributes to the printed text only.
            let column = &columns[start..end];
            use sqlparser_064::ast::{ColumnOption, Spanned};
            let mut attributes = Vec::new();
            // AST expression spans can omit a unary sign or type prefix. Locate the
            // DEFAULT keyword itself, then include every token up to the next clause.
            for opt in &definition.options {
                let (start, is_default) = match &opt.option {
                    ColumnOption::Lateness { span, .. } => (span.start, false),
                    ColumnOption::Default(expr) => {
                        let last = column.partition_point(|t| t.span.start < expr.span().start);
                        let keyword = column[..last].iter().rfind(|t| {
                            matches!(&t.token, Token::Word(w) if w.quote_style.is_none() && w.keyword == Keyword::DEFAULT)
                        }).ok_or_else(|| unsupported("missing DEFAULT keyword"))?;
                        (keyword.span.start, true)
                    }
                    _ => continue,
                };
                attributes.push((column.partition_point(|t| t.span.start < start), is_default));
            }
            if let Some(key) = column.windows(2).position(|w| {
                matches!(&w[0].token, Token::Word(t) if t.keyword == Keyword::PRIMARY && t.quote_style.is_none())
                    && matches!(&w[1].token, Token::Word(t) if t.keyword == Keyword::KEY)
            }) {
                attributes.push((key, false));
            }
            attributes.sort_unstable();
            attributes.push((column.len(), false));
            // A table-level PRIMARY KEY follows a comma inside this slice.
            let trim_separator =
                |end: usize| end - usize::from(end > 0 && column[end - 1].token == Token::Comma);
            let head = &column[..trim_separator(attributes[0].0)];
            let declaration = self.token_range(head)?;
            let mut ty = &head[1..];
            while ty.len() > 1
                && matches!(ty.last().map(|t| &t.token),
                Some(Token::Word(w)) if matches!(w.keyword, Keyword::NULL | Keyword::NOT))
            {
                ty = &ty[..ty.len() - 1];
            }
            // Calcite locates ROW and MAP types at the closing delimiter, and
            // unsigned integers at UNSIGNED. Array suffixes extend that range.
            let start = match ty.first().map(|t| &t.token) {
                Some(Token::Word(w)) if matches!(w.keyword, Keyword::ROW | Keyword::MAP) => {
                    ty.iter().rposition(|t| {
                        matches!(t.token, Token::RParen | Token::Gt | Token::ShiftRight)
                    })
                }
                _ => ty.iter().position(
                    |t| matches!(&t.token, Token::Word(w) if w.keyword == Keyword::UNSIGNED),
                ),
            }
            .unwrap_or(0);
            let ty = self.token_range(&ty[start..])?;
            let default = attributes
                .windows(2)
                .find(|pair| pair[0].1)
                .map(|pair| {
                    let mut first = pair[0].0 + 1;
                    // Calcite drops an unparenthesized unary plus when positioning a literal.
                    if column[first].token == Token::Plus {
                        first += 1;
                    }
                    self.token_range(&column[first..trim_separator(pair[1].0)])
                })
                .transpose()?;
            ranges.push(ColumnRanges {
                declaration,
                ty,
                default,
            });
        }
        Ok(ranges)
    }
}
