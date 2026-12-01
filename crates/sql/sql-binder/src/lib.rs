//! Bind SQL syntax into a validated relational program.
//! The supported statement shapes are constant views and a table with a view.

mod constant;
mod frel;
mod program;
mod schema;

pub use schema::{preview_schema, preview_schema_and_diagnostics};

pub use program::{
    CompilationMode, Engine, RuntimeSubmissions, SqlProfile, WorkspaceOutput,
    bind_constant_program, bind_sql, bind_sql_with_options, bind_submissions, bind_table_program,
};

use feldera_sql_parser::{Statement, parse as parse_feldera};
use feldera_type_derivation_probe::{
    extras,
    model::{DerivedType, Kind, Outcome, SqlType},
    rewritten, sampled_arity,
};
use serde::{Deserialize, Serialize};
use sqlparser_064::{
    ast::{
        BinaryOperator, CastKind, CeilFloorKind, ColumnOption, CreateTableOptions, DataType,
        DateTimeField, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
        FunctionArguments, GroupByExpr, Ident, ObjectName, ObjectNamePart, Query, Select,
        SelectFlavor, SelectItem, SetExpr, Spanned, Statement as Upstream, TableFactor,
        UnaryOperator, Value, helpers::stmt_create_table::CreateTableBuilder,
    },
    keywords::Keyword,
    tokenizer::{Location, Span, Token, TokenWithSpan},
};
use std::{cell::OnceCell, collections::HashSet, fmt::Write};

#[derive(Debug, Serialize)]
pub struct Failure {
    category: &'static str,
    message: String,
    span: Option<[u64; 4]>,
    #[serde(skip)]
    diagnostic_span: Option<DiagnosticSpan>,
    #[serde(skip_serializing_if = "Option::is_none")]
    compiler_diagnostic: Option<Box<CompilerDiagnostic>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    related_diagnostics: Vec<CompilerDiagnostic>,
}

#[derive(Debug)]
enum DiagnosticSpan {
    Projection,
    Expression,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct CompilerDiagnostic {
    warning: bool,
    error_type: String,
    start_line_number: usize,
    start_column: usize,
    end_line_number: usize,
    end_column: usize,
    message: String,
    snippet: String,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.category, self.message)?;
        if let Some([line, column, _, _]) = self.span {
            write!(f, " at line {line}, column {column}")?;
        }
        Ok(())
    }
}

impl std::error::Error for Failure {}

impl Failure {
    pub fn is_parse_error(&self) -> bool {
        self.category == "parse_error"
    }

    /// A located SQL error, when the binder can diagnose this input.
    pub fn compiler_diagnostic(&self) -> Option<&CompilerDiagnostic> {
        self.compiler_diagnostic.as_deref()
    }

    /// All diagnostics in compiler order, including prior-declaration locations.
    pub fn compiler_diagnostics(&self) -> impl Iterator<Item = &CompilerDiagnostic> {
        self.compiler_diagnostic()
            .into_iter()
            .chain(&self.related_diagnostics)
    }

    fn with_compiler_diagnostic(
        mut self,
        source: &IndexedSource,
        projection: Option<Span>,
    ) -> Self {
        let range = match self.diagnostic_span {
            Some(DiagnosticSpan::Projection) => projection,
            Some(DiagnosticSpan::Expression) => self.span.map(from_span_array),
            None => None,
        };
        if let Some(range) = range {
            self.compiler_diagnostic = source
                .diagnostic(range, DiagnosticKind::CompilationError, &self.message)
                .map(Box::new);
        }
        self
    }
}

#[derive(PartialEq, Eq)]
enum DiagnosticKind {
    CompilationError,
    InvalidStringLiteral,
    ReservedName,
    UnsupportedColumnType,
    DuplicateKey,
    Noop,
    UselessOperation,
    FloatingPointEquality,
}

impl DiagnosticKind {
    fn error_type(&self) -> &'static str {
        match self {
            Self::CompilationError => "Compilation error",
            Self::InvalidStringLiteral => "Invalid string literal",
            Self::ReservedName => "Reserved name",
            Self::UnsupportedColumnType => "Unsupported column type",
            Self::DuplicateKey => "Duplicate key",
            Self::Noop => "Noop",
            Self::UselessOperation => "Useless operation",
            Self::FloatingPointEquality => "Floating point equality",
        }
    }
}

#[derive(Debug, Serialize)]
pub struct BoundProjection {
    pub name: String,
    pub result: SqlType,
    #[serde(skip_serializing_if = "Option::is_none")]
    table: Option<String>,
    column_types: Vec<Column>,
    expression: BoundExpression,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    compiler_diagnostics: Vec<CompilerDiagnostic>,
    #[serde(skip)]
    output_quoted: bool,
    #[serde(skip)]
    materialized_view: bool,
    #[serde(skip)]
    view_name: String,
    #[serde(skip)]
    local_view: bool,
    #[serde(skip)]
    projection_span: Span,
}

#[derive(Debug, Serialize)]
struct Column {
    name: String,
    ty: SqlType,
    #[serde(skip)]
    quoted: bool,
}

struct TableInput {
    name: String,
    qualifier: String,
}

struct ColumnScope<'a> {
    columns: &'a [Column],
    qualifier: Option<&'a str>,
    sql: &'a str,
    preserve_parentheses: bool,
    tokens: OnceCell<Vec<TokenWithSpan>>,
}

impl<'a> ColumnScope<'a> {
    fn constant(sql: &'a str) -> Self {
        Self {
            columns: &[],
            qualifier: None,
            sql,
            preserve_parentheses: true,
            tokens: Default::default(),
        }
    }

    fn resolve(
        &self,
        column: &Ident,
        range: [u64; 4],
    ) -> Result<(SqlType, ExpressionKind), Failure> {
        let name = column.value.to_lowercase();
        self.columns
            .iter()
            .enumerate()
            .find(|(_, candidate)| candidate.name.to_lowercase() == name)
            .map(|(ordinal, candidate)| (candidate.ty, ExpressionKind::Column { ordinal }))
            .ok_or_else(|| Failure {
                category: "unresolved_column",
                message: format!("unknown column {column}"),
                span: Some(range),
                diagnostic_span: None,
                compiler_diagnostic: None,
                related_diagnostics: Vec::new(),
            })
    }

    fn significant_tokens(&self) -> &[TokenWithSpan] {
        self.tokens.get_or_init(|| {
            let mut tokens = feldera_sql_parser::source_tokens(self.sql).unwrap_or_default();
            tokens.retain(|token| !matches!(token.token, Token::Whitespace(_)));
            tokens
        })
    }

    fn preceding_token(&self, span: Span) -> Option<&TokenWithSpan> {
        let tokens = self.significant_tokens();
        let index = tokens.partition_point(|token| token.span.end <= span.start);
        index.checked_sub(1).map(|i| &tokens[i])
    }

    fn enclosing_parentheses(&self, range: [u64; 4]) -> Option<Span> {
        if !self.preserve_parentheses {
            return None;
        }
        let span = from_span_array(range);
        // A unary plus disappears from the operand's span during validation.
        // It can still occur between that operand and its opening parenthesis.
        let mut left = self.preceding_token(span)?;
        while left.token == Token::Plus {
            left = self.preceding_token(left.span)?;
        }
        let tokens = self.significant_tokens();
        let right = tokens.get(tokens.partition_point(|token| token.span.start < span.end))?;
        if left.token == Token::LParen && right.token == Token::RParen {
            Some(Span {
                start: left.span.start,
                end: right.span.end,
            })
        } else {
            None
        }
    }
}

impl BoundProjection {
    /// Encode the independently bound scalar root in the existing FRel
    /// expression contract. Unsupported literal forms remain explicit refusals.
    pub fn frel_expression(
        &self,
        sql: &str,
    ) -> Result<feldera_sql_rel_model::expressions::ExpressionTable, Failure> {
        frel::emit(
            sql,
            &self.expression,
            span(self.projection_span),
            self.table.as_ref().map(|_| self.column_types.as_slice()),
        )
    }

    /// Schema of the fixed table/view experiment under the S2 probe options.
    /// Usage flags are computed by later optimizer passes and excluded by C1a.
    pub fn generated_schema(&self) -> serde_json::Value {
        self.schema(true)
    }

    /// Observable schema of the scalar slice after the default optimizer removes
    /// unused inputs and the internal clock and error sources.
    pub fn scoped_schema(&self) -> serde_json::Value {
        self.schema(false)
    }

    fn schema(&self, include_internal_inputs: bool) -> serde_json::Value {
        use serde_json::json;

        let error_type = SqlType {
            kind: Kind::Character {
                fixed: false,
                length: None,
            },
            nullable: false,
        };
        let error_columns = ["table_or_view_name", "message", "metadata"]
            .map(|name| schema_column(name, false, error_type));
        let clock_type = SqlType {
            kind: Kind::Timestamp { precision: 6 },
            nullable: false,
        };
        let mut inputs = Vec::new();
        if include_internal_inputs {
            inputs.extend([
                json!({"name": "now", "case_sensitive": false, "materialized": false,
                    "foreign_keys": [], "fields": [schema_column("now", false, clock_type)]}),
                json!({"name": "feldera_error_table", "case_sensitive": false, "materialized": false,
                    "foreign_keys": [], "fields": error_columns}),
            ]);
        }
        if let Some(table) = self
            .table
            .as_ref()
            .filter(|_| include_internal_inputs || !self.local_view)
        {
            let fields: Vec<_> = self
                .column_types
                .iter()
                .map(|column| schema_column(&column.name, column.quoted, column.ty))
                .collect();
            inputs.push(
                json!({"name": table, "case_sensitive": false, "materialized": false,
                 "foreign_keys": [], "fields": fields}),
            );
        }
        let mut outputs = vec![json!({"name": "error_view", "case_sensitive": false,
                                      "materialized": false, "fields": error_columns})];
        if include_internal_inputs || !self.local_view {
            outputs.push(json!({"name": self.view_name, "case_sensitive": false,
                "materialized": self.materialized_view,
                "fields": [schema_column(&self.name, self.output_quoted, self.result)]}));
        }
        json!({"inputs": inputs, "outputs": outputs})
    }
}

fn schema_column(name: &str, quoted: bool, ty: SqlType) -> serde_json::Value {
    use serde_json::json;
    let name = if quoted {
        name.to_owned()
    } else {
        name.to_lowercase()
    };
    let mut descriptor = match ty.kind {
        Kind::Boolean => json!({"type": "BOOLEAN"}),
        Kind::Integer { bits: 8 } => json!({"type": "TINYINT"}),
        Kind::Integer { bits: 16 } => json!({"type": "SMALLINT"}),
        Kind::Integer { bits: 32 } => json!({"type": "INTEGER"}),
        Kind::Integer { bits: 64 } => json!({"type": "BIGINT"}),
        Kind::Integer { .. } => unreachable!("binder emits only supported integer widths"),
        Kind::Real => json!({"type": "REAL"}),
        Kind::Double => json!({"type": "DOUBLE"}),
        Kind::Decimal { precision, scale } => {
            json!({"type": "DECIMAL", "precision": precision, "scale": scale})
        }
        Kind::Character { fixed, length } => json!({
            "type": if fixed { "CHAR" } else { "VARCHAR" },
            "precision": length.map_or(-1, i64::from)
        }),
        Kind::Binary { fixed, length } => json!({
            "type": if fixed { "BINARY" } else { "VARBINARY" },
            "precision": length.map_or(-1, i64::from)
        }),
        Kind::Date => json!({"type": "DATE"}),
        Kind::Timestamp { precision } => json!({"type": "TIMESTAMP", "precision": precision}),
    };
    descriptor["nullable"] = ty.nullable.into();
    json!({"name": name, "case_sensitive": quoted, "columntype": descriptor})
}

#[derive(Debug, Serialize)]
struct BoundExpression {
    ty: SqlType,
    span: [u64; 4],
    #[serde(flatten)]
    kind: ExpressionKind,
}

#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ExpressionKind {
    Column {
        ordinal: usize,
    },
    TypedLiteral {
        literal: String,
        literal_span: [u64; 4],
    },
    FoldedLiteral {
        value: feldera_sql_rel_model::literals::LiteralValue,
    },
    Function {
        name: String,
        operands: Vec<BoundExpression>,
    },
    Binary {
        operator: &'static str,
        operands: Vec<BoundExpression>,
    },
    Coerce {
        inner: Box<BoundExpression>,
    },
}

fn span(span: Span) -> [u64; 4] {
    [
        span.start.line,
        span.start.column,
        span.end.line,
        span.end.column,
    ]
}

fn cover(left: [u64; 4], right: [u64; 4]) -> [u64; 4] {
    let start = [left[0], left[1]].min([right[0], right[1]]);
    let end = [left[2], left[3]].max([right[2], right[3]]);
    [start[0], start[1], end[0], end[1]]
}

fn from_span_array([line, column, end_line, end_column]: [u64; 4]) -> Span {
    Span {
        start: Location { line, column },
        end: Location {
            line: end_line,
            column: end_column,
        },
    }
}

fn unsupported(message: impl Into<String>) -> Failure {
    Failure {
        category: "outside_scope",
        message: message.into(),
        span: None,
        diagnostic_span: None,
        compiler_diagnostic: None,
        related_diagnostics: Vec::new(),
    }
}

fn checked_type(ty: &DataType, nullable: bool) -> Result<SqlType, Failure> {
    let spelling = ty.to_string().replace(", ", ",").to_ascii_uppercase();
    let canonical = match spelling.as_str() {
        "INT" | "INT4" | "SIGNED" => "INTEGER",
        "INT2" => "SMALLINT",
        "INT8" | "INT64" => "BIGINT",
        "FLOAT4" | "FLOAT32" => "REAL",
        "FLOAT8" | "FLOAT64" | "DOUBLE PRECISION" => "DOUBLE",
        "BOOL" => "BOOLEAN",
        "STRING" | "TEXT" => "VARCHAR",
        "DATETIME" => "TIMESTAMP",
        _ => &spelling,
    };
    SqlType::parse(canonical, nullable).map_err(unsupported)
}

fn scalar_args(function: &Function) -> Result<(&str, Vec<&Expr>), Failure> {
    let Function {
        name,
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args,
        within_group,
        within_distinct,
        filter: None,
        null_treatment: None,
        over: None,
    } = function
    else {
        return Err(unsupported("expected an ordinary scalar function"));
    };
    let [ObjectNamePart::Identifier(name)] = name.0.as_slice() else {
        return Err(unsupported("expected an unqualified scalar function"));
    };
    let FunctionArguments::List(FunctionArgumentList {
        duplicate_treatment: None,
        args,
        clauses,
    }) = args
    else {
        return Err(unsupported("expected positional call arguments"));
    };
    if name.quote_style.is_some()
        || !within_group.is_empty()
        || !within_distinct.is_empty()
        || !clauses.is_empty()
    {
        return Err(unsupported(
            "function clauses or quoted names are outside the probe",
        ));
    }
    let args = args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) => Ok(expression),
            _ => Err(unsupported("expected a scalar argument")),
        })
        .collect::<Result<_, _>>()?;
    Ok((&name.value, args))
}

fn cast_literal(arg: &Expr, data_type: &DataType) -> Result<(SqlType, ExpressionKind), Failure> {
    let is_null = match arg {
        Expr::Value(value) => match value.value {
            Value::Null => true,
            Value::Boolean(_) | Value::Number(..) | Value::SingleQuotedString(_) => false,
            _ => return Err(unsupported("literal outside the generated scalar grammar")),
        },
        Expr::TypedString(_) => false,
        _ => {
            return Err(unsupported(
                "only explicit casts of probe literals are handled",
            ));
        }
    };
    let target = checked_type(data_type, is_null)?;
    Ok((
        target,
        ExpressionKind::TypedLiteral {
            literal: arg.to_string(),
            literal_span: span(arg.span()),
        },
    ))
}

/// Calcite applies a literal sign before choosing INTEGER or BIGINT, including
/// the minimum value whose unsigned magnitude does not fit in the target type.
fn signed_integer(expr: &Expr) -> Option<i64> {
    let Expr::UnaryOp {
        op: op @ (UnaryOperator::Plus | UnaryOperator::Minus),
        expr,
    } = expr
    else {
        return None;
    };
    let Expr::Value(value) = program::without_parentheses(expr).0 else {
        return None;
    };
    let Value::Number(digits, false) = &value.value else {
        return None;
    };
    if *op == UnaryOperator::Minus {
        format!("-{digits}").parse().ok()
    } else {
        digits.parse().ok()
    }
}

fn plain_literal(node: &Expr, value: &Value) -> Result<(SqlType, ExpressionKind), Failure> {
    let (kind, literal) = match value {
        Value::Boolean(value) => (Kind::Boolean, value.to_string()),
        Value::Number(number, _) if number.parse::<i32>().is_ok() => {
            (Kind::Integer { bits: 32 }, number.clone())
        }
        Value::Number(number, _) if number.parse::<i64>().is_ok() => {
            (Kind::Integer { bits: 64 }, number.clone())
        }
        _ => return Err(unsupported("literal outside the scalar FRel scope")),
    };
    Ok((
        SqlType {
            kind,
            nullable: false,
        },
        ExpressionKind::TypedLiteral {
            literal,
            literal_span: span(node.span()),
        },
    ))
}

fn infer_call(
    name: &str,
    binary: bool,
    args: Vec<&Expr>,
    scope: &ColumnScope<'_>,
    range: [u64; 4],
    depth: usize,
) -> Result<(SqlType, Vec<BoundExpression>), Failure> {
    if !binary && sampled_arity(name) != Some(args.len()) {
        return Err(unsupported(format!(
            "unsupported scalar function {name} with {} arguments",
            args.len()
        )));
    }
    let operands = args
        .into_iter()
        .map(|arg| bind(arg, scope, depth + 1))
        .collect::<Result<Vec<_>, _>>()?;
    let types = operands.iter().map(|arg| arg.ty).collect::<Vec<_>>();
    let outcome = if binary {
        extras::infer(name, &types)
    } else {
        rewritten::infer(name, &types)
    };
    match outcome {
        Outcome::Bound {
            result: DerivedType::Scalar(result),
            operands: targets,
        } => {
            let operands = operands
                .into_iter()
                .zip(targets)
                .map(|arg| {
                    let (inner, ty) = arg;
                    if inner.ty == ty {
                        inner
                    } else {
                        BoundExpression {
                            ty,
                            span: inner.span,
                            kind: ExpressionKind::Coerce {
                                inner: Box::new(inner),
                            },
                        }
                    }
                })
                .collect();
            Ok((result, operands))
        }
        Outcome::Rejected { .. } => Err(Failure {
            category: "type_rejection",
            message: format!("cannot apply {name} to {types:?}"),
            span: Some(range),
            diagnostic_span: (depth == 0).then_some(DiagnosticSpan::Projection),
            compiler_diagnostic: None,
            related_diagnostics: Vec::new(),
        }),
        _ => Err(unsupported("outside the common type inference slice")),
    }
}

fn unsupported_niladic(node: &Expr) -> Option<Failure> {
    let name = match node {
        Expr::Identifier(name) => name,
        Expr::Function(function) if matches!(function.args, FunctionArguments::None) => {
            let [ObjectNamePart::Identifier(name)] = function.name.0.as_slice() else {
                return None;
            };
            name
        }
        _ => return None,
    };
    if name.quote_style.is_some() {
        return None;
    }
    let uppercase = name.value.to_ascii_uppercase();
    let replacement = match uppercase.as_str() {
        "USER" | "CURRENT_USER" | "SESSION_USER" | "SYSTEM_USER" => None,
        "CURRENT_TIMESTAMP" | "LOCALTIMESTAMP" => Some("NOW()"),
        "CURRENT_DATE" => Some("CAST(NOW() AS DATE)"),
        "CURRENT_TIME" | "LOCALTIME" => Some("CAST(NOW() AS TIME)"),
        _ => return None,
    };
    let mut message = format!("Function '{uppercase}' is not supported");
    if let Some(replacement) = replacement {
        let _ = write!(message, ". Use {replacement} instead");
    }
    Some(Failure {
        category: "unsupported_niladic_function",
        message,
        span: Some(span(name.span)),
        diagnostic_span: Some(DiagnosticSpan::Expression),
        compiler_diagnostic: None,
        related_diagnostics: Vec::new(),
    })
}

fn bind(node: &Expr, scope: &ColumnScope<'_>, depth: usize) -> Result<BoundExpression, Failure> {
    if depth >= 32 {
        return Err(unsupported("expression exceeds 32 layers"));
    }
    if let Some(failure) = unsupported_niladic(node) {
        return Err(failure);
    }
    let mut range = span(node.span());
    let (ty, kind) = match node {
        Expr::Identifier(ident) if ident.quote_style.is_none() => scope.resolve(ident, range)?,
        Expr::CompoundIdentifier(parts) => {
            let [qualifier, column] = parts.as_slice() else {
                return Err(unsupported("expected a direct table or alias qualifier"));
            };
            if qualifier.quote_style.is_some()
                || column.quote_style.is_some()
                || !scope
                    .qualifier
                    .is_some_and(|name| name == qualifier.value.to_lowercase())
            {
                return Err(unsupported(
                    "column qualifier does not match the visible table",
                ));
            }
            scope.resolve(column, range)?
        }
        Expr::Cast {
            kind: CastKind::Cast,
            expr,
            data_type,
            format: None,
        } => cast_literal(expr, data_type)?,
        Expr::UnaryOp { op, expr } if let Some(value) = signed_integer(node) => {
            let (_, parentheses) = program::without_parentheses(expr);
            for _ in 0..parentheses {
                if let Some(enclosing) = scope.enclosing_parentheses(range) {
                    range = span(enclosing);
                }
            }
            if *op == UnaryOperator::Minus
                && let Some(sign) = scope.preceding_token(from_span_array(range))
                && sign.token == Token::Minus
            {
                range = span(sign.span.union(&from_span_array(range)));
            }
            let bits = if i32::try_from(value).is_ok() { 32 } else { 64 };
            (
                SqlType {
                    kind: Kind::Integer { bits },
                    nullable: false,
                },
                ExpressionKind::TypedLiteral {
                    literal: value.to_string(),
                    literal_span: range,
                },
            )
        }
        Expr::Value(value) => plain_literal(node, &value.value)?,
        Expr::Nested(inner) => {
            let mut bound = bind(inner, scope, depth + 1)?;
            if let Some(enclosing) = scope.enclosing_parentheses(bound.span) {
                bound.span = span(enclosing);
            }
            return Ok(bound);
        }
        Expr::BinaryOp { left, op, right } => {
            let operator = match op {
                BinaryOperator::Plus => "+",
                BinaryOperator::Minus => "-",
                BinaryOperator::Multiply => "*",
                BinaryOperator::Divide => "/",
                _ => return Err(unsupported(format!("unsupported arithmetic operator {op}"))),
            };
            let (ty, operands) =
                infer_call(operator, true, vec![left, right], scope, range, depth)?;
            if scope.preserve_parentheses {
                for operand in &operands {
                    range = cover(range, operand.span);
                }
            }
            (ty, ExpressionKind::Binary { operator, operands })
        }
        Expr::Function(function) => {
            let (name, args) = scalar_args(function)?;
            let name = name.to_ascii_uppercase();
            let (ty, operands) = infer_call(&name, false, args, scope, range, depth)?;
            (ty, ExpressionKind::Function { name, operands })
        }
        Expr::Trim {
            trim_where: None,
            trim_what: None,
            expr,
            trim_characters: None,
        }
        | Expr::Ceil {
            expr,
            field: CeilFloorKind::DateTimeField(DateTimeField::NoDateTime),
        }
        | Expr::Floor {
            expr,
            field: CeilFloorKind::DateTimeField(DateTimeField::NoDateTime),
        } => {
            let name = match node {
                Expr::Trim { .. } => "TRIM",
                Expr::Ceil { .. } => "CEIL",
                _ => "FLOOR",
            };
            let (ty, operands) = infer_call(name, false, vec![expr], scope, range, depth)?;
            (
                ty,
                ExpressionKind::Function {
                    name: name.into(),
                    operands,
                },
            )
        }
        _ => return Err(unsupported("expression outside the scalar binder")),
    };
    Ok(BoundExpression {
        ty,
        span: range,
        kind,
    })
}

fn plain_select(query: &Query) -> Result<&Select, Failure> {
    let select = select_without_modifiers(query, false)?;
    if select.distinct.is_some() {
        return Err(unsupported("expected a plain SELECT projection"));
    }
    Ok(select)
}

fn query_body(query: &Query) -> Result<&SetExpr, Failure> {
    let (with, body) = query_parts(query)?;
    if with.is_some() {
        return Err(unsupported("unexpected WITH in this query"));
    }
    Ok(body)
}

fn query_parts(query: &Query) -> Result<(Option<&sqlparser_064::ast::With>, &SetExpr), Failure> {
    let Query {
        with,
        body,
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks,
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators,
    } = query
    else {
        return Err(unsupported(
            "query modifiers are outside the generated projection",
        ));
    };
    if !locks.is_empty() || !pipe_operators.is_empty() {
        return Err(unsupported("query locks and pipes are outside the probe"));
    }
    Ok((with.as_ref(), body.as_ref()))
}

fn select_without_modifiers(query: &Query, allow_table_clauses: bool) -> Result<&Select, Failure> {
    let SetExpr::Select(select) = query_body(query)? else {
        return Err(unsupported("expected one SELECT"));
    };
    check_select_clauses(select, allow_table_clauses)?;
    Ok(select)
}

fn check_select_clauses(select: &Select, allow_table_clauses: bool) -> Result<(), Failure> {
    let Select {
        select_token: _,
        optimizer_hints,
        distinct,
        select_modifiers: None,
        top: None,
        top_before_distinct: _,
        projection: _,
        exclude: None,
        into: None,
        from: _,
        lateral_views,
        prewhere: None,
        selection,
        connect_by,
        group_by,
        cluster_by,
        distribute_by,
        sort_by,
        having: None,
        named_window,
        qualify: None,
        window_before_qualify: _,
        value_table_mode: None,
        flavor: SelectFlavor::Standard,
    } = select
    else {
        return Err(unsupported("expected a plain SELECT projection"));
    };
    if matches!(distinct, Some(sqlparser_064::ast::Distinct::On(_)))
        || (!allow_table_clauses && selection.is_some())
    {
        return Err(unsupported("expected a plain SELECT projection"));
    }
    if !matches!(group_by, GroupByExpr::Expressions(items, modifiers)
        if modifiers.is_empty() && (items.is_empty() || allow_table_clauses))
        || !optimizer_hints.is_empty()
        || !lateral_views.is_empty()
        || !connect_by.is_empty()
        || !cluster_by.is_empty()
        || !distribute_by.is_empty()
        || !sort_by.is_empty()
        || !named_window.is_empty()
    {
        return Err(unsupported(
            "SELECT clauses are outside the generated projection",
        ));
    }
    Ok(())
}

pub fn bind_generated_projection(sql: &str) -> Result<BoundProjection, Failure> {
    let statements = parse_feldera(sql).map_err(parse_failure)?;
    bind_projection(sql, &statements, true)
}

/// Bind a scalar view over one directly declared table in the fixed S1 profile.
pub fn bind_scalar_projection(sql: &str) -> Result<BoundProjection, Failure> {
    let statements = parse_feldera(sql).map_err(parse_failure)?;
    bind_projection(sql, &statements, false)
}

#[derive(Deserialize)]
pub struct Submission {
    sql: String,
    many: bool,
    batch: u64,
}

/// Keep API submission boundaries and their visible source coordinates.
pub fn bind_scalar_submissions(
    submissions: &[Submission],
) -> Result<(BoundProjection, String), Failure> {
    let (statements, source) = parse_submissions(submissions, |_| {})?;
    let result = bind_projection(&source, &statements, false)?;
    Ok((result, source))
}

fn parse_submissions(
    submissions: &[Submission],
    mut record_start: impl FnMut(Location),
) -> Result<(Vec<Statement>, String), Failure> {
    let mut statements = Vec::new();
    let mut lines = Vec::new();
    let mut preceding_lines = 0;
    for submission in submissions {
        if submission.batch != 0 {
            return Err(unsupported("expected one compilation batch"));
        }
        let parsed = feldera_sql_parser::parse_at_with_starts(
            &submission.sql,
            preceding_lines,
            &mut record_start,
        )
        .map_err(parse_failure)?;
        if !submission.many && parsed.len() != 1 {
            return Err(parse_failure(
                "single-statement submission requires exactly one statement",
            ));
        }
        statements.extend(parsed);
        let trimmed = submission.sql.trim_end_matches('\n');
        if !trimmed.is_empty() || submission.sql.is_empty() {
            // Joining submissions adds LF, completing a terminal CRLF.
            let prior = trimmed.strip_suffix('\r').unwrap_or(trimmed);
            preceding_lines += feldera_sql_source::source_lines(prior).count() as u64;
            lines.extend(trimmed.split('\n'));
        }
    }
    Ok((statements, lines.join("\n")))
}

fn parse_failure(error: impl std::fmt::Display) -> Failure {
    Failure {
        category: "parse_error",
        message: error.to_string(),
        span: None,
        diagnostic_span: None,
        compiler_diagnostic: None,
        related_diagnostics: Vec::new(),
    }
}

fn resolved_name(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_lowercase()
    }
}

fn relation_ident(name: &ObjectName) -> Result<&Ident, Failure> {
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(ident)] => Ok(ident),
        _ => Err(unsupported("expected a local relation name")),
    }
}

fn local_name(name: &ObjectName) -> Result<&Ident, Failure> {
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(ident)] if ident.quote_style.is_none() => Ok(ident),
        _ => Err(unsupported("expected an unquoted local relation name")),
    }
}

fn system_relation(name: &str) -> bool {
    matches!(name, "now" | "error_view" | "feldera_error_table")
}

fn validate_plain_view(view: &sqlparser_064::ast::CreateView) -> Result<(), Failure> {
    if view.or_alter
        || view.or_replace
        || view.secure
        || view.name_before_not_exists
        || !view.cluster_by.is_empty()
        || view.comment.is_some()
        || view.with_no_schema_binding
        || view.if_not_exists
        || view.temporary
        || view.copy_grants
        || view.to.is_some()
        || view.params.is_some()
    {
        return Err(unsupported("expected a plain view declaration"));
    }
    Ok(())
}

fn bind_projection(
    sql: &str,
    statements: &[Statement],
    generated: bool,
) -> Result<BoundProjection, Failure> {
    if let Some(Statement::Upstream(last)) = statements.last()
        && matches!(last.as_ref(), Upstream::CreateView(view) if !view.columns.is_empty())
    {
        return Err(unsupported("explicit view columns require catalog binding"));
    }
    bind_query_projection(sql, statements, generated)
}

fn bind_query_projection(
    sql: &str,
    statements: &[Statement],
    generated: bool,
) -> Result<BoundProjection, Failure> {
    let [declarations @ .., Statement::Upstream(view)] = statements else {
        return Err(unsupported(
            "expected one table declaration followed by one view declaration",
        ));
    };
    if generated && declarations.len() != 1 {
        return Err(unsupported(
            "expected table declarations before the scalar view",
        ));
    }
    let Upstream::CreateView(view) = view.as_ref() else {
        return Err(unsupported("expected a trailing CREATE VIEW"));
    };
    let view_name = resolved_name(relation_ident(&view.name)?);
    if system_relation(&view_name) {
        return Err(unsupported("view name conflicts with a system relation"));
    }
    if generated {
        if view.name.to_string() != "v" {
            return Err(unsupported("outside the generated table/view declarations"));
        }
    } else {
        validate_plain_view(view)?;
        if !matches!(view.options, CreateTableOptions::None) {
            return Err(unsupported("view properties require catalog binding"));
        }
    }
    let select = plain_select(&view.query)?;
    let input = projection_input(select, generated)?;
    if generated && input.is_none() {
        return Err(unsupported("expected one table input"));
    }
    let mut tables = HashSet::new();
    let mut columns = input.is_none().then(Vec::new);
    for declaration in declarations {
        let Statement::Upstream(declaration) = declaration else {
            return Err(unsupported(
                "only plain table declarations can precede the scalar view",
            ));
        };
        let Upstream::CreateTable(table) = declaration.as_ref() else {
            return Err(unsupported(
                "only plain table declarations can precede the scalar view",
            ));
        };
        let declared = resolved_name(relation_ident(&table.name)?);
        if system_relation(&declared) || declared == view_name || !tables.insert(declared.clone()) {
            return Err(unsupported("ambiguous scalar projection relation name"));
        }
        let bound = bind_table_columns(table, generated)?;
        if input.as_ref().is_some_and(|input| input.name == declared) {
            columns = Some(bound);
        }
    }
    let columns = columns.ok_or_else(|| unsupported("scalar view requires a declared table"))?;
    let (expr, alias, projection_span) = match select.projection.as_slice() {
        [SelectItem::ExprWithAlias { expr, alias }] => (
            expr,
            Some(alias),
            projection_token_span(sql, select.select_token.0.span, alias.span)
                .unwrap_or_else(|| expr.span()),
        ),
        [SelectItem::UnnamedExpr(expr @ Expr::Identifier(ident))] if !generated => {
            (expr, Some(ident), ident.span)
        }
        [SelectItem::UnnamedExpr(expr @ Expr::CompoundIdentifier(parts))] if !generated => {
            (expr, parts.last(), expr.span())
        }
        [SelectItem::UnnamedExpr(expr)] if !generated => (expr, None, expr.span()),
        _ => return Err(unsupported("expected one named projection")),
    };
    let scope = ColumnScope {
        columns: &columns,
        qualifier: input
            .as_ref()
            .filter(|_| !generated)
            .map(|input| input.qualifier.as_str()),
        sql,
        preserve_parentheses: !generated,
        tokens: OnceCell::new(),
    };
    let (expression, projection_span, warning) = bind_projection_value(
        &scope,
        &IndexedSource::new(sql),
        expr,
        projection_span,
        input.is_none(),
    )?;
    Ok(BoundProjection {
        name: alias.map_or_else(|| "EXPR$0".into(), |ident| ident.value.clone()),
        result: expression.ty,
        table: input.map(|input| input.name),
        column_types: columns,
        expression,
        compiler_diagnostics: warning.into_iter().collect(),
        output_quoted: alias.is_none_or(|ident| ident.quote_style.is_some()),
        materialized_view: view.materialized,
        view_name,
        local_view: view.local.is_some(),
        projection_span,
    })
}

fn bind_projection_value(
    scope: &ColumnScope<'_>,
    source: &IndexedSource,
    expr: &Expr,
    projection_span: Span,
    constant: bool,
) -> Result<(BoundExpression, Span, Option<CompilerDiagnostic>), Failure> {
    let expression = bind(expr, scope, 0)
        .map_err(|failure| failure.with_compiler_diagnostic(source, Some(projection_span)))?;
    let projection_span = if !scope.preserve_parentheses {
        projection_span
    } else {
        from_span_array(cover(span(projection_span), expression.span))
    };
    let warning = projection_warning(&expression)
        .and_then(|(kind, message)| source.diagnostic(projection_span, kind, &message));
    let expression = if constant && !matches!(expression.kind, ExpressionKind::TypedLiteral { .. })
    {
        constant::fold(expression)?
    } else {
        expression
    };
    Ok((expression, projection_span, warning))
}

fn projection_input(select: &Select, generated: bool) -> Result<Option<TableInput>, Failure> {
    let [input] = select.from.as_slice() else {
        return if select.from.is_empty() {
            Ok(None)
        } else {
            Err(unsupported("expected at most one direct table input"))
        };
    };
    if !input.joins.is_empty() {
        return Err(unsupported("expected an unfiltered table scan"));
    }
    table_factor_input(&input.relation, generated).map(Some)
}

fn table_factor_input(factor: &TableFactor, generated: bool) -> Result<TableInput, Failure> {
    let TableFactor::Table {
        name,
        alias,
        args: None,
        with_hints,
        optimizer_hints,
        version: None,
        with_ordinality: false,
        partitions,
        json_path: None,
        sample: None,
        index_directives,
        inheritance: None,
    } = factor
    else {
        return Err(unsupported("expected a direct table input"));
    };
    if !with_hints.is_empty()
        || !optimizer_hints.is_empty()
        || !partitions.is_empty()
        || !index_directives.is_empty()
    {
        return Err(unsupported("expected an unfiltered table scan"));
    }
    let name = resolved_name(relation_ident(name)?);
    let qualifier = match alias {
        None => name.clone(),
        Some(alias)
            if !generated
                && alias.columns.is_empty()
                && alias.at.is_none()
                && alias.name.quote_style.is_none() =>
        {
            alias.name.value.to_lowercase()
        }
        Some(_) => return Err(unsupported("expected a plain table alias")),
    };
    Ok(TableInput { name, qualifier })
}

fn bind_table_columns(
    table: &sqlparser_064::ast::CreateTable,
    generated: bool,
) -> Result<Vec<Column>, Failure> {
    if !matches!(table.table_options, CreateTableOptions::None) {
        return Err(unsupported("table properties require catalog binding"));
    }
    if !table.constraints.is_empty()
        || table.columns.iter().any(|col| {
            col.options
                .iter()
                .any(|opt| !matches!(opt.option, ColumnOption::NotNull | ColumnOption::Null))
        })
    {
        return Err(unsupported("column attributes require catalog binding"));
    }
    map_table_columns(table, generated, |column, nullable| {
        if !generated && column.name.quote_style.is_some() {
            return Err(unsupported(
                "expected an unquoted column in the scalar probe",
            ));
        }
        Ok(Column {
            name: column.name.value.clone(),
            ty: checked_type(&column.data_type, nullable)?,
            quoted: column.name.quote_style.is_some(),
        })
    })
}

fn map_table_columns<T>(
    table: &sqlparser_064::ast::CreateTable,
    generated: bool,
    mut bind_column: impl FnMut(&sqlparser_064::ast::ColumnDef, bool) -> Result<T, Failure>,
) -> Result<Vec<T>, Failure> {
    if table.columns.is_empty() || table.query.is_some() {
        return Err(unsupported("expected a table with explicit scalar columns"));
    }
    if generated {
        if table.name.to_string() != "t" || table.columns.len() > 2 {
            return Err(unsupported("outside the generated table declaration"));
        }
    } else {
        let plain = CreateTableBuilder::new(table.name.clone())
            .columns(table.columns.clone())
            .constraints(table.constraints.clone())
            .table_options(table.table_options.clone())
            .build();
        if table != &plain {
            return Err(unsupported("expected a plain table declaration"));
        }
    }
    let mut identifiers = HashSet::new();
    table
        .columns
        .iter()
        .map(|column| {
            let mut nullable = true;
            for option in &column.options {
                match &option.option {
                    ColumnOption::NotNull => nullable = false,
                    ColumnOption::Null if !generated => nullable = true,
                    ColumnOption::PrimaryKey(_)
                    | ColumnOption::Default(_)
                    | ColumnOption::Lateness { .. }
                        if !generated => {}
                    _ => {
                        return Err(unsupported(
                            "column option outside the scalar table declaration",
                        ));
                    }
                }
            }
            if !generated && !identifiers.insert(resolved_name(&column.name)) {
                return Err(unsupported("duplicate column in table declaration"));
            }
            bind_column(column, nullable)
        })
        .collect()
}

fn projection_warning(expression: &BoundExpression) -> Option<(DiagnosticKind, String)> {
    use DiagnosticKind::{FloatingPointEquality, Noop, UselessOperation};
    let ExpressionKind::Function { name, operands } = &expression.kind else {
        return None;
    };
    let left = operands.first()?;
    let is_integer = matches!(left.ty.kind, Kind::Integer { .. });
    let is_null =
        matches!(&left.kind, ExpressionKind::TypedLiteral { literal, .. } if literal == "NULL");
    match name.as_str() {
        "CEIL" | "FLOOR" if is_integer && !is_null => Some((
            Noop,
            format!(
                "Function '{}' applied to integer arguments is useless.",
                name.to_ascii_lowercase()
            ),
        )),
        "ROUND" | "TRUNCATE" if is_integer => Some((
            UselessOperation,
            format!(
                "'{}' applied to integer value does nothing",
                name.to_ascii_lowercase()
            ),
        )),
        "NULLIF"
            if operands
                .iter()
                .any(|arg| matches!(arg.ty.kind, Kind::Real | Kind::Double)) =>
        {
            Some((
                FloatingPointEquality,
                "'NULLIF' compares floating point values for equality.".into(),
            ))
        }
        _ => None,
    }
}

/// Token boundaries retain punctuation absent from the AST expression span.
fn projection_token_span(sql: &str, select: Span, alias: Span) -> Option<Span> {
    let tokens = feldera_sql_parser::source_tokens(sql).ok()?;
    let mut projection = tokens.iter().filter(|token| {
        !matches!(token.token, Token::Whitespace(_))
            && token.span.start >= select.end
            && token.span.end <= alias.start
    });
    let first = projection.next()?;
    let mut last = projection.next_back().unwrap_or(first);
    if matches!(&last.token, Token::Word(word) if word.quote_style.is_none() && word.keyword == Keyword::AS)
    {
        last = projection.next_back().unwrap_or(first);
    }
    Some(Span {
        start: first.span.start,
        end: last.span.end,
    })
}

struct IndexedSource<'a> {
    positions: feldera_sql_source::SourceIndex<'a>,
    diagnostic_line_count: usize,
}

impl<'a> IndexedSource<'a> {
    fn new(sql: &'a str) -> Self {
        let positions = feldera_sql_source::SourceIndex::new(sql);
        let trimmed = sql.trim_end_matches('\n');
        let trailing_lfs = sql.len() - trimmed.len();
        // Trimming the LF from CRLF leaves the CR as a line break.
        let removed = trailing_lfs - usize::from(trailing_lfs > 0 && trimmed.ends_with('\r'));
        let diagnostic_line_count = positions.lines().len() - removed;
        Self {
            positions,
            diagnostic_line_count,
        }
    }

    fn diagnostic(
        &self,
        Span { start, end }: Span,
        kind: DiagnosticKind,
        message: &str,
    ) -> Option<CompilerDiagnostic> {
        let range = feldera_sql_source::SourceRange::from_character_span(
            &self.positions,
            (start.line, start.column),
            (end.line, end.column),
        )?;
        let lines = &self.positions.lines()[..self.diagnostic_line_count];
        if range.end_line_number as usize > lines.len() {
            return None;
        }
        let warning = !matches!(
            kind,
            DiagnosticKind::CompilationError
                | DiagnosticKind::InvalidStringLiteral
                | DiagnosticKind::ReservedName
                | DiagnosticKind::UnsupportedColumnType
                | DiagnosticKind::DuplicateKey
        );
        CompilerDiagnostic::at(range, lines, warning, kind.error_type(), message).ok()
    }
}

impl CompilerDiagnostic {
    fn at(
        range: feldera_sql_source::SourceRange,
        lines: &[&str],
        warning: bool,
        class: &str,
        message: &str,
    ) -> Result<Self, &'static str> {
        Ok(Self {
            warning,
            error_type: class.into(),
            message: message.into(),
            snippet: range.snippet(lines)?,
            start_line_number: range.start_line_number as usize,
            start_column: range.start_column as usize,
            end_line_number: range.end_line_number as usize,
            end_column: range.end_column as usize,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn indexed_diagnostic_preserves_trailing_line_context() {
        for ending in ["", "\n", "\n\n", "\r", "\r\n", "\r\n\n", "\n\r\n"] {
            let sql = format!("first\na🌱{ending}");
            let source = IndexedSource::new(&sql);
            let diagnostic = source
                .diagnostic(
                    from_span_array([2, 2, 2, 3]),
                    DiagnosticKind::CompilationError,
                    "error",
                )
                .unwrap();
            let lines: Vec<_> =
                feldera_sql_source::source_lines(sql.trim_end_matches('\n')).collect();
            let range = feldera_sql_source::SourceRange {
                start_line_number: 2,
                start_column: 2,
                end_line_number: 2,
                end_column: 3,
            };
            assert_eq!(
                diagnostic.snippet,
                range.snippet(&lines).unwrap(),
                "{ending:?}"
            );
        }
    }

    #[test]
    fn membership_filters_preserve_the_outer_bag() {
        use feldera_sql_rel_model::relation_properties::{JoinKind, Properties};
        for right in [
            "SELECT * FROM UNNEST(ARRAY[3,5,5])",
            "SELECT n FROM allowed",
        ] {
            let sql = format!(
                "CREATE TABLE items(n BIGINT, s BIGINT); CREATE TABLE allowed(n BIGINT);
                CREATE VIEW v AS SELECT n, s FROM items WHERE s IS NOT NULL AND n IN ({right});"
            );
            let p = bind_sql("membership".into(), &sql).unwrap();
            let root = *p.producers.roots.last().unwrap() as usize;
            let join = p.producers.relations[root].inputs[0] as usize;
            assert!(matches!(
                p.properties.relations[join].fields,
                Properties::Join {
                    join_kind: JoinKind::Inner,
                    ..
                }
            ));
            let inputs = &p.producers.relations[join].inputs;
            assert!(matches!(
                p.properties.relations[inputs[0] as usize].fields,
                Properties::Filter { .. }
            ));
            assert!(
                matches!(&p.properties.relations[inputs[1] as usize].fields, Properties::Aggregate {group,calls,..} if group == &[0] && calls.is_empty())
            );
        }
    }

    #[test]
    fn membership_deduplicates_only_when_the_subquery_can_repeat_a_value() {
        use feldera_sql_rel_model::relation_properties::Properties;

        for (right, aggregates) in [
            ("SELECT MAX(n) FROM allowed", 1),
            ("SELECT n FROM allowed GROUP BY n", 1),
            ("SELECT MAX(n) FROM allowed GROUP BY g", 2),
        ] {
            let query = format!(
                "CREATE TABLE items(n INT); CREATE TABLE allowed(n INT, g INT);
                 CREATE VIEW v AS SELECT n FROM items WHERE n IN ({right});"
            );
            let program = bind_sql("membership".into(), &query).unwrap();
            assert_eq!(
                program
                    .properties
                    .relations
                    .iter()
                    .filter(|r| matches!(r.fields, Properties::Aggregate { .. }))
                    .count(),
                aggregates,
                "{right}"
            );
        }
    }

    #[test]
    fn filters_on_a_derived_boolean_evaluate_it_at_its_input() {
        use feldera_sql_rel_model::expression_objects::ObjectKind;
        use feldera_sql_rel_model::relation_properties::Properties;
        for (select, extra, pushed) in [
            ("k", "", true),
            ("k, keep", "", false),
            ("k, quotient", ", 20/i AS quotient", false),
        ] {
            let sql = format!(
                "CREATE TABLE t(i INT, k INT NOT NULL); CREATE VIEW v AS SELECT {select}
                 FROM (SELECT k, i > 2 AS keep{extra} FROM t) d WHERE keep;"
            );
            let p = bind_sql("filter".into(), &sql).unwrap();
            let filter = p
                .properties
                .relations
                .iter()
                .position(|r| matches!(r.fields, Properties::Filter { .. }))
                .unwrap();
            let source = p.producers.relations[filter].inputs[0] as usize;
            assert_eq!(
                matches!(
                    p.properties.relations[source].fields,
                    Properties::Scan { .. }
                ),
                pushed,
                "{sql}"
            );
            let root = p.expressions.relation_uses[filter].roots[0];
            assert_eq!(
                matches!(
                    p.expressions.expressions[root.0 as usize].kind,
                    ObjectKind::Call { .. }
                ),
                pushed,
                "{sql}"
            );
        }
    }

    #[test]
    fn outer_join_filters_distinguish_padded_rows_from_matching_nulls() {
        use feldera_sql_rel_model::relation_properties::{JoinKind, Properties};

        for (predicate, join_kind, keep_distinct) in [
            ("d.k IS NULL", JoinKind::Left, false),
            ("d.k IS NULL AND d.flag IS NULL", JoinKind::Left, false),
            ("d.flag IS NULL", JoinKind::Left, true),
            ("d.k IS NULL OR d.flag IS NULL", JoinKind::Left, true),
            ("d.k IS NULL OR l.k > 1", JoinKind::Left, true),
            ("d.k IS NOT NULL", JoinKind::Inner, true),
        ] {
            let sql = format!(
                "CREATE TABLE l(k INT NOT NULL); CREATE TABLE r(k INT NOT NULL, flag INT);
                 CREATE VIEW v AS SELECT l.k FROM l
                 LEFT JOIN (SELECT DISTINCT k, flag FROM r) d ON l.k=d.k WHERE {predicate};"
            );
            let p = bind_sql("outer join".into(), &sql).unwrap();
            assert!(p.properties.relations.iter().any(|r|
                matches!(&r.fields, Properties::Join { join_kind: k, .. } if *k == join_kind)
            ), "{predicate}");
            assert_eq!(
                p.properties
                    .relations
                    .iter()
                    .any(|r| matches!(r.fields, Properties::Aggregate { .. })),
                keep_distinct,
                "{predicate}"
            );
        }
    }

    #[test]
    fn prunes_a_left_join_only_when_the_equality_key_is_unique_and_the_right_row_is_unused() {
        use feldera_sql_rel_model::relation_properties::Properties;

        for (output, on, keep_join) in [
            ("a.id", "a.id=d.k AND a.g=d.g", false),
            ("a.id", "a.id=d.k", true),
            ("d.k", "a.id=d.k AND a.g=d.g", true),
            ("a.id + 1", "a.id=d.k AND a.g=d.g", false),
            ("d.k + 1", "a.id=d.k AND a.g=d.g", true),
        ] {
            let sql = format!(
                "CREATE TABLE a(id INT, g INT); CREATE TABLE b(k INT, g INT);
                 CREATE VIEW v AS SELECT {output} FROM a
                 LEFT JOIN (SELECT DISTINCT k, g FROM b) AS d ON {on};"
            );
            let program = bind_sql("unused join".into(), &sql).unwrap();
            assert_eq!(
                program
                    .properties
                    .relations
                    .iter()
                    .any(|relation| matches!(relation.fields, Properties::Join { .. })),
                keep_join,
                "{output} ON {on}"
            );
        }
    }

    #[test]
    fn lateral_unnest_keeps_left_fields_and_expands_the_selected_collection() {
        use feldera_sql_rel_model::relation_properties::Properties;
        let sql = "CREATE TABLE orders(id INT, tags VARCHAR ARRAY);
            CREATE VIEW v AS SELECT o.id, element, n FROM orders AS o
            CROSS JOIN UNNEST(o.tags) WITH ORDINALITY AS u(element,n);";
        let p = bind_sql("unnest".into(), sql).unwrap();
        assert!(p.properties.relations.iter().any(|r| matches!(&r.fields, Properties::Uncollect {
            passthrough, collections, ordinality: true,.. } if passthrough == &[0,1] && collections == &[1])));
        assert!(
            p.statements
                .last()
                .unwrap()
                .source()
                .statement_text
                .contains("UNNEST(`o`.`tags`) WITH ORDINALITY")
        );
    }

    #[test]
    fn constant_false_over_values_keeps_the_projection_type() {
        use feldera_sql_rel_model::relation_properties::Properties;
        let sql = "CREATE VIEW v AS SELECT CAST(NULL AS BIGINT) AS n FROM (VALUES (1)) AS u(k) WHERE FALSE;";
        let p = bind_sql("filtered values".into(), sql).unwrap();
        let output = p.producers.roots.last().copied().unwrap() as usize;
        assert!(matches!(
            p.properties.relations[output].fields,
            Properties::Values { tuples: 0 }
        ));
        assert!(
            p.catalog
                .schemas
                .last()
                .unwrap()
                .columns
                .iter()
                .any(|c| c.name.name == "n")
        );
    }

    #[test]
    fn having_reads_the_grouped_boolean_and_the_projection_reads_the_grouped_minimum() {
        use feldera_sql_rel_model::{
            operators::OperatorObject,
            relation_properties::{OptionalName, Properties},
        };
        let sql = "CREATE FUNCTION keep_value(i BIGINT) RETURNS BIGINT AS i;
            CREATE TABLE t(k INT, n BIGINT, active BOOLEAN);
            CREATE VIEW v AS SELECT k, keep_value(NULLIF(MIN(n), 9)) AS x
                FROM t GROUP BY k HAVING NOT BOOL_OR(active);";
        let p = bind_sql("grouped".into(), sql).unwrap();
        let root = *p.producers.roots.last().unwrap() as usize;
        assert!(matches!(
            p.properties.relations[root].fields,
            Properties::Project { .. }
        ));
        let filter = p.producers.relations[root].inputs[0] as usize;
        assert!(matches!(
            p.properties.relations[filter].fields,
            Properties::Filter { .. }
        ));
        let group = p.producers.relations[filter].inputs[0] as usize;
        let Properties::Aggregate { calls, .. } = &p.properties.relations[group].fields else {
            panic!("expected grouped input")
        };
        assert_eq!(calls.len(), 2);
        for (call, key) in calls
            .iter()
            .zip(["SqlStdOperatorTable.MIN", "SqlLibraryOperators.BOOL_OR"])
        {
            assert!(matches!(call.name, OptionalName::Absent {}));
            assert!(
                matches!(&p.expressions.operator_objects[call.operator.0 as usize], OperatorObject::Builtin { key: actual, .. } if actual == key)
            );
        }
    }

    #[test]
    fn chained_left_joins_keep_the_earlier_null_extension() {
        use feldera_sql_rel_model::{relation_properties::Properties, types::TypeKind};
        let sql = "CREATE TABLE t(k INT NOT NULL);
            CREATE VIEW v AS SELECT l.k, m.k AS m, COALESCE(r.k, l.k) AS r FROM t l
            LEFT JOIN t m ON FALSE LEFT JOIN t r ON m.k = r.k WHERE r.k IS NULL;";
        let program = bind_sql("joins".into(), sql).unwrap();
        let rows = &program.table.type_table.types;
        let joins: Vec<_> = program
            .properties
            .relations
            .iter()
            .zip(&program.producers.relations)
            .filter(|(p, _)| matches!(p.fields, Properties::Join { .. }))
            .collect();
        assert_eq!(joins.len(), 2);
        let TypeKind::Row { fields, .. } = &rows[joins[0].1.row.0 as usize].kind else {
            panic!("expected join row")
        };
        assert_eq!(
            fields
                .iter()
                .map(|f| rows[f.ty.0 as usize].nullable)
                .collect::<Vec<_>>(),
            [false, true, true]
        );
        let columns = &program.catalog.schemas.last().unwrap().columns;
        assert_eq!(
            columns
                .iter()
                .map(|f| rows[f.ty.0 as usize].nullable)
                .collect::<Vec<_>>(),
            [false, true, false]
        );
    }

    #[test]
    fn derived_filters_substitute_fixed_values_in_the_projected_row() {
        use feldera_sql_rel_model::{expression_objects::ObjectKind, literals::LiteralValue};

        for (predicate, rank, key) in [
            ("n = 1", Some("1"), None),
            ("2 = n", Some("2"), None),
            ("n <= 2", None, None),
            ("k = 3", None, Some("3")),
            ("k IS NULL", None, Some("NULL")),
        ] {
            let sql = format!(
                "CREATE TABLE t(k INT, b INT, d INT);
                 CREATE VIEW v AS SELECT k,n FROM
                 (SELECT b, ROW_NUMBER() OVER (PARTITION BY k ORDER BY d,b) AS n,k FROM t) q
                 WHERE {predicate};"
            );
            let p = bind_sql("filtered window".into(), &sql).unwrap();
            let output = *p.producers.roots.last().unwrap() as usize;
            let fields = &p.expressions.relation_uses[output].roots;
            assert_eq!(fields.len(), 2);
            for ((&root, nullable), expected) in fields.iter().zip([true, false]).zip([key, rank]) {
                let expr = &p.expressions.expressions[root.0 as usize];
                assert_eq!(
                    p.table.type_table.types[expr.ty.0 as usize].nullable,
                    nullable
                );
                // Equality on a nullable input can yield a required literal
                // wrapped in a cast to the declared output type.
                let value = match &expr.kind {
                    ObjectKind::Call { arguments, .. } => p.expressions.literal(arguments[0]),
                    _ => p.expressions.literal(root),
                };
                let actual = value.map(|v| match &v.value {
                    LiteralValue::Integer { value } => value.as_str(),
                    LiteralValue::Null {} => "NULL",
                    other => panic!("unexpected literal {other:?}"),
                });
                assert_eq!(actual, expected, "{predicate}");
                if expected.is_none() {
                    assert!(
                        matches!(expr.kind, ObjectKind::InputRef { .. }),
                        "{predicate}"
                    );
                }
            }
        }
    }

    #[test]
    fn ranks_a_derived_input_against_the_current_timestamp() {
        use feldera_sql_rel_model::relation_properties::Properties;
        let sql = "CREATE TABLE t(g INT, ts TIMESTAMP);
            CREATE VIEW v AS SELECT g, ROW_NUMBER() OVER (
            PARTITION BY g ORDER BY CASE WHEN ts < COALESCE(
            TIMESTAMPADD(MILLISECOND, CAST(NULL AS BIGINT), TIMESTAMP '1970-01-01 00:00:00'), NOW())
            THEN ts ELSE CAST(NULL AS TIMESTAMP) END DESC) AS rn
            FROM (SELECT g,ts FROM t WHERE g IS NOT NULL) a;";
        let program = bind_sql("derived rank".into(), sql).unwrap();
        let group = program
            .properties
            .relations
            .iter()
            .find_map(|p| match &p.fields {
                Properties::Window { groups } => groups.first(),
                _ => None,
            })
            .unwrap();
        assert_eq!(group.keys, [0]);
        // The window receives g and its computed key. The projection reads ts.
        assert_eq!(group.collation[0].field, 1);
    }

    #[test]
    fn joins_a_ranked_input_to_a_grouped_query() {
        use feldera_sql_rel_model::{
            relation_metadata::{Direction, NullOrder},
            relation_properties::Properties,
        };
        let sql = "CREATE TABLE events(g INT, n BIGINT, t BIGINT); CREATE VIEW v AS
            SELECT r.g, a.n FROM (SELECT e.*, ROW_NUMBER() OVER (
                PARTITION BY g ORDER BY t DESC, COALESCE(n, -1) DESC) AS rn
                FROM events e WHERE n IS NOT NULL AND t IS NOT NULL) r
            JOIN (SELECT g, MIN(n) AS n FROM events GROUP BY g) a ON r.g = a.g WHERE r.rn = 1;";
        let program = bind_sql("rank".into(), sql).unwrap();
        let group = program
            .properties
            .relations
            .iter()
            .find_map(|relation| match &relation.fields {
                Properties::Window { groups } => groups.first(),
                _ => None,
            })
            .unwrap();
        assert_eq!(group.keys, [0]);
        assert_eq!(
            group
                .collation
                .iter()
                .map(|key| key.field)
                .collect::<Vec<_>>(),
            [2, 3]
        );
        assert!(
            group
                .collation
                .iter()
                .all(|key| key.direction == Direction::Descending
                    && key.null_direction == NullOrder::Last)
        );
        assert!(
            program
                .properties
                .relations
                .iter()
                .any(|r| matches!(r.fields, Properties::Join { .. }))
        );
    }

    #[test]
    fn common_table_names_are_local_to_the_query_that_declares_them() {
        let declarations = "CREATE TABLE t(x INT); CREATE VIEW v AS \
                            WITH c(k) AS (SELECT x FROM t) SELECT k FROM c;";
        assert!(bind_sql("test".into(), declarations).is_ok());
        for query in ["SELECT * FROM c", "SELECT k FROM t", "SELECT x FROM v"] {
            let sql = format!("{declarations} CREATE VIEW w AS {query};");
            assert!(bind_sql("test".into(), &sql).is_err(), "{query}");
        }
    }

    #[test]
    fn generated_subquery_aliases_follow_validation_order_and_include_nested_delimiters() {
        let sql = "CREATE TABLE t(x INT, y INT); CREATE VIEW v AS \
                   SELECT * FROM (SELECT * FROM (SELECT x FROM t));";
        let program = bind_sql("test".into(), sql).unwrap();
        let root = *program.producers.roots.last().unwrap() as usize;
        let hints = &program.properties.relations[root].metadata.hints;
        let table_end = sql.rfind("FROM t").unwrap() + "FROM t".len();
        assert_eq!(hints.len(), 2);
        assert_eq!(hints[0].list, ["EXPR$1"]);
        assert_eq!(hints[0].position.end_column as usize, table_end);
        assert_eq!(hints[1].list, ["EXPR$0"]);
        assert_eq!(hints[1].position.end_column as usize, table_end + 1);
    }

    #[test]
    fn alias_hints_survive_only_on_projections_preserved_by_filter_inference() {
        for (predicate, retained) in [("x=1", false), ("y=1", true)] {
            let sql = format!(
                "CREATE TABLE t(x INT,y INT); CREATE VIEW v AS \
                WITH c AS (SELECT x FROM t WHERE {predicate}) SELECT * FROM c;"
            );
            let program = bind_sql("test".into(), &sql).unwrap();
            let root = *program.producers.roots.last().unwrap() as usize;
            let hints = &program.properties.relations[root].metadata.hints;
            assert_eq!(hints.iter().any(|hint| hint.list == ["c"]), retained);
        }
    }

    #[test]
    fn table_names_conflicting_with_scalar_functions_have_a_product_diagnostic() {
        let error = bind_sql("test".into(), "CREATE TABLE LoG(x INT);").unwrap_err();
        assert_eq!(error.category, "reserved_name");
        let message = error.compiler_diagnostic.unwrap();
        assert!(!message.warning);
        assert_eq!(message.error_type, "Reserved name");
        assert_eq!((message.start_column, message.end_column), (14, 16));
        assert_eq!(
            message.message,
            "Table 'log' has the same name as a predefined function"
        );
        assert!(bind_sql("test".into(), "CREATE TABLE measurements(x INT);").is_ok());
    }

    #[test]
    fn routine_name_errors_point_to_the_offending_identifier() {
        for (signature, token, kind, name, reason) in [
            (
                "FUNCTION f(TYPE INT)",
                "TYPE",
                "Parameter",
                "type",
                "is reserved in Rust",
            ),
            (
                r#"FUNCTION "type"(x INT)"#,
                r#""type""#,
                "Function",
                "type",
                "is reserved in Rust",
            ),
            (
                r#"LINEAR AGGREGATE "bad-name"(x INT)"#,
                r#""bad-name""#,
                "Aggregate",
                "bad-name",
                "can contain only letters",
            ),
            (
                r#"LINEAR AGGREGATE a("9bad" INT)"#,
                r#""9bad""#,
                "Parameter",
                "9bad",
                "can contain only letters",
            ),
        ] {
            let sql = format!("CREATE {signature} RETURNS INT;");
            let message = bind_sql("test".into(), &sql)
                .unwrap_err()
                .compiler_diagnostic
                .unwrap();
            assert_eq!(message.error_type, "Illegal name");
            assert!(
                message
                    .message
                    .starts_with(&format!("{kind} name '{name}' {reason}")),
                "{message:?}"
            );
            let start = sql.find(token).unwrap() + 1;
            assert_eq!(
                (message.start_column, message.end_column),
                (start, start + token.len() - 1)
            );
        }
        assert!(
            bind_sql(
                "test".into(),
                r#"CREATE FUNCTION "TYPE"("é2" INT) RETURNS INT;"#
            )
            .is_ok()
        );
    }

    #[test]
    fn resolves_column_and_preserves_literal_null_and_coercion() {
        let bound = bind_generated_projection(
            "CREATE TABLE t(a CHAR(5) NOT NULL);\nCREATE VIEW v AS SELECT NULLIF(a, CAST(NULL AS CHAR(1))) AS result FROM t",
        ).unwrap();
        assert!(bound.result.nullable);
        let ExpressionKind::Function { operands, .. } = bound.expression.kind else {
            panic!("expected a function")
        };
        assert!(matches!(
            operands[0].kind,
            ExpressionKind::Column { ordinal: 0 }
        ));
        assert!(
            matches!(operands[1].kind, ExpressionKind::TypedLiteral { ref literal, .. } if literal == "NULL")
        );
        assert_eq!(operands[0].span[0], 2);
    }

    #[test]
    fn rejected_expression_keeps_the_source_span() {
        let error = bind_generated_projection(
            "CREATE TABLE t(a BOOLEAN);\nCREATE VIEW v AS SELECT ABS(a) AS result FROM t",
        )
        .unwrap_err();
        assert_eq!(error.category, "type_rejection");
        assert_eq!(error.span.unwrap()[0], 2);
    }

    #[test]
    fn generated_type_errors_retain_the_full_projection_token_range() {
        for (projection, end_column) in [
            ("ABS(CAST(TRUE AS BOOLEAN))", 50),
            ("(a) + (CAST(TRUE AS BOOLEAN))", 53),
            ("CEIL(a)", 31),
        ] {
            let sql = format!(
                "CREATE TABLE t(a BOOLEAN NOT NULL);\nCREATE VIEW v AS SELECT {projection} AS result FROM t;"
            );
            let failure = bind_generated_projection(&sql).unwrap_err();
            let diagnostic = failure.compiler_diagnostic.unwrap();
            assert_eq!(diagnostic.error_type, "Compilation error");
            assert!(!diagnostic.warning);
            assert_eq!(
                (diagnostic.start_line_number, diagnostic.end_line_number),
                (2, 2)
            );
            assert_eq!(
                (diagnostic.start_column, diagnostic.end_column),
                (25, end_column)
            );
            assert_eq!(
                diagnostic.snippet,
                format!(
                    "    1|CREATE TABLE t(a BOOLEAN NOT NULL);\n    2|CREATE VIEW v AS SELECT {projection} AS result FROM t;\n{}{}\n",
                    " ".repeat(30),
                    "^".repeat(end_column - 24)
                )
            );
        }
    }

    #[test]
    fn generated_warning_rules_preserve_type_and_null_behavior() {
        for (projection, expected) in [
            ("CEIL(a)", Some("Noop")),
            ("CEIL(CAST(NULL AS INTEGER))", None),
            ("ROUND(CAST(NULL AS INTEGER))", Some("Useless operation")),
            ("NULLIF(a, b)", Some("Floating point equality")),
            ("NULLIF(a, a)", None),
        ] {
            let sql = format!(
                "CREATE TABLE t(a INTEGER, b REAL);\nCREATE VIEW v AS SELECT {projection} AS result FROM t;"
            );
            let bound = bind_generated_projection(&sql).unwrap();
            let warning = bound.compiler_diagnostics.first();
            assert_eq!(warning.map(|warning| warning.error_type.as_str()), expected);
            if let Some(warning) = warning {
                assert!(warning.warning);
                assert_eq!(warning.start_column, 25);
                assert_eq!(warning.end_column, 24 + projection.len());
            }
        }
    }

    #[test]
    fn constant_projection_uses_checked_arithmetic() {
        let bound = bind_scalar_projection("CREATE VIEW v AS SELECT 1 + 2 * 3;").unwrap();
        assert!(matches!(
            bound.expression.kind,
            ExpressionKind::FoldedLiteral {
                value: feldera_sql_rel_model::literals::LiteralValue::Integer { value }
            } if value == "7"
        ));
        let overflow = bind_scalar_projection("CREATE VIEW v AS SELECT 2147483647 + 1;").unwrap();
        assert!(matches!(
            overflow.expression.kind,
            ExpressionKind::Binary { operator: "+", .. }
        ));
    }

    #[test]
    fn alias_replaces_the_table_qualifier() {
        let prefix = "CREATE TABLE t (id INTEGER); CREATE VIEW v AS ";
        let bound = bind_scalar_projection(&format!("{prefix}SELECT a.id FROM t AS a;"))
            .expect("alias resolves the column");
        assert_eq!(bound.name, "id");
        assert!(matches!(
            bound.expression.kind,
            ExpressionKind::Column { ordinal: 0 }
        ));
        let failure = bind_scalar_projection(&format!("{prefix}SELECT t.id FROM t AS a;"))
            .expect_err("alias hides the table qualifier");
        assert_eq!(failure.category, "outside_scope");
    }

    #[test]
    fn unqualified_niladic_function_takes_precedence_over_a_column() {
        let sql = "CREATE TABLE events(user INT);\nCREATE VIEW v AS SELECT user FROM events;";
        let failure = bind_scalar_projection(sql).unwrap_err();
        assert_eq!(failure.category, "unsupported_niladic_function");
        let diagnostic = failure.compiler_diagnostic.unwrap();
        assert_eq!(diagnostic.error_type, "Compilation error");
        assert!(!diagnostic.warning);
        assert_eq!(
            (diagnostic.start_line_number, diagnostic.start_column),
            (2, 25)
        );
        assert_eq!(diagnostic.end_column, 28);
        assert_eq!(
            diagnostic.snippet,
            "    1|CREATE TABLE events(user INT);\n    2|CREATE VIEW v AS SELECT user FROM events;\n                              ^^^^\n"
        );
    }

    #[test]
    fn refuses_query_modifiers_instead_of_dropping_them() {
        for query in [
            "SELECT DISTINCT a AS result FROM t",
            "SELECT a AS result FROM t LIMIT 1",
        ] {
            let error = bind_generated_projection(&format!(
                "CREATE TABLE t(a INTEGER); CREATE VIEW v AS {query}"
            ))
            .unwrap_err();
            assert_eq!(error.category, "outside_scope");
        }
    }
}
