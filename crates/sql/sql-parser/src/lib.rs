//! Feldera SQL syntax and source locations.
//!
//! The returned statements preserve Feldera-specific declarations and the
//! upstream typed syntax for ordinary SQL. Catalog resolution belongs to the binder.

#![forbid(unsafe_code)]

#[cfg(test)]
mod aggregate_tests;
mod aggregates;
mod ast_fields;
mod attributes;
mod collections;
mod create_type;
pub use create_type::{Attribute, CreateType, TypeDefinition};
mod datetime_difference;
mod ddl;
mod decimal;
pub use decimal::plain_decimal;
mod diagnostic;
mod dml;
pub use diagnostic::{SyntaxDiagnostic, syntax_diagnostic};
mod expression_policy;
mod interval;
mod functions;
pub use functions::{CreateAggregate, RoutineSignature};
mod grammar;
mod hints;
mod lambda;
mod lateness;
mod pagination;
mod pivot;
mod predicates;
mod projection;
mod reject;
mod relations;
mod query;
mod quoted_array;
pub(crate) mod reserved;
mod settings;
mod sql_json;
mod statements;
mod unparse;
pub use unparse::emit_statements;
mod string_literals;
mod substring;
mod table_sample;
mod temporal_types;
mod translate;
mod trim;
mod type_policy;
mod unicode;
mod values;

pub use settings::SettingScope;
pub use statements::{
    ExplainDepth, ExplainDetail, ExplainFormat, ExplainPlan, Statement, ViewColumn,
};

#[derive(Debug)]
pub struct FelderaDialect;

/// Reserved identifiers in the Feldera grammar.
pub fn reserved_keywords() -> &'static [&'static str] {
    reserved::RESERVED
}
use sqlparser_064::{
    ast::{
        ArrayElemTypeDef, ColumnOption, DataType, Expr, IllFormedUtf16,
        Statement as UpstreamStatement, StructBracketKind, StructField, Utf16LiteralStyle,
    },
    dialect::Dialect,
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::{Token, TokenWithSpan},
};

impl Dialect for FelderaDialect {
    fn recognizes_end_exec_keyword(&self) -> bool {
        true
    }

    fn supports_qualified_wildcard_operand(&self) -> bool {
        true
    }

    fn supports_format_json(&self) -> bool {
        true
    }

    fn supports_rlike_escape(&self) -> bool {
        true
    }

    fn is_bare_escape_alias(&self, next: &Token) -> bool {
        matches!(
            next,
            Token::EOF | Token::SemiColon | Token::Comma | Token::RParen
        ) || matches!(next, Token::Word(w) if matches!(w.keyword, Keyword::FROM | Keyword::WHERE
                | Keyword::GROUP | Keyword::HAVING | Keyword::WINDOW | Keyword::QUALIFY
                | Keyword::ORDER | Keyword::LIMIT | Keyword::OFFSET | Keyword::FETCH
                | Keyword::UNION | Keyword::EXCEPT | Keyword::INTERSECT))
    }

    fn null_treatment_precedes_grouping(&self) -> bool {
        true
    }

    fn supports_within_distinct(&self) -> bool {
        true
    }

    fn supports_cross_join_constraint(&self) -> bool {
        true
    }

    fn parse_join_constraint(
        &self,
        parser: &mut Parser,
        natural: bool,
    ) -> Option<Result<sqlparser_064::ast::JoinConstraint, ParserError>> {
        Some(relations::join_constraint(parser, natural))
    }

    fn parse_table_sample(
        &self,
        parser: &mut Parser,
        modifier: sqlparser_064::ast::TableSampleModifier,
    ) -> Option<Result<Box<sqlparser_064::ast::TableSample>, ParserError>> {
        Some(table_sample::parse(parser, modifier))
    }

    fn parse_cte_cycle(
        &self,
        parser: &mut Parser,
    ) -> Result<Option<Box<sqlparser_064::ast::CycleClause>>, ParserError> {
        relations::cte_cycle(parser)
    }

    fn supports_parenthesized_wildcard(&self) -> bool {
        false
    }

    fn parse_parenthesized_field(&self, parser: &mut Parser) -> Result<Expr, ParserError> {
        values::parenthesized_field(parser)
    }

    fn parse_is_predicate(
        &self,
        parser: &mut Parser,
        expr: Expr,
        precedence: u8,
    ) -> Result<Expr, ParserError> {
        predicates::after_is(parser, expr, precedence)
    }

    fn parse_infix(
        &self,
        parser: &mut Parser,
        _expr: &Expr,
        _precedence: u8,
    ) -> Option<Result<Expr, ParserError>> {
        if parser.peek_keyword(Keyword::NOT)
            && matches!(&parser.peek_nth_token_ref(1).token, Token::Word(w)
                if matches!(w.keyword, Keyword::LIKE | Keyword::ILIKE | Keyword::RLIKE))
            && matches!(&parser.peek_nth_token_ref(2).token, Token::Word(w) if w.keyword == Keyword::ANY)
        {
            return Some(Err(diagnostic::located(
                "expected a pattern expression",
                parser.peek_nth_token_ref(2).span,
            )));
        }
        // Calcite's lookahead recognizes the positive IN predicate only at IN (.
        if parser.peek_keyword(Keyword::IN) && parser.peek_nth_token_ref(1).token != Token::LParen {
            return Some(Err(diagnostic::located(
                "IN requires a parenthesized list or query",
                parser.peek_token_ref().span,
            )));
        }
        None
    }

    fn parse_extra_binary_operator(
        &self,
        parser: &mut Parser,
    ) -> Option<sqlparser_064::ast::BinaryOperator> {
        let (operator, width) = predicates::period_operator(parser)?;
        for _ in 0..width {
            parser.advance_token();
        }
        Some(operator)
    }

    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> {
        if predicates::ends_expression(parser) {
            return Some(Ok(self.prec_unknown()));
        }
        if let Some(error) = diagnostic::invalid_operator(parser, false) {
            return Some(Err(error));
        }
        if let Some((_, width)) = predicates::period_operator(parser) {
            return Some(
                predicates::period_has_operand(parser, width).map(|present| {
                    if present {
                        self.prec_value(sqlparser_064::dialect::Precedence::Eq)
                    } else {
                        self.prec_unknown()
                    }
                }),
            );
        }
        // Calcite requires IS in the postfix null test. An adjacent NOT NULL
        // can instead be a column or type modifier for the enclosing parser.
        if parser.peek_keyword(Keyword::NOT)
            && matches!(&parser.peek_nth_token_ref(1).token, Token::Word(w) if w.keyword == Keyword::NULL)
        {
            return Some(Ok(self.prec_unknown()));
        }
        if parser.peek_token_ref().token == Token::Colon {
            // The pinned dialect uses a colon between JSON object keys and values.
            return Some(Ok(self.prec_unknown()));
        }
        if parser.peek_keyword(Keyword::FORMAT)
            && matches!(&parser.peek_nth_token_ref(1).token, Token::Word(w) if w.keyword == Keyword::JSON)
        {
            // FORMAT JSON binds below comparisons and above prefix NOT.
            return Some(Ok(self.prec_value(sqlparser_064::dialect::Precedence::Is)));
        }
        None
    }

    fn supports_multiset_membership(&self) -> bool {
        true
    }

    fn supports_window_frame_exclusion(&self) -> bool {
        true
    }

    fn supports_system_time_as_of(&self) -> bool {
        true
    }

    fn is_select_item_alias(&self, explicit: bool, keyword: &Keyword, parser: &mut Parser) -> bool {
        // PARTITION starts a table argument clause, including after a bare SELECT.
        if *keyword == Keyword::PARTITION {
            return false;
        }
        explicit
            || *keyword == Keyword::END
            || (!matches!(keyword, Keyword::WINDOW | Keyword::QUALIFY)
                && self.is_column_alias(keyword, parser))
    }

    fn is_table_alias(&self, keyword: &Keyword, _parser: &mut Parser) -> bool {
        // These introduce clauses in other dialects. Calcite accepts them
        // as aliases after the optional system-time snapshot has been parsed.
        if *keyword == Keyword::PARTITION {
            return false;
        }
        matches!(
            keyword,
            Keyword::FOR
                | Keyword::CLUSTER
                | Keyword::DISTRIBUTE
                | Keyword::SORT
                | Keyword::CONNECT
        ) || !sqlparser_064::keywords::RESERVED_FOR_TABLE_ALIAS.contains(keyword)
    }

    fn supports_select_extensions(&self) -> bool {
        false
    }

    fn supports_window_after_qualify(&self) -> bool {
        false
    }

    fn validate_table_factor_start(&self, parser: &Parser) -> Result<(), ParserError> {
        relations::validate_start(parser)
    }

    fn parse_table_factor_name(
        &self,
        parser: &mut Parser,
    ) -> Result<sqlparser_064::ast::ObjectName, ParserError> {
        statements::relation_name(parser)
    }

    fn validate_table_call(
        &self, parser: &Parser, name: &sqlparser_064::ast::ObjectName,
    ) -> Result<(), ParserError> {
        hints::validate_table_call(parser, name)
    }

    fn supports_named_table_ordinality(&self, name: &sqlparser_064::ast::ObjectName) -> bool {
        matches!(name.0.as_slice(), [sqlparser_064::ast::ObjectNamePart::Identifier(id)]
            if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("UNNEST"))
    }

    fn supports_mssql_table_hints(&self) -> bool {
        false
    }

    fn select_clauses_require_from(&self) -> bool {
        true
    }

    fn supports_local_time_zone(&self) -> bool {
        true
    }

    fn supports_select_top(&self) -> bool {
        false
    }

    fn starts_unambiguous_query(&self, parser: &Parser) -> bool {
        parser
            .peek_one_of_keywords(&[
                Keyword::SELECT,
                Keyword::WITH,
                Keyword::VALUES,
                Keyword::FROM,
            ])
            .is_some()
            || (parser.peek_keyword(Keyword::TABLE)
                && reserved::starts_identifier(&parser.peek_nth_token_ref(1).token))
    }

    fn supports_standalone_from(&self) -> bool {
        true
    }

    fn parse_with_body(
        &self,
        parser: &mut Parser,
        scalar_allowed: bool,
    ) -> Option<Result<sqlparser_064::ast::SetExpr, ParserError>> {
        query::with_body(parser, scalar_allowed)
    }

    fn supports_string_escape_constant(&self) -> bool {
        true
    }

    fn uses_calcite_string_escapes(&self) -> bool {
        true
    }

    fn supports_named_fn_args_with_assignment_operator(&self) -> bool {
        false
    }

    fn parenthesized_suffix(
        &self,
        parser: &mut Parser,
        expr: Expr,
        opening_index: usize,
    ) -> Result<Expr, ParserError> {
        // A subquery supplies its own parentheses. A set operation parsed as a
        // parenthesized field must not gain another pair on every format pass.
        let expr = match expr {
            Expr::Nested(inner)
                if matches!(&*inner, Expr::Subquery(query)
                if matches!(query.body.as_ref(), sqlparser_064::ast::SetExpr::SetOperation { .. })) =>
            {
                *inner
            }
            other => other,
        };
        datetime_difference::parse(parser, expr, opening_index)
    }

    fn supports_slash_line_comments(&self) -> bool {
        true
    }

    fn supports_sql_hint_comments(&self) -> bool {
        true
    }

    fn parse_query_suffix(
        &self,
        parser: &mut Parser,
        query: &mut sqlparser_064::ast::Query,
    ) -> Option<Result<(), ParserError>> {
        // Leave a trailing token for the enclosing statement or subquery
        // to report after consuming every legal query suffix.
        Some(pagination::parse(parser, query))
    }

    fn parse_values(
        &self,
        parser: &mut Parser,
        _allow_empty: bool,
        value_keyword: bool,
    ) -> Option<Result<sqlparser_064::ast::Values, ParserError>> {
        Some(values::parse(parser, value_keyword))
    }

    fn parse_join(
        &self,
        parser: &mut Parser,
    ) -> Option<Result<sqlparser_064::ast::Join, ParserError>> {
        relations::join(parser)
    }

    fn parse_explicit_table_name(
        &self,
        parser: &mut Parser,
    ) -> Option<Result<sqlparser_064::ast::ObjectName, ParserError>> {
        Some(statements::compound_name(parser))
    }

    fn parse_function_arg(
        &self,
        parser: &mut Parser,
    ) -> Option<Result<sqlparser_064::ast::FunctionArg, ParserError>> {
        relations::function_argument(parser)
    }

    fn supports_repeated_array_suffix(&self) -> bool {
        true
    }

    fn supports_array_suffix_cardinality(&self) -> bool {
        false
    }

    fn parse_statement(
        &self,
        parser: &mut Parser,
    ) -> Option<Result<UpstreamStatement, ParserError>> {
        dml::parse(parser)
            .or_else(|| ddl::declaration::parse(parser))
            .or_else(|| functions::parse(parser))
            .or_else(|| settings::parse(parser))
    }

    fn parse_column_option(
        &self,
        parser: &mut Parser,
    ) -> Result<Option<Result<Option<ColumnOption>, ParserError>>, ParserError> {
        let start = parser.peek_token().span;
        if parser.parse_keywords(&[Keyword::FOREIGN, Keyword::KEY, Keyword::REFERENCES]) {
            return Ok(Some(ddl::inline_foreign_key(parser, start).map(Some)));
        }
        Ok(lateness::parse_option(parser)?.map(|option| Ok(Some(option))))
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        ch.is_alphabetic() || matches!(ch, '_' | '$')
    }

    fn recognizes_calcite_collation_names(&self) -> bool {
        true
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        ch.is_alphanumeric() || matches!(ch, '_' | '$')
    }

    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        ch == '"'
    }

    fn supports_unicode_string_literal(&self) -> bool {
        true
    }
    fn supports_long_arrow_operator(&self) -> bool {
        false
    }

    fn supports_expression_collation(&self) -> bool {
        false
    }

    fn supports_groups_window_frame(&self) -> bool {
        false
    }

    fn uses_calcite_numeric_tokens(&self) -> bool {
        true
    }
    fn supports_projection_trailing_commas(&self) -> bool {
        true
    }
    fn supports_select_wildcard_exclude(&self) -> bool {
        true
    }
    fn supports_select_wildcard_replace(&self) -> bool {
        true
    }

    fn parse_select_item(
        &self,
        parser: &mut Parser,
    ) -> Option<Result<sqlparser_064::ast::SelectItem, ParserError>> {
        Some(projection::parse(parser))
    }

    fn supports_map_literal_with_angle_brackets(&self) -> bool {
        true
    }

    fn supports_limit_comma(&self) -> bool {
        true
    }

    fn supports_limit_comma_all(&self) -> bool {
        true
    }

    fn supports_wildcard_except_as_exclude(&self) -> bool {
        true
    }

    fn parse_pivot(
        &self,
        parser: &mut Parser,
        table: sqlparser_064::ast::TableFactor,
    ) -> Result<sqlparser_064::ast::TableFactor, ParserError> {
        pivot::parse(parser, table)
    }

    fn supports_grouped_unpivot(&self) -> bool {
        true
    }

    fn supports_nested_grouping_sets(&self) -> bool {
        true
    }

    fn supports_group_by_distinct(&self) -> bool {
        true
    }

    fn supports_between_symmetry(&self) -> bool {
        true
    }

    fn supports_group_by_expr(&self) -> bool {
        true
    }

    fn supports_bitwise_shift_operators(&self) -> bool {
        true
    }

    fn supports_filter_during_aggregation(&self) -> bool {
        true
    }

    fn parse_function_argument_list(
        &self,
        parser: &mut Parser,
        name: &[sqlparser_064::ast::ObjectNamePart],
    ) -> Option<Result<sqlparser_064::ast::FunctionArgumentList, ParserError>> {
        Some(aggregates::arguments(parser, name))
    }

    fn starts_typed_literal(&self, parser: &Parser) -> bool {
        parser.peek_one_of_keywords(&[Keyword::DATE, Keyword::DATETIME, Keyword::TIME,
            Keyword::TIMESTAMP, Keyword::UUID, Keyword::DECIMAL]).is_some()
            && matches!(parser.peek_nth_token_ref(1).token, Token::SingleQuotedString(_))
    }

    fn starts_subscript(&self, parser: &Parser) -> bool {
        collections::starts_subscript(parser)
    }

    fn parse_subscript(
        &self,
        parser: &mut Parser,
    ) -> Option<Result<sqlparser_064::ast::Subscript, ParserError>> {
        Some(collections::subscript(parser))
    }

    fn supports_generic_json_clauses(&self) -> bool {
        false
    }

    fn validate_explicit_alias(&self, parser: &Parser, table: bool) -> Result<(), ParserError> {
        let next = &parser.peek_token_ref().token;
        if reserved::starts_identifier(next)
            || !table && matches!(next, Token::SingleQuotedString(_))
        {
            Ok(())
        } else {
            Err(diagnostic::located(
                "expected an alias after AS",
                parser.get_current_token().span,
            ))
        }
    }

    fn supports_string_literal_table_alias(&self, _explicit: bool) -> bool {
        false
    }

    fn parse_prefix(&self, parser: &mut Parser) -> Option<Result<Expr, ParserError>> {
        if parser.peek_token_ref().token == Token::LParen
            && (parser.peek_nth_token_ref(1).token == Token::RParen
                || matches!(&parser.peek_nth_token_ref(1).token, Token::Word(w) if matches!(w.keyword, Keyword::PARTITION | Keyword::LATERAL)))
        {
            return Some(Err(diagnostic::located(
                "expected an expression or query inside parentheses",
                parser.peek_token_ref().span,
            )));
        }
        if matches!(parser.peek_token_ref().token, Token::Plus | Token::Minus)
            && parser.get_current_token().token == Token::LParen
            && !grammar::starts_value_expression(&parser.peek_nth_token_ref(1).token)
        {
            return Some(Err(diagnostic::located(
                "expected an operand after the sign",
                parser.peek_token_ref().span,
            )));
        }
        if parser.peek_keyword(Keyword::GROUPING)
            && parser.peek_nth_token_ref(1).token != Token::LParen
        {
            return Some(parser.expected_ref("a GROUPING call", parser.peek_token_ref()));
        }
        if parser.parse_keyword(Keyword::UNKNOWN) {
            return Some(Ok(Expr::Value(
                sqlparser_064::ast::Value::Unknown.with_span(parser.get_current_token().span),
            )));
        }
        if parser.peek_keyword(Keyword::NOT) {
            return Some(predicates::prefix_not(parser));
        }
        if parser.peek_keyword(Keyword::INTERVAL) {
            return Some(interval::parse(parser));
        }
        if parser
            .peek_one_of_keywords(&[Keyword::TIME, Keyword::TIMESTAMP])
            .is_some()
            && matches!(&parser.peek_nth_token_ref(1).token, Token::Word(w) if w.keyword == Keyword::WITH)
        {
            return Some(temporal_types::zoned_literal(parser));
        }
        if matches!(&parser.peek_token_ref().token, Token::Word(word)
            if temporal_types::starts_literal_or_call(word.keyword, &parser.peek_nth_token_ref(1).token) == Some(false))
        {
            let message = if parser.peek_keyword(Keyword::UUID) {
                "UUID requires a single-quoted literal"
            } else {
                "expected a quoted datetime literal or a constructor call"
            };
            return Some(Err(diagnostic::located(
                message,
                parser.peek_token_ref().span,
            )));
        }
        if parser.get_current_token().token == Token::Comma
            && parser.peek_token_ref().token == Token::RParen
        {
            return Some(Err(diagnostic::located(
                "expected an expression after comma",
                parser.get_current_token().span,
            )));
        }
        if let Some(error) = diagnostic::invalid_operator(parser, true) {
            return Some(Err(error));
        }
        if reserved::starts_identifier(&parser.peek_token_ref().token)
            && parser.peek_nth_token_ref(1).token == Token::Period
        {
            // Resolve the entire routine name before selecting its argument grammar.
            // A qualified ARRAY_AGG, for example, is an ordinary named routine.
            match parser.maybe_parse(|p| {
                let name = match statements::compound_name(p) {
                    Ok(name) => name,
                    Err(error) => return Ok(Err(error)),
                };
                if p.peek_token_ref().token == Token::LParen
                    && name.0.last().is_some_and(|part| {
                        part.as_ident()
                            .is_some_and(|id| id.value != "*" || id.quote_style.is_some())
                    })
                {
                    Ok(Ok(name))
                } else {
                    p.expected_ref("a qualified function call", p.peek_token_ref())
                }
            }) {
                Ok(Some(Ok(name))) => return Some(parser.parse_function(name)),
                Ok(Some(Err(error))) => return Some(Err(error)),
                Err(error) => return Some(Err(error)),
                Ok(None) => (),
            }
        }
        if parser.parse_keyword(Keyword::CASE) {
            return Some(parser.parse_case_expr());
        }
        if parser.peek_token_ref().token == Token::LBracket {
            return Some(Err(diagnostic::located(
                "expected ARRAY before [",
                parser.peek_token_ref().span,
            )));
        }
        if parser
            .peek_one_of_keywords(&[Keyword::CEIL, Keyword::CEILING, Keyword::FLOOR])
            .is_some()
            && parser.peek_nth_token_ref(1).token == Token::LParen
        {
            return Some(temporal_types::parse_floor_ceil(parser));
        }
        if parser.peek_keyword(Keyword::SUBSTR) || parser.peek_keyword(Keyword::SUBSTRING) {
            return Some(substring::parse(parser));
        }
        if parser.peek_keyword(Keyword::FROM) {
            return Some(Err(diagnostic::located(
                "expected an expression before FROM",
                parser.peek_token_ref().span,
            )));
        }
        if let Some(function) = sql_json::JsonFunction::peek(parser) {
            return Some(function.parse(parser));
        }
        if let Some(keyword) = parser.peek_one_of_keywords(&[Keyword::UNIQUE, Keyword::EXISTS]) {
            return Some(predicates::exists_or_unique(parser, keyword));
        }
        if parser.peek_keyword(Keyword::CONVERT)
            && parser.peek_nth_token_ref(1).token == Token::LParen
        {
            return Some(translate::convert(parser));
        }
        if parser.peek_keyword(Keyword::TRANSLATE)
            && parser.peek_nth_token(1).token == Token::LParen
        {
            return Some(translate::parse(parser));
        }
        if parser.peek_keyword(Keyword::EXTRACT) && parser.peek_nth_token(1).token == Token::LParen
        {
            return Some(temporal_types::parse_extract(parser));
        }
        if [Keyword::CAST, Keyword::TRY_CAST, Keyword::SAFE_CAST]
            .iter()
            .any(|keyword| parser.peek_keyword(*keyword))
            && parser.peek_nth_token(1).token == Token::LParen
        {
            return Some(temporal_types::parse_cast(parser));
        }
        if parser.peek_keyword(Keyword::TRIM) && parser.peek_nth_token(1).token == Token::LParen {
            return Some(trim::parse(parser));
        }
        if parser.peek_keyword(Keyword::ROW) && parser.peek_nth_token(1).token == Token::LParen {
            return Some(collections::parse_row(parser));
        }
        if parser.peek_keyword(Keyword::ARRAY)
            && matches!(
                parser.peek_nth_token_ref(1).token,
                Token::SingleQuotedString(_)
            )
        {
            return Some(quoted_array::parse(parser));
        }
        if parser.peek_keyword(Keyword::MULTISET)
            && matches!(
                parser.peek_nth_token_ref(1).token,
                Token::LParen | Token::LBracket
            )
        {
            return Some(collections::parse_multiset(parser));
        }
        if parser.peek_keyword(Keyword::MAP)
            && parser.peek_nth_token(1).token == Token::LParen
            && matches!(parser.peek_nth_token(2).token, Token::Word(w) if matches!(w.keyword, Keyword::SELECT | Keyword::WITH | Keyword::VALUES | Keyword::TABLE | Keyword::FROM))
        {
            let start = parser.next_token().span;
            parser.next_token();
            return Some(parser.parse_query().and_then(|query| {
                let end = parser.peek_token().span;
                parser.expect_token(&Token::RParen)?;
                Ok(Expr::MapQuery {
                    query,
                    span: start.union(&end),
                })
            }));
        }
        if parser.peek_keyword(Keyword::MAP) && parser.peek_nth_token(1).token == Token::LBracket {
            return Some(collections::parse_map(parser));
        }
        if !matches!(
            parser.peek_token_ref().token,
            Token::SingleQuotedString(_)
                | Token::UnicodeStringLiteral(_)
                | Token::IllFormedStringLiteral(IllFormedUtf16 {
                    style: Utf16LiteralStyle::Unicode,
                    ..
                })
        ) {
            return None;
        }
        Some(parse_string_fragments(parser))
    }

    fn validate_data_type(
        &self,
        ty: &DataType,
        tokens: &[TokenWithSpan],
    ) -> Result<(), ParserError> {
        diagnostic::validate_data_type(ty, tokens)
    }

    fn parse_data_type(&self, parser: &mut Parser) -> Option<Result<DataType, ParserError>> {
        if let Some(error) = type_policy::invalid_parameters(parser) {
            return Some(Err(error));
        }
        let start = parser.peek_token().span.start;
        if parser.peek_keyword(Keyword::INTERVAL) {
            let previous = parser.get_current_token();
            let position = if previous.token == Token::DoubleColon {
                previous.span.start
            } else {
                start
            };
            return Some(Err(diagnostic::at(
                "interval type qualifiers are supported only as a direct CAST target",
                position,
            )));
        }
        if parser.peek_keyword(Keyword::ARRAY)
            || (parser.peek_keyword(Keyword::MAP)
                && parser.peek_nth_token_ref(1).token != Token::Lt)
        {
            // ARRAY is a type suffix. As a leading name it denotes a user
            // type, as does MAP without the opening angle bracket.
            return Some(
                statements::compound_name(parser)
                    .and_then(|name| array_suffixes(parser, DataType::Custom(name, Vec::new()))),
            );
        }
        if !parser.parse_keyword(Keyword::ROW) {
            return None;
        }
        Some(parse_row_type(parser))
    }
}

fn parse_string_fragments(parser: &mut Parser) -> Result<Expr, ParserError> {
    let mut fragments = vec![parser.parse_value()?];
    while matches!(
        parser.peek_token_ref().token,
        Token::SingleQuotedString(_)
            | Token::IllFormedStringLiteral(IllFormedUtf16 {
                style: Utf16LiteralStyle::Continuation,
                ..
            })
    ) {
        fragments.push(parser.parse_value()?);
    }
    Ok(if fragments.len() == 1 {
        Expr::Value(fragments.pop().expect("one fragment"))
    } else {
        Expr::StringLiteralChain(fragments)
    })
}

fn parse_row_type(parser: &mut Parser) -> Result<DataType, ParserError> {
    if !parser.consume_token(&Token::LParen) {
        return Err(diagnostic::located(
            "expected fields after ROW",
            parser.get_current_token().span,
        ));
    }
    let fields = parser.parse_comma_separated(|parser| {
        let name = parser.parse_identifier()?;
        if name.quote_style.is_some_and(|quote| quote != '"') {
            return Err(diagnostic::at(
                "ROW field names require identifiers or double quotes",
                name.span.start,
            ));
        }
        let field_type = parser.parse_data_type()?;
        let nullable = if parser.parse_keyword(Keyword::NOT) {
            parser.expect_keyword(Keyword::NULL)?;
            Some(false)
        } else {
            parser.parse_keyword(Keyword::NULL).then_some(true)
        };
        Ok(StructField {
            field_name: Some(name),
            nullable,
            field_type,
            options: None,
        })
    })?;
    parser.expect_token(&Token::RParen)?;
    array_suffixes(
        parser,
        DataType::Struct(fields, StructBracketKind::Parentheses),
    )
}

fn array_suffixes(parser: &mut Parser, mut data_type: DataType) -> Result<DataType, ParserError> {
    // The hook bypasses upstream suffix parsing. Feldera permits any number
    // of plain ARRAY layers, but no bracketed cardinalities.
    while parser.parse_keyword(Keyword::ARRAY) {
        data_type = DataType::Array(ArrayElemTypeDef::Qualified(Box::new(data_type), None));
    }
    Ok(data_type)
}

/// Tokenize the original SQL using the same Unicode escapes and source spans
/// as the statement parser. Binder diagnostics use these source coordinates.
pub fn source_tokens(sql: &str) -> Result<Vec<TokenWithSpan>, ParserError> {
    unicode::tokens(sql)
}

/// Parse a complete SQL source file.
pub fn parse(sql: &str) -> Result<Vec<Statement>, ParserError> {
    parse_at(sql, 0)
}

/// Parse an API submission after the given number of prior source lines.
pub fn parse_at(sql: &str, preceding_lines: u64) -> Result<Vec<Statement>, ParserError> {
    parse_at_with_starts(sql, preceding_lines, |_| {})
}

/// Parse a submission and report the first token of each complete statement.
/// Coordinates include the preceding submissions, including when they omit a semicolon.
pub fn parse_at_with_starts(
    sql: &str,
    preceding_lines: u64,
    record_start: impl FnMut(sqlparser_064::tokenizer::Location),
) -> Result<Vec<Statement>, ParserError> {
    let mut tokens = unicode::raw_tokens(sql, &FelderaDialect)?;
    if preceding_lines != 0 {
        for token in &mut tokens {
            if token.span.start.line != 0 {
                token.span.start.line = token
                    .span
                    .start
                    .line
                    .checked_add(preceding_lines)
                    .ok_or_else(|| {
                        ParserError::ParserError(
                            "SQL source line exceeds the supported range".into(),
                        )
                    })?;
            }
            if token.span.end.line != 0 {
                token.span.end.line = token
                    .span
                    .end
                    .line
                    .checked_add(preceding_lines)
                    .ok_or_else(|| {
                        ParserError::ParserError(
                            "SQL source line exceeds the supported range".into(),
                        )
                    })?;
            }
        }
    }
    // DESCRIBE lookahead distinguishes Unicode identifiers from ordinary quoted names.
    let mut unicode_names = Vec::new();
    let mut tokens = unicode::decode_tokens(&tokens, |pos| unicode_names.push(pos))?;
    attributes::validate_tokens(&mut tokens)?;
    statements::parse_with_starts(tokens, &unicode_names, record_start)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser_064::ast::{DataType, Statement};

    #[test]
    fn nested_derived_selects_fit_the_parser_stack() {
        let query = (0..32).fold("SELECT x FROM t".to_owned(), |input, i| {
            format!("SELECT x FROM ({input}) AS t{i}")
        });
        assert!(parse(&query).is_ok());
    }

    #[test]
    fn top_is_an_ordinary_name_in_a_select_list() {
        for sql in [
            "SELECT top FROM t",
            "SELECT DISTINCT top.x FROM t",
            "SELECT top(3) FROM t",
            "SELECT top * 2 FROM t",
            "SELECT * FROM (SELECT top + 1 FROM t) AS q",
        ] {
            let statements = parse(sql).unwrap();
            assert_eq!(statements[0].to_string(), sql);
        }
        assert!(parse("SELECT TOP 1 * FROM t").is_err());
    }

    #[test]
    fn row_type_retains_named_fields_and_nested_structure() {
        let statements = Parser::parse_sql(
            &FelderaDialect,
            "CREATE TABLE t (r ROW(a INTEGER, \"B\" ROW(c VARCHAR)))",
        )
        .unwrap();
        let Statement::CreateTable(table) = &statements[0] else {
            panic!("expected CREATE TABLE")
        };
        let DataType::Struct(fields, _) = &table.columns[0].data_type else {
            panic!(
                "ROW lost its typed fields: {:?}",
                table.columns[0].data_type
            )
        };
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0].field_name.as_ref().unwrap().value, "a");
        assert!(matches!(fields[0].field_type, DataType::Integer(_)));
        assert_eq!(
            fields[1].field_name.as_ref().unwrap().quote_style,
            Some('"')
        );
        let DataType::Struct(nested, _) = &fields[1].field_type else {
            panic!("nested ROW lost its fields")
        };
        assert_eq!(nested[0].field_name.as_ref().unwrap().value, "c");
        assert!(matches!(nested[0].field_type, DataType::Varchar(_)));
    }

    #[test]
    fn row_array_suffixes_preserve_each_layer_and_reject_cardinality() {
        for (suffix, layers) in [("ARRAY", 1), ("ARRAY ARRAY", 2), ("ARRAY ARRAY ARRAY", 3)] {
            let sql = format!("CREATE TABLE t (r ROW(a INTEGER) {suffix})");
            let statements = Parser::parse_sql(&FelderaDialect, &sql).unwrap();
            let Statement::CreateTable(table) = &statements[0] else {
                panic!("expected CREATE TABLE")
            };
            let mut ty = &table.columns[0].data_type;
            for _ in 0..layers {
                let DataType::Array(ArrayElemTypeDef::Qualified(element, None)) = ty else {
                    panic!("array layer missing")
                };
                ty = element;
            }
            assert!(matches!(ty, DataType::Struct(_, _)));
        }
        // The previous probe accepted these upstream forms. The pinned Java
        // grammar rejects them; keep that negative evidence in the audit.
        for suffix in ["ARRAY[3]", "ARRAY[]", "[]", "[3]"] {
            let sql = format!("CREATE TABLE t (r ROW(a INTEGER) {suffix})");
            assert!(!parse(&sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn malformed_rows_are_rejected_without_reinterpreting_fields() {
        for body in [
            "ROW(a)",
            "ROW(a INT,)",
            "ROW('a' INT)",
            "ROW(a INT NOT NULL NULL)",
            "ROW(a INT) ARRAY[-1]",
        ] {
            let sql = format!("CREATE TABLE t (r {body})");
            assert!(Parser::parse_sql(&FelderaDialect, &sql).is_err(), "{sql}");
        }
        // This hook only runs in type position; constructors remain expressions.
        assert!(Parser::parse_sql(&FelderaDialect, "SELECT ROW(a, b) FROM t").is_ok());
        let statements = Parser::parse_sql(&FelderaDialect, "CREATE TABLE t (r \"ROW\")").unwrap();
        let Statement::CreateTable(table) = &statements[0] else {
            panic!("expected CREATE TABLE")
        };
        assert!(matches!(table.columns[0].data_type, DataType::Custom(_, _)));
    }
    #[test]
    fn row_field_nullability_is_explicit_in_the_ast() {
        let statements = Parser::parse_sql(
            &FelderaDialect,
            "CREATE TABLE t (r ROW(a INT NULL, b ROW(c VARCHAR NOT NULL) NULL))",
        )
        .unwrap();
        let Statement::CreateTable(table) = &statements[0] else {
            panic!("expected CREATE TABLE")
        };
        let DataType::Struct(fields, _) = &table.columns[0].data_type else {
            panic!("expected ROW")
        };
        assert_eq!(fields[0].nullable, Some(true));
        assert_eq!(fields[1].nullable, Some(true));
        let DataType::Struct(fields, _) = &fields[1].field_type else {
            panic!("nested ROW lost")
        };
        assert_eq!(fields[0].nullable, Some(false));
    }
    #[test]
    fn adjacent_strings_keep_values_spans_and_explicit_aliases() {
        use sqlparser_064::ast::{SelectItem, SetExpr, Value};
        for separator in ["\n", "\r\n", " /*\n*/ ", " -- comment\n"] {
            let sql = format!("SELECT 'a'{separator}'b' AS x");
            let statements = Parser::parse_sql(&FelderaDialect, &sql).unwrap();
            let Statement::Query(query) = &statements[0] else {
                panic!("expected query")
            };
            let SetExpr::Select(select) = query.body.as_ref() else {
                panic!("expected select")
            };
            let SelectItem::ExprWithAlias {
                expr: Expr::StringLiteralChain(values),
                alias,
            } = &select.projection[0]
            else {
                panic!("fragments became an alias")
            };
            assert_eq!(values.len(), 2);
            assert_eq!(values[0].value, Value::SingleQuotedString("a".into()));
            assert_eq!(values[1].value, Value::SingleQuotedString("b".into()));
            assert_eq!(values[0].span.start.line, 1);
            assert_eq!(values[1].span.end.line, 2);
            assert_eq!(alias.value, "x");
        }
        for (sql, formatted) in [
            ("SELECT 'a' /*same line*/ 'b'", "SELECT 'a' 'b'"),
            ("SELECT 'a' 'b'\n'c'", "SELECT 'a' 'b'\n'c'"),
        ] {
            let statements = Parser::parse_sql(&FelderaDialect, sql).unwrap();
            assert_eq!(statements[0].to_string(), formatted);
        }
        assert!(Parser::parse_sql(&FelderaDialect, "SELECT 'a' AS 'b'").is_ok());
        assert!(Parser::parse_sql(&FelderaDialect, "SELECT 1 'x'").is_ok());
        for sql in ["SELECT * FROM t AS 'x'", "SELECT * FROM t 'x'"] {
            assert!(Parser::parse_sql(&FelderaDialect, sql).is_err());
        }
    }
}
