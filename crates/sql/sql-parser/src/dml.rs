//! Feldera's DML targets, assignments and ordered MERGE actions.

use crate::{
    diagnostic::located,
    reserved::starts_identifier,
    statements::{compound_name, identifier},
};
use sqlparser_064::{
    ast::{
        Assignment, AssignmentTarget, Delete, Expr, FromTable, Insert, Merge, MergeAction,
        MergeClause, MergeClauseKind, MergeInsertExpr, MergeInsertKind, MergeUpdateExpr,
        MergeUpdateKind, ObjectName, Parens, Statement, TableAlias, TableFactor, TableObject,
        TableWithJoins, TargetColumn, Update, Values,
    },
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::{Token, TokenWithSpan},
};

pub(super) fn parse(parser: &mut Parser) -> Option<Result<Statement, ParserError>> {
    let keyword = parser.peek_one_of_keywords(&[
        Keyword::INSERT,
        Keyword::UPDATE,
        Keyword::DELETE,
        Keyword::MERGE,
    ])?;
    let token = parser.next_token();
    Some(match keyword {
        Keyword::INSERT => insert(parser, token),
        Keyword::UPDATE => update(parser, token),
        Keyword::DELETE => delete(parser, token),
        Keyword::MERGE => merge(parser, token),
        _ => unreachable!(),
    })
}

fn table_name(parser: &mut Parser) -> Result<TableObject, ParserError> {
    let mut name = vec![identifier(parser)?];
    while parser.peek_token_ref().token == Token::Period
        && starts_identifier(&parser.peek_nth_token_ref(1).token)
    {
        parser.next_token();
        name.push(identifier(parser)?);
    }
    Ok(TableObject::TableName(ObjectName::from(name)))
}

fn columns(
    parser: &mut Parser,
    require_types: bool,
) -> Result<Parens<Vec<TargetColumn>>, ParserError> {
    let open = parser.expect_token(&Token::LParen)?;
    let mut columns = Vec::new();
    loop {
        let name = compound_name(parser)?;
        if require_types && matches!(parser.peek_token_ref().token, Token::Comma | Token::RParen) {
            return parser.expected_ref("a column type", parser.peek_token_ref());
        }
        let data_type = if require_types
            || !matches!(parser.peek_token_ref().token, Token::Comma | Token::RParen)
        {
            Some(parser.parse_data_type()?)
        } else {
            None
        };
        let not_null = if data_type.is_some() && parser.peek_keyword(Keyword::NOT) {
            let modifier = parser.next_token();
            if !parser.parse_keyword(Keyword::NULL) {
                return Err(located("expected NOT NULL after the type", modifier.span));
            }
            true
        } else {
            false
        };
        columns.push(TargetColumn {
            name,
            data_type,
            not_null,
        });
        if !parser.consume_token(&Token::Comma) {
            break;
        }
        if !starts_identifier(&parser.peek_token_ref().token) {
            return Err(located(
                "expected a column after comma",
                parser.get_current_token().span,
            ));
        }
    }
    Ok(Parens {
        opening_token: open.into(),
        content: columns,
        closing_token: parser.expect_token(&Token::RParen)?.into(),
    })
}

fn extended(
    target: TableObject,
    columns: Parens<Vec<TargetColumn>>,
    explicit: bool,
) -> TableObject {
    TableObject::Extended {
        target: Box::new(target),
        columns,
        explicit,
    }
}

fn target(parser: &mut Parser) -> Result<TableFactor, ParserError> {
    let mut target = table_name(parser)?;
    let explicit =
        parser.peek_keyword(Keyword::EXTEND) && parser.peek_nth_token_ref(1).token == Token::LParen;
    if explicit {
        parser.next_token();
    }
    if parser.peek_token_ref().token == Token::LParen
        && (explicit || starts_identifier(&parser.peek_nth_token_ref(1).token))
    {
        target = extended(target, columns(parser, true)?, explicit);
    }
    let explicit = parser.peek_keyword(Keyword::AS);
    let alias = if starts_identifier(&parser.peek_nth_token_ref(usize::from(explicit)).token) {
        if explicit {
            parser.next_token();
        }
        Some(TableAlias {
            name: identifier(parser)?,
            explicit,
            columns: vec![],
            at: None,
        })
    } else {
        None
    };
    Ok(match target {
        TableObject::TableName(name) => TableFactor::Table {
            name,
            alias,
            args: None,
            optimizer_hints: vec![],
            with_hints: vec![],
            version: None,
            with_ordinality: false,
            partitions: vec![],
            json_path: None,
            sample: None,
            index_directives: vec![],
            inheritance: None,
        },
        target => TableFactor::ExtendedTable {
            target: Box::new(target),
            alias,
        },
    })
}

fn insert(parser: &mut Parser, token: TokenWithSpan) -> Result<Statement, ParserError> {
    parser.expect_keyword(Keyword::INTO)?;
    let mut table = table_name(parser)?;
    // Calcite uses five tokens to distinguish an optional EXTEND list
    // from INSERT's ordinary column list and a parenthesized source query.
    let explicit = parser.peek_keyword(Keyword::EXTEND);
    if explicit || parser.peek_token_ref().token == Token::LParen {
        let lookahead = parser.peek_nth_token_ref(4).span.start;
        let mut committed = false;
        let declarations = parser.try_parse(|p| {
            if explicit {
                p.next_token();
            }
            let result = columns(p, true);
            committed = p.peek_token_ref().span.start > lookahead;
            result
        });
        match declarations {
            Ok(decls) => table = extended(table, decls, explicit),
            Err(e) if committed || matches!(e, ParserError::RecursionLimitExceeded) => {
                return Err(e)
            }
            Err(_) => (),
        }
    }
    let mut names = vec![];
    if parser.peek_token_ref().token == Token::LParen
        && starts_identifier(&parser.peek_nth_token_ref(1).token)
    {
        let list = columns(parser, false)?;
        if list.content.iter().any(|column| column.data_type.is_some()) {
            table = extended(table, list, false);
        } else {
            names = list.content.into_iter().map(|column| column.name).collect();
        }
    }
    let source = insert_source(parser)?;
    Ok(Insert {
        insert_token: token.into(),
        table,
        columns: names,
        source: Some(source),
        into: true,
        optimizer_hints: vec![],
        or: None,
        table_alias: None,
        ignore: false,
        overwrite: false,
        by_name: false,
        partitioned: None,
        after_columns: vec![],
        overriding: None,
        assignments: vec![],
        has_table_keyword: false,
        on: None,
        returning: None,
        output: None,
        replace_into: false,
        priority: None,
        insert_alias: None,
        settings: None,
        format_clause: None,
        multi_table_insert_type: None,
        multi_table_into_clauses: vec![],
        multi_table_when_clauses: vec![],
        multi_table_else_clause: None,
    }
    .into())
}

fn insert_source(parser: &mut Parser) -> Result<Box<sqlparser_064::ast::Query>, ParserError> {
    let first = parser.peek_token_ref();
    let mut index = parser.index();
    let primary = loop {
        let token = parser.token_at(index);
        if !matches!(token.token, Token::LParen | Token::Whitespace(_)) {
            break token;
        }
        index += 1;
    };
    if matches!(&primary.token, Token::Word(w) if matches!(w.keyword,
        Keyword::SELECT | Keyword::WITH | Keyword::VALUES | Keyword::TABLE | Keyword::FROM))
    {
        return parser.parse_query();
    }
    if first.token == Token::LParen && primary.token == Token::RParen {
        return Err(located("expected an INSERT source query", first.span));
    }
    // OrderedQueryOrExpr checks the query-only context on the first primary.
    if starts_identifier(&primary.token) {
        while parser.consume_token(&Token::LParen) {}
    } else if matches!(&first.token, Token::Word(w) if !crate::grammar::dedicated_call(w) && w.keyword != Keyword::CASE)
    {
        return Err(located("expected an INSERT source query", first.span));
    }
    parser.parse_prefix()?;
    Err(located(
        "expected an INSERT source query",
        parser.get_current_token().span,
    ))
}

fn assignments(parser: &mut Parser) -> Result<Vec<Assignment>, ParserError> {
    parser.expect_keyword(Keyword::SET)?;
    let mut assignments = vec![];
    loop {
        let target = AssignmentTarget::ColumnName(compound_name(parser)?);
        if parser.peek_token_ref().token == Token::DoubleEq {
            let mut span = parser.peek_token_ref().span;
            span.start.column += 1;
            return Err(located("expected an expression after =", span));
        }
        parser.expect_token(&Token::Eq)?;
        let value = parser.parse_expr()?;
        assignments.push(Assignment { target, value });
        if !parser.consume_token(&Token::Comma) {
            break;
        }
        if !starts_identifier(&parser.peek_token_ref().token) {
            return Err(located(
                "expected a column assignment after comma",
                parser.get_current_token().span,
            ));
        }
    }
    Ok(assignments)
}

fn selection(parser: &mut Parser) -> Result<Option<Expr>, ParserError> {
    parser
        .parse_keyword(Keyword::WHERE)
        .then(|| parser.parse_expr())
        .transpose()
}

fn update(parser: &mut Parser, token: TokenWithSpan) -> Result<Statement, ParserError> {
    if !starts_identifier(&parser.peek_token_ref().token) {
        return Err(located("expected a named UPDATE target", token.span));
    }
    let table = TableWithJoins {
        relation: target(parser)?,
        joins: vec![],
    };
    Ok(Update {
        update_token: token.into(),
        table,
        assignments: assignments(parser)?,
        selection: selection(parser)?,
        optimizer_hints: vec![],
        or: None,
        on_cluster: None,
        from: None,
        returning: None,
        output: None,
        order_by: vec![],
        limit: None,
        settings: None,
    }
    .into())
}

fn delete(parser: &mut Parser, token: TokenWithSpan) -> Result<Statement, ParserError> {
    if !parser.parse_keyword(Keyword::FROM) {
        return Err(located("expected DELETE FROM", token.span));
    }
    let table = TableWithJoins {
        relation: target(parser)?,
        joins: vec![],
    };
    Ok(Delete {
        delete_token: token.into(),
        from: FromTable::WithFromKeyword(vec![table]),
        selection: selection(parser)?,
        optimizer_hints: vec![],
        tables: vec![],
        on_cluster: None,
        using: None,
        returning: None,
        output: None,
        order_by: vec![],
        limit: None,
        settings: None,
    }
    .into())
}

fn merge_insert(parser: &mut Parser) -> Result<MergeClause, ParserError> {
    let when_token = parser.expect_keyword(Keyword::WHEN)?.into();
    parser.expect_keywords(&[Keyword::NOT, Keyword::MATCHED, Keyword::THEN])?;
    let insert_token = parser.expect_keyword(Keyword::INSERT)?.into();
    let columns = if parser.peek_token_ref().token == Token::LParen
        && starts_identifier(&parser.peek_nth_token_ref(1).token)
    {
        parser
            .parse_parenthesized(|p| p.parse_comma_separated(identifier))?
            .into_iter()
            .map(Into::into)
            .collect()
    } else {
        vec![]
    };
    // Calcite also accepts parentheses around the entire VALUES clause.
    let wrapped = parser.consume_token(&Token::LParen);
    let kind_token = parser.expect_keyword(Keyword::VALUES)?.into();
    let mut explicit_row = false;
    let row = crate::values::row(parser, &mut explicit_row)?;
    if wrapped {
        parser.expect_token(&Token::RParen)?;
    }
    Ok(MergeClause {
        when_token,
        clause_kind: MergeClauseKind::NotMatched,
        predicate: None,
        action: MergeAction::Insert(MergeInsertExpr {
            insert_token,
            columns,
            kind_token,
            insert_predicate: None,
            kind: MergeInsertKind::Values(Values {
                rows: vec![row],
                explicit_row,
                value_keyword: false,
            }),
        }),
    })
}

fn merge(parser: &mut Parser, token: TokenWithSpan) -> Result<Statement, ParserError> {
    parser.expect_keyword(Keyword::INTO)?;
    let table = target(parser)?;
    parser.expect_keyword(Keyword::USING)?;
    let source = parser.parse_table_factor()?;
    parser.expect_keyword(Keyword::ON)?;
    let on = Box::new(parser.parse_expr()?);
    let mut clauses = vec![];
    let when = parser.peek_token();
    if parser.parse_keywords(&[Keyword::WHEN, Keyword::MATCHED]) {
        parser.expect_keyword(Keyword::THEN)?;
        let update_token = parser.expect_keyword(Keyword::UPDATE)?.into();
        let kind = MergeUpdateKind::Set(assignments(parser)?);
        clauses.push(MergeClause {
            when_token: when.into(),
            clause_kind: MergeClauseKind::Matched,
            predicate: None,
            action: MergeAction::Update(MergeUpdateExpr {
                update_token,
                kind,
                update_predicate: None,
                delete_predicate: None,
            }),
        });
    }
    if clauses.is_empty()
        || (parser.peek_keyword(Keyword::WHEN)
            && matches!(&parser.peek_nth_token_ref(1).token, Token::Word(w) if w.keyword == Keyword::NOT))
    {
        clauses.push(merge_insert(parser)?);
    }
    Ok(Merge {
        merge_token: token.into(),
        into: true,
        table,
        source,
        on,
        clauses,
        optimizer_hints: vec![],
        output: None,
    }
    .into())
}
