//! Bind the declared row of a recursive view before binding its definition.
use super::{
    Aliases, DeclarationTokens, Failure, Name, Program, Statement, StatementText, append_boundary,
    append_schema, column, declarations, declare_type, diagnostic_source, identifier, unsupported,
};
use feldera_sql_parser::ViewColumn;
use feldera_sql_rel_model::{ValidationLimits, diagnostics::FrontendWarning, source::Origin};
use sqlparser_064::ast::ObjectName;

pub(super) fn declare(
    program: &mut Program,
    relation: &ObjectName,
    columns: &[ViewColumn],
    tokens: &DeclarationTokens,
    aliases: &Aliases,
) -> Result<(String, u32), Failure> {
    let (_, name, spelling) = declarations::type_name(relation)?;
    let placeholder = Name {
        name: format!("{}-decl", name.name),
        quoted: name.quoted,
    };
    if crate::system_relation(&name.name)
        || program
            .catalog
            .schemas
            .iter()
            .any(|s| s.name == placeholder || s.name == name)
    {
        return Err(unsupported("recursive view name already exists"));
    }
    let mut schema = Vec::with_capacity(columns.len());
    let mut names = std::collections::HashSet::new();
    let mut pretty = Vec::new();
    let mut diagnostic = Vec::new();
    for (i, definition) in columns.iter().enumerate() {
        let (field, sql) = identifier(&definition.name);
        if !names.insert(field.name.clone()) {
            return Err(tokens.compilation_error(
                tokens.coordinates(definition.name.span)?,
                format!("Duplicate column '{}'", field.name),
            ));
        }
        let (ty, type_sql) = declare_type(
            &mut program.table.type_table,
            aliases,
            &definition.data_type,
            definition.nullable,
            ValidationLimits::default().depth,
        )?;
        let nullability = if definition.nullable { "" } else { " NOT NULL" };
        pretty.push(format!("{} {}{nullability}", sql.quoted, type_sql.quoted));
        let field_text = format!("{} {}{nullability}", sql.diagnostic, type_sql.diagnostic);
        let position = tokens.declared_view_column(
            definition.name.span,
            columns.get(i + 1).map(|c| c.name.span),
        )?;
        schema.push(column(
            field,
            i,
            ty,
            diagnostic_source(&position, &field_text),
        ));
        diagnostic.push(field_text);
    }
    let text = StatementText {
        position: tokens.range()?,
        pretty: format!(
            "DECLARE RECURSIVE VIEW {} ({})",
            spelling.quoted,
            pretty.join(", ")
        ),
        diagnostic: format!(
            "DECLARE RECURSIVE VIEW {} ({})",
            spelling.diagnostic,
            diagnostic.join(", ")
        ),
    };
    let schema = append_schema(program, &placeholder, text.description(), schema, None)?;
    append_boundary(program, &text);
    let key = name.name.clone();
    program.statements.push(Statement::DeclareView {
        name,
        schema,
        source: text.source("OTHER"),
    });
    Ok((key, schema))
}

pub(super) fn unused_declarations(program: &mut Program) {
    for statement in &program.statements {
        let Statement::DeclareView { schema, name, .. } = statement else {
            continue;
        };
        if program.catalog.tables.iter().any(|t| t.schema == *schema)
            || program
                .statements
                .iter()
                .any(|s| matches!(s, Statement::CreateView {name: defined,..} if defined == name))
        {
            continue;
        }
        program.diagnostics.after.messages.push(FrontendWarning {
            context: Origin::Absent {},
            range: program.catalog.schemas[*schema as usize]
                .diagnostic
                .origin
                .clone(),
            category: "Unused view declaration".into(),
            message: format!("Declared recursive view '{}' not used", name.name),
            continuation: false,
        });
    }
}
