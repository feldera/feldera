//! Share immutable literal values used inside classic operator closures.
use crate::{persistent_ids, types::rust_type};
use feldera_sql_expr::{Rewrite, Transformation, Visit};
use feldera_sql_ir::{Circuit, CircuitEditor, Error, ExpressionKind as Expr, InnerKind, NodeId};
use std::fmt::Write;

/// Java names a static from the Rust initializer followed by its declared type.
/// Keep the initializer in the IR so every source layout can emit the declaration.
pub(super) fn hoist_literals(graph: Circuit) -> Result<Circuit, Error> {
    CircuitEditor::new(graph).rewrite_inner_roots(|edit, root| {
        if !matches!(
            edit.node(root)?.inner_kind(),
            Some(InnerKind::Expression(Expr::Closure))
        ) {
            return Ok(root);
        }
        Rewrite::translating_expressions(LiteralStatics).apply(edit, root)
    })
}

struct LiteralStatics;

impl Transformation for LiteralStatics {
    fn preorder(&mut self, edit: &mut CircuitEditor, id: NodeId) -> Result<Visit, Error> {
        let node = edit.node(id)?;
        let fields = match node.inner_kind() {
            Some(InnerKind::Expression(Expr::Tuple | Expr::RawTuple)) => Some("fields"),
            Some(InnerKind::Expression(Expr::Array)) => Some("data"),
            Some(InnerKind::Expression(Expr::StringLiteral | Expr::DecimalLiteral)) => None,
            Some(InnerKind::Type(_) | InnerKind::Expression(Expr::Static)) => {
                return Ok(Visit::Keep)
            }
            _ => return Ok(Visit::Children),
        };
        if let Some(key) = fields {
            if node.field(key).is_none() {
                return Ok(Visit::Keep);
            }
            // A literal tuple or array has no captures or error handlers.
            // Leave computed fields in their original evaluation context.
            for field in node.edges(key)? {
                if !matches!(edit.node(field)?.inner_kind(), Some(InnerKind::Expression(kind))
                    if kind.wire_name().ends_with("Literal"))
                {
                    return Ok(Visit::Children);
                }
            }
        }
        let mut rendered = String::new();
        if !persistent_ids::render_initializer(edit, id, &mut rendered)? {
            return Ok(Visit::Children);
        }
        let ty = rust_type(edit.circuit(), node.edge("type")?)?;
        write!(rendered, ":{ty}").unwrap();
        let value = edit.expression(id)?;
        let stat = feldera_sql_opt::static_initializer(edit, id, value, rendered.as_bytes())?;
        Ok(Visit::Replace(edit.clone_value(stat)?.into()))
    }
}
