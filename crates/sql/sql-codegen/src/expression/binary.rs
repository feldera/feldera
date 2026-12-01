//! Select the SQL runtime overload for a typed binary expression.
use super::{argument_suffix, decimal_args, nullable, only_argument, runtime_name, Printer};
use crate::{node, text};
use feldera_sql_ir::{Error, ExpressionKind as Expr, InnerKind, Node, TypeKind};

impl Printer<'_> {
    pub(super) fn binary(&self, n: &Node, kind: Expr) -> Result<String, Error> {
        let ty_id = n.edge("type")?;
        let ty = node(self.circuit, ty_id)?;
        let left_type_id = node(self.circuit, n.edge("left")?)?.edge("type")?;
        let opcode = text(n, "opcode")?;
        let left_ty = node(self.circuit, left_type_id)?;
        let left = self.expression(n.edge("left")?)?;
        let right = self.expression(n.edge("right")?)?;
        match opcode {
            "COALESCE" => {
                let method = if nullable(ty)? {
                    "or_else"
                } else {
                    "unwrap_or_else"
                };
                return Ok(if nullable(left_ty)? {
                    format!("({left}).{method}(|| {right})")
                } else {
                    left
                });
            }
            "ADD" if matches!(left_ty.inner_kind(), Some(InnerKind::Type(TypeKind::Tuple))) => {
                return Ok(format!("({left}).add_by_ref(&{right})"))
            }
            "MUL_WEIGHT" => return Ok(format!("({left}).mul_by_ref(&{right})")),
            "AND" | "OR" => {
                return Ok(format!(
                    "{}({left}, || {right})",
                    self.binary_function(n, kind)?
                ))
            }
            "RUST_INDEX" | "SAFE_RUST_INDEX" => {
                return Ok(format!(
                    "{}(&{left}, {right})",
                    self.binary_function(n, kind)?
                ));
            }
            "AGG_MIN" | "AGG_MAX" => {
                let name = self.binary_function(n, kind)?;
                return Ok(
                    if let Some(cond) = n.field("condition").and_then(|f| f.node_id()) {
                        format!(
                            "{name}_conditional({left}, {right}, {})",
                            self.expression(cond)?
                        )
                    } else {
                        format!("{name}({left}, {right})")
                    },
                );
            }
            _ => {}
        }
        let name = self.binary_function(n, kind)?;
        Ok(format!("{name}({left}, {right})"))
    }

    /// SQL runtime entry point shared with the persistent-ID expression printer.
    pub(crate) fn binary_function(&self, n: &Node, kind: Expr) -> Result<String, Error> {
        let ty_id = n.edge("type")?;
        let ty = node(self.circuit, ty_id)?;
        let left_type_id = node(self.circuit, n.edge("left")?)?.edge("type")?;
        let right_type_id = node(self.circuit, n.edge("right")?)?.edge("type")?;
        let left_ty = node(self.circuit, left_type_id)?;
        let right_ty = node(self.circuit, right_type_id)?;
        let opcode = text(n, "opcode")?;
        Ok(match opcode {
            "RUST_INDEX" | "SAFE_RUST_INDEX" => format!(
                "index{}{}{}",
                argument_suffix(left_ty)?,
                argument_suffix(node(self.circuit, only_argument(left_ty)?)?)?,
                argument_suffix(right_ty)?
            ),
            "AND" | "OR" => format!(
                "{}_{}_{}",
                opcode.to_ascii_lowercase(),
                runtime_name(self.circuit, left_type_id)?,
                runtime_name(self.circuit, right_type_id)?
            ),
            "AGG_MIN" | "AGG_MAX" | "COALESCE" | "IS_DISTINCT" | "MAX_NULL_WINS" | "EQ" | "NEQ"
            | "GT" | "LT" | "GTE" | "LTE" => nullable_overload(opcode, left_ty, right_ty)?,
            "ARRAY_CONVERT" => format!(
                "array_map{}{}",
                argument_suffix(left_ty)?,
                argument_suffix(right_ty)?
            ),
            _ => {
                let stem = match opcode {
                    "ADD" => "plus",
                    "SUB" => "minus",
                    "MOD" => "modulo",
                    "DIV" | "DIV_INTERVAL" => "div",
                    "CONCAT" => "concat",
                    "MUL" | "MUL_INTERVAL" => "times",
                    _ => {
                        return Err(Error::new(format!(
                            "unsupported Rust binary opcode {opcode}"
                        )))
                    }
                };
                let l = runtime_name(self.circuit, left_type_id)?;
                let r = runtime_name(self.circuit, right_type_id)?;
                if kind == Expr::TimeAddSub {
                    format!(
                        "{stem}_{}_{}_{}{}{}",
                        runtime_name(self.circuit, ty_id)?.trim_end_matches('N'),
                        l.trim_end_matches('N'),
                        r.trim_end_matches('N'),
                        argument_suffix(left_ty)?,
                        argument_suffix(right_ty)?
                    )
                } else if matches!(opcode, "ADD" | "SUB" | "MUL" | "DIV" | "MOD") {
                    format!("{stem}_{l}_{r}{}", decimal_args([left_ty, right_ty, ty])?)
                } else {
                    format!("{stem}_{l}_{r}")
                }
            }
        })
    }
}

fn nullable_overload(opcode: &str, left: &Node, right: &Node) -> Result<String, Error> {
    Ok(format!(
        "{}_{}_{}",
        opcode.to_ascii_lowercase(),
        super::suffix(left)?,
        super::suffix(right)?
    ))
}
