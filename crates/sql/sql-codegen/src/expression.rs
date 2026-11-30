//! Scalar Rust expressions over the SQL runtime types.
use crate::{identifier, node, text, types::rust_type};
use feldera_sql_ir::{Circuit, Error, ExpressionKind as Expr, InnerKind, Node, NodeId, TypeKind};

pub(super) fn nullable(ty: &Node) -> Result<bool, Error> {
    ty.data("mayBeNull")
        .and_then(|v| v.as_bool())
        .ok_or_else(|| Error::new(format!("missing nullability on {}", ty.class())))
}

fn suffix(ty: &Node) -> Result<&'static str, Error> {
    Ok(if nullable(ty)? { "N" } else { "" })
}

fn argument_suffix(ty: &Node) -> Result<&'static str, Error> {
    Ok(if nullable(ty)? { "N" } else { "_" })
}

fn runtime_name(circuit: &Circuit, id: NodeId) -> Result<String, Error> {
    let ty = node(circuit, id)?;
    let base = match ty.inner_kind() {
        Some(InnerKind::Type(TypeKind::Integer)) => {
            let width = ty
                .data("width")
                .and_then(|n| n.as_u64())
                .ok_or_else(|| Error::new("missing integer width"))?;
            let signed = ty
                .data("signed")
                .and_then(|n| n.as_bool())
                .ok_or_else(|| Error::new("missing integer signedness"))?;
            format!("{}{width}", if signed { "i" } else { "u" })
        }
        Some(InnerKind::Type(TypeKind::String)) => "s".into(),
        Some(InnerKind::Type(TypeKind::Double)) => "d".into(),
        Some(InnerKind::Type(TypeKind::Real)) => "f".into(),
        Some(InnerKind::Type(TypeKind::Decimal)) => "SqlDecimal".into(),
        Some(InnerKind::Type(TypeKind::Null)) => "null".into(),
        Some(InnerKind::Type(TypeKind::ISize)) => "isize".into(),
        Some(InnerKind::Type(TypeKind::USize)) => "usize".into(),
        Some(InnerKind::Type(TypeKind::ShortInterval)) => "ShortInterval".into(),
        Some(InnerKind::Type(TypeKind::LongInterval)) => "LongInterval".into(),
        Some(InnerKind::Type(TypeKind::Timestamp)) => "Timestamp".into(),
        Some(InnerKind::Type(TypeKind::Date)) => "Date".into(),
        Some(InnerKind::Type(TypeKind::Bool)) => "b".into(),
        _ => {
            return Err(Error::new(format!(
                "unsupported scalar runtime overload for {}",
                ty.class()
            )))
        }
    };
    Ok(format!("{base}{}", suffix(ty)?))
}

pub(super) struct Printer<'a>(pub &'a Circuit);

impl Printer<'_> {
    fn null_literal(&self, ty: NodeId) -> Result<String, Error> {
        let ty = rust_type(self.0, ty)?;
        let value = ty
            .strip_prefix("Option<")
            .and_then(|t| t.strip_suffix('>'))
            .ok_or_else(|| Error::new("NULL literal has a required type"))?;
        Ok(format!("None::<{value}>"))
    }

    fn path(&self, path: NodeId) -> Result<String, Error> {
        node(self.0, path)?
            .edges("components")?
            .into_iter()
            .map(|id| {
                let segment = node(self.0, id)?;
                let sym = text(segment, "identifier")?;
                let mut name = match sym {
                    "vec!" => "vec!".to_owned(),
                    _ => sym
                        .split("::")
                        .map(identifier)
                        .collect::<Result<Vec<_>, _>>()?
                        .join("::"),
                };
                let args = segment
                    .edges("genericArgs")?
                    .into_iter()
                    .map(|id| rust_type(self.0, id))
                    .collect::<Result<Vec<_>, _>>()?;
                if !args.is_empty() {
                    name.push_str(&format!("::<{}>", args.join(", ")));
                }
                Ok(name)
            })
            .collect::<Result<Vec<_>, Error>>()
            .map(|s| s.join("::"))
    }

    pub fn expression(&self, id: NodeId) -> Result<String, Error> {
        let n = node(self.0, id)?;
        let child = |key| self.expression(n.edge(key)?);
        let ty_id = n.edge("type")?;
        let ty = node(self.0, ty_id)?;
        let wrap = |s| -> Result<String, Error> {
            Ok(if nullable(ty)? {
                format!("Some({s})")
            } else {
                s
            })
        };
        let kind = match n.inner_kind() {
            Some(InnerKind::Expression(kind)) => *kind,
            _ => {
                return Err(Error::new(format!(
                    "expected expression, found {}",
                    n.class()
                )))
            }
        };
        match kind {
            Expr::I8Literal
            | Expr::I16Literal
            | Expr::I32Literal
            | Expr::I64Literal
            | Expr::I128Literal
            | Expr::U8Literal
            | Expr::U16Literal
            | Expr::U32Literal
            | Expr::U64Literal
            | Expr::U128Literal => {
                let Some(value) = n.data("value") else {
                    return self.null_literal(ty_id);
                };
                let raw = value
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.to_string());
                let literal = if raw.starts_with('-') {
                    raw.parse::<i128>().map(|v| v.to_string())
                } else {
                    raw.parse::<u128>().map(|v| v.to_string())
                }
                .map_err(|_| Error::new("invalid integer literal"))?;
                let name = runtime_name(self.0, ty_id)?;
                wrap(format!("{literal}{}", name.trim_end_matches('N')))
            }
            Expr::BoolLiteral => match n.data("value") {
                Some(v) => wrap(
                    v.as_bool()
                        .ok_or_else(|| Error::new("invalid boolean literal"))?
                        .to_string(),
                ),
                None => self.null_literal(ty_id),
            },
            Expr::TimestampLiteral | Expr::ShortIntervalLiteral => {
                let Some(v) = n.data("runtimeMicros").or_else(|| n.data("value")) else {
                    return self.null_literal(ty_id);
                };
                let micros = v
                    .as_i64()
                    .or_else(|| v.as_str()?.parse::<i64>().ok())
                    .ok_or_else(|| Error::new("invalid microsecond literal"))?;
                let name = if kind == Expr::TimestampLiteral {
                    "Timestamp"
                } else {
                    "ShortInterval"
                };
                wrap(format!("{name}::from_microseconds({micros})"))
            }
            Expr::StringLiteral
            | Expr::StrLiteral
            | Expr::DecimalLiteral
            | Expr::DateLiteral
            | Expr::LongIntervalLiteral
            | Expr::DoubleLiteral
            | Expr::RealLiteral
            | Expr::ISizeLiteral => {
                let Some(value) = n.data("value") else {
                    return self.null_literal(ty_id);
                };
                let literal = match kind {
                    Expr::StringLiteral => format!("SqlString::from({:?})", text(n, "value")?),
                    Expr::StrLiteral => format!("{:?}", text(n, "value")?),
                    Expr::DecimalLiteral => {
                        let precision = ty
                            .data("precision")
                            .and_then(|n| n.as_u64())
                            .ok_or_else(|| Error::new("missing decimal precision"))?;
                        let scale = ty
                            .data("scale")
                            .and_then(|n| n.as_u64())
                            .ok_or_else(|| Error::new("missing decimal scale"))?;
                        format!("{:?}.parse::<SqlDecimal<{precision}, {scale}>>().expect(\"decimal literal\")", text(n,"value")?)
                    }
                    _ => {
                        let v = value
                            .as_i64()
                            .or_else(|| value.as_str()?.parse().ok())
                            .ok_or_else(|| Error::new("invalid numeric literal"))?;
                        match kind {
                            Expr::DateLiteral => format!(
                                "Date::from_days({})",
                                i32::try_from(v).map_err(|_| Error::new("date out of range"))?
                            ),
                            Expr::LongIntervalLiteral => format!(
                                "LongInterval::from_months({})",
                                i32::try_from(v)
                                    .map_err(|_| Error::new("interval out of range"))?
                            ),
                            Expr::DoubleLiteral => {
                                format!("F64::new(f64::from_bits({}))", v as u64)
                            }
                            Expr::RealLiteral => {
                                format!("F32::new(f32::from_bits({}))", v as i32 as u32)
                            }
                            _ => format!("{v}isize"),
                        }
                    }
                };
                wrap(literal)
            }
            Expr::VoidLiteral => Ok("()".into()),
            Expr::NullLiteral => Ok("None::<()>".into()),
            Expr::Field => {
                let base = n.edge("expression")?;
                let index = n
                    .data("fieldNo")
                    .and_then(|n| n.as_u64())
                    .ok_or_else(|| Error::new("missing tuple field number"))?;
                let base_type = node(self.0, node(self.0, base)?.edge("type")?)?;
                if nullable(base_type)? {
                    let fields = base_type.edges("tupFields")?;
                    let field = fields
                        .get(index as usize)
                        .ok_or_else(|| Error::new("tuple field out of range"))?;
                    let method = if nullable(node(self.0, *field)?)? {
                        "and_then"
                    } else {
                        "map"
                    };
                    return Ok(format!(
                        "({}).as_ref().{method}(|row| row.{index}.clone())",
                        self.expression(base)?
                    ));
                }
                Ok(format!("({}).{index}", self.expression(base)?))
            }
            Expr::ZSet => {
                let rows = n.edges("data")?;
                let Some(feldera_sql_ir::Field::Array(weights)) = n.field("weights") else {
                    return Err(Error::new("missing constant weights"));
                };
                if rows.len() != weights.len() {
                    return Err(Error::new("different numbers of constant rows and weights"));
                }
                let mut data = Vec::with_capacity(rows.len());
                for (row, weight) in rows.into_iter().zip(weights) {
                    let feldera_sql_ir::Field::Data(w) = weight else {
                        return Err(Error::new("expected constant weight"));
                    };
                    let w = w
                        .as_i64()
                        .or_else(|| w.as_str()?.parse::<i64>().ok())
                        .ok_or_else(|| Error::new("invalid constant weight"))?;
                    data.push(format!("{} => {w}", self.expression(row)?));
                }
                Ok(format!("zset!({})", data.join(", ")))
            }
            Expr::Tuple | Expr::RawTuple => {
                if n.field("fields").is_none() {
                    return self.null_literal(ty_id);
                }
                let fields = n
                    .edges("fields")?
                    .into_iter()
                    .map(|id| self.expression(id))
                    .collect::<Result<Vec<_>, _>>()?;
                let value = if kind == Expr::Tuple {
                    format!("Tup{}::new({})", fields.len(), fields.join(", "))
                } else if fields.is_empty() {
                    "()".into()
                } else {
                    format!("({},)", fields.join(", "))
                };
                wrap(value)
            }
            Expr::Return => Ok(match n.field("argument").and_then(|f| f.node_id()) {
                Some(id) => format!("return {}", self.expression(id)?),
                None => "return".into(),
            }),
            Expr::Block => {
                let mut body = String::from("{ ");
                for id in n.edges("contents")? {
                    let stmt = node(self.0, id)?;
                    match stmt.class() {
                        "DBSPExpressionStatement" => {
                            body.push_str(&self.expression(stmt.edge("expression")?)?)
                        }
                        "DBSPLetStatement" => {
                            let name = identifier(text(stmt, "variable")?)?;
                            let mutable =
                                if stmt.data("mutable").and_then(|v| v.as_bool()) == Some(true) {
                                    "mut "
                                } else {
                                    ""
                                };
                            body.push_str(&format!(
                                "let {mutable}{name}: {}",
                                rust_type(self.0, stmt.edge("type")?)?
                            ));
                            if let Some(init) = stmt.field("initializer").and_then(|f| f.node_id())
                            {
                                body.push_str(" = ");
                                body.push_str(&self.expression(init)?);
                            }
                        }
                        other => {
                            return Err(Error::new(format!("unsupported Rust statement {other}")))
                        }
                    }
                    body.push_str("; ");
                }
                if let Some(id) = n.field("lastExpression").and_then(|f| f.node_id()) {
                    body.push_str(&self.expression(id)?);
                }
                body.push_str(" }");
                Ok(body)
            }
            Expr::Unary => {
                let source = child("source")?;
                match text(n, "opcode")? {
                    "NOT" if !nullable(ty)? => Ok(format!("(!{source})")),
                    "NOT" => Ok(format!("({source}).map(|value| !value)")),
                    "NEG" => Ok(format!(
                        "neg_{}_({source})",
                        runtime_name(self.0, node(self.0, n.edge("source")?)?.edge("type")?)?
                    )),
                    "WRAP_BOOL" => Ok(format!("wrap_bool({source})")),
                    op => Err(Error::new(format!("unsupported Rust unary opcode {op}"))),
                }
            }
            Expr::VariablePath => identifier(text(n, "variable")?),
            Expr::Array => {
                if n.field("data").is_none() {
                    return self.null_literal(ty_id);
                }
                let values = n
                    .edges("data")?
                    .into_iter()
                    .map(|id| self.expression(id))
                    .collect::<Result<Vec<_>, _>>()?;
                let value = if values.is_empty() {
                    let element = only_argument(ty)?;
                    format!(
                        "std::sync::Arc::new(Vec::<{}>::new())",
                        rust_type(self.0, element)?
                    )
                } else {
                    format!("std::sync::Arc::new(vec![{}])", values.join(", "))
                };
                wrap(value)
            }
            Expr::Fold => Ok(format!(
                "dbsp::operator::Fold::<_, _, {}, _, _>::with_output({}, {}, {})",
                rust_type(self.0, n.edge("semigroup")?)?,
                child("zero")?,
                child("increment")?,
                child("postProcess")?
            )),
            Expr::IsNull => {
                let inner = node(self.0, n.edge("expression")?)?;
                if nullable(node(self.0, inner.edge("type")?)?)? {
                    Ok(format!("({}).is_none()", child("expression")?))
                } else {
                    Ok("false".into())
                }
            }
            Expr::Unwrap => {
                let inner = child("expression")?;
                let message = text(n, "message")?;
                if message.is_empty() {
                    Ok(format!("({inner}).unwrap()"))
                } else {
                    Ok(format!("unwrap_value({inner}, {message:?})"))
                }
            }
            Expr::Assignment => Ok(format!("{} = {}", child("left")?, child("right")?)),
            Expr::Path => self.path(n.edge("path")?),
            Expr::Apply | Expr::ApplyMethod | Expr::Constructor => {
                let mut function = child("function")?;
                if kind == Expr::ApplyMethod {
                    function = format!("({}).{function}", child("self")?);
                }
                let args = n
                    .edges("arguments")?
                    .into_iter()
                    .map(|a| self.expression(a))
                    .collect::<Result<Vec<_>, _>>()?;
                if kind == Expr::Apply
                    && matches!(
                        node(self.0, n.edge("function")?)?.inner_kind(),
                        Some(InnerKind::Expression(Expr::Closure))
                    )
                {
                    function = format!("({function})");
                }
                Ok(format!("{function}({})", args.join(", ")))
            }
            Expr::Some => Ok(format!("Some({})", child("expression")?)),
            Expr::Clone => Ok(format!("({}).clone()", child("expression")?)),
            Expr::Deref => Ok(format!("(*{})", child("expression")?)),
            Expr::Borrow => {
                let reference = if n.data("mut").and_then(|v| v.as_bool()) == Some(true) {
                    "&mut "
                } else {
                    "&"
                };
                Ok(format!("({reference}{})", child("expression")?))
            }
            Expr::If => {
                let condition = child("condition")?;
                let yes = child("positive")?;
                let no = n
                    .field("negative")
                    .and_then(|f| f.node_id())
                    .map(|id| self.expression(id))
                    .transpose()?;
                Ok(match no {
                    Some(no) => format!("(if {condition} {{ {yes} }} else {{ {no} }})"),
                    None => format!("(if {condition} {{ {yes} }})"),
                })
            }
            Expr::Closure => {
                let params = n
                    .edges("parameters")?
                    .into_iter()
                    .map(|id| parameter(self.0, id))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(format!(
                    "move |{}| {{ {} }}",
                    params.join(", "),
                    child("body")?
                ))
            }
            Expr::Let => Ok(format!(
                "{{ let {} = {}; {} }}",
                child("variable")?,
                child("initializer")?,
                child("consumer")?
            )),
            Expr::Lazy => Ok(format!(
                "std::cell::LazyCell::new(|| {{ {} }})",
                child("expression")?
            )),
            Expr::HandleError => {
                let function = match text(n, "runtimeBehavior")? {
                    "Panic" => "handle_error",
                    "ReturnNone" => "handle_error_safe",
                    mode => {
                        return Err(Error::new(format!(
                            "unsupported scalar error behavior {mode}"
                        )))
                    }
                };
                Ok(format!("{function}({})", child("source")?))
            }
            Expr::Cast => {
                let target = only_argument(ty)?;
                let source = node(self.0, n.edge("source")?)?.edge("type")?;
                let dest = node(self.0, target)?;
                let dims = decimal_args([dest, node(self.0, source)?])?;
                let extra = if dest.inner_kind().is_some_and(|k| {
                    matches!(k, InnerKind::Type(TypeKind::String | TypeKind::Binary))
                }) {
                    let precision = dest
                        .data("precision")
                        .and_then(|v| v.as_i64())
                        .ok_or_else(|| Error::new("missing cast precision"))?;
                    let fixed = dest
                        .data("fixed")
                        .and_then(|v| v.as_bool())
                        .ok_or_else(|| Error::new("missing cast fixedness"))?;
                    format!(", {precision}, {fixed}")
                } else {
                    String::new()
                };
                Ok(format!(
                    "cast_to_{}_{}{dims}({}{extra})",
                    runtime_name(self.0, target)?,
                    runtime_name(self.0, source)?,
                    child("source")?
                ))
            }
            Expr::Binary | Expr::TimeAddSub | Expr::ConditionalIncrement => {
                let lname = node(self.0, n.edge("left")?)?.edge("type")?;
                let rname = node(self.0, n.edge("right")?)?.edge("type")?;
                let opcode = text(n, "opcode")?;
                let left_ty = node(self.0, lname)?;
                let right_ty = node(self.0, rname)?;
                let left = child("left")?;
                let right = child("right")?;
                let universal = || -> Result<String, Error> {
                    Ok(format!(
                        "{}_{}_{}",
                        opcode.to_ascii_lowercase(),
                        suffix(left_ty)?,
                        suffix(right_ty)?
                    ))
                };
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
                    "ADD"
                        if matches!(
                            left_ty.inner_kind(),
                            Some(InnerKind::Type(TypeKind::Tuple))
                        ) =>
                    {
                        return Ok(format!("({left}).add_by_ref(&{right})"))
                    }
                    "MUL_WEIGHT" => return Ok(format!("({left}).mul_by_ref(&{right})")),
                    "AND" | "OR" => {
                        return Ok(format!(
                            "{}_{}_{}({left}, || {right})",
                            opcode.to_ascii_lowercase(),
                            runtime_name(self.0, lname)?,
                            runtime_name(self.0, rname)?
                        ))
                    }
                    "RUST_INDEX" | "SAFE_RUST_INDEX" => {
                        let element = node(self.0, only_argument(left_ty)?)?;
                        return Ok(format!(
                            "index{}{}{}(&{left}, {right})",
                            argument_suffix(left_ty)?,
                            argument_suffix(element)?,
                            argument_suffix(right_ty)?
                        ));
                    }
                    "AGG_MIN" | "AGG_MAX" => {
                        let name = universal()?;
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
                let name = match opcode {
                    "IS_DISTINCT" | "MAX_NULL_WINS" | "EQ" | "NEQ" | "GT" | "LT" | "GTE"
                    | "LTE" => format!(
                        "{}_{}_{}",
                        opcode.to_ascii_lowercase(),
                        suffix(node(self.0, lname)?)?,
                        suffix(node(self.0, rname)?)?
                    ),
                    "ARRAY_CONVERT" => format!(
                        "array_map{}{}",
                        argument_suffix(node(self.0, lname)?)?,
                        argument_suffix(node(self.0, rname)?)?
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
                        let l = runtime_name(self.0, lname)?;
                        let r = runtime_name(self.0, rname)?;
                        if kind == Expr::TimeAddSub {
                            format!(
                                "{stem}_{}_{}_{}{}{}",
                                runtime_name(self.0, ty_id)?.trim_end_matches('N'),
                                l.trim_end_matches('N'),
                                r.trim_end_matches('N'),
                                argument_suffix(node(self.0, lname)?)?,
                                argument_suffix(node(self.0, rname)?)?
                            )
                        } else {
                            format!("{stem}_{l}_{r}{}", decimal_args([left_ty, right_ty, ty])?)
                        }
                    }
                };
                Ok(format!("{name}({left}, {right})"))
            }
            _ => Err(Error::new(format!(
                "unsupported scalar Rust expression {}",
                n.class()
            ))),
        }
    }
}

fn decimal_args<'a>(types: impl IntoIterator<Item = &'a Node>) -> Result<String, Error> {
    let mut args = Vec::new();
    for ty in types {
        if matches!(ty.inner_kind(), Some(InnerKind::Type(TypeKind::Decimal))) {
            for key in ["precision", "scale"] {
                args.push(
                    ty.data(key)
                        .and_then(|x| x.as_u64())
                        .ok_or_else(|| Error::new("invalid decimal type"))?
                        .to_string(),
                );
            }
        }
    }
    Ok(if args.is_empty() {
        String::new()
    } else {
        format!("::<{}>", args.join(", "))
    })
}

fn only_argument(ty: &Node) -> Result<NodeId, Error> {
    match ty.edges("typeArgs")?.as_slice() {
        [id] => Ok(*id),
        _ => Err(Error::new(format!(
            "{} requires one type argument",
            ty.class()
        ))),
    }
}

pub(super) fn parameter(circuit: &Circuit, id: NodeId) -> Result<String, Error> {
    let p = node(circuit, id)?;
    Ok(format!(
        "{}: {}",
        identifier(text(p, "name")?)?,
        rust_type(circuit, p.edge("type")?)?
    ))
}
