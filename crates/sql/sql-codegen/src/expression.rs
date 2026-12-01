//! Scalar Rust expressions over the SQL runtime types.
mod binary;
use crate::{identifier, node, text, types::rust_type};
use feldera_sql_ir::{Circuit, Error, ExpressionKind as Expr, InnerKind, Node, NodeId, TypeKind};
use std::fmt::Write;

// Match the Rust string spelling that is part of Java's persistent IDs.
pub(crate) fn quoted_literal(value: &str) -> String {
    let mut out = String::from("\"");
    for c in value.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\r' => out.push_str("\\r"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            ' '..='~' => out.push(c),
            _ => write!(out, "\\u{{{:04x}}}", u32::from(c)).unwrap(),
        }
    }
    out.push('"');
    out
}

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

fn decimal_literal(node: &Node, ty: &Node) -> Result<String, Error> {
    let parameter = |field| {
        ty.data(field)
            .and_then(|v| v.as_u64())
            .ok_or_else(|| Error::new(format!("missing decimal {field}")))
    };
    let precision = parameter("precision")?;
    let scale = parameter("scale")?;
    let (digits, input_scale) = feldera_sql_expr::decimal_literal_parts(node)?;
    // BigDecimal.stripTrailingZeros() canonicalizes zero to scale 0.
    let (digits, exponent) = if digits == "0" {
        ("0", 0)
    } else {
        let trimmed = digits.trim_end_matches('0');
        let zeros = (digits.len() - trimmed.len()) as i64;
        let exponent = input_scale
            .checked_sub(zeros)
            .and_then(|n| i32::try_from(n).ok())
            .ok_or_else(|| Error::new("decimal literal scale out of range"))?;
        (trimmed, exponent)
    };
    let value = feldera_sql_ir::numeric_text::decimal_text(digits, i64::from(exponent));
    Ok(format!(
        "SqlDecimal::<{precision}, {scale}>::new({digits}i128, {exponent}).expect(\"Could not convert {value} to DECIMAL({precision}, {scale})\")"
    ))
}

pub(super) fn literal_micros(node: &Node) -> Result<Option<i64>, Error> {
    node.data("runtimeMicros")
        .or_else(|| node.data("value"))
        .map(|v| {
            v.as_i64()
                .or_else(|| v.as_str()?.parse().ok())
                .ok_or_else(|| Error::new("invalid microsecond literal"))
        })
        .transpose()
}

pub(super) fn constant_weight(field: &feldera_sql_ir::Field) -> Result<i64, Error> {
    let feldera_sql_ir::Field::Data(value) = field else {
        return Err(Error::new("expected constant weight"));
    };
    value
        .as_i64()
        .or_else(|| value.as_str()?.parse().ok())
        .ok_or_else(|| Error::new("invalid constant weight"))
}

pub(super) fn runtime_name(circuit: &Circuit, id: NodeId) -> Result<String, Error> {
    let ty = node(circuit, id)?;
    Ok(format!("{}{}", runtime_base(ty)?, suffix(ty)?))
}

fn runtime_base(ty: &Node) -> Result<String, Error> {
    Ok(match ty.inner_kind() {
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
        Some(InnerKind::Type(TypeKind::ISize)) => "i".into(),
        Some(InnerKind::Type(TypeKind::USize)) => "u".into(),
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
    })
}

pub(crate) fn cast_operand_name(ty: &Node, include_interval_units: bool) -> Result<String, Error> {
    let mut name = runtime_base(ty)?;
    if include_interval_units
        && matches!(
            ty.inner_kind(),
            Some(InnerKind::Type(
                TypeKind::ShortInterval | TypeKind::LongInterval
            ))
        )
    {
        name.push('_');
        name.push_str(&identifier(text(ty, "units")?)?);
    }
    name.push_str(suffix(ty)?);
    Ok(name)
}

/// SQL runtime overload and optional length arguments used by a scalar cast.
pub(super) fn scalar_cast(
    target: &Node,
    source: &Node,
) -> Result<(String, Option<(i64, bool)>), Error> {
    let function = format!(
        "cast_to_{}_{}{}",
        cast_operand_name(target, true)?,
        // Casts within one interval family truncate to the destination unit.
        cast_operand_name(source, source.class() != target.class())?,
        decimal_args([target, source])?,
    );
    let width = if matches!(
        target.inner_kind(),
        Some(InnerKind::Type(TypeKind::String | TypeKind::Binary))
    ) {
        let precision = target
            .data("precision")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| Error::new("missing cast precision"))?;
        let fixed = target
            .data("fixed")
            .and_then(|v| v.as_bool())
            .ok_or_else(|| Error::new("missing cast fixedness"))?;
        Some((precision, fixed))
    } else {
        None
    };
    Ok((function, width))
}

pub(super) type Locations = std::cell::RefCell<Vec<(i32, i32)>>;

pub(super) struct Printer<'a> {
    pub circuit: &'a Circuit,
    pub locations: Option<&'a Locations>,
}

impl<'a> Printer<'a> {
    pub fn new(circuit: &'a Circuit) -> Self {
        Self {
            circuit,
            locations: None,
        }
    }
}

impl Printer<'_> {
    /// Indexed joins yield zero or more pairs. A lowered SQL join closure
    /// contributes exactly one pair for each matching input combination.
    pub(super) fn closure(&self, n: &Node, single_pair: bool) -> Result<String, Error> {
        let params = n
            .edges("parameters")?
            .into_iter()
            .map(|id| parameter(self.circuit, id))
            .collect::<Result<Vec<_>, _>>()?;
        let body = self.expression(n.edge("body")?)?;
        let body = if single_pair {
            format!("Some({body})")
        } else {
            body
        };
        Ok(format!("move |{}| {{ {body} }}", params.join(", ")))
    }

    pub(crate) fn null_literal(&self, ty: NodeId) -> Result<String, Error> {
        let ty = rust_type(self.circuit, ty)?;
        let value = ty
            .strip_prefix("Option<")
            .and_then(|t| t.strip_suffix('>'))
            .ok_or_else(|| Error::new("NULL literal has a required type"))?;
        Ok(format!("None::<{value}>"))
    }

    fn path(&self, path: NodeId) -> Result<String, Error> {
        node(self.circuit, path)?
            .edges("components")?
            .into_iter()
            .map(|id| {
                let segment = node(self.circuit, id)?;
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
                    .map(|id| rust_type(self.circuit, id))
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
        let n = node(self.circuit, id)?;
        let child = |key| self.expression(n.edge(key)?);
        let ty_id = n.edge("type")?;
        let ty = node(self.circuit, ty_id)?;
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
            | Expr::USizeLiteral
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
                let suffix = if kind == Expr::USizeLiteral {
                    "usize".into()
                } else {
                    runtime_base(ty)?
                };
                wrap(format!("{literal}{suffix}"))
            }
            Expr::BoolLiteral => match n.data("value") {
                Some(v) => wrap(
                    v.as_bool()
                        .ok_or_else(|| Error::new("invalid boolean literal"))?
                        .to_string(),
                ),
                None => self.null_literal(ty_id),
            },
            Expr::TimeLiteral => {
                use chrono::{NaiveTime, Timelike};

                let Some(value) = n.data("value") else {
                    return self.null_literal(ty_id);
                };
                let value = value
                    .as_str()
                    .ok_or_else(|| Error::new("expected TIME text"))?;
                // Calcite can spell a whole second with a trailing decimal point.
                let clock = value.strip_suffix('.').unwrap_or(value);
                let time = NaiveTime::parse_from_str(clock, "%H:%M:%S%.f")
                    .map_err(|_| Error::new("invalid TIME literal"))?;
                let nanos = u64::from(time.num_seconds_from_midnight()) * 1_000_000_000
                    + u64::from(time.nanosecond());
                wrap(format!("Time::from_nanoseconds({nanos}/*{value}*/)"))
            }
            Expr::TimestampLiteral | Expr::ShortIntervalLiteral => {
                let Some(micros) = literal_micros(n)? else {
                    return self.null_literal(ty_id);
                };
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
                    Expr::StringLiteral => format!(
                        "SqlString::from(arcstr::literal!({}))",
                        quoted_literal(text(n, "value")?)
                    ),
                    Expr::StrLiteral => format!("{:?}", text(n, "value")?),
                    Expr::DecimalLiteral => decimal_literal(n, ty)?,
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
                let base_type = node(self.circuit, node(self.circuit, base)?.edge("type")?)?;
                if nullable(base_type)? {
                    let fields = base_type.edges("tupFields")?;
                    let field = fields
                        .get(index as usize)
                        .ok_or_else(|| Error::new("tuple field out of range"))?;
                    let method = if nullable(node(self.circuit, *field)?)? {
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
                    let w = constant_weight(weight)?;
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
                    let stmt = node(self.circuit, id)?;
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
                                rust_type(self.circuit, stmt.edge("type")?)?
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
                    op @ ("NEG" | "IS_TRUE" | "IS_FALSE" | "IS_NOT_TRUE" | "IS_NOT_FALSE") => {
                        let operand = runtime_name(
                            self.circuit,
                            node(self.circuit, n.edge("source")?)?.edge("type")?,
                        )?;
                        Ok(format!("{}_{operand}_({source})", op.to_ascii_lowercase()))
                    }
                    "WRAP_BOOL" => Ok(format!("wrap_bool({source})")),
                    "TYPEDBOX" => Ok(format!("TypedBox::new({source})")),
                    "INDICATOR" => Ok(format!("{}({source})", indicator(self.circuit, ty_id)?)),
                    op => Err(Error::new(format!("unsupported Rust unary opcode {op}"))),
                }
            }
            Expr::VariablePath => identifier(text(n, "variable")?),
            Expr::Static => identifier(text(n, "name")?),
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
                        rust_type(self.circuit, element)?
                    )
                } else {
                    format!("std::sync::Arc::new(vec![{}])", values.join(", "))
                };
                wrap(value)
            }
            Expr::Fold => Ok(format!(
                "dbsp::operator::Fold::<_, _, {}, _, _>::with_output({}, {}, {})",
                rust_type(self.circuit, n.edge("semigroup")?)?,
                child("zero")?,
                child("increment")?,
                child("postProcess")?
            )),
            Expr::MinMax => {
                let name = match text(n, "aggregation")? {
                    kind @ ("Min" | "Max" | "MinSome1" | "ArgMinSome") => kind,
                    kind => return Err(Error::new(format!("unknown extremum aggregator {kind}"))),
                };
                let factory = format!("dbsp::operator::dynamic::aggregate::{name}");
                Ok(match n.field("postProcessing").and_then(|f| f.node_id()) {
                    Some(post) => format!(
                        "dbsp::operator::Postprocess::new({factory}, {})",
                        self.expression(post)?
                    ),
                    None => factory,
                })
            }
            Expr::IsNull => {
                let inner = node(self.circuit, n.edge("expression")?)?;
                if nullable(node(self.circuit, inner.edge("type")?)?)? {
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
                        node(self.circuit, n.edge("function")?)?.inner_kind(),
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
            Expr::Closure => self.closure(n, false),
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
                let value = child("source")?;
                let function = match text(n, "runtimeBehavior")? {
                    "Panic" => "handle_error",
                    "ReturnNone" => "handle_error_safe",
                    "PanicWithSource" => {
                        let position = n
                            .field("position")
                            .ok_or_else(|| Error::new("missing SQL error position"))?
                            .source_range()?;
                        if !position.is_valid() {
                            return Err(Error::new("invalid SQL error position"));
                        }
                        let site = if let Some(locations) = self.locations {
                            let mut locations = locations.borrow_mut();
                            let index = locations.len();
                            locations.push((position.start_line_number, position.start_column));
                            format!("sql_error_position(locations, {index})")
                        } else {
                            format!(
                                "SourcePosition::new({}, {})",
                                position.start_line_number, position.start_column
                            )
                        };
                        return Ok(format!(
                            "({value}).unwrap_or_else(|error| panic!(\"{{}}: {{error}}\", {site}))"
                        ));
                    }
                    mode => {
                        return Err(Error::new(format!(
                            "unsupported scalar error behavior {mode}"
                        )))
                    }
                };
                Ok(format!("{function}({value})"))
            }
            Expr::Cast => {
                let target = only_argument(ty)?;
                let source = node(
                    self.circuit,
                    node(self.circuit, n.edge("source")?)?.edge("type")?,
                )?;
                let dest = node(self.circuit, target)?;
                let (function, width) = scalar_cast(dest, source)?;
                let extra = width
                    .map(|(precision, fixed)| format!(", {precision}, {fixed}"))
                    .unwrap_or_default();
                Ok(format!("{function}({}{extra})", child("source")?))
            }
            Expr::Binary | Expr::TimeAddSub | Expr::ConditionalIncrement => self.binary(n, kind),
            _ => Err(Error::new(format!(
                "unsupported scalar Rust expression {}",
                n.class()
            ))),
        }
    }
}

pub(super) fn indicator(circuit: &Circuit, result: NodeId) -> Result<String, Error> {
    Ok(format!("indicator::<_, {}>", rust_type(circuit, result)?))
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
