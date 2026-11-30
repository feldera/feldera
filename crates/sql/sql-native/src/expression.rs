use crate::{
    functions::{Definition, Kind, Layout},
    node, text,
};
use anyhow::{bail, ensure, Context, Result};
use feldera_sql_ir::{Circuit, ExpressionKind as E, InnerKind, Node, NodeId, TypeKind as T};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Values live in a host-owned arena for the duration of one kernel invocation.
/// Generated code exchanges 32-bit handles. Zero, one and two denote NULL, false and true.
#[derive(Clone, Debug, PartialEq, Eq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[cfg_attr(
    feature = "dbsp-runtime",
    derive(
        rkyv::Archive,
        rkyv::Serialize,
        rkyv::Deserialize,
        feldera_macros::OrdRepr,
        feldera_macros::IsNone
    )
)]
#[cfg_attr(
    feature = "dbsp-runtime",
    archive(bound(serialize = "__S: rkyv::ser::ScratchSpace + rkyv::ser::Serializer"))
)]
#[cfg_attr(
    feature = "dbsp-runtime",
    archive_attr(derive(Eq, Ord, PartialEq, PartialOrd))
)]
#[derive(Default)]
pub enum Value {
    #[default]
    Null,
    Bool(bool),
    Integer(i64),
    String(String),
    Array(#[cfg_attr(feature = "dbsp-runtime", omit_bounds)] Vec<Value>),
    Row(#[cfg_attr(feature = "dbsp-runtime", omit_bounds)] Vec<Value>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Binary {
    Equal,
    Unequal,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
    Distinct,
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
    Min,
    Max,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Primitive {
    Literal(Value),
    Row,
    Array,
    Function(String),
    CastInt { width: u8, safe: bool },
    Field(u32),
    Unwrap(String),
    Binary(Binary, u8),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Unary {
    Not,
    IsNull,
    IsTrue,
    IsFalse,
    IsNotTrue,
    IsNotFalse,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Lazy {
    Coalesce,
    And,
    Or,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Expr {
    Parameter(u32),
    Null,
    Bool(bool),
    Apply(Primitive, Vec<Expr>),
    Unary(Unary, Box<Expr>),
    Lazy(Lazy, Box<Expr>, Box<Expr>),
    If(Box<Expr>, Box<Expr>, Box<Expr>),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Kernel {
    pub parameters: u32,
    pub body: Expr,
}
impl Kernel {
    pub fn lower(c: &Circuit, root: NodeId, defs: &BTreeMap<String, Definition>) -> Result<Self> {
        let closure = node(c, root)?;
        let (params, body) = if matches!(
            closure.inner_kind(),
            Some(InnerKind::Expression(E::Closure))
        ) {
            (closure.edges("parameters")?, closure.edge("body")?)
        } else {
            (Vec::new(), root)
        };
        Self::body(c, &params, body, defs)
    }
    pub(super) fn body(
        c: &Circuit,
        params: &[NodeId],
        body: NodeId,
        defs: &BTreeMap<String, Definition>,
    ) -> Result<Self> {
        let names = params
            .iter()
            .map(|id| text(node(c, *id)?, "name"))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            parameters: names.len().try_into()?,
            body: Lower {
                circuit: c,
                names,
                defs,
            }
            .expr(body)?,
        })
    }
}

struct Lower<'a> {
    circuit: &'a Circuit,
    defs: &'a BTreeMap<String, Definition>,
    names: Vec<&'a str>,
}
impl Lower<'_> {
    fn expr(&self, id: NodeId) -> Result<Expr> {
        let n = node(self.circuit, id)?;
        let child = |k| self.expr(n.edge(k)?);
        let args = |k| {
            n.edges(k)?
                .into_iter()
                .map(|id| self.expr(id))
                .collect::<Result<Vec<_>>>()
        };
        let Some(InnerKind::Expression(kind)) = n.inner_kind() else {
            bail!("expected expression at {}", n.class());
        };
        Ok(match kind {
            E::Deref | E::Borrow | E::Clone | E::Some => child("expression")?,
            E::VariablePath => {
                let name = text(n, "variable")?;
                Expr::Parameter(
                    self.names
                        .iter()
                        .position(|&p| p == name)
                        .with_context(|| format!("unbound native variable {name}"))?
                        .try_into()?,
                )
            }
            E::Field => Expr::Apply(
                Primitive::Field(
                    n.data("fieldNo")
                        .and_then(|v| v.as_u64())
                        .context("missing field number")?
                        .try_into()?,
                ),
                vec![child("expression")?],
            ),
            E::Tuple | E::RawTuple => {
                if n.field("fields").is_some() {
                    Expr::Apply(Primitive::Row, args("fields")?)
                } else {
                    Expr::Null
                }
            }
            E::Array => {
                if n.field("data").is_none() {
                    Expr::Null
                } else {
                    let exprs = args("data")?;
                    let values = exprs
                        .iter()
                        .map(|e| match e {
                            Expr::Null => Some(Value::Null),
                            Expr::Bool(b) => Some(Value::Bool(*b)),
                            Expr::Apply(Primitive::Literal(v), args) if args.is_empty() => {
                                Some(v.clone())
                            }
                            _ => None,
                        })
                        .collect::<Option<Vec<_>>>();
                    if let Some(values) = values {
                        Expr::Apply(Primitive::Literal(Value::Array(values)), vec![])
                    } else {
                        Expr::Apply(Primitive::Array, exprs)
                    }
                }
            }
            E::Apply => {
                let f = node(self.circuit, n.edge("function")?)?;
                let path = node(self.circuit, f.edge("path")?)?.edges("components")?;
                let [segment] = path.as_slice() else {
                    bail!("qualified native function call")
                };
                let name = text(node(self.circuit, *segment)?, "identifier")?;
                let def = self
                    .defs
                    .get(name)
                    .with_context(|| format!("unsupported native runtime call {name}"))?;
                let arguments = args("arguments")?;
                ensure!(
                    arguments.len() == def.parameters.len(),
                    "native function {name} arity"
                );
                Expr::Apply(Primitive::Function(name.into()), arguments)
            }
            E::HandleError => {
                let cast = node(self.circuit, n.edge("source")?)?;
                ensure!(
                    matches!(cast.inner_kind(), Some(InnerKind::Expression(E::Cast))),
                    "native error handler expects cast, found {}",
                    cast.class()
                );
                let safe = match text(n, "runtimeBehavior")? {
                    "Panic" => false,
                    "ReturnNone" => true,
                    s => bail!("native error mode {s}"),
                };
                let from = cast.edge("source")?;
                let source = Layout::read(self.circuit, node(self.circuit, from)?.edge("type")?)?;
                let target = Layout::read(self.circuit, n.edge("type")?)?;
                let (Kind::Integer(_), Kind::Integer(width)) = (source.kind, target.kind) else {
                    bail!(
                        "unsupported native cast {} to {}",
                        node(self.circuit, node(self.circuit, from)?.edge("type")?)?.class(),
                        node(self.circuit, n.edge("type")?)?.class()
                    )
                };
                Expr::Apply(Primitive::CastInt { width, safe }, vec![self.expr(from)?])
            }
            E::BoolLiteral => n
                .data("value")
                .and_then(|v| v.as_bool())
                .map_or(Expr::Null, Expr::Bool),
            E::NullLiteral => Expr::Null,
            E::I8Literal
            | E::I16Literal
            | E::I32Literal
            | E::I64Literal
            | E::DateLiteral
            | E::TimestampLiteral
            | E::LongIntervalLiteral
            | E::ShortIntervalLiteral => {
                match n.data("runtimeMicros").or_else(|| n.data("value")) {
                    None => Expr::Null,
                    Some(v) => Expr::Apply(
                        Primitive::Literal(Value::Integer(
                            v.as_i64()
                                .or_else(|| v.as_str()?.parse().ok())
                                .context("invalid native integer literal")?,
                        )),
                        vec![],
                    ),
                }
            }
            E::StringLiteral => match n.data("value") {
                None => Expr::Null,
                Some(v) => Expr::Apply(
                    Primitive::Literal(Value::String(
                        v.as_str().context("invalid string literal")?.into(),
                    )),
                    vec![],
                ),
            },
            E::IsNull => Expr::Unary(Unary::IsNull, Box::new(child("expression")?)),
            E::Unwrap
                if matches!(
                    node(
                        self.circuit,
                        node(self.circuit, n.edge("expression")?)?.edge("type")?
                    )?
                    .inner_kind(),
                    Some(InnerKind::Type(T::Result | T::SqlResult))
                ) =>
            {
                child("expression")?
            }
            E::Unwrap => Expr::Apply(
                Primitive::Unwrap(text(n, "message")?.into()),
                vec![child("expression")?],
            ),
            E::If => Expr::If(
                Box::new(child("condition")?),
                Box::new(child("positive")?),
                Box::new(child("negative")?),
            ),
            E::Unary => {
                let op = match text(n, "opcode")? {
                    "NOT" => Unary::Not,
                    "IS_TRUE" | "WRAP_BOOL" => Unary::IsTrue,
                    "IS_FALSE" => Unary::IsFalse,
                    "IS_NOT_TRUE" => Unary::IsNotTrue,
                    "IS_NOT_FALSE" => Unary::IsNotFalse,
                    other => bail!("unsupported native unary operation {other}"),
                };
                Expr::Unary(op, Box::new(child("source")?))
            }
            E::Binary | E::TimeAddSub => self.binary(n)?,
            E::Block if n.edges("contents")?.is_empty() => child("lastExpression")?,
            _ => bail!("unsupported native expression {}", n.class()),
        })
    }

    fn binary(&self, n: &Node) -> Result<Expr> {
        let l = self.expr(n.edge("left")?)?;
        let r = self.expr(n.edge("right")?)?;
        let opcode = text(n, "opcode")?;
        let lazy = match opcode {
            "COALESCE" => Some(Lazy::Coalesce),
            "AND" => Some(Lazy::And),
            "OR" => Some(Lazy::Or),
            _ => None,
        };
        if let Some(op) = lazy {
            return Ok(Expr::Lazy(op, Box::new(l), Box::new(r)));
        }
        let op = match opcode {
            "EQ" => Binary::Equal,
            "NEQ" => Binary::Unequal,
            "GT" => Binary::Greater,
            "GTE" => Binary::GreaterEqual,
            "LT" => Binary::Less,
            "LTE" => Binary::LessEqual,
            "IS_DISTINCT" => Binary::Distinct,
            "ADD" => Binary::Add,
            "SUB" => Binary::Subtract,
            "MUL" | "MUL_INTERVAL" => Binary::Multiply,
            "DIV" => Binary::Divide,
            "MOD" => Binary::Remainder,
            "AGG_MIN" => Binary::Min,
            "AGG_MAX" => Binary::Max,
            other => bail!("unsupported native binary operation {other}"),
        };
        let ty = node(self.circuit, n.edge("type")?)?;
        let width = if matches!(
            op,
            Binary::Add | Binary::Subtract | Binary::Multiply | Binary::Divide | Binary::Remainder
        ) {
            match ty.inner_kind() {
                Some(InnerKind::Type(T::Timestamp | T::ShortInterval))
                    if matches!(n.inner_kind(), Some(InnerKind::Expression(E::TimeAddSub)))
                        || opcode == "MUL_INTERVAL" =>
                {
                    64
                }
                Some(InnerKind::Type(T::Integer))
                    if ty.data("signed").and_then(|v| v.as_bool()) == Some(true) =>
                {
                    let width = ty
                        .data("width")
                        .and_then(|x| x.as_u64())
                        .context("missing integer width")?;
                    ensure!(
                        matches!(width, 8 | 16 | 32 | 64),
                        "unsupported native integer width {width}"
                    );
                    width as u8
                }
                _ => bail!("unsupported native {opcode} result {}", ty.class()),
            }
        } else {
            0
        };
        ensure!(
            n.field("condition").is_none(),
            "conditional native aggregate"
        );
        Ok(Expr::Apply(Primitive::Binary(op, width), vec![l, r]))
    }
}
