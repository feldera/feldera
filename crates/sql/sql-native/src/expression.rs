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
    /// Unscaled integer in the SQL field's declared decimal scale.
    Decimal(i128),
    /// Canonical, order-preserving encoding of an IEEE double.
    Double(u64),
    Array(#[cfg_attr(feature = "dbsp-runtime", omit_bounds)] Vec<Value>),
    Row(#[cfg_attr(feature = "dbsp-runtime", omit_bounds)] Vec<Value>),
    /// The internal accumulator for SUM over BIGINT.
    WideInteger(i128),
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
    Defer {
        kernel: u32,
    },
    Force,
    Transform {
        kernel: u32,
        filter: bool,
    },
    Builtin(crate::builtin::Builtin),
    Literal(Value),
    Row,
    Array,
    Function(String),
    // Retained for libraries published with the original v1 manifest.
    CastInt {
        width: u8,
        safe: bool,
    },
    Cast {
        source: Kind,
        target: Layout,
        safe: bool,
    },
    Scalar(crate::scalar::Scalar),
    DecimalBinary {
        op: Binary,
        left_scale: u8,
        right_scale: u8,
        result: crate::numeric::DecimalType,
    },
    AddFields,
    ScaleFields,
    MaxNullWins,
    Field(u32),
    SetField(Vec<u32>),
    AppendAggregate,
    Unwrap(String),
    WithPosition {
        line: u32,
        column: u32,
        operation: Box<Primitive>,
    },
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
    Defer(Box<Kernel>),
    Transform {
        input: Box<Expr>,
        function: Box<Kernel>,
        captures: u32,
        filter: bool,
    },
    Variable(u32),
    Let(Box<Expr>, Box<Expr>),
    Assign(u32, Box<Expr>),
    Return(Box<Expr>),
    Sequence(Box<Expr>, Box<Expr>),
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
        let mut kernel = Self::body(c, &params, body, defs)?;
        for (i, p) in params.iter().enumerate() {
            let ty = node(c, node(c, *p)?.edge("type")?)?;
            if matches!(ty.inner_kind(), Some(InnerKind::Type(T::Ref)))
                && ty.data("mutable").and_then(|v| v.as_bool()) == Some(true)
            {
                ensure!(i == 0, "only the first native accumulator can be mutable");
                kernel.body = Expr::Sequence(Box::new(kernel.body), Box::new(Expr::Variable(0)));
            }
        }
        Ok(kernel)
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

#[derive(Clone)]
struct Lower<'a> {
    circuit: &'a Circuit,
    defs: &'a BTreeMap<String, Definition>,
    names: Vec<&'a str>,
}
impl Lower<'_> {
    fn handle_error(&self, handler: &Node) -> Result<Expr> {
        let behavior = text(handler, "runtimeBehavior")?;
        let safe = match behavior {
            "ReturnNone" => true,
            "Panic" | "PanicWithSource" => false,
            _ => bail!("native error mode {behavior}"),
        };
        let source_id = handler.edge("source")?;
        let source = node(self.circuit, source_id)?;
        let expression = match source.inner_kind() {
            Some(InnerKind::Expression(E::Cast)) => {
                let input = source.edge("source")?;
                let from = Layout::read(self.circuit, node(self.circuit, input)?.edge("type")?)?;
                let target = Layout::read(self.circuit, handler.edge("type")?)?;
                crate::scalar::validate_cast(&from.kind, &target.kind)?;
                Expr::Apply(
                    Primitive::Cast {
                        source: from.kind,
                        target,
                        safe,
                    },
                    vec![self.expr(input)?],
                )
            }
            Some(InnerKind::Expression(E::Unwrap)) if !safe => self.expr(source_id)?,
            _ => bail!(
                "unsupported native {behavior} error handler for {}",
                source.class()
            ),
        };
        if behavior != "PanicWithSource" {
            return Ok(expression);
        }
        let range = handler
            .field("position")
            .context("missing SQL error position")?
            .source_range()?;
        ensure!(range.is_valid(), "invalid SQL error position");
        // A Result unwrap can lower to a value whose error was already checked.
        // For a fallible call, evaluate its operands before attributing an error to this site.
        Ok(match expression {
            Expr::Apply(operation, operands) => Expr::Apply(
                Primitive::WithPosition {
                    line: range.start_line_number.try_into()?,
                    column: range.start_column.try_into()?,
                    operation: Box::new(operation),
                },
                operands,
            ),
            value => value,
        })
    }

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
            E::Static => child("initializer")?,
            E::Lazy => Expr::Defer(Box::new(Kernel {
                parameters: self.names.len().try_into()?,
                body: child("expression")?,
            })),
            E::Deref
                if {
                    let operand = node(self.circuit, n.edge("expression")?)?;
                    let ty = node(self.circuit, operand.edge("type")?)?;
                    matches!(ty.inner_kind(), Some(InnerKind::Type(T::Lazy)))
                } =>
            {
                Expr::Apply(Primitive::Force, vec![child("expression")?])
            }
            E::Deref | E::Borrow | E::Clone | E::Some => child("expression")?,
            E::VariablePath => {
                let name = text(n, "variable")?;
                Expr::Variable(
                    self.names
                        .iter()
                        .rposition(|&p| p == name)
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
                let call_args = n.edges("arguments")?;
                match name {
                    "HasZero::zero" if call_args.is_empty() => {
                        let layout = Layout::read(self.circuit, n.edge("type")?)?;
                        return Ok(Expr::Apply(Primitive::Literal(zero(&layout)?), vec![]));
                    }
                    "AddByRef::add_by_ref" if call_args.len() == 2 => {
                        return Ok(Expr::Apply(Primitive::AddFields, args("arguments")?));
                    }
                    "array_filter_N" | "array_filter__" | "array_filterNN" | "array_filterN_"
                        if call_args.len() == 2 =>
                    {
                        return self.transform(call_args[0], call_args[1], true)
                    }
                    "vec!" => return Ok(Expr::Apply(Primitive::Array, args("arguments")?)),
                    "to_array" | "to_arrayN" if call_args.len() == 1 => {
                        return self.expr(call_args[0])
                    }
                    "array_agg" | "array_aggN" if call_args.len() == 5 => {
                        let values = args("arguments")?;
                        return self.assign(
                            call_args[0],
                            Expr::Apply(Primitive::AppendAggregate, values),
                        );
                    }
                    _ => {}
                }
                if let Some(op) = crate::builtin::Builtin::named(name) {
                    return Ok(Expr::Apply(Primitive::Builtin(op), args("arguments")?));
                }
                if let Some(op) = crate::scalar::Scalar::named(name, || {
                    Ok(Layout::read(self.circuit, n.edge("type")?)?.kind)
                })? {
                    return Ok(Expr::Apply(Primitive::Scalar(op), args("arguments")?));
                }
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
            E::ApplyMethod => {
                let f = node(self.circuit, n.edge("function")?)?;
                let method = if let Some(name) = f.data("variable").and_then(|n| n.as_str()) {
                    name
                } else {
                    let path = node(self.circuit, f.edge("path")?)?.edges("components")?;
                    let [segment] = path.as_slice() else {
                        bail!("qualified native method")
                    };
                    text(node(self.circuit, *segment)?, "identifier")?
                };
                let args = n.edges("arguments")?;
                match (method, args.as_slice()) {
                    ("into_iter" | "iter" | "cloned" | "clone", []) => child("self")?,
                    ("unwrap", []) => {
                        let receiver = node(self.circuit, n.edge("self")?)?;
                        let is_result = matches!(
                            node(self.circuit, receiver.edge("type")?)?.inner_kind(),
                            Some(InnerKind::Type(T::Result | T::SqlResult))
                        );
                        if is_result {
                            child("self")?
                        } else {
                            Expr::Apply(Primitive::Unwrap(String::new()), vec![child("self")?])
                        }
                    }
                    ("map", [f]) => self.transform(n.edge("self")?, *f, false)?,
                    ("enumerate", []) => Expr::Apply(
                        Primitive::Builtin(crate::builtin::Builtin::Enumerate),
                        vec![child("self")?],
                    ),
                    _ => bail!("unsupported native method {method}"),
                }
            }
            E::HandleError => self.handle_error(n)?,
            E::DecimalLiteral => match n.data("value") {
                None => Expr::Null,
                Some(v) => {
                    let layout = Layout::read(self.circuit, n.edge("type")?)?;
                    let value = crate::numeric::DecimalType::from_kind(&layout.kind)?
                        .parse(v.as_str().context("decimal literal requires text")?)?;
                    Expr::Apply(Primitive::Literal(value), vec![])
                }
            },
            E::DoubleLiteral => match n.data("value") {
                None => Expr::Null,
                Some(v) => {
                    let bits = v
                        .as_i64()
                        .or_else(|| v.as_str()?.parse().ok())
                        .context("invalid double bits")?;
                    Expr::Apply(
                        Primitive::Literal(crate::numeric::double(f64::from_bits(bits as u64))),
                        vec![],
                    )
                }
            },
            E::BoolLiteral => n
                .data("value")
                .and_then(|v| v.as_bool())
                .map_or(Expr::Null, Expr::Bool),
            E::NullLiteral => Expr::Null,
            E::I128Literal => match n.data("value") {
                None => Expr::Null,
                Some(v) => {
                    let wide = if let Some(s) = v.as_str() {
                        s.parse()?
                    } else {
                        v.to_string().parse()?
                    };
                    Expr::Apply(Primitive::Literal(Value::WideInteger(wide)), vec![])
                }
            },
            E::ISizeLiteral
            | E::I8Literal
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
            E::If => {
                let negative = match n.field("negative").and_then(|field| field.node_id()) {
                    Some(id) => self.expr(id)?,
                    None => {
                        ensure!(
                            matches!(
                                node(self.circuit, n.edge("type")?)?.inner_kind(),
                                Some(InnerKind::Type(T::Void))
                            ),
                            "value-producing native if requires an else branch"
                        );
                        Expr::Null
                    }
                };
                Expr::If(
                    Box::new(child("condition")?),
                    Box::new(child("positive")?),
                    Box::new(negative),
                )
            }
            E::Return => Expr::Return(Box::new(
                n.field("argument")
                    .and_then(|field| field.node_id())
                    .map_or(Ok(Expr::Null), |id| self.expr(id))?,
            )),
            E::Unary => {
                let op = match text(n, "opcode")? {
                    "INDICATOR" => {
                        let result = Layout::read(self.circuit, n.edge("type")?)?;
                        let literal = |n: i64| -> Result<Box<Expr>> {
                            let value = match &result.kind {
                                Kind::Integer(128) => Value::WideInteger(n.into()),
                                Kind::Integer(_) => Value::Integer(n),
                                Kind::Double => crate::numeric::double(n as f64),
                                Kind::Decimal { .. } => {
                                    crate::numeric::DecimalType::from_kind(&result.kind)?
                                        .convert(n.into(), 0)?
                                }
                                kind => {
                                    bail!("indicator requires a numeric result, found {kind:?}")
                                }
                            };
                            Ok(Box::new(Expr::Apply(Primitive::Literal(value), vec![])))
                        };
                        let is_null = Expr::Unary(Unary::IsNull, Box::new(child("source")?));
                        return Ok(Expr::If(Box::new(is_null), literal(0)?, literal(1)?));
                    }
                    "NEG" => {
                        let layout = Layout::read(self.circuit, n.edge("type")?)?;
                        let Kind::Integer(width) = layout.kind else {
                            bail!("unsupported native negation")
                        };
                        return Ok(Expr::Apply(
                            Primitive::Binary(Binary::Subtract, width),
                            vec![
                                Expr::Apply(Primitive::Literal(Value::Integer(0)), vec![]),
                                child("source")?,
                            ],
                        ));
                    }
                    "NOT" => Unary::Not,
                    "IS_TRUE" | "WRAP_BOOL" => Unary::IsTrue,
                    "IS_FALSE" => Unary::IsFalse,
                    "IS_NOT_TRUE" => Unary::IsNotTrue,
                    "IS_NOT_FALSE" => Unary::IsNotFalse,
                    other => bail!("unsupported native unary operation {other}"),
                };
                Expr::Unary(op, Box::new(child("source")?))
            }
            E::Binary | E::TimeAddSub | E::ConditionalIncrement => self.binary(n)?,
            E::Block => self.block(
                &n.edges("contents")?,
                n.field("lastExpression").and_then(|v| v.node_id()),
            )?,
            E::Assignment => self.assign(n.edge("left")?, child("right")?)?,
            E::VoidLiteral => Expr::Null,
            E::Let => {
                let var = node(self.circuit, n.edge("variable")?)?;
                let mut scope = self.clone();
                scope.names.push(text(var, "variable")?);
                Expr::Let(
                    Box::new(child("initializer")?),
                    Box::new(scope.expr(n.edge("consumer")?)?),
                )
            }
            _ => bail!("unsupported native expression {}", n.class()),
        })
    }

    fn block(&self, statements: &[NodeId], result: Option<NodeId>) -> Result<Expr> {
        let Some((&first, rest)) = statements.split_first() else {
            return result.map_or(Ok(Expr::Null), |id| self.expr(id));
        };
        let stmt = node(self.circuit, first)?;
        match stmt.class() {
            "DBSPLetStatement" => {
                let init = self.expr(stmt.edge("initializer")?)?;
                let mut scope = self.clone();
                scope.names.push(text(stmt, "variable")?);
                Ok(Expr::Let(
                    Box::new(init),
                    Box::new(scope.block(rest, result)?),
                ))
            }
            "DBSPExpressionStatement" => Ok(Expr::Sequence(
                Box::new(self.expr(stmt.edge("expression")?)?),
                Box::new(self.block(rest, result)?),
            )),
            _ => bail!("unsupported native statement {}", stmt.class()),
        }
    }

    fn assign(&self, mut place: NodeId, new_value: Expr) -> Result<Expr> {
        let mut fields = Vec::new();
        let variable = loop {
            let p = node(self.circuit, place)?;
            match p.inner_kind() {
                Some(InnerKind::Expression(E::Deref | E::Borrow)) => {
                    place = p.edge("expression")?
                }
                Some(InnerKind::Expression(E::Field)) => {
                    fields.push(
                        p.data("fieldNo")
                            .and_then(|v| v.as_u64())
                            .context("missing assigned field")?
                            .try_into()?,
                    );
                    place = p.edge("expression")?;
                }
                Some(InnerKind::Expression(E::VariablePath)) => {
                    let name = text(p, "variable")?;
                    break self
                        .names
                        .iter()
                        .rposition(|n| *n == name)
                        .context("unbound assignment target")?
                        .try_into()?;
                }
                _ => bail!("unsupported assignment target {}", p.class()),
            }
        };
        fields.reverse();
        let value = if fields.is_empty() {
            new_value
        } else {
            Expr::Apply(
                Primitive::SetField(fields),
                vec![Expr::Variable(variable), new_value],
            )
        };
        Ok(Expr::Assign(variable, Box::new(value)))
    }

    fn transform(&self, input: NodeId, function: NodeId, filter: bool) -> Result<Expr> {
        let closure = node(self.circuit, function)?;
        ensure!(
            matches!(
                closure.inner_kind(),
                Some(InnerKind::Expression(E::Closure))
            ),
            "expected an array element closure"
        );
        let params = closure.edges("parameters")?;
        let [element] = params.as_slice() else {
            bail!("array closure needs one argument")
        };
        let mut scope = self.clone();
        scope
            .names
            .push(text(node(self.circuit, *element)?, "name")?);
        let kernel = Kernel {
            parameters: scope.names.len().try_into()?,
            body: scope.expr(closure.edge("body")?)?,
        };
        Ok(Expr::Transform {
            input: Box::new(self.expr(input)?),
            function: Box::new(kernel),
            captures: self.names.len().try_into()?,
            filter,
        })
    }

    fn binary(&self, n: &Node) -> Result<Expr> {
        if text(n, "opcode")? == "ARRAY_CONVERT" {
            return self.transform(n.edge("left")?, n.edge("right")?, false);
        }
        if matches!(text(n, "opcode")?, "RUST_INDEX" | "SAFE_RUST_INDEX") {
            return Ok(Expr::Apply(
                Primitive::Builtin(crate::builtin::Builtin::Index),
                vec![self.expr(n.edge("left")?)?, self.expr(n.edge("right")?)?],
            ));
        }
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
        let ty = node(self.circuit, n.edge("type")?)?;
        let operand_type = |key| {
            node(
                self.circuit,
                node(self.circuit, n.edge(key)?)?.edge("type")?,
            )
        };
        let scalar = match opcode {
            "CONCAT" => Some(crate::scalar::Scalar::Concat),
            "DIV_INTERVAL" => Some(crate::scalar::Scalar::DivideInterval),
            "MUL_INTERVAL"
                if matches!(
                    operand_type("right")?.inner_kind(),
                    Some(InnerKind::Type(T::Double))
                ) =>
            {
                Some(crate::scalar::Scalar::MultiplyIntervalDouble)
            }
            "ADD"
                if matches!(n.inner_kind(), Some(InnerKind::Expression(E::TimeAddSub)))
                    && matches!(
                        operand_type("right")?.inner_kind(),
                        Some(InnerKind::Type(T::LongInterval))
                    ) =>
            {
                Some(crate::scalar::Scalar::AddMonths)
            }
            _ => None,
        };
        if let Some(scalar) = scalar {
            return Ok(Expr::Apply(Primitive::Scalar(scalar), vec![l, r]));
        }
        let fields = match opcode {
            "MUL_WEIGHT" => Some(Primitive::ScaleFields),
            "ADD" if matches!(ty.inner_kind(), Some(InnerKind::Type(T::Tuple))) => {
                Some(Primitive::AddFields)
            }
            "MAX_NULL_WINS" => Some(Primitive::MaxNullWins),
            _ => None,
        };
        if let Some(op) = fields {
            return Ok(Expr::Apply(op, vec![l, r]));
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
        if matches!(ty.inner_kind(), Some(InnerKind::Type(T::Decimal)))
            && matches!(op, Binary::Add | Binary::Subtract | Binary::Multiply)
        {
            let scale = |key| -> Result<u8> {
                Ok(operand_type(key)?
                    .data("scale")
                    .and_then(|v| v.as_u64())
                    .context("decimal operand scale")?
                    .try_into()?)
            };
            let result = crate::numeric::DecimalType::from_kind(
                &Layout::read(self.circuit, n.edge("type")?)?.kind,
            )?;
            return Ok(Expr::Apply(
                Primitive::DecimalBinary {
                    op,
                    left_scale: scale("left")?,
                    right_scale: scale("right")?,
                    result,
                },
                vec![l, r],
            ));
        }
        let width = if matches!(
            op,
            Binary::Add | Binary::Subtract | Binary::Multiply | Binary::Divide | Binary::Remainder
        ) {
            match ty.inner_kind() {
                Some(InnerKind::Type(T::Double)) => 64,
                Some(InnerKind::Type(T::LongInterval)) if opcode == "MUL_INTERVAL" => 32,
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
                        matches!(width, 8 | 16 | 32 | 64 | 128),
                        "unsupported native integer width {width}"
                    );
                    width as u8
                }
                _ => bail!("unsupported native {opcode} result {}", ty.class()),
            }
        } else {
            0
        };
        let primitive = Primitive::Binary(op, width);
        if let Some(condition) = n.field("condition").and_then(|v| v.node_id()) {
            ensure!(
                matches!(op, Binary::Min | Binary::Max),
                "unexpected aggregate condition"
            );
            return Ok(Expr::If(
                Box::new(self.expr(condition)?),
                Box::new(Expr::Apply(primitive, vec![l.clone(), r])),
                Box::new(l),
            ));
        }
        Ok(Expr::Apply(primitive, vec![l, r]))
    }
}

fn zero(layout: &Layout) -> Result<Value> {
    if layout.nullable {
        return Ok(Value::Null);
    }
    Ok(match &layout.kind {
        Kind::Decimal { .. } => Value::Decimal(0),
        Kind::Integer(128) => Value::WideInteger(0),
        Kind::Integer(_) => Value::Integer(0),
        Kind::Double => crate::numeric::double(0.0),
        Kind::Row(fields) => Value::Row(fields.iter().map(zero).collect::<Result<_>>()?),
        _ => bail!("no native additive identity for {:?}", layout.kind),
    })
}
