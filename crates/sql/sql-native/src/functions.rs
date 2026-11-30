//! SQL function signatures and their native implementations.
use crate::{expression::Kernel, node, text};
use anyhow::{bail, ensure, Context, Result};
use feldera_sql_ir::{Circuit, CircuitEditor, InnerKind, NodeId, TypeKind as T};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct Layout {
    pub nullable: bool,
    pub kind: Kind,
}
#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub enum Kind {
    Null,
    Bool,
    Double,
    Integer(u8),
    String { length: i64, fixed: bool },
    Decimal { precision: u8, scale: u8 },
    Date,
    Timestamp,
    ShortInterval(String),
    LongInterval(String),
    Array(Box<Layout>),
    Row(Vec<Layout>),
}
impl Layout {
    pub(crate) fn read(c: &Circuit, id: NodeId) -> Result<Self> {
        let ty = node(c, id)?;
        let number = |key| {
            ty.data(key)
                .and_then(|n| n.as_i64())
                .with_context(|| format!("{} requires {key}", ty.class()))
        };
        let boolean = |key| {
            ty.data(key)
                .and_then(|n| n.as_bool())
                .with_context(|| format!("{} requires {key}", ty.class()))
        };
        let kind = match ty.inner_kind() {
            Some(InnerKind::Type(t)) => match t {
                T::Double => Kind::Double,
                T::ISize => Kind::Integer(isize::BITS as u8),
                T::Null => Kind::Null,
                T::Bool => Kind::Bool,
                T::Date => Kind::Date,
                T::Timestamp => Kind::Timestamp,
                T::ShortInterval => Kind::ShortInterval(text(ty, "units")?.into()),
                T::LongInterval => Kind::LongInterval(text(ty, "units")?.into()),
                T::String => Kind::String {
                    length: number("precision")?,
                    fixed: boolean("fixed")?,
                },
                T::Integer => {
                    ensure!(boolean("signed")?, "unsigned native integer");
                    let width = number("width")?;
                    ensure!(
                        matches!(width, 8 | 16 | 32 | 64 | 128),
                        "native integer width {width}"
                    );
                    Kind::Integer(width as u8)
                }
                T::Decimal => Kind::Decimal {
                    precision: number("precision")?.try_into()?,
                    scale: number("scale")?.try_into()?,
                },
                T::Array => {
                    let args = ty.edges("typeArgs")?;
                    let [element] = args.as_slice() else {
                        bail!("array requires element type")
                    };
                    Kind::Array(Box::new(Self::read(c, *element)?))
                }
                T::RawTuple | T::Tuple => Kind::Row(
                    ty.edges("tupFields")?
                        .into_iter()
                        .map(|id| Self::read(c, id))
                        .collect::<Result<_>>()?,
                ),
                _ => bail!("unsupported native SQL type {}", ty.class()),
            },
            _ => bail!("expected native SQL type at {id:?}"),
        };
        Ok(Self {
            kind,
            nullable: boolean("mayBeNull")?,
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Function {
    pub parameters: Vec<Layout>,
    pub result: Layout,
    /// An absent kernel is an import supplied by the host.
    pub kernel: Option<u32>,
}
pub(super) struct Definition {
    pub parameters: Vec<NodeId>,
    pub body: Option<NodeId>,
    pub result: NodeId,
}
pub(super) fn prepare(
    edit: &mut CircuitEditor,
    next: &mut u64,
) -> Result<BTreeMap<String, Definition>> {
    let mut defs = BTreeMap::new();
    for decl in edit.circuit().root().edges("declarations")? {
        let item = edit.node(edit.node(decl)?.edge("item")?)?;
        ensure!(
            item.class() == "DBSPFunctionItem",
            "unsupported native declaration {}",
            item.class()
        );
        let f = edit.node(item.edge("function")?)?;
        let name = text(f, "name")?.to_owned();
        let parameters = f.edges("parameters")?;
        let mut result = f.edge("returnType")?;
        let return_type = edit.node(result)?;
        if matches!(return_type.inner_kind(), Some(InnerKind::Type(T::Result))) {
            let args = return_type.edges("typeArgs")?;
            let [payload, _error] = args.as_slice() else {
                bail!("native UDF result requires a value and error type")
            };
            result = *payload;
        }
        let body = if let Some(id) = f.field("body").and_then(|v| v.node_id()) {
            let expr = edit.expression(id)?;
            Some(feldera_sql_expr::prepare_column_default(edit, expr, next)?.into())
        } else {
            None
        };
        ensure!(
            defs.insert(
                name,
                Definition {
                    parameters,
                    result,
                    body
                }
            )
            .is_none(),
            "duplicate native function name"
        );
    }
    Ok(defs)
}

pub(super) fn compile(
    c: &Circuit,
    defs: &BTreeMap<String, Definition>,
    kernels: &mut Vec<Kernel>,
) -> Result<BTreeMap<String, Function>> {
    defs.iter()
        .map(|(name, def)| {
            let params = def
                .parameters
                .iter()
                .map(|id| Layout::read(c, node(c, *id)?.edge("type")?))
                .collect::<Result<_>>()?;
            let kernel = if let Some(body) = def.body {
                let k = Kernel::body(c, &def.parameters, body, defs)
                    .with_context(|| format!("native SQL function {name}"))?;
                let id = kernels.len().try_into()?;
                kernels.push(k);
                Some(id)
            } else {
                None
            };
            Ok((
                name.clone(),
                Function {
                    parameters: params,
                    result: Layout::read(c, def.result)?,
                    kernel,
                },
            ))
        })
        .collect()
}
