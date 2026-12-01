//! Rust types at the SQL function boundary.
use crate::{identifier, node, text};
use feldera_sql_ir::{Circuit, Error, InnerKind, NodeId, TypeKind};

pub(super) fn rust_type(circuit: &Circuit, id: NodeId) -> Result<String, Error> {
    let ty = node(circuit, id)?;
    let Some(InnerKind::Type(kind)) = ty.inner_kind() else {
        return Err(Error::new(format!(
            "expected a Rust type, found {}",
            ty.class()
        )));
    };
    let number = |key: &str| {
        ty.data(key)
            .and_then(|n| n.as_u64())
            .ok_or_else(|| Error::new(format!("{} requires {key}", ty.class())))
    };
    let flag = |key: &str| {
        ty.data(key)
            .and_then(|n| n.as_bool())
            .ok_or_else(|| Error::new(format!("{} requires {key}", ty.class())))
    };
    let arguments = |key: &str| {
        ty.edges(key)?
            .into_iter()
            .map(|id| rust_type(circuit, id))
            .collect::<Result<Vec<_>, Error>>()
    };
    let generic = |name: &str, args: Vec<String>| {
        if args.is_empty() {
            name.to_owned()
        } else {
            format!("{name}<{}>", args.join(", "))
        }
    };
    let result = match kind {
        TypeKind::Integer => {
            let width = number("width")?;
            if !matches!(width, 8 | 16 | 32 | 64 | 128) {
                return Err(Error::new(format!(
                    "unsupported Rust integer width {width}"
                )));
            }
            format!("{}{width}", if flag("signed")? { "i" } else { "u" })
        }
        TypeKind::ZSet => generic("WSet", vec![rust_type(circuit, ty.edge("elementType")?)?]),
        TypeKind::IndexedZSet => generic(
            "IndexedWSet",
            vec![
                rust_type(circuit, ty.edge("keyType")?)?,
                rust_type(circuit, ty.edge("elementType")?)?,
            ],
        ),
        TypeKind::RawTuple => {
            let args = arguments("tupFields")?;
            if args.is_empty() {
                "()".into()
            } else {
                format!("({}, )", args.join(", "))
            }
        }
        TypeKind::Decimal => format!("SqlDecimal<{}, {}>", number("precision")?, number("scale")?),
        TypeKind::Array
        | TypeKind::Lazy
        | TypeKind::Map
        | TypeKind::Result
        | TypeKind::User
        | TypeKind::TypedBox
        | TypeKind::Option
        | TypeKind::Semigroup
        | TypeKind::Vec
        | TypeKind::SqlResult
        | TypeKind::Weight => {
            let name = text(ty, "name")?;
            let name = if name == "dyn std::error::Error" {
                name.to_owned()
            } else {
                identifier(name)?
            };
            generic(&name, arguments("typeArgs")?)
        }
        TypeKind::Tuple => {
            let args = arguments("tupFields")?;
            generic(&format!("Tup{}", args.len()), args)
        }
        TypeKind::Struct => identifier(text(ty, "hashName")?)?,
        TypeKind::Ref => format!(
            "&{}{}",
            if flag("mutable")? { "mut " } else { "" },
            rust_type(circuit, ty.edge("type")?)?
        ),
        TypeKind::Any => "_".into(),
        TypeKind::Bool => "bool".into(),
        TypeKind::Binary => "ByteArray".into(),
        TypeKind::Date => "Date".into(),
        TypeKind::Double => "F64".into(),
        TypeKind::Real => "F32".into(),
        TypeKind::String => "SqlString".into(),
        TypeKind::LongInterval => "LongInterval".into(),
        TypeKind::ShortInterval => "ShortInterval".into(),
        TypeKind::Time => "Time".into(),
        TypeKind::Timestamp => "Timestamp".into(),
        TypeKind::TimestampTz => "TimestampTz".into(),
        TypeKind::GeoPoint => "GeoPoint".into(),
        TypeKind::Variant if circuit.physical_settings().flat_variant => "SqlVariant".into(),
        TypeKind::Variant => "Variant".into(),
        TypeKind::Uuid => "Uuid".into(),
        TypeKind::Null | TypeKind::Void => "()".into(),
        TypeKind::ISize => "isize".into(),
        TypeKind::USize => "usize".into(),
        _ => {
            return Err(Error::new(format!(
                "unsupported Rust signature type {}",
                ty.class()
            )))
        }
    };
    Ok(if flag("mayBeNull")? {
        format!("Option<{result}>")
    } else {
        result
    })
}
