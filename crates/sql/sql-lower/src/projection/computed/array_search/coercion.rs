//! TypeCompiler.reduceType preserves some operand type identities and constructs
//! fresh types for mixed-width integers, decimals, and character strings.
use crate::Error;
use feldera_sql_rel_model::types::{FloatFlavor, Precision, TypeKind};

pub(super) enum Origin {
    Element,
    Key,
    Fresh,
    ArrayComponent { from_key: bool },
}

pub(super) fn common(
    types: &feldera_sql_rel_model::TypeTable,
    left: &TypeKind,
    right: &TypeKind,
) -> Result<(TypeKind, Origin), Error> {
    use TypeKind::*;
    if left == right || matches!(right, Null {}) {
        return Ok((left.clone(), Origin::Element));
    }
    if matches!(left, Null {}) {
        return Ok((right.clone(), Origin::Key));
    }
    if let (
        Some(component),
        Array {
            element,
            cardinality,
        },
    ) = (
        feldera_sql_rel_model::operators::common_array_component(types, left, right),
        left,
    ) {
        return Ok((
            Array {
                element: component,
                cardinality: *cardinality,
            },
            Origin::ArrayComponent {
                from_key: *element != component,
            },
        ));
    }
    let selected = match (left, right) {
        (
            Float {
                flavor: FloatFlavor::Double,
            },
            Integer { .. } | Float { .. },
        )
        | (Float { .. }, Integer { .. }) => (left.clone(), Origin::Element),
        (Integer { .. } | Float { .. }, Float { .. }) => (right.clone(), Origin::Key),
        (Decimal { .. }, Float { .. }) | (Float { .. }, Decimal { .. }) => (
            Float {
                flavor: FloatFlavor::Double,
            },
            Origin::Fresh,
        ),
        (
            Integer {
                width: a,
                signed: sa,
            },
            Integer {
                width: b,
                signed: sb,
            },
        ) => {
            let (width, signed) = match a.bits().cmp(&b.bits()) {
                std::cmp::Ordering::Greater => (*a, *sa),
                std::cmp::Ordering::Less => (*b, *sb),
                std::cmp::Ordering::Equal => (*a, *sa && *sb),
            };
            (Integer { width, signed }, Origin::Fresh)
        }
        (
            Character {
                fixed: a,
                length: x,
                metadata,
            },
            Character {
                fixed: b,
                length: y,
                ..
            },
        ) => {
            let length = match (x, y) {
                (Precision::Specified(x), Precision::Specified(y)) => {
                    Precision::Specified(*x.max(y))
                }
                _ => Precision::Unspecified,
            };
            (
                Character {
                    fixed: *a && *b,
                    length,
                    metadata: metadata.clone(),
                },
                Origin::Fresh,
            )
        }
        _ => {
            let (Some((p, s)), Some((q, t))) =
                (left.decimal_dimensions(), right.decimal_dimensions())
            else {
                return Err(Error("unsupported common array search type".into()));
            };
            let scale = s.max(t);
            let precision = if matches!(left, Integer { .. }) || matches!(right, Integer { .. }) {
                p.max(q)
            } else {
                let precision = (p - s).max(q - t) + scale;
                if precision >= 38 {
                    return Err(Error("no common DECIMAL type for array search".into()));
                }
                precision
            };
            (
                Decimal {
                    precision,
                    scale,
                    explicit_scale: true,
                },
                Origin::Fresh,
            )
        }
    };
    Ok(selected)
}
