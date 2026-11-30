//! Declarations shared by DBSP streams and scalar expressions.
use crate::{expression::nullable, identifier, node, text, types::rust_type};
use feldera_sql_ir::{
    BodyOrder, Circuit, Error, ExpressionKind as Expr, InnerKind, NodeId, OperatorKind, TypeKind,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fmt::Write,
};

pub(super) struct Declarations {
    pub source: String,
    pub tuples: BTreeMap<usize, String>,
}

pub(super) fn shared_types(c: &Circuit) -> Result<Declarations, Error> {
    let mut pending = vec![c.root_id()];
    pending.extend(c.root().edges("declarations")?);
    pending.extend(c.operator_order(BodyOrder::Preorder)?);
    let mut seen = HashSet::new();
    let mut tuples = BTreeSet::new();
    let mut groups = BTreeSet::new();
    let mut star_joins = BTreeSet::new();
    let mut comparators = BTreeMap::new();
    let mut statics = BTreeMap::new();
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        let n = node(c, id)?;
        if matches!(
            n.operator_kind(),
            Some(OperatorKind::StarJoin | OperatorKind::StarJoinIndex)
        ) {
            star_joins.insert((
                n.inputs().count(),
                n.operator_kind() == Some(OperatorKind::StarJoinIndex),
            ));
        }
        match n.inner_kind() {
            Some(InnerKind::Expression(Expr::Static)) => {
                let name = identifier(text(n, "name")?)?;
                let ty = rust_type(c, n.edge("type")?)?;
                let value =
                    crate::expression::Printer::new(c).expression(n.edge("initializer")?)?;
                let declaration = format!("pub static {name}: std::sync::LazyLock<{ty}> = std::sync::LazyLock::new(|| {value});");
                match statics.entry(name) {
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        entry.insert(declaration);
                    }
                    std::collections::btree_map::Entry::Occupied(entry)
                        if entry.get() != &declaration =>
                    {
                        return Err(Error::new(format!(
                            "conflicting static initializers for {}",
                            entry.key()
                        )));
                    }
                    _ => {}
                }
            }
            Some(InnerKind::Type(TypeKind::Tuple)) => {
                tuples.insert(n.edges("tupFields")?.len());
            }
            Some(InnerKind::Type(TypeKind::Semigroup)) => {
                let args = n.edges("typeArgs")?;
                let width = args.len() / 2;
                if text(n, "name")? == format!("Semigroup{width}") {
                    groups.insert(width);
                }
            }
            Some(InnerKind::Expression(Expr::FieldComparator | Expr::NoComparator)) => {
                let name = comparator_name(c, id)?;
                comparators.entry(name).or_insert(id);
            }
            _ => {}
        }
        for (_, field) in n.fields() {
            field.collect_inner_edges(&mut pending);
        }
    }
    let mut out = String::new();
    for (arity, indexed) in star_joins {
        let suffix = if indexed { "_index" } else { "" };
        writeln!(out, "dbsp::define_inner_star_join{suffix}!({arity});").unwrap();
    }
    let mut tuple_definitions = BTreeMap::new();
    for width in tuples.into_iter().filter(|&n| n > 10) {
        tuple_definitions.insert(width, declare_tuple(width));
    }
    for width in groups {
        semigroup(&mut out, width);
    }
    for (name, id) in comparators {
        comparator(&mut out, c, &name, id)?;
    }
    for declaration in statics.into_values() {
        writeln!(out, "{declaration}").unwrap();
    }
    Ok(Declarations {
        source: out,
        tuples: tuple_definitions,
    })
}

pub(super) fn declare_tuple(width: usize) -> String {
    format!(
        "feldera_macros::declare_tuple! {{ Tup{width}<{}> }}\n",
        parameters("T", width).join(", ")
    )
}

fn parameters(prefix: &str, width: usize) -> Vec<String> {
    (0..width).map(|i| format!("{prefix}{i}")).collect()
}

fn semigroup(out: &mut String, width: usize) {
    let types = parameters("T", width);
    let parts = parameters("S", width);
    let args = types
        .iter()
        .chain(&parts)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    let tuple = format!("Tup{width}<{}>", types.join(", "));
    let bounds: Vec<_> = parts
        .iter()
        .zip(&types)
        .map(|(s, t)| format!("{s}: Semigroup<{t}>"))
        .collect();
    let fields: Vec<_> = (0..width)
        .map(|i| format!("S{i}::combine(&left.{i}, &right.{i})"))
        .collect();
    writeln!(out, "#[derive(Clone)]\npub struct Semigroup{width}<{args}>(std::marker::PhantomData<({args},)>);").unwrap();
    writeln!(out, "impl<{args}> Semigroup<{tuple}> for Semigroup{width}<{args}> where {} {{\n    fn combine(left: &{tuple}, right: &{tuple}) -> {tuple} {{ Tup{width}::new({}) }}\n}}", bounds.join(", "), fields.join(", ")).unwrap();
}

pub(super) fn comparator_name(c: &Circuit, id: NodeId) -> Result<String, Error> {
    let ty = node(c, node(c, id)?.edge("type")?)?;
    identifier(text(ty, "name")?)
}

fn comparator(out: &mut String, c: &Circuit, name: &str, mut id: NodeId) -> Result<(), Error> {
    let mut keys = Vec::new();
    let row = loop {
        let n = node(c, id)?;
        if matches!(
            n.inner_kind(),
            Some(InnerKind::Expression(Expr::NoComparator))
        ) {
            break n.edge("tupleType")?;
        }
        if !matches!(
            n.inner_kind(),
            Some(InnerKind::Expression(Expr::FieldComparator))
        ) {
            return Err(Error::new("expected a field comparator"));
        }
        let field = n
            .data("fieldNo")
            .and_then(|v| v.as_u64())
            .ok_or_else(|| Error::new("missing comparison field"))?;
        let bool_field = |s| {
            n.data(s)
                .and_then(|v| v.as_bool())
                .ok_or_else(|| Error::new("missing comparison direction"))
        };
        keys.push((
            field as usize,
            bool_field("ascending")?,
            bool_field("nullsFirst")?,
        ));
        id = n.edge("source")?;
    };
    let fields = node(c, row)?.edges("tupFields")?;
    let ty = rust_type(c, row)?;
    writeln!(out,"pub struct {name};\nimpl dbsp::operator::CmpFunc<{ty}> for {name} {{\n    fn cmp(left: &{ty}, right: &{ty}) -> std::cmp::Ordering {{").unwrap();
    for (index, ascending, nulls_first) in keys.into_iter().rev() {
        let field = fields
            .get(index)
            .ok_or_else(|| Error::new("comparison field out of range"))?;
        let function = if nullable(node(c, *field)?)? {
            "compareN"
        } else {
            "compare_"
        };
        writeln!(out,"        let order = {function}(&left.{index}, &right.{index}, {ascending}, {nulls_first});\n        if order != std::cmp::Ordering::Equal {{ return order; }}").unwrap();
    }
    out.push_str("        left.cmp(right)\n    }\n}\n");
    Ok(())
}
