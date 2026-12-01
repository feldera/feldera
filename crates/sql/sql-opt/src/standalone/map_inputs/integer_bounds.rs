//! Bound successful signed integer results so that projections can move past
//! consolidation without changing overflow, division, or cast errors.
use super::opcode;
use feldera_sql_ir::{
    CircuitEditor, Error, ExpressionKind as Expr, InnerKind, Node, NodeId, TypeKind,
};
use std::collections::HashMap;

#[derive(Clone, Copy)]
struct Bounds {
    low: i128,
    high: i128,
}

impl Bounds {
    fn for_result(edit: &CircuitEditor, id: NodeId) -> Result<Option<Self>, Error> {
        let ty = edit.node(edit.node(id)?.edge("type")?)?;
        if !matches!(ty.inner_kind(), Some(InnerKind::Type(TypeKind::Integer)))
            || ty.data("signed").and_then(|v| v.as_bool()) != Some(true)
        {
            return Ok(None);
        }
        // i128 holds the full mathematical product of any two i64 operands.
        let width = ty.data("width").and_then(|v| v.as_u64());
        let Some(width @ (8 | 16 | 32 | 64)) = width else {
            return Ok(None);
        };
        let sign = 1_i128 << (width - 1);
        Ok(Some(Self {
            low: -sign,
            high: sign - 1,
        }))
    }

    fn contains(self, other: Self) -> bool {
        self.low <= other.low && other.high <= self.high
    }

    fn binary(self, op: &str, right: Self) -> Option<Self> {
        let (min, max) = (self.low, self.high);
        let (rhs_min, rhs_max) = (right.low, right.high);
        let (low, high) = match op {
            "ADD" => (min + rhs_min, max + rhs_max),
            "SUB" => (min - rhs_max, max - rhs_min),
            "MUL" => {
                let products = [min * rhs_min, min * rhs_max, max * rhs_min, max * rhs_max];
                (*products.iter().min()?, *products.iter().max()?)
            }
            "DIV" if rhs_min == rhs_max && rhs_min != 0 => {
                let first = min / rhs_min;
                let last = max / rhs_min;
                (first.min(last), first.max(last))
            }
            "MOD" if rhs_min == rhs_max && rhs_min > 0 => {
                (min.max(1 - rhs_min).min(0), max.min(rhs_min - 1).max(0))
            }
            _ => return None,
        };
        Some(Self { low, high })
    }
}

fn literal(node: &Node) -> Option<i128> {
    match node.inner_kind()? {
        InnerKind::Expression(
            Expr::I8Literal | Expr::I16Literal | Expr::I32Literal | Expr::I64Literal,
        ) => node
            .data("value")?
            .as_str()?
            .parse::<i64>()
            .ok()
            .map(i128::from),
        _ => None,
    }
}

// In integer arithmetic the binder may insert a cast on a literal or on an
// intermediate remainder. Signed-to-signed casts preserve every value they
// successfully convert. The scalar visitor checks their ranges independently.
fn uncast(edit: &CircuitEditor, mut id: NodeId) -> Result<&Node, Error> {
    loop {
        let node = edit.node(id)?;
        if !matches!(node.inner_kind(), Some(InnerKind::Expression(Expr::Cast))) {
            return Ok(node);
        }
        let source = node.edge("source")?;
        if Bounds::for_result(edit, id)?.is_none() || Bounds::for_result(edit, source)?.is_none() {
            return Ok(node);
        }
        id = source;
    }
}

fn operands(edit: &CircuitEditor, id: NodeId, op: &str) -> Result<Option<[NodeId; 2]>, Error> {
    let node = uncast(edit, id)?;
    if matches!(node.inner_kind(), Some(InnerKind::Expression(Expr::Binary)))
        && opcode(node) == Some(op)
    {
        return Ok(Some([node.edge("left")?, node.edge("right")?]));
    }
    Ok(None)
}

fn variable_read(edit: &CircuitEditor, id: NodeId) -> Result<Option<(&str, bool)>, Error> {
    let mut node = edit.node(id)?;
    let deref = matches!(node.inner_kind(), Some(InnerKind::Expression(Expr::Deref)));
    if deref {
        node = edit.node(node.edge("expression")?)?;
    }
    if !matches!(
        node.inner_kind(),
        Some(InnerKind::Expression(Expr::VariablePath))
    ) {
        return Ok(None);
    }
    Ok(node
        .data("variable")
        .and_then(|v| v.as_str())
        .map(|name| (name, deref)))
}

/// Recognize x - ((x % m + m) % m) for a positive literal m. This rounds x
/// down to a multiple of m. Independent bounds for x and the remainder would
/// report an underflow even when the smallest input is itself a multiple.
fn rounded_down(
    edit: &CircuitEditor,
    left: NodeId,
    right: NodeId,
    input: Bounds,
) -> Result<Option<Bounds>, Error> {
    let Some([sum, modulus]) = operands(edit, right, "MOD")? else {
        return Ok(None);
    };
    let Some(m) = literal(uncast(edit, modulus)?).filter(|&m| m > 0) else {
        return Ok(None);
    };
    let Some([remainder, addend]) = operands(edit, sum, "ADD")? else {
        return Ok(None);
    };
    let Some([source, divisor]) = operands(edit, remainder, "MOD")? else {
        return Ok(None);
    };
    if literal(uncast(edit, addend)?) != Some(m) || literal(uncast(edit, divisor)?) != Some(m) {
        return Ok(None);
    }
    // Compare only reads of the same lexical variable. Calls can return a
    // different value on their second evaluation, even with identical operands.
    let name = variable_read(edit, left)?;
    if name.is_none() || variable_read(edit, source)? != name {
        return Ok(None);
    }
    Ok(Some(Bounds {
        low: input.low - input.low.rem_euclid(m),
        high: input.high - input.high.rem_euclid(m),
    }))
}

#[derive(Default)]
pub(super) struct IntegerBounds {
    // If a child can fail, its successful results still fit its declared type.
    // The scalar visitor checks each child separately before moving the reader.
    values: HashMap<NodeId, Option<(Bounds, bool)>>,
}

impl IntegerBounds {
    pub(super) fn infallible(&mut self, edit: &CircuitEditor, root: NodeId) -> Result<bool, Error> {
        let mut pending = vec![(root, false)];
        while let Some((id, visited)) = pending.pop() {
            if self.values.contains_key(&id) {
                continue;
            }
            let Some(ty) = Bounds::for_result(edit, id)? else {
                self.values.insert(id, None);
                continue;
            };
            let node = edit.node(id)?;
            let candidate = match node.inner_kind() {
                Some(InnerKind::Expression(Expr::Binary)) => {
                    let left = node.edge("left")?;
                    let right = node.edge("right")?;
                    if !visited {
                        pending.extend([(id, true), (right, false), (left, false)]);
                        continue;
                    }
                    match (self.values[&left], self.values[&right], opcode(node)) {
                        (Some((a, _)), Some((b, _)), Some(op)) => {
                            let basic = a.binary(op, b);
                            if op == "SUB" && !basic.is_some_and(|bounds| ty.contains(bounds)) {
                                rounded_down(edit, left, right, a)?.or(basic)
                            } else {
                                basic
                            }
                        }
                        _ => None,
                    }
                }
                Some(InnerKind::Expression(Expr::Cast)) => {
                    let source = node.edge("source")?;
                    if !visited {
                        pending.extend([(id, true), (source, false)]);
                        continue;
                    }
                    self.values[&source].map(|(range, _)| range)
                }
                _ => literal(node).map(|n| Bounds { low: n, high: n }),
            };
            self.values.insert(
                id,
                Some(match candidate.filter(|bounds| ty.contains(*bounds)) {
                    Some(bounds) => (bounds, true),
                    None => (ty, false),
                }),
            );
        }
        Ok(self.values[&root].is_some_and(|(_, safe)| safe))
    }
}
