//! Table- and column-level data lineage of a program, as the SQL compiler computes it
//! from the Calcite plans.
//!
//! Lineage is one hop: each view refers only to the relations its query reads directly.
//! Relations and columns are referred to by index into [`Lineage::relations`] and
//! [`LineageRelation::columns`].

use serde::{Deserialize, Serialize};
use utoipa::openapi::{ArrayBuilder, ObjectBuilder, OneOfBuilder, Ref, RefOr, Schema, SchemaType};
use utoipa::ToSchema;

/// Lineage of all relations (tables and views) of a program.
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct Lineage {
    /// Every table and view of the program, in declaration order.
    pub relations: Vec<LineageRelation>,

    /// Parallel to `relations`, and inside each item parallel to `LineageRelation::columns`:
    /// the upstream columns that flow into the value of each column.
    pub columns: Vec<Vec<Vec<LineageEdge>>>,

    /// Parallel to `relations`: the upstream columns that decide which rows a relation
    /// contains, but do not flow into a column value (filter and join conditions,
    /// grouping and window keys).
    pub rows: Vec<Vec<LineageEdge>>,
}

/// A table or view.
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct LineageRelation {
    pub name: String,
    pub kind: LineageRelationKind,
    pub columns: Vec<String>,

    /// The name of the relation in its `CREATE` statement.
    /// Absent when the compiler gives no source positions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span: Option<LineageSpan>,

    /// Parallel to `columns`: the source range of each column, or `null` when it is unknown.
    /// Empty when the compiler gives no source positions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schema(value_type = Vec<Option<LineageSpan>>)]
    pub column_spans: Vec<Option<LineageSpan>>,
}

/// A source range `(start line, start column, end line, end column)`.
/// Lines and columns start at 1 and the end column is inclusive.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct LineageSpan(pub usize, pub usize, pub usize, pub usize);

// The derived schema of a tuple struct is an array of objects, so we write it by hand.
impl<'s> ToSchema<'s> for LineageSpan {
    fn schema() -> (&'s str, RefOr<Schema>) {
        let index = ObjectBuilder::new()
            .schema_type(SchemaType::Integer)
            .minimum(Some(1.0));
        let span = ArrayBuilder::new()
            .items(index)
            .min_items(Some(4))
            .max_items(Some(4))
            .description(Some(
                "A source range: `[start line, start column, end line, end column]`. \
                 Lines and columns start at 1 and the end column is inclusive.",
            ));
        ("LineageSpan", span.into())
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum LineageRelationKind {
    Table,
    View,
    LocalView,
}

/// An upstream column: `(relation index, column index, kind)`.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct LineageEdge(pub usize, pub usize, pub LineageKind);

// The derived schema of a tuple struct is an array of objects, so we write it by hand.
impl<'s> ToSchema<'s> for LineageEdge {
    fn schema() -> (&'s str, RefOr<Schema>) {
        let index = ObjectBuilder::new()
            .schema_type(SchemaType::Integer)
            .minimum(Some(0.0));
        let item = OneOfBuilder::new()
            .item(index)
            .item(Ref::from_schema_name("LineageKind"));
        let edge = ArrayBuilder::new()
            .items(item)
            .min_items(Some(3))
            .max_items(Some(3))
            .description(Some(
                "An upstream column: `[relation index, column index, kind]`.",
            ));
        ("LineageEdge", edge.into())
    }
}

impl LineageEdge {
    pub fn relation(&self) -> usize {
        self.0
    }

    pub fn column(&self) -> usize {
        self.1
    }

    pub fn kind(&self) -> LineageKind {
        self.2
    }
}

/// How an upstream column contributes, after the OpenLineage transformation subtypes.
/// `D:` kinds flow into a column value, `I:` kinds decide which rows exist.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq, Hash)]
pub enum LineageKind {
    /// The value is copied unchanged.
    #[serde(rename = "D:I")]
    Identity,
    /// The value is computed from the upstream value.
    #[serde(rename = "D:T")]
    Transformation,
    /// The value is an aggregate of upstream values.
    #[serde(rename = "D:A")]
    Aggregation,
    #[serde(rename = "I:F")]
    Filter,
    #[serde(rename = "I:J")]
    Join,
    #[serde(rename = "I:G")]
    GroupBy,
    #[serde(rename = "I:S")]
    Sort,
    #[serde(rename = "I:W")]
    Window,
    /// The upstream value is a CASE or IF condition.
    #[serde(rename = "I:C")]
    Conditional,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn lineage_round_trip() {
        let value = json!({
            "relations": [
                {"name": "t", "kind": "table", "columns": ["id", "a"],
                 "span": [1, 14, 1, 14], "column_spans": [[1, 17, 1, 18], [2, 3, 2, 3]]},
                {"name": "v", "kind": "local_view", "columns": ["s"],
                 "span": [4, 13, 4, 13], "column_spans": [null]}
            ],
            "columns": [[[], []], [[[0, 1, "D:T"]]]],
            "rows": [[], [[0, 0, "I:F"]]]
        });
        let lineage: Lineage = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(lineage.relations[1].kind, LineageRelationKind::LocalView);
        assert_eq!(
            lineage.columns[1][0],
            vec![LineageEdge(0, 1, LineageKind::Transformation)]
        );
        assert_eq!(serde_json::to_value(&lineage).unwrap(), value);
    }

    #[test]
    fn lineage_without_spans() {
        let value = json!({"name": "t", "kind": "table", "columns": ["id"]});
        let relation: LineageRelation = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(relation.span, None);
        assert!(relation.column_spans.is_empty());
        assert_eq!(serde_json::to_value(&relation).unwrap(), value);
    }
}
