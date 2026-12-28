//! Table- and column-level data lineage of a program, as the SQL compiler computes it
//! from the Calcite plans.
//!
//! This module is the single source of truth for the lineage format. The SQL compiler
//! writes it (`DataLineage.java`), and the web console and the profiler read it.
//!
//! Lineage is one hop: each view refers only to the relations its query reads directly.
//! Relations and columns are referred to by index into [`Lineage::relations`] and
//! [`LineageRelation::columns`]. The indexes are valid only inside one document.
//! Names are the stable keys.
//!
//! # Format version 1.0
//!
//! ```json
//! {
//!   "version": [1, 0],
//!   "kinds": ["D:I", "D:T", "D:A", "I:C", "I:F", "I:J", "I:G", "I:S", "I:W"],
//!   "relations": [
//!     {"name": "t", "kind": "table", "columns": ["id", "a"],
//!      "span": [1, 14, 0, 14], "column_spans": [[0, 17, 0, 18], [1, 3, 0, 3]]},
//!     {"name": "error_view", "kind": "system", "columns": ["table_or_view_name", "message"]},
//!     {"name": "v", "kind": "view", "columns": ["s"], "span": [4, 13, 0, 13],
//!      "column_spans": [null]}
//!   ],
//!   "columns": [[[], []], [[], []], [[[0, 1, 1]]]],
//!   "rows": [[], [], [[0, 0, 4]]],
//!   "connectors": [[{"name": "orders", "transport": "kafka_input", "external": true,
//!                    "origin": "kafka://b1", "span": [1, 47, 6, 1]}], [], []],
//!   "row_only_reads": [[2, 0]]
//! }
//! ```
//!
//! `columns`, `rows` and `connectors` are parallel to `relations`. A column edge can have
//! an `I` kind, for example `I:F` for `n` in
//! `SELECT (SELECT COUNT(*) FROM u WHERE u.y = t.b) AS n FROM t`.
//!
//! | Item | Rule |
//! |---|---|
//! | `version` | Required. `[major, minor]`. |
//! | `kinds` | Required. The kind code table. `kinds[0]` is always `"D:I"`. A reader looks codes up in this table, and does not assume an order other than `kinds[0]`. |
//! | Edge | `[relation index, column index, kind index?, ...]`. When the kind index is absent, it is 0. The compiler leaves it out when it is 0. |
//! | Span | `[start line, start column, end line minus start line, end column, ...]`. Lines and columns start at 1. The end column is inclusive. |
//! | `relations[i].span`, connector `span` | The start line is absolute. |
//! | `relations[i].column_spans[j]` | The start line is relative to the start line of the previous non-null column span of the relation. For the first one, it is relative to the start line of `relations[i].span`, or to 0 when the relation has no span. It can be negative, for example in a star expansion or a reordered column list. `null` for an unknown span. |
//! | `relations[i].kind` | `table`, `view`, `local_view` or `system`. A `system` relation is one that the system declares, for example `error_view`. It has no spans and no connectors. Other values can come later. |
//! | Kind code | `<type>:<subtype>`. Type `D`: the upstream value flows into the column value. Type `I`: the upstream value decides which rows exist, or decides the value only through a condition. |
//!
//! Version, edge, span and row-only read are open tuples: a later minor version can add
//! items at the end, and a reader skips the items it does not know.
//!
//! # Compatibility
//!
//! | Change | Version bump | What an older reader does |
//! |---|---|---|
//! | Add an optional field or a top-level section | minor | Ignores it |
//! | Add a trailing item to an open tuple | minor | Skips it |
//! | Add a kind code (at the end of `kinds`) | minor | Uses the type of the code, see [`LineageKindType`] |
//! | Add a relation kind | minor | Treats it as a view, see [`LineageRelationKind::Other`] |
//! | New transport, format or origin scheme | none | Shows the raw string |
//! | Remove or rename a field, change a meaning, unit or index base, reorder tuple items, make a required field optional, change a default | major | Refuses the lineage only |
//!
//! Reader rule: call [`Lineage::from_json`]. It refuses a lineage with no version or with a
//! major version newer than [`Lineage::VERSION`], and parses a newer minor version with
//! the fallbacks above.
//!
//! A typed write drops the unknown fields and tuple items. Code that passes the lineage
//! on keeps the JSON as the compiler wrote it. The pipeline-manager checks the lineage
//! once at compile time with [`Lineage::from_json`]. It stores and serves the JSON as it is,
//! and stores no lineage when the check fails. A lineage problem never fails compilation,
//! the program diff, the dataflow endpoint or the support bundle.

use std::fmt::{self, Display, Formatter};

use serde::de::{self, IgnoredAny, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use utoipa::openapi::{ArrayBuilder, ObjectBuilder, RefOr, Schema, SchemaType};
use utoipa::ToSchema;

/// Lineage of all relations (tables, views and system relations) of a program.
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct Lineage {
    pub version: LineageVersion,

    /// The kind code table: an edge refers to its kind code by index into this list.
    /// Item 0 is always `"D:I"`. The codes of version 1.0 are `D:I` (identity),
    /// `D:T` (transformation), `D:A` (aggregation), `I:C` (CASE or IF condition),
    /// `I:F` (filter), `I:J` (join), `I:G` (group by), `I:S` (sort) and `I:W` (window).
    pub kinds: Vec<String>,

    /// Every relation of the program, in declaration order.
    pub relations: Vec<LineageRelation>,

    /// Parallel to `relations`, and inside each item parallel to `LineageRelation::columns`:
    /// the upstream columns of the value of each column.
    pub columns: Vec<Vec<Vec<LineageEdge>>>,

    /// Parallel to `relations`: the upstream columns that decide which rows a relation
    /// contains, but do not flow into a column value (filter and join conditions,
    /// grouping and window keys).
    pub rows: Vec<Vec<LineageEdge>>,

    /// Parallel to `relations`: the connectors of each relation, in declaration order.
    /// The connectors of a table are inputs, the connectors of a view are outputs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connectors: Vec<Vec<LineageConnector>>,

    /// The view reads the source relation, but no item of `columns` or `rows` of the
    /// view comes from it, for example `SELECT COUNT(*) FROM source`.
    /// Absent when there are none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub row_only_reads: Vec<LineageRowOnlyRead>,
}

impl Lineage {
    /// The newest format version that this code reads.
    pub const VERSION: LineageVersion = LineageVersion { major: 1, minor: 0 };

    /// Parses a lineage after the reader rule of the format (see the module documentation).
    pub fn from_json(value: &serde_json::Value) -> Result<Self, LineageError> {
        #[derive(Deserialize)]
        struct VersionOnly {
            version: Option<LineageVersion>,
        }

        let invalid = |error: serde_json::Error| LineageError::Invalid(error.to_string());
        let version = VersionOnly::deserialize(value).map_err(invalid)?.version;
        match version {
            None => Err(LineageError::MissingVersion),
            Some(version) if version.major > Self::VERSION.major => {
                Err(LineageError::NewerMajorVersion(version))
            }
            Some(_) => Self::deserialize(value).map_err(invalid),
        }
    }

    /// The kind code of `edge`, or `None` when its kind index is not in `kinds`.
    pub fn kind_code(&self, edge: &LineageEdge) -> Option<&str> {
        self.kinds.get(edge.kind).map(String::as_str)
    }

    /// The type of the kind code of `edge`.
    pub fn kind_type(&self, edge: &LineageEdge) -> LineageKindType {
        self.kind_code(edge)
            .map_or(LineageKindType::Other, LineageKindType::of_code)
    }
}

/// Why [`Lineage::from_json`] refuses a lineage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LineageError {
    /// Only pre-release compilers write no version.
    MissingVersion,
    NewerMajorVersion(LineageVersion),
    /// The JSON does not agree with the format.
    Invalid(String),
}

impl Display for LineageError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingVersion => write!(f, "the lineage has no version"),
            Self::NewerMajorVersion(version) => write!(
                f,
                "This lineage needs a newer version of Feldera (lineage version {version}, \
                 supported version {})",
                Lineage::VERSION
            ),
            Self::Invalid(error) => write!(f, "the lineage is not valid: {error}"),
        }
    }
}

impl std::error::Error for LineageError {}

/// The version of the lineage format: `[major, minor, ...]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LineageVersion {
    pub major: u32,
    pub minor: u32,
}

impl Display for LineageVersion {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

impl<'de> Deserialize<'de> for LineageVersion {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let OpenTuple([major, minor]) = OpenTuple::deserialize(deserializer)?;
        Ok(Self {
            major: required(major, "major version")?,
            minor: required(minor, "minor version")?,
        })
    }
}

impl Serialize for LineageVersion {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (self.major, self.minor).serialize(serializer)
    }
}

impl<'s> ToSchema<'s> for LineageVersion {
    fn schema() -> (&'s str, RefOr<Schema>) {
        let schema = open_tuple_schema(
            2,
            "The version of the lineage format: `[major, minor, ...]`.",
        );
        ("LineageVersion", schema)
    }
}

/// The type of a kind code: the part before the `:`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LineageKindType {
    /// `D`: the upstream value flows into the column value.
    Direct,
    /// `I`: the upstream value decides which rows exist, or decides the value only
    /// through a condition.
    Indirect,
    /// An unknown type, or an unknown kind index: a plain dependency.
    Other,
}

impl LineageKindType {
    pub fn of_code(code: &str) -> Self {
        match code.split_once(':').map(|(kind_type, _)| kind_type) {
            Some("D") => Self::Direct,
            Some("I") => Self::Indirect,
            _ => Self::Other,
        }
    }
}

/// A connector of a relation. The compiler writes no credentials in this object.
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct LineageConnector {
    /// The connector name, or `unnamed-<position>` when the connector has no name.
    pub name: String,

    /// The transport name, for example `kafka_input`.
    pub transport: String,

    /// The format name, for example `json`. Absent when the connector has no format.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,

    /// False for the transports that make the data inside the pipeline, such as `datagen`.
    pub external: bool,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,

    /// A display URI `scheme://host:port/path` of the external data, with no password, query
    /// or fragment. The user part is kept only for the container name of an Azure URI.
    /// A secret or environment variable reference is shown as written.
    /// Absent when the transport has no endpoint or the compiler cannot make a safe value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// The external system that the connector reads or writes, such as a Kafka cluster
    /// (`kafka://<hosts>`), a bucket (`s3://<bucket>`) or a database server
    /// (`postgres://host:port`). It has no default port. Connectors with the same origin can
    /// be shown as one group. `api:pipeline` is the HTTP API of the pipeline, and
    /// `internal:<transport>` is a transport that makes the data inside the pipeline.
    /// Made from the same sanitized values as `endpoint`.
    /// Absent when the compiler does not know the system.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,

    /// The connector object in the `connectors` property. The start line is absolute.
    /// Absent when the compiler gives no source positions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span: Option<LineageSpan>,
}

/// A table or view.
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct LineageRelation {
    pub name: String,
    pub kind: LineageRelationKind,
    pub columns: Vec<String>,

    /// The name of the relation in its `CREATE` statement. The start line is absolute.
    /// Absent when the compiler gives no source positions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span: Option<LineageSpan>,

    /// Parallel to `columns`: the source range of each column, or `null` when it is unknown.
    /// The start line is relative to the start line of the previous non-null column span.
    /// For the first one, it is relative to the start line of `span`, or to 0 when the
    /// relation has no span.
    /// Empty when the compiler gives no source positions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schema(value_type = Vec<Option<LineageSpan>>)]
    pub column_spans: Vec<Option<LineageSpan>>,
}

/// The kind of a relation. Other values can come in a later minor version.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum LineageRelationKind {
    Table,
    View,
    LocalView,
    /// A relation that the system declares, for example `error_view`.
    /// It has no spans and no connectors.
    System,
    /// A kind from a newer compiler. Show it as a view.
    /// It is written back unchanged.
    #[serde(untagged)]
    Other(String),
}

// The derived schema would close the set of values, so we write it by hand.
impl<'s> ToSchema<'s> for LineageRelationKind {
    fn schema() -> (&'s str, RefOr<Schema>) {
        let kind = ObjectBuilder::new()
            .schema_type(SchemaType::String)
            .description(Some(
                "The kind of a relation: `table`, `view`, `local_view` or `system`. \
                 Other values can come in a later minor version: show them as a view.",
            ));
        ("LineageRelationKind", kind.into())
    }
}

/// A source range: `[start line, start column, end line minus start line, end column, ...]`.
/// Columns start at 1 and the end column is inclusive. See the module documentation
/// for the base of the start line.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LineageSpan {
    /// Signed, because a column span is relative to the previous one.
    pub start_line: i64,
    pub start_column: usize,
    pub end_line_delta: usize,
    pub end_column: usize,
}

impl<'de> Deserialize<'de> for LineageSpan {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let OpenTuple([start_line, start_column, line_delta, end_column]) =
            OpenTuple::deserialize(deserializer)?;
        Ok(Self {
            start_line: required(start_line, "start line")?,
            start_column: required(start_column, "start column")?,
            end_line_delta: required(line_delta, "line delta")?,
            end_column: required(end_column, "end column")?,
        })
    }
}

impl Serialize for LineageSpan {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (
            self.start_line,
            self.start_column,
            self.end_line_delta,
            self.end_column,
        )
            .serialize(serializer)
    }
}

impl<'s> ToSchema<'s> for LineageSpan {
    fn schema() -> (&'s str, RefOr<Schema>) {
        let schema = ArrayBuilder::new()
            .items(ObjectBuilder::new().schema_type(SchemaType::Integer))
            .min_items(Some(4))
            .description(Some(
                "A source range: `[start line, start column, end line minus start line, \
                 end column, ...]`. Columns start at 1 and the end column is inclusive. \
                 The start line of a column span is relative to the previous column span.",
            ));
        ("LineageSpan", schema.into())
    }
}

/// An upstream column: `[relation index, column index, kind index?, ...]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LineageEdge {
    pub relation: usize,
    pub column: usize,
    /// An index into [`Lineage::kinds`]. The JSON leaves it out when it is 0 (`"D:I"`).
    pub kind: usize,
}

impl<'de> Deserialize<'de> for LineageEdge {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let OpenTuple([relation, column, kind]) = OpenTuple::deserialize(deserializer)?;
        let kind = match kind {
            Some(kind) => required(Some(kind), "kind index")?,
            None => 0,
        };
        Ok(Self {
            relation: required(relation, "relation index")?,
            column: required(column, "column index")?,
            kind,
        })
    }
}

impl Serialize for LineageEdge {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.kind == 0 {
            (self.relation, self.column).serialize(serializer)
        } else {
            (self.relation, self.column, self.kind).serialize(serializer)
        }
    }
}

impl<'s> ToSchema<'s> for LineageEdge {
    fn schema() -> (&'s str, RefOr<Schema>) {
        let schema = open_tuple_schema(
            2,
            "An upstream column: `[relation index, column index, kind index?, ...]`. \
             The kind index points into `kinds`. When it is absent, it is 0.",
        );
        ("LineageEdge", schema)
    }
}

/// A pair `[view, source, ...]` of relation indexes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LineageRowOnlyRead {
    pub view: usize,
    pub source: usize,
}

impl<'de> Deserialize<'de> for LineageRowOnlyRead {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let OpenTuple([view, source]) = OpenTuple::deserialize(deserializer)?;
        Ok(Self {
            view: required(view, "view index")?,
            source: required(source, "source index")?,
        })
    }
}

impl Serialize for LineageRowOnlyRead {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (self.view, self.source).serialize(serializer)
    }
}

impl<'s> ToSchema<'s> for LineageRowOnlyRead {
    fn schema() -> (&'s str, RefOr<Schema>) {
        let schema = open_tuple_schema(
            2,
            "Relation indexes `[view, source, ...]`: the view reads the source relation, \
             but no edge of the view comes from it.",
        );
        ("LineageRowOnlyRead", schema)
    }
}

/// The schema of an open tuple of integers. It has no maximum length.
fn open_tuple_schema(min_items: usize, description: &str) -> RefOr<Schema> {
    let item = ObjectBuilder::new()
        .schema_type(SchemaType::Integer)
        .minimum(Some(0.0));
    ArrayBuilder::new()
        .items(item)
        .min_items(Some(min_items))
        .description(Some(description))
        .into()
}

/// The first `N` items of an open tuple of integers. `None` for an item that the array
/// does not have. The items after the first `N` can have any type, and are skipped.
struct OpenTuple<const N: usize>([Option<i64>; N]);

impl<'de, const N: usize> Deserialize<'de> for OpenTuple<N> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct OpenTupleVisitor<const N: usize>;

        impl<'de, const N: usize> Visitor<'de> for OpenTupleVisitor<N> {
            type Value = OpenTuple<N>;

            fn expecting(&self, f: &mut Formatter) -> fmt::Result {
                write!(f, "an array that starts with {N} integers")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut items = [None; N];
                for item in &mut items {
                    match seq.next_element()? {
                        Some(value) => *item = Some(value),
                        None => return Ok(OpenTuple(items)),
                    }
                }
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(OpenTuple(items))
            }
        }

        deserializer.deserialize_seq(OpenTupleVisitor::<N>)
    }
}

/// Converts a required item of an open tuple to its type.
fn required<T: TryFrom<i64>, E: de::Error>(item: Option<i64>, name: &str) -> Result<T, E> {
    let value = item.ok_or_else(|| E::custom(format_args!("the {name} is missing")))?;
    T::try_from(value).map_err(|_| E::custom(format_args!("the {name} {value} is out of range")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    const KINDS: [&str; 9] = [
        "D:I", "D:T", "D:A", "I:C", "I:F", "I:J", "I:G", "I:S", "I:W",
    ];

    /// The example in the module documentation.
    fn spec_example() -> Value {
        json!({
            "version": [1, 0],
            "kinds": KINDS,
            "relations": [
                {"name": "t", "kind": "table", "columns": ["id", "a"],
                 "span": [1, 14, 0, 14], "column_spans": [[0, 17, 0, 18], [1, 3, 0, 3]]},
                {"name": "error_view", "kind": "system",
                 "columns": ["table_or_view_name", "message"]},
                {"name": "v", "kind": "view", "columns": ["s"], "span": [4, 13, 0, 13],
                 "column_spans": [null]}
            ],
            "columns": [[[], []], [[], []], [[[0, 1, 1]]]],
            "rows": [[], [], [[0, 0, 4]]],
            "connectors": [[{"name": "orders", "transport": "kafka_input", "external": true,
                             "origin": "kafka://b1", "span": [1, 47, 6, 1]}], [], []],
            "row_only_reads": [[2, 0]]
        })
    }

    #[test]
    fn spec_example_round_trip() {
        let value = spec_example();
        let lineage = Lineage::from_json(&value).unwrap();
        assert_eq!(lineage.version, Lineage::VERSION);
        assert_eq!(lineage.relations[1].kind, LineageRelationKind::System);
        let edge = lineage.columns[2][0][0];
        assert_eq!(
            edge,
            LineageEdge {
                relation: 0,
                column: 1,
                kind: 1
            }
        );
        assert_eq!(lineage.kind_code(&edge), Some("D:T"));
        assert_eq!(
            lineage.kind_type(&lineage.rows[2][0]),
            LineageKindType::Indirect
        );
        assert_eq!(
            lineage.relations[0].column_spans[1],
            Some(LineageSpan {
                start_line: 1,
                start_column: 3,
                end_line_delta: 0,
                end_column: 3
            })
        );
        assert_eq!(
            lineage.row_only_reads,
            [LineageRowOnlyRead { view: 2, source: 0 }]
        );
        assert_eq!(serde_json::to_value(&lineage).unwrap(), value);
    }

    /// A newer minor version can add a relation kind and a kind code. They are written
    /// back unchanged, and the kind code falls back to its type.
    #[test]
    fn unknown_relation_kind_and_kind_code_round_trip() {
        let mut value = spec_example();
        value["version"] = json!([1, 3]);
        value["kinds"]
            .as_array_mut()
            .unwrap()
            .extend([json!("I:M"), json!("X:Y")]);
        value["relations"][2]["kind"] = json!("materialized_view");
        value["columns"][2][0] = json!([[0, 1, 9], [0, 0, 10], [0, 0, 11]]);
        let lineage = Lineage::from_json(&value).unwrap();
        assert_eq!(
            lineage.relations[2].kind,
            LineageRelationKind::Other("materialized_view".to_string())
        );
        let types: Vec<_> = lineage.columns[2][0]
            .iter()
            .map(|edge| (lineage.kind_code(edge), lineage.kind_type(edge)))
            .collect();
        assert_eq!(
            types,
            [
                (Some("I:M"), LineageKindType::Indirect),
                (Some("X:Y"), LineageKindType::Other),
                (None, LineageKindType::Other),
            ]
        );
        assert_eq!(serde_json::to_value(&lineage).unwrap(), value);
    }

    /// A newer minor version can add items at the end of each open tuple.
    #[test]
    fn extra_tuple_items_are_skipped() {
        let mut value = spec_example();
        value["version"] = json!([1, 1, "beta", {"x": 1}]);
        value["relations"][0]["span"] = json!([1, 14, 0, 14, 2, [1]]);
        value["columns"][2][0][0] = json!([0, 1, 1, {"masked": true}, 7]);
        value["row_only_reads"][0] = json!([2, 0, null]);
        let lineage = Lineage::from_json(&value).unwrap();
        assert_eq!(lineage.version, LineageVersion { major: 1, minor: 1 });
        assert_eq!(
            lineage.relations[0].span,
            Some(LineageSpan {
                start_line: 1,
                start_column: 14,
                end_line_delta: 0,
                end_column: 14
            })
        );
        assert_eq!(
            lineage.columns[2][0][0],
            LineageEdge {
                relation: 0,
                column: 1,
                kind: 1
            }
        );
        assert_eq!(
            lineage.row_only_reads,
            [LineageRowOnlyRead { view: 2, source: 0 }]
        );
    }

    /// The lineage that the SQL compiler writes for a program with a system relation
    /// (`error_view`), a lambda, and scalar subqueries that give `I` kinds on column edges.
    #[test]
    fn compiler_output_with_system_relation_round_trip() {
        let value: Value =
            serde_json::from_str(include_str!("../test/lineage_system_and_subqueries.json"))
                .unwrap();
        let lineage = Lineage::from_json(&value).unwrap();
        let error_view = lineage.relations.last().unwrap();
        assert_eq!(
            (error_view.name.as_str(), &error_view.kind),
            ("error_view", &LineageRelationKind::System)
        );
        assert_eq!(error_view.span, None);
        let subquery_view = 4;
        assert_eq!(lineage.relations[subquery_view].name, "subquery_view");
        let column_n = &lineage.columns[subquery_view][2];
        assert_eq!(
            column_n
                .iter()
                .map(|edge| (lineage.kind_code(edge), lineage.kind_type(edge)))
                .collect::<Vec<_>>(),
            [(Some("I:F"), LineageKindType::Indirect)]
        );
        assert_eq!(serde_json::to_value(&lineage).unwrap(), value);
    }

    /// The lineage that the SQL compiler writes for a program with a connector of each
    /// transport. Rust reads all of it and writes it back unchanged.
    #[test]
    fn compiler_output_with_all_connectors_round_trip() {
        let value: Value =
            serde_json::from_str(include_str!("../test/lineage_all_connectors.json")).unwrap();
        let lineage = Lineage::from_json(&value).unwrap();
        assert_eq!(lineage.kinds, KINDS);
        assert_eq!(lineage.connectors.len(), lineage.relations.len());
        assert_eq!(lineage.columns.len(), lineage.relations.len());
        assert_eq!(lineage.rows.len(), lineage.relations.len());
        let internal: Vec<&str> = lineage
            .connectors
            .iter()
            .flatten()
            .filter(|connector| !connector.external)
            .map(|connector| connector.transport.as_str())
            .collect();
        assert_eq!(
            internal,
            ["datagen", "nexmark", "empty_input", "null_output"]
        );
        assert_eq!(serde_json::to_value(&lineage).unwrap(), value);
    }

    /// A column can be declared on an earlier line than the previous column, so its
    /// relative start line is negative. The other span items cannot be negative.
    #[test]
    fn relative_start_line_can_be_negative() {
        let mut value = spec_example();
        value["relations"][0]["column_spans"] = json!([[2, 17, 0, 18], [-1, 3, 0, 3]]);
        let lineage = Lineage::from_json(&value).unwrap();
        assert_eq!(
            lineage.relations[0].column_spans[1].map(|span| span.start_line),
            Some(-1)
        );
        assert_eq!(serde_json::to_value(&lineage).unwrap(), value);

        for span in [
            json!([1, -3, 0, 3]),
            json!([1, 3, -1, 3]),
            json!([1, 3, 0, -3]),
        ] {
            assert!(
                serde_json::from_value::<LineageSpan>(span.clone()).is_err(),
                "{span}"
            );
        }
    }

    #[test]
    fn missing_version_is_rejected() {
        let mut value = spec_example();
        value.as_object_mut().unwrap().remove("version");
        assert_eq!(
            Lineage::from_json(&value),
            Err(LineageError::MissingVersion)
        );
        assert!(serde_json::from_value::<Lineage>(value).is_err());
    }

    /// A newer major version is refused before the parse, even when the rest does not parse.
    #[test]
    fn newer_major_version_is_rejected() {
        let value = json!({"version": [2, 0], "relations": "a new shape"});
        let error = Lineage::from_json(&value).unwrap_err();
        assert_eq!(
            error,
            LineageError::NewerMajorVersion(LineageVersion { major: 2, minor: 0 })
        );
        assert!(error
            .to_string()
            .starts_with("This lineage needs a newer version of Feldera"));
    }

    /// The hand-written schemas describe open tuples: a minimum length and no maximum.
    #[test]
    fn tuple_schemas_are_open() {
        for (schema, min_items) in [
            (LineageVersion::schema(), 2),
            (LineageSpan::schema(), 4),
            (LineageEdge::schema(), 2),
            (LineageRowOnlyRead::schema(), 2),
        ] {
            let (name, schema) = schema;
            let schema = serde_json::to_value(schema).unwrap();
            assert_eq!(schema["type"], "array", "{name}");
            assert_eq!(schema["items"]["type"], "integer", "{name}");
            assert_eq!(schema["minItems"], min_items, "{name}");
            assert!(schema.get("maxItems").is_none(), "{name}");
        }
        let (_, kind) = LineageRelationKind::schema();
        let kind = serde_json::to_value(kind).unwrap();
        assert_eq!(kind["type"], "string");
        assert!(kind.get("enum").is_none());
    }

    /// The smallest valid lineage: a program with no relation.
    fn empty_program() -> Value {
        json!({"version": [1, 0], "kinds": ["D:I"], "relations": [], "columns": [], "rows": []})
    }

    /// Each class of `version` value. Only the first two items are read.
    #[test]
    fn version_shapes() {
        enum Expect {
            Ok(u32, u32),
            Missing,
            Newer(u32, u32),
            Invalid,
        }
        use Expect::*;
        let cases = [
            (json!([1, 0]), Ok(1, 0)),
            (json!([1, 0, "later", null]), Ok(1, 0)),
            (json!([1, 7]), Ok(1, 7)),
            // An older major version is read when it has the shape.
            (json!([0, 9]), Ok(0, 9)),
            (json!([2, 0]), Newer(2, 0)),
            (json!([4_000_000_000_u32, 1]), Newer(4_000_000_000, 1)),
            // `null` is the same as no version.
            (Value::Null, Missing),
            (json!([]), Invalid),
            (json!([1]), Invalid),
            // The version must have a major and a minor item, also for a newer major version.
            (json!([2]), Invalid),
            (json!("1.0"), Invalid),
            (json!(1), Invalid),
            (json!({"major": 1, "minor": 0}), Invalid),
            (json!([1.5, 0]), Invalid),
            (json!([1, "0"]), Invalid),
            (json!([-1, 0]), Invalid),
            (json!([1, -1]), Invalid),
            (json!([1, 4_294_967_296_u64]), Invalid),
            (json!([4_294_967_296_u64, 0]), Invalid),
        ];
        for (version, expect) in cases {
            let mut value = empty_program();
            value["version"] = version.clone();
            let result = Lineage::from_json(&value);
            let ok = match (&expect, &result) {
                (Ok(major, minor), Result::Ok(l)) => {
                    l.version
                        == LineageVersion {
                            major: *major,
                            minor: *minor,
                        }
                }
                (Missing, Err(LineageError::MissingVersion)) => true,
                (Newer(major, minor), Err(LineageError::NewerMajorVersion(v))) => {
                    *v == LineageVersion {
                        major: *major,
                        minor: *minor,
                    }
                }
                (Invalid, Err(LineageError::Invalid(_))) => true,
                _ => false,
            };
            assert!(ok, "version {version}: {result:?}");
        }
    }

    /// A document that is not an object has no usable version.
    #[test]
    fn document_that_is_not_an_object_is_invalid() {
        for value in [json!(null), json!(5), json!("x"), json!([1, 0]), json!([])] {
            assert!(
                matches!(Lineage::from_json(&value), Err(LineageError::Invalid(_))),
                "{value}"
            );
        }
    }

    /// The kind index of an edge: 0 is left out when written, the last index of `kinds`
    /// has a code, a larger index has none, and no other integer is accepted.
    #[test]
    fn edge_kind_index_boundaries() {
        let mut value = empty_program();
        value["kinds"] = json!(KINDS);
        value["relations"] = json!([{"name": "t", "kind": "table", "columns": ["a", "b", "c"]}]);
        value["columns"] = json!([[[[0, 0, 0]], [[0, 1, 8]], [[0, 2, 9]]]]);
        let lineage = Lineage::from_json(&value).unwrap();
        let [zero, last, past] = [0, 1, 2].map(|column| lineage.columns[0][column][0]);
        assert_eq!(lineage.kind_code(&zero), Some("D:I"));
        assert_eq!(lineage.kind_code(&last), Some("I:W"));
        assert_eq!(lineage.kind_type(&last), LineageKindType::Indirect);
        assert_eq!(lineage.kind_code(&past), None);
        assert_eq!(lineage.kind_type(&past), LineageKindType::Other);
        // Index 0 is written without the third item. Index 9 is kept.
        assert_eq!(
            serde_json::to_value(&lineage.columns).unwrap(),
            json!([[[[0, 0]], [[0, 1, 8]], [[0, 2, 9]]]])
        );

        for kind in [
            json!(-1),
            json!(1.5),
            json!("1"),
            json!(null),
            json!(u64::MAX),
        ] {
            let mut value = value.clone();
            value["columns"][0][0] = json!([[0, 0, kind]]);
            assert!(
                matches!(Lineage::from_json(&value), Err(LineageError::Invalid(_))),
                "{kind}"
            );
        }
    }

    /// Each open tuple: the minimum length is valid and one item less is not.
    #[test]
    fn open_tuples_at_the_minimum_length() {
        fn parses<T: serde::de::DeserializeOwned>(tuple: Value) -> bool {
            serde_json::from_value::<T>(tuple).is_ok()
        }
        assert!(parses::<LineageVersion>(json!([1, 0])));
        assert!(!parses::<LineageVersion>(json!([1])));
        assert!(parses::<LineageSpan>(json!([1, 2, 0, 3])));
        assert!(!parses::<LineageSpan>(json!([1, 2, 0])));
        assert!(!parses::<LineageSpan>(json!([])));
        assert!(parses::<LineageEdge>(json!([0, 0])));
        assert!(!parses::<LineageEdge>(json!([0])));
        assert!(!parses::<LineageEdge>(json!([])));
        assert!(parses::<LineageRowOnlyRead>(json!([0, 0])));
        assert!(!parses::<LineageRowOnlyRead>(json!([0])));
        // An object is not a tuple, and a tuple item is an integer.
        assert!(!parses::<LineageEdge>(json!({"relation": 0, "column": 0})));
        assert!(!parses::<LineageEdge>(json!([0, "1"])));
        assert!(!parses::<LineageEdge>(json!([0, -1])));
        assert!(!parses::<LineageSpan>(json!([1, 2, 0, 3.5])));
        assert!(!parses::<LineageRowOnlyRead>(json!([-1, 0])));
    }

    /// The typed structs keep only what version 1.0 defines. A reader that must keep the
    /// rest passes the JSON on as it is (see the module documentation).
    #[test]
    fn typed_round_trip_drops_unknown_fields() {
        let mut value = spec_example();
        value["version"] = json!([1, 2]);
        value["a_newer_section"] = json!({"x": 1});
        value["relations"][0]["a_newer_field"] = json!(true);
        value["connectors"][0][0]["a_newer_field"] = json!([1]);
        let lineage = Lineage::from_json(&value).unwrap();
        let written = serde_json::to_value(&lineage).unwrap();
        assert!(written.get("a_newer_section").is_none());
        assert!(written["relations"][0].get("a_newer_field").is_none());
        assert!(written["connectors"][0][0].get("a_newer_field").is_none());
        let mut expected = spec_example();
        expected["version"] = json!([1, 2]);
        assert_eq!(written, expected);
    }

    /// A required field that is missing, or has the wrong type, makes the lineage invalid.
    #[test]
    fn required_fields_are_checked() {
        let remove = |path: &[&str]| {
            let mut value = spec_example();
            let mut item = &mut value;
            for key in &path[..path.len() - 1] {
                item = match key.parse::<usize>() {
                    Ok(index) => &mut item[index],
                    Err(_) => &mut item[*key],
                };
            }
            item.as_object_mut().unwrap().remove(path[path.len() - 1]);
            value
        };
        let cases = [
            remove(&["kinds"]),
            remove(&["relations"]),
            remove(&["columns"]),
            remove(&["rows"]),
            remove(&["relations", "0", "name"]),
            remove(&["relations", "0", "kind"]),
            remove(&["relations", "0", "columns"]),
            remove(&["connectors", "0", "0", "name"]),
            remove(&["connectors", "0", "0", "transport"]),
            remove(&["connectors", "0", "0", "external"]),
        ];
        for value in cases {
            assert!(
                matches!(Lineage::from_json(&value), Err(LineageError::Invalid(_))),
                "{value}"
            );
        }
        let mut value = spec_example();
        value["relations"][0]["kind"] = json!(5);
        assert!(matches!(
            Lineage::from_json(&value),
            Err(LineageError::Invalid(_))
        ));
    }

    /// Optional sections can be absent, also when there are relations.
    #[test]
    fn optional_sections_default_to_empty() {
        let mut value = spec_example();
        let object = value.as_object_mut().unwrap();
        object.remove("connectors");
        object.remove("row_only_reads");
        let lineage = Lineage::from_json(&value).unwrap();
        assert!(lineage.connectors.is_empty() && lineage.row_only_reads.is_empty());
        assert_eq!(serde_json::to_value(&lineage).unwrap(), value);
    }

    mod property {
        use super::*;
        use proptest::prelude::*;

        fn span() -> impl Strategy<Value = LineageSpan> {
            (-50..1000_i64, 0..500_usize, 0..50_usize, 0..500_usize).prop_map(
                |(start_line, start_column, end_line_delta, end_column)| LineageSpan {
                    start_line,
                    start_column,
                    end_line_delta,
                    end_column,
                },
            )
        }

        fn edge() -> impl Strategy<Value = LineageEdge> {
            // Kind indexes past the end of `kinds` are valid JSON, too.
            (0..8_usize, 0..8_usize, 0..14_usize).prop_map(|(relation, column, kind)| LineageEdge {
                relation,
                column,
                kind,
            })
        }

        fn relation_kind() -> impl Strategy<Value = LineageRelationKind> {
            prop_oneof![
                Just(LineageRelationKind::Table),
                Just(LineageRelationKind::View),
                Just(LineageRelationKind::LocalView),
                Just(LineageRelationKind::System),
                "new_[a-z]{1,6}".prop_map(LineageRelationKind::Other),
            ]
        }

        fn relation() -> impl Strategy<Value = LineageRelation> {
            (
                "[a-z]{1,6}",
                relation_kind(),
                prop::collection::vec("[a-z]{1,6}", 0..4),
                prop::option::of(span()),
                prop::collection::vec(prop::option::of(span()), 0..4),
            )
                .prop_map(|(name, kind, columns, span, column_spans)| {
                    LineageRelation {
                        name,
                        kind,
                        columns,
                        span,
                        column_spans,
                    }
                })
        }

        fn connector() -> impl Strategy<Value = LineageConnector> {
            (
                "[a-z]{1,6}",
                "[a-z_]{1,8}",
                prop::option::of("[a-z]{1,4}"),
                any::<bool>(),
                prop::collection::vec("[a-z]{1,4}", 0..3),
                prop::option::of("[a-z:/]{1,12}"),
                prop::option::of("[a-z:/]{1,12}"),
                prop::option::of(span()),
            )
                .prop_map(
                    |(name, transport, format, external, labels, endpoint, origin, span)| {
                        LineageConnector {
                            name,
                            transport,
                            format,
                            external,
                            labels,
                            endpoint,
                            origin,
                            span,
                        }
                    },
                )
        }

        fn lineage() -> impl Strategy<Value = Lineage> {
            (
                0..4_u32,
                prop::collection::vec("[A-Z]:[A-Z]", 0..12),
                prop::collection::vec(relation(), 0..4),
                prop::collection::vec(
                    prop::collection::vec(prop::collection::vec(edge(), 0..3), 0..3),
                    0..4,
                ),
                prop::collection::vec(prop::collection::vec(edge(), 0..3), 0..4),
                prop::collection::vec(prop::collection::vec(connector(), 0..3), 0..4),
                prop::collection::vec(
                    (0..8_usize, 0..8_usize)
                        .prop_map(|(view, source)| LineageRowOnlyRead { view, source }),
                    0..3,
                ),
            )
                .prop_map(
                    |(minor, mut kinds, relations, columns, rows, connectors, row_only_reads)| {
                        kinds.insert(0, "D:I".to_string());
                        Lineage {
                            version: LineageVersion { major: 1, minor },
                            kinds,
                            relations,
                            columns,
                            rows,
                            connectors,
                            row_only_reads,
                        }
                    },
                )
        }

        proptest! {
            /// A valid lineage survives a write and a read through the typed structs.
            #[test]
            fn lineage_round_trips(lineage in lineage()) {
                let value = serde_json::to_value(&lineage).unwrap();
                prop_assert_eq!(Lineage::from_json(&value), Ok(lineage.clone()));
                let text = serde_json::to_string(&lineage).unwrap();
                prop_assert_eq!(serde_json::from_str::<Lineage>(&text).unwrap(), lineage);
            }

            /// An edge has a third item exactly when its kind index is not 0.
            #[test]
            fn edge_has_kind_item_only_when_not_zero(edge in edge()) {
                let value = serde_json::to_value(edge).unwrap();
                prop_assert_eq!(value.as_array().unwrap().len(), if edge.kind == 0 { 2 } else { 3 });
                prop_assert_eq!(serde_json::from_value::<LineageEdge>(value).unwrap(), edge);
            }
        }
    }
}
