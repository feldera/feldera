//! The readings of a circuit profile: what one node of the circuit measured, and the catalog
//! entries that describe the metrics the readings name.

use num_format::{Locale, ToFormattedString};
use serde::{
    Deserialize, Serialize, Serializer,
    ser::{SerializeSeq, SerializeStruct},
};
use size_of::{HumanBytes, TotalSize};
use std::{
    borrow::Cow,
    collections::BTreeMap,
    fmt::{self, Display, Write},
    ops::{Add, AddAssign, Deref, DerefMut},
    time::Duration,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, PartialOrd, Ord)]
#[repr(transparent)]
pub struct MetricId(pub Cow<'static, str>);

impl Display for MetricId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// The group a metric belongs to in the profiler. A category serializes as its name, so the
/// profiler sees `Custom("Queues")` as the category `"Queues"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum CircuitMetricCategory {
    State,
    Inputs,
    Outputs,
    Cache,
    Time,
    Balancer,
    Multihost,
    /// A category that the engine names, for metrics that none of the categories above fits.
    #[serde(untagged)]
    Custom(&'static str),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CircuitMetric {
    pub name: MetricId,
    pub category: CircuitMetricCategory,
    pub description: &'static str,
}

pub type MetricLabels = Vec<(Cow<'static, str>, Cow<'static, str>)>;

#[derive(Debug, Clone)]
pub struct MetricReading {
    metric_id: MetricId,
    labels: MetricLabels,
    value: MetaItem,
}

impl MetricReading {
    pub fn new(metric_id: MetricId, labels: MetricLabels, value: MetaItem) -> Self {
        Self {
            metric_id,
            labels,
            value,
        }
    }
}

/// The label to a metadata item
pub type MetaLabel = Cow<'static, str>;

/// Stats about batch sizes.
///
/// Can be used to track the distribution of batch sizes in input/output streams.
/// Batches here don't have to be DBSP `Batch`s. These can be vector of tuples or
/// anything else that has a size.
// TODO: add a histogram.
#[derive(Clone, Debug, PartialEq)]
pub struct BatchSizeStats {
    /// Smallest batch size.
    min: usize,

    /// Largest batch size.
    max: usize,

    /// The number of batches.
    cnt: usize,

    /// Total size.
    total: usize,
}

impl BatchSizeStats {
    pub const fn new() -> Self {
        Self {
            min: usize::MAX,
            max: 0,
            cnt: 0,
            total: 0,
        }
    }

    pub fn add_batch(&mut self, size: usize) {
        self.cnt += 1;
        self.total = self.total.wrapping_add(size);
        self.min = if size < self.min { size } else { self.min };
        self.max = if size > self.max { size } else { self.max };
    }

    pub fn total_size(&self) -> usize {
        self.total
    }

    /// Adds the batches that `other` counted, as if each had been added here.
    ///
    /// # Arguments
    ///
    /// * `other` - The statistics to add.
    pub fn merge(&mut self, other: &Self) {
        self.cnt += other.cnt;
        self.total = self.total.wrapping_add(other.total);
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
    }

    pub fn metadata(&self) -> MetaItem {
        MetaItem::Map(BTreeMap::from([
            (Cow::Borrowed("batches_count"), MetaItem::Count(self.cnt)),
            (
                Cow::Borrowed("min_records_count"),
                MetaItem::Count(if self.cnt == 0 { 0 } else { self.min }),
            ),
            (
                Cow::Borrowed("max_records_count"),
                MetaItem::Count(self.max),
            ),
            (
                Cow::Borrowed("avg_records_count"),
                MetaItem::Count(self.total.checked_div(self.cnt).unwrap_or(0)),
            ),
            (
                Cow::Borrowed("total_records_count"),
                MetaItem::Count(self.total),
            ),
        ]))
    }
}

impl Default for BatchSizeStats {
    /// Statistics of no batches, the same as [`BatchSizeStats::new`].
    fn default() -> Self {
        Self::new()
    }
}

/// General metadata about an operator's execution
#[derive(Debug, Clone, PartialEq, Default)]
pub struct OperatorMeta {
    entries: BTreeMap<(MetricId, MetricLabels), MetaItem>,
}

#[derive(Serialize)]
struct MetricReadingRef<'a> {
    metric_id: &'a MetricId,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    labels: &'a MetricLabels,
    value: &'a MetaItem,
}

impl Serialize for OperatorMeta {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut seq = serializer.serialize_seq(Some(self.entries.len()))?;
        for ((metric_id, labels), value) in &self.entries {
            let reading = MetricReadingRef {
                metric_id,
                labels,
                value,
            };
            seq.serialize_element(&reading)?;
        }
        seq.end()
    }
}

impl OperatorMeta {
    /// Create a new `OperatorMeta`
    pub const fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }

    pub fn get(&self, metric_id: MetricId) -> Option<MetaItem> {
        self.entries.get(&(metric_id, Vec::new())).cloned()
    }

    /// Every reading of `metric_id`, with the labels that tell them apart.
    ///
    /// [`Self::get`] answers for the one reading that carries no labels; a
    /// metric that reports a value per label, such as one wait time per reason,
    /// is read here.
    pub fn readings(
        &self,
        metric_id: &MetricId,
    ) -> impl Iterator<Item = (&MetricLabels, &MetaItem)> {
        self.entries
            .iter()
            .filter(move |((id, _), _)| id == metric_id)
            .map(|((_, labels), value)| (labels, value))
    }

    pub fn merge(&mut self, other: &Self) {
        for (label, src) in &other.entries {
            if src.is_mergeable() {
                if let Some(dst) = self.entries.get_mut(label) {
                    if let Some(merged) = src.merge(dst) {
                        *dst = merged;
                    } else {
                        self.entries.remove(label);
                    }
                } else {
                    self.entries.insert(label.clone(), src.clone());
                }
            }
        }
    }

    pub fn insert(&mut self, metric_id: MetricId, labels: MetricLabels, value: MetaItem) {
        self.entries.insert((metric_id, labels), value);
    }
}

impl Deref for OperatorMeta {
    type Target = BTreeMap<(MetricId, MetricLabels), MetaItem>;

    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

impl DerefMut for OperatorMeta {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.entries
    }
}

impl Extend<MetricReading> for OperatorMeta {
    fn extend<T>(&mut self, iter: T)
    where
        T: IntoIterator<Item = MetricReading>,
    {
        for reading in iter {
            self.entries
                .insert((reading.metric_id, reading.labels), reading.value);
        }
    }
}

impl<const N: usize> From<[MetricReading; N]> for OperatorMeta {
    fn from(array: [MetricReading; N]) -> Self {
        let mut this = Self::new();
        this.extend(array);
        this
    }
}

impl<'a> From<&'a [MetricReading]> for OperatorMeta {
    fn from(slice: &'a [MetricReading]) -> Self {
        let mut this = Self::new();
        this.extend(slice.iter().cloned());
        this
    }
}
/// An operator metadata entry
#[derive(Debug, Clone, PartialEq)]
pub enum MetaItem {
    /// An integer with no particular semantics.
    Int(usize),

    /// An integer count of something.
    ///
    /// This should be used for kinds of things that make sense to summarize by
    /// adding, e.g. counts of allocations or stored batches.
    Count(usize),

    /// A percentage in terms of a numerator and denominator. Separating these
    /// makes it possible to aggregate them. The numerator can be negative.
    Percent {
        numerator: i64,
        denominator: u64,
    },

    CacheCounts(CacheCounts),

    String(String),
    Array(Vec<Self>),
    Map(BTreeMap<Cow<'static, str>, MetaItem>),
    Bytes(HumanBytes),
    Duration(Duration),
    Bool(bool),
}

#[derive(Serialize)]
struct PercentValue {
    numerator: i64,
    denominator: u64,
}

impl MetaItem {
    pub fn as_string(&self) -> Option<&str> {
        match self {
            MetaItem::String(string) => Some(string.as_str()),
            _ => None,
        }
    }
}

impl Serialize for MetaItem {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        fn serialize_typed<S, T>(
            serializer: S,
            type_name: &'static str,
            value: &T,
        ) -> Result<S::Ok, S::Error>
        where
            S: Serializer,
            T: ?Sized + Serialize,
        {
            let mut state = serializer.serialize_struct("MetaItem", 2)?;
            state.serialize_field("type", type_name)?;
            state.serialize_field("value", value)?;
            state.end()
        }

        match self {
            MetaItem::Int(x) => {
                let value = *x as u64;
                serialize_typed(serializer, "int", &value)
            }
            MetaItem::Count(x) => {
                let value = *x as u64;
                serialize_typed(serializer, "count", &value)
            }
            MetaItem::Percent {
                numerator,
                denominator,
            } => {
                let value = PercentValue {
                    numerator: *numerator,
                    denominator: *denominator,
                };
                serialize_typed(serializer, "percent", &value)
            }
            MetaItem::CacheCounts(cache_counts) => {
                serialize_typed(serializer, "cachecounts", cache_counts)
            }
            MetaItem::String(x) => serialize_typed(serializer, "string", x),
            MetaItem::Array(meta_items) => meta_items.serialize(serializer),
            MetaItem::Map(operator_meta) => operator_meta.serialize(serializer),
            MetaItem::Bytes(human_bytes) => {
                let value = human_bytes.into_inner() as i128;
                serialize_typed(serializer, "bytes", &value)
            }
            MetaItem::Duration(duration) => serialize_typed(serializer, "duration", duration),
            MetaItem::Bool(bool) => serialize_typed(serializer, "bool", bool),
        }
    }
}

impl MetaItem {
    pub fn bytes(bytes: usize) -> Self {
        Self::Bytes(HumanBytes::from(bytes))
    }

    pub fn format(&self, output: &mut dyn Write) -> fmt::Result {
        match self {
            Self::Int(int) | Self::Count(int) => {
                write!(output, "{}", int.to_formatted_string(&Locale::en))
            }
            Self::Percent {
                numerator,
                denominator,
            } => {
                let percent = (*numerator as f64) / (*denominator as f64) * 100.0;
                if !percent.is_nan() && !percent.is_infinite() {
                    write!(output, "{percent:.02}%")
                } else {
                    write!(output, "(undefined)")
                }
            }
            Self::CacheCounts(CacheCounts {
                count,
                bytes,
                elapsed,
            }) => {
                if *count > 0 {
                    write!(
                        output,
                        "{count} ({}) over {:.1} s ({} ns/op)",
                        HumanBytes::new(*bytes),
                        elapsed.as_secs_f64(),
                        elapsed.as_nanos() / *count as u128
                    )
                } else {
                    write!(output, "none")
                }
            }
            Self::String(string) => output.write_str(string),
            Self::Bytes(bytes) => write!(output, "{bytes}"),
            Self::Duration(duration) => write!(output, "{duration:#?}"),

            Self::Array(array) => {
                output.write_char('[')?;
                for (idx, item) in array.iter().enumerate() {
                    item.format(output)?;
                    if idx != array.len() - 1 {
                        output.write_str(", ")?
                    }
                }
                output.write_char(']')
            }

            Self::Map(map) => {
                output.write_char('{')?;
                for (idx, (label, item)) in map.iter().enumerate() {
                    output.write_str(label)?;
                    output.write_str(": ")?;
                    item.format(output)?;

                    if idx != map.len() - 1 {
                        output.write_str(", ")?;
                    }
                }
                output.write_char('}')
            }
            Self::Bool(bool) => write!(output, "{bool}"),
        }
    }

    pub fn is_mergeable(&self) -> bool {
        matches!(
            self,
            MetaItem::Count(_)
                | MetaItem::Bytes(_)
                | MetaItem::CacheCounts(..)
                | MetaItem::Duration(_)
                | MetaItem::Percent { .. }
        )
    }

    pub fn merge(&self, other: &Self) -> Option<Self> {
        match (self, other) {
            (Self::Count(a), Self::Count(b)) => Some(Self::Count(a + b)),
            (
                Self::Percent {
                    numerator: an,
                    denominator: ad,
                },
                Self::Percent {
                    numerator: bn,
                    denominator: bd,
                },
            ) => Some(Self::Percent {
                numerator: an + bn,
                denominator: ad + bd,
            }),
            (Self::Bytes(a), Self::Bytes(b)) => Some(Self::Bytes(HumanBytes {
                bytes: a.bytes + b.bytes,
            })),
            (Self::CacheCounts(a), Self::CacheCounts(b)) => Some(Self::CacheCounts(*a + *b)),
            (Self::Duration(a), Self::Duration(b)) => Some(Self::Duration(a.saturating_add(*b))),
            _ => None,
        }
    }
}

impl Default for MetaItem {
    fn default() -> Self {
        Self::String(String::new())
    }
}

impl From<Duration> for MetaItem {
    fn from(duration: Duration) -> Self {
        Self::Duration(duration)
    }
}

impl From<HumanBytes> for MetaItem {
    fn from(bytes: HumanBytes) -> Self {
        Self::Bytes(bytes)
    }
}

impl From<String> for MetaItem {
    fn from(string: String) -> Self {
        Self::String(string)
    }
}

impl From<usize> for MetaItem {
    fn from(int: usize) -> Self {
        Self::Int(int)
    }
}

impl From<bool> for MetaItem {
    fn from(bool: bool) -> Self {
        Self::Bool(bool)
    }
}

impl From<TotalSize> for MetaItem {
    fn from(size: TotalSize) -> Self {
        Self::Map(BTreeMap::from([
            (
                Cow::Borrowed("allocated bytes"),
                Self::bytes(size.total_bytes()),
            ),
            (Cow::Borrowed("used bytes"), Self::bytes(size.used_bytes())),
            (
                Cow::Borrowed("allocations"),
                Self::Count(size.distinct_allocations()),
            ),
            (
                Cow::Borrowed("shared bytes"),
                Self::bytes(size.shared_bytes()),
            ),
        ]))
    }
}

/// Cache counts.
#[derive(Copy, Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CacheCounts {
    /// Number of accessed blocks.
    pub count: u64,

    /// Total bytes across all the accesses.
    pub bytes: u64,

    /// Elapsed time.
    pub elapsed: Duration,
}

impl CacheCounts {
    /// Are the counts all zero?
    pub fn is_empty(&self) -> bool {
        self.count == 0 && self.bytes == 0
    }

    /// Returns a [MetaItem] for these cache counts.
    pub fn meta_item(&self) -> MetaItem {
        MetaItem::CacheCounts(*self)
    }
}

impl Add for CacheCounts {
    type Output = Self;

    fn add(mut self, rhs: Self) -> Self::Output {
        self.add_assign(rhs);
        self
    }
}

impl AddAssign for CacheCounts {
    fn add_assign(&mut self, rhs: Self) {
        self.count += rhs.count;
        self.bytes += rhs.bytes;
        self.elapsed += rhs.elapsed;
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::{
        BatchSizeStats, CacheCounts, CircuitMetric, CircuitMetricCategory, MetaItem, MetricId,
        MetricReading, OperatorMeta,
    };
    use std::{borrow::Cow, collections::BTreeMap, time::Duration};

    fn json<T: serde::Serialize>(value: &T) -> String {
        serde_json::to_string(value).unwrap()
    }

    fn id(name: &'static str) -> MetricId {
        MetricId(Cow::Borrowed(name))
    }

    /// Each kind of reading serializes as its type and its value; arrays and maps as plain JSON.
    #[test]
    fn readings_serialize_as_type_and_value() {
        let cache_counts = CacheCounts {
            count: 2,
            bytes: 8192,
            elapsed: Duration::from_millis(1500),
        };
        let cases = [
            (MetaItem::Int(3), r#"{"type":"int","value":3}"#),
            (MetaItem::Count(5), r#"{"type":"count","value":5}"#),
            (
                MetaItem::Percent {
                    numerator: -1,
                    denominator: 4,
                },
                r#"{"type":"percent","value":{"numerator":-1,"denominator":4}}"#,
            ),
            (
                MetaItem::CacheCounts(cache_counts),
                r#"{"type":"cachecounts","value":{"count":2,"bytes":8192,"elapsed":{"secs":1,"nanos":500000000}}}"#,
            ),
            (
                MetaItem::String("x".to_string()),
                r#"{"type":"string","value":"x"}"#,
            ),
            (
                MetaItem::Array(vec![MetaItem::Count(1), MetaItem::Bool(true)]),
                r#"[{"type":"count","value":1},{"type":"bool","value":true}]"#,
            ),
            (
                MetaItem::Map(BTreeMap::from([(
                    Cow::Borrowed("used"),
                    MetaItem::bytes(7),
                )])),
                r#"{"used":{"type":"bytes","value":7}}"#,
            ),
            (
                MetaItem::Duration(Duration::new(1, 2)),
                r#"{"type":"duration","value":{"secs":1,"nanos":2}}"#,
            ),
            (MetaItem::Bool(false), r#"{"type":"bool","value":false}"#),
        ];
        for (item, expected) in cases {
            assert_eq!(json(&item), expected, "{item:?}");
        }
    }

    /// A node's readings serialize in order, with labels only on the readings that have them.
    #[test]
    fn node_readings_serialize_in_order() {
        let mut meta = OperatorMeta::new();
        meta.insert(
            id("wait_seconds"),
            vec![(Cow::Borrowed("reason"), Cow::Borrowed("io"))],
            MetaItem::Duration(Duration::ZERO),
        );
        meta.insert(id("batches_count"), Vec::new(), MetaItem::Count(2));
        assert_eq!(
            json(&meta),
            r#"[{"metric_id":"batches_count","value":{"type":"count","value":2}},{"metric_id":"wait_seconds","labels":[["reason","io"]],"value":{"type":"duration","value":{"secs":0,"nanos":0}}}]"#
        );
        assert_eq!(meta.readings(&id("wait_seconds")).count(), 1);
        assert_eq!(meta.get(id("wait_seconds")), None);
    }

    /// Batch statistics give the batch count and the smallest, largest, mean, and total sizes;
    /// with no batches, every figure is 0.
    #[test]
    fn batch_statistics_summarize_the_batches() {
        let mut stats = BatchSizeStats::new();
        assert_eq!(
            json(&stats.metadata()),
            r#"{"avg_records_count":{"type":"count","value":0},"batches_count":{"type":"count","value":0},"max_records_count":{"type":"count","value":0},"min_records_count":{"type":"count","value":0},"total_records_count":{"type":"count","value":0}}"#
        );
        assert_eq!(BatchSizeStats::default(), stats);
        stats.add_batch(3);
        stats.add_batch(6);
        assert_eq!(stats.total_size(), 9);
        assert_eq!(
            json(&stats.metadata()),
            r#"{"avg_records_count":{"type":"count","value":4},"batches_count":{"type":"count","value":2},"max_records_count":{"type":"count","value":6},"min_records_count":{"type":"count","value":3},"total_records_count":{"type":"count","value":9}}"#
        );
    }

    /// Statistics made by `default` report the smallest batch they counted, as those of `new` do.
    #[test]
    fn default_batch_statistics_report_the_smallest_batch() {
        assert_eq!(BatchSizeStats::default(), BatchSizeStats::new());
        let mut stats = BatchSizeStats::default();
        for size in [6, 2, 4] {
            stats.add_batch(size);
        }
        let MetaItem::Map(figures) = stats.metadata() else {
            panic!("batch statistics are a map of figures");
        };
        assert_eq!(figures["min_records_count"], MetaItem::Count(2));
    }

    /// Merged statistics are those of all the batches, whichever side counted them.
    #[test]
    fn batch_statistics_merge() {
        let stats = |sizes: &[usize]| {
            let mut stats = BatchSizeStats::default();
            sizes.iter().for_each(|&size| stats.add_batch(size));
            stats
        };
        let mut merged = stats(&[4, 9]);
        merged.merge(&stats(&[2]));
        merged.merge(&stats(&[]));
        assert_eq!(merged, stats(&[4, 9, 2]));
    }

    /// Merging adds up the readings that add up, keeps the reading already there for the rest,
    /// and drops a reading whose two sides are of different kinds.
    #[test]
    fn merging_adds_up_readings() {
        let mut total = OperatorMeta::from([
            MetricReading::new(id("a_count"), Vec::new(), MetaItem::Count(1)),
            MetricReading::new(
                id("b_seconds"),
                Vec::new(),
                MetaItem::Duration(Duration::from_secs(1)),
            ),
            MetricReading::new(id("c_bytes"), Vec::new(), MetaItem::bytes(5)),
            MetricReading::new(id("d"), Vec::new(), MetaItem::String("first".to_string())),
        ]);
        let other = OperatorMeta::from([
            MetricReading::new(id("a_count"), Vec::new(), MetaItem::Count(2)),
            MetricReading::new(
                id("b_seconds"),
                Vec::new(),
                MetaItem::Duration(Duration::from_secs(2)),
            ),
            MetricReading::new(id("c_bytes"), Vec::new(), MetaItem::Count(5)),
            MetricReading::new(id("d"), Vec::new(), MetaItem::String("second".to_string())),
            MetricReading::new(
                id("e_percent"),
                Vec::new(),
                MetaItem::Percent {
                    numerator: 1,
                    denominator: 2,
                },
            ),
        ]);
        total.merge(&other);
        assert_eq!(total.get(id("a_count")), Some(MetaItem::Count(3)));
        assert_eq!(
            total.get(id("b_seconds")),
            Some(MetaItem::Duration(Duration::from_secs(3)))
        );
        assert_eq!(total.get(id("c_bytes")), None);
        assert_eq!(
            total.get(id("d")),
            Some(MetaItem::String("first".to_string()))
        );
        assert_eq!(
            total.get(id("e_percent")),
            Some(MetaItem::Percent {
                numerator: 1,
                denominator: 2
            })
        );
    }

    /// A category serializes as its name, an engine's own category too.
    #[test]
    fn categories_serialize_as_their_names() {
        let metric = |category| CircuitMetric {
            name: id("a_count"),
            category,
            description: "A count.",
        };
        assert_eq!(
            json(&metric(CircuitMetricCategory::State)),
            r#"{"name":"a_count","category":"State","description":"A count."}"#
        );
        assert_eq!(
            json(&metric(CircuitMetricCategory::Custom("Queues"))),
            r#"{"name":"a_count","category":"Queues","description":"A count."}"#
        );
    }

    /// Readings format for people: counts with digit groups, percents with two decimals, and a
    /// percent of nothing as undefined.
    #[test]
    fn readings_format_for_people() {
        let format = |item: MetaItem| {
            let mut text = String::new();
            item.format(&mut text).unwrap();
            text
        };
        assert_eq!(format(MetaItem::Count(1_234_567)), "1,234,567");
        assert_eq!(
            format(MetaItem::Percent {
                numerator: 1,
                denominator: 8
            }),
            "12.50%"
        );
        assert_eq!(
            format(MetaItem::Percent {
                numerator: 0,
                denominator: 0
            }),
            "(undefined)"
        );
        assert_eq!(
            format(MetaItem::Array(vec![
                MetaItem::Bool(true),
                MetaItem::String("x".to_string())
            ])),
            "[true, x]"
        );
        assert_eq!(
            format(MetaItem::CacheCounts(CacheCounts::default())),
            "none"
        );
    }

    /// Cache counts add up field by field.
    #[test]
    fn cache_counts_add_up() {
        let a = CacheCounts {
            count: 1,
            bytes: 10,
            elapsed: Duration::from_millis(1),
        };
        let b = CacheCounts {
            count: 2,
            bytes: 20,
            elapsed: Duration::from_millis(2),
        };
        assert_eq!(
            a + b,
            CacheCounts {
                count: 3,
                bytes: 30,
                elapsed: Duration::from_millis(3)
            }
        );
        assert!(CacheCounts::default().is_empty());
        assert!(!a.is_empty());
        assert_eq!(a.meta_item(), MetaItem::CacheCounts(a));
    }
}
