//! Reads an Iceberg snapshot in groups of file scan tasks, so a checkpoint can fall between groups.

use std::ops::Range;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use datafusion::catalog::Session;
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::TableProviderFilterPushDown;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr;
use futures_util::TryStreamExt;
use iceberg::arrow::ArrowReader;
use iceberg::scan::FileScanTask;
use iceberg::table::Table;
use iceberg_datafusion::read::{
    convert_filters_to_predicate, EagerFileScanTaskProvider, IcebergDataSource,
};
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;

/// Each group is one query. This limits the query overhead.
pub(crate) const MAX_SNAPSHOT_GROUPS: usize = 1000;

/// Position of a file scan task. The snapshot reads tasks in this order.
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, PartialOrd, Ord, Clone)]
pub(crate) struct SnapshotPosition {
    pub(crate) path: String,
    pub(crate) start: u64,
}

pub(crate) fn task_position(task: &FileScanTask) -> SnapshotPosition {
    SnapshotPosition {
        path: task.data_file_path().to_string(),
        start: task.start(),
    }
}

/// Splits tasks of `sizes` bytes into groups of at least `min_bytes` and
/// `min_tasks`, at most [`MAX_SNAPSHOT_GROUPS`]. Only the last group can be smaller.
pub(crate) fn chunk_ranges(sizes: &[u64], min_bytes: u64, min_tasks: usize) -> Vec<Range<usize>> {
    let min_tasks = min_tasks.max(sizes.len().div_ceil(MAX_SNAPSHOT_GROUPS));
    let mut ranges = Vec::new();
    let mut begin = 0;
    let mut bytes = 0u64;
    for (index, size) in sizes.iter().enumerate() {
        bytes = bytes.saturating_add(*size);
        if bytes >= min_bytes && index + 1 - begin >= min_tasks {
            ranges.push(begin..index + 1);
            begin = index + 1;
            bytes = 0;
        }
    }
    if begin < sizes.len() {
        ranges.push(begin..sizes.len());
    }
    ranges
}

/// Whether a run that read up to the task at `after` read the task at `start`
/// of `path`. If the file is split differently now (no task starts at
/// `after`), only tasks that end before `after` count as read.
fn was_read(
    path: &str,
    start: u64,
    length: u64,
    after: &SnapshotPosition,
    same_split: bool,
) -> bool {
    path < after.path.as_str()
        || path == after.path
            && if same_split {
                start <= after.start
            } else {
                start + length <= after.start
            }
}

#[derive(Debug)]
struct PlannedTasks {
    columns: Vec<String>,
    tasks: Vec<FileScanTask>,
}

/// The unread tasks of a snapshot, planned once, and the group the next scan reads.
pub(crate) struct SnapshotGroups {
    table: Table,
    snapshot_id: i64,
    schema: ArrowSchemaRef,
    /// Resume position. The plan skips the tasks up to it.
    after: Option<SnapshotPosition>,
    planned: OnceCell<PlannedTasks>,
    group: Mutex<Range<usize>>,
    /// Reader of the last group read in full. Its delete files stay loaded for
    /// the next group, as in a read in one query.
    reader: Mutex<Option<ArrowReader>>,
    /// Reader of the last scan.
    scan_reader: Mutex<Option<ArrowReader>>,
}

impl std::fmt::Debug for SnapshotGroups {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotGroups")
            .field("snapshot_id", &self.snapshot_id)
            .field("after", &self.after)
            .field("group", &self.group)
            .finish_non_exhaustive()
    }
}

impl SnapshotGroups {
    pub(crate) fn new(
        table: Table,
        snapshot_id: i64,
        schema: ArrowSchemaRef,
        after: Option<SnapshotPosition>,
    ) -> Self {
        Self {
            table,
            snapshot_id,
            schema,
            after,
            planned: OnceCell::new(),
            group: Mutex::new(0..0),
            reader: Mutex::new(None),
            scan_reader: Mutex::new(None),
        }
    }

    /// Groups over `tasks`, already planned for `columns`.
    #[cfg(test)]
    pub(crate) fn with_tasks(
        table: Table,
        schema: ArrowSchemaRef,
        columns: Vec<String>,
        tasks: Vec<FileScanTask>,
    ) -> Self {
        let groups = Self::new(table, 0, schema, None);
        groups.planned.set(PlannedTasks { columns, tasks }).unwrap();
        groups
    }

    /// Lets the next group use the reader of the group that was just read in full.
    pub(crate) fn finish_group(&self) {
        *self.reader.lock().unwrap() = self.scan_reader.lock().unwrap().take();
    }

    /// Size in bytes of each planned task, or `None` before the first scan.
    pub(crate) fn task_sizes(&self) -> Option<Vec<u64>> {
        self.planned
            .get()
            .map(|planned| planned.tasks.iter().map(FileScanTask::length).collect())
    }

    pub(crate) fn last_position(&self, range: &Range<usize>) -> Option<SnapshotPosition> {
        let planned = self.planned.get()?;
        planned.tasks[range.clone()].last().map(task_position)
    }

    pub(crate) fn set_group(&self, range: Range<usize>) {
        *self.group.lock().unwrap() = range;
    }

    async fn plan(
        &self,
        columns: Vec<String>,
        filters: &[Expr],
    ) -> Result<PlannedTasks, iceberg::Error> {
        let mut builder = self
            .table
            .scan()
            .select(&columns)
            .snapshot_id(self.snapshot_id);
        if let Some(predicate) = convert_filters_to_predicate(filters) {
            builder = builder.with_filter(predicate);
        }
        let mut tasks: Vec<FileScanTask> =
            builder.build()?.plan_files().await?.try_collect().await?;
        tasks.sort_by_cached_key(task_position);
        if let Some(after) = &self.after {
            let same_split = tasks.iter().any(|task| task_position(task) == *after);
            let read = tasks.partition_point(|task| {
                was_read(
                    task.data_file_path(),
                    task.start(),
                    task.length(),
                    after,
                    same_split,
                )
            });
            tasks.drain(..read);
        }
        Ok(PlannedTasks { columns, tasks })
    }
}

/// DataFusion table over the selected group of [SnapshotGroups].
#[derive(Debug)]
pub(crate) struct SnapshotGroupsProvider(pub(crate) Arc<SnapshotGroups>);

#[async_trait]
impl TableProvider for SnapshotGroupsProvider {
    fn schema(&self) -> ArrowSchemaRef {
        self.0.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let groups = &self.0;
        let schema = match projection {
            None => groups.schema.clone(),
            Some(projection) => Arc::new(groups.schema.project(projection)?),
        };
        let columns: Vec<String> = schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        let planned = groups
            .planned
            .get_or_try_init(|| groups.plan(columns.clone(), filters))
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        if planned.columns != columns {
            return Err(DataFusionError::Internal(format!(
                "Iceberg snapshot group scan reads columns {columns:?}, but the planned tasks read columns {:?}",
                planned.columns
            )));
        }

        let range = groups.group.lock().unwrap().clone();
        // Round-robin over target partitions, as `LazyFileScanTaskProvider::into_eager` does.
        let n_partitions = state.config().target_partitions().max(1);
        let mut partitions = vec![Vec::new(); n_partitions];
        for (index, task) in planned.tasks[range].iter().enumerate() {
            partitions[index % n_partitions].push(task.clone());
        }
        let mut builder = IcebergDataSource::builder(
            state.config(),
            schema,
            groups.table.file_io().clone(),
            groups.table.reader_builder(),
            Arc::new(EagerFileScanTaskProvider::try_new(partitions)?),
        );
        // A retry gets a new reader: a failed or cancelled equality delete load
        // stays in the old reader's cache, and a read that waits for it hangs.
        if let Some(reader) = groups.reader.lock().unwrap().take() {
            builder = builder.with_reader(reader);
        }
        let source = builder.build()?;
        *groups.scan_reader.lock().unwrap() = Some(source.reader().clone());
        Ok(DataSourceExec::from_data_source(source))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::{chunk_ranges, was_read, SnapshotPosition};

    #[test]
    fn a_file_split_differently_is_read_again() {
        let after = SnapshotPosition {
            path: "b".to_string(),
            start: 100,
        };
        // The same split: the tasks up to `after` were read.
        assert!(was_read("a", 500, 10, &after, true));
        assert!(was_read("b", 100, 50, &after, true));
        assert!(!was_read("b", 150, 50, &after, true));
        // A new split of `b`: a task that overlaps the old one is read again.
        assert!(was_read("b", 0, 80, &after, false));
        assert!(!was_read("b", 80, 80, &after, false));
        assert!(!was_read("c", 0, 10, &after, false));
    }

    #[test]
    fn chunk_ranges_split_by_bytes_and_tasks() {
        assert!(chunk_ranges(&[], 10, 1).is_empty());
        assert_eq!(chunk_ranges(&[4, 4, 4, 4], 8, 1), vec![0..2, 2..4]);
        assert_eq!(chunk_ranges(&[4, 4, 4], 8, 1), vec![0..2, 2..3]);
        assert_eq!(chunk_ranges(&[10, 10, 10, 10], 1, 2), vec![0..2, 2..4]);
        let ranges = chunk_ranges(&[1; 2500], 1, 1);
        assert_eq!(ranges.len(), 834);
        assert!(ranges
            .iter()
            .all(|range| range.len() >= 3 || range.end == 2500));
    }
}
