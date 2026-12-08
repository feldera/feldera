use std::ops::Range;

use crate::{
    Circuit, DBData, DBWeight, Stream,
    circuit::metadata::MetaItem,
    dynamic::{DowncastTrait, DynData, Erase, WithFactory},
    operator::TraceBound,
    trace::{BatchReaderFactories, Filter},
    typed_batch::{Batch, DynBatch, DynBatchReader, Spine, TypedBatch, TypedBox},
};
use dyn_clone::clone_box;
use size_of::SizeOf;

use super::dynamic::trace::TimedSpine;

impl<C, K, V, R, B> Stream<C, TypedBatch<K, V, R, B>>
where
    C: Circuit,
    B: DynBatch<Time = ()>,
    K: DBData + Erase<B::Key>,
    V: DBData + Erase<B::Val>,
    R: DBWeight + Erase<B::R>,
{
    /// Record batches in `self` in a trace.
    ///
    /// This operator labels each untimed batch in the stream with the current
    /// timestamp and adds it to a trace.
    ///
    /// It updates the output trace once per transaction, on `flush`.
    #[track_caller]
    pub fn accumulate_trace(&self) -> Stream<C, TypedBatch<K, V, R, TimedSpine<B, C>>> {
        let trace_factories = BatchReaderFactories::new::<K, V, R>();
        let batch_factories = BatchReaderFactories::new::<K, V, R>();
        self.inner()
            .dyn_accumulate_trace(&trace_factories, &batch_factories)
            .typed()
    }

    /// Record batches in `self` in a trace with bounds `lower_key_bound` and
    /// `lower_val_bound`.
    ///
    /// ```text
    ///            ┌──────────┐    ┌────────────────────────┐ trace
    /// self ─────►│accumulate├───►│ AccumulateTraceAppend  │───────────────┬────► output
    ///            └──────────┘    └────────────────────────┘               │
    ///                              ▲                                      │
    ///                              │                                      │
    ///                              │              ┌─────────────────┐     │ z1feedback
    ///                              └──────────────┤AccumulateZ1Trace├◄────┘
    ///                               delayed_trace └─────────────────┘
    /// ```
    #[track_caller]
    pub fn accumulate_trace_with_bound<T>(
        &self,
        lower_key_bound: TraceBound<B::Key>,
        lower_val_bound: TraceBound<B::Val>,
    ) -> Stream<C, TypedBatch<K, V, R, TimedSpine<B, C>>> {
        let trace_factories = BatchReaderFactories::new::<K, V, R>();
        let batch_factories = BatchReaderFactories::new::<K, V, R>();

        self.inner()
            .dyn_accumulate_trace_with_bound(
                &trace_factories,
                &batch_factories,
                lower_key_bound,
                lower_val_bound,
            )
            .typed()
    }
}

impl<C, B> Stream<C, B>
where
    C: Circuit,
    B: Batch<Time = ()>,
{
    /// Applies a retainment policy to keys in the integral of `self`.
    ///
    /// ## Background
    ///
    /// Relations that store time series data typically have the property that
    /// any new updates can only affect records with recent timestamps.
    /// Depending on how the relation is used in queries this might mean
    /// that, while records with older timestamps still exist in the
    /// relation, they cannot affect any future incremental computation and
    /// therefore don't need to be stored.
    ///
    /// ## Design
    ///
    /// We support two mechanism to specify and eventually discard such unused
    /// records.
    ///
    /// The first mechanism, exposed via the
    /// [`accumulate_integrate_trace_with_bound`](`Self::accumulate_integrate_trace_with_bound`)
    /// method, is only applicable when keys and/or values in the collection
    /// are ordered by time.  It allows _each_ consumer of the trace to specify
    /// a lower bound on the keys and values it is interested in.  The
    /// effective bound is the minimum of all bounds specified by individual
    /// consumers.
    ///
    /// The second mechanism, implemented by this method and the
    /// [`accumulate_integrate_trace_retain_values`](`Self::accumulate_integrate_trace_retain_values`)
    /// method, is more general and allows the caller to specify an
    /// arbitrary condition on keys and values in the trace respectively.
    /// Keys or values that don't satisfy the condition are eventually
    /// reclaimed by the trace.  This mechanism is applicable to collections
    /// that are not ordered by time.  Hence it doesn't require rearranging
    /// the data in time order.  Furthermore, it is applicable to collections
    /// that contain multiple timestamp column.  Such multidimensional
    /// timestamps only form a partial order.
    ///
    /// Unlike the first mechanism, this mechanism only allows one global
    /// condition to be applied to the stream.  This bound affects _all_
    /// operators that use the trace of the stream, i.e., call
    /// `integrate_trace` (or `trace` in the root scope) on it. This includes
    /// for instance `join`, `aggregate`, and `distinct`.  All such operators
    /// will reference the same instance of a trace.  Therefore bounds
    /// specified by this API must be based on a global analysis of the
    /// entire program.
    ///
    /// The two mechanisms described above interact in different ways for keys
    /// and values. For keys, the lower bound and the retainment condition
    /// are independent and can be active at the same time.  Internally,
    /// they are enforced using different techniques. Lower bounds are
    /// enforced at essentially zero cost.  The retention condition is more
    /// expensive, but more general.
    ///
    /// For values, only one of the two mechanisms can be enabled for any given
    /// stream.  Whenever a retainment condition is specified it supersedes
    /// any lower bounds constraints.
    ///
    /// ## Arguments
    ///
    /// * `bounds_stream` - This stream carries scalar values (i.e., single
    ///   records, not Z-sets).  The key retainment condition is defined
    ///   relative to the last value received from this stream. Typically, this
    ///   value represents the lowest upper bound of all partially ordered
    ///   timestamps in `self` or some other stream, computed with the help of
    ///   the [`waterline`](`Stream::waterline`) operator and adjusted by some
    ///   constant offsets, dictated, e.g., by window sizes used in the queries
    ///   and the maximal out-of-ordedness of data in the input streams.
    ///
    /// * `retain_key_func` - given the value received from the `bounds_stream`
    ///   at the last clock cycle and a key, returns `true` if the key should be
    ///   retained in the trace and `false` if it should be discarded.
    ///
    /// ## Correctness
    ///
    /// * As discussed above, the retainment policy set using this method
    ///   applies to all consumers of the trace.  An incorrect policy may
    ///   reclaim keys that are still needed by some of the operators, leading
    ///   to incorrect results.  Computing a correct retainment policy can be a
    ///   subtle and error prone task, which is probably best left to automatic
    ///   tools like compilers.
    ///
    /// * The retainment policy set using this method only applies to `self`,
    ///   but not any stream derived from it.  In particular, if `self` is
    ///   re-sharded using the `shard` operator, then it may be necessary to
    ///   call `integrate_trace_retain_keys` on the resulting stream. In
    ///   general, computing a correct retainment policy requires keep track of
    ///   * Streams that are sharded by construction and hence the `shard`
    ///     operator is a no-op for such streams.  For instance, the
    ///     `add_input_map` and `aggregate` operators produce sharded streams.
    ///   * Operators that `shard` their input streams, e.g., `join`.
    ///
    /// * This method should be invoked at most once for a stream.
    ///
    /// * `retain_key_func` must be monotone in its first argument: for any
    ///   timestamp `ts1` and key `k` such that `retain_key_func(ts1, k) =
    ///   false`, and for any `ts2 >= ts1` it must hold that
    ///   `retain_key_func(ts2, k) = false`, i.e., once a key is rejected, it
    ///   will remain rejected as the bound increases.
    #[track_caller]
    pub fn accumulate_integrate_trace_retain_keys<TS, RK>(
        &self,
        bounds_stream: &Stream<C, TypedBox<TS, DynData>>,
        retain_key_func: RK,
    ) where
        TS: DBData + Erase<DynData>,
        RK: Fn(&B::Key, &TS) -> bool + Clone + Send + Sync + 'static,
    {
        self.inner().dyn_accumulate_integrate_trace_retain_keys(
            &bounds_stream.inner_data(),
            Box::new(move |ts| {
                let metadata = MetaItem::String(format!("{ts:?}"));
                let ts = clone_box(ts);
                let retain_key_func = retain_key_func.clone();
                Filter::new(Box::new(move |k: &B::DynK| {
                    retain_key_func(unsafe { k.downcast::<B::Key>() }, unsafe {
                        ts.as_ref().downcast::<TS>()
                    })
                }))
                .with_metadata(metadata)
            }),
        );
    }

    /// Similar to
    /// [`accumulate_integrate_trace_retain_keys`](`Self::accumulate_integrate_trace_retain_keys`),
    /// but applies a retainment policy to values in the trace.
    #[track_caller]
    pub fn accumulate_integrate_trace_retain_values<TS, RV>(
        &self,
        bounds_stream: &Stream<C, TypedBox<TS, DynData>>,
        retain_value_func: RV,
    ) where
        TS: DBData + Erase<DynData>,
        RV: Fn(&B::Val, &TS) -> bool + Clone + Send + Sync + 'static,
    {
        self.inner().dyn_accumulate_integrate_trace_retain_values(
            &bounds_stream.inner_data(),
            Box::new(move |ts: &DynData| {
                let metadata = MetaItem::String(format!("{ts:?}"));
                let ts = clone_box(ts);
                let retain_val_func = retain_value_func.clone();
                Filter::new(Box::new(move |v: &B::DynV| {
                    retain_val_func(unsafe { v.downcast::<B::Val>() }, unsafe {
                        ts.as_ref().downcast::<TS>()
                    })
                }))
                .with_metadata(metadata)
            }),
        );
    }

    /// Applies a retainment policy that keeps all values above the threshold
    /// in `bounds_stream` and up to `n` latest values before the threshold.
    ///
    /// Notifies the garbage collector that it should preserve all values that
    /// satisfy the predicate and the last `n` values before the first value that
    /// satisfies the predicate for each key. If no value associated with a key
    /// satisfies the predicate, the last `n` values are preserved.
    ///
    /// Used to garbage collect streams that need to preserve a fixed number of
    /// values below a waterline, regardless of how far in the past they are.
    /// Examples include the right-hand side of an asof join and inputs to top-k
    /// operators.
    ///
    /// IMPORTANT: this method assumes that for each key in `self`, values are
    /// sorted in such a way that once the `retain_value_func` predicate is
    /// satisfied for a value, it is also satisfied for all subsequent values.
    ///
    /// # Arguments
    ///
    /// * `bounds_stream` - This stream carries scalar values (i.e., single
    ///   records, not Z-sets).  The key retainment condition is defined
    ///   relative to the last value received from this stream. Typically, this
    ///   value represents the lowest upper bound of all partially ordered
    ///   timestamps in `self` or some other stream, computed with the help of
    ///   the [`waterline`](`Stream::waterline`) operator and adjusted by some
    ///   constant offsets, dictated, e.g., by window sizes used in the queries
    ///   and the maximal out-of-ordedness of data in the input streams.
    ///
    /// * `retain_value_func` - given the value received from the `bounds_stream`
    ///   at the last clock cycle and a value, returns `true` if the value should be
    ///   retained in the trace and `false` if it should be discarded.
    ///
    /// * `n` - the number of values to preserve.
    #[track_caller]
    pub fn accumulate_integrate_trace_retain_values_last_n<TS, RV>(
        &self,
        bounds_stream: &Stream<C, TypedBox<TS, DynData>>,
        retain_value_func: RV,
        n: usize,
    ) where
        TS: DBData + Erase<DynData>,
        RV: Fn(&B::Val, &TS) -> bool + Clone + Send + Sync + 'static,
    {
        self.inner()
            .dyn_accumulate_integrate_trace_retain_values_last_n(
                &bounds_stream.inner_data(),
                Box::new(move |ts: &DynData| {
                    let metadata = MetaItem::String(format!("{ts:?}"));
                    let ts = clone_box(ts);
                    let retain_val_func = retain_value_func.clone();
                    Filter::new(Box::new(move |v: &B::DynV| {
                        retain_val_func(unsafe { v.downcast::<B::Val>() }, unsafe {
                            ts.as_ref().downcast::<TS>()
                        })
                    }))
                    .with_metadata(metadata)
                }),
                n,
            );
    }

    /// Applies a retainment policy that keeps all values above the threshold
    /// in `bounds_stream` and up to `n` largest values below the threshold.
    ///
    /// This is similar to `accumulate_integrate_trace_retain_values_last_n`, but
    /// it does not assume that values in the group are sorted according to a timestamp.
    ///
    /// Can be used to GC the MAX aggregate or top-k group transformers.
    ///
    /// # Arguments
    ///
    /// * `bounds_stream` - This stream carries scalar values (i.e., single
    ///   records, not Z-sets).  The key retainment condition is defined
    ///   relative to the last value received from this stream. Typically, this
    ///   value represents the lowest upper bound of all partially ordered
    ///   timestamps in `self` or some other stream, computed with the help of
    ///   the [`waterline`](`Stream::waterline`) operator and adjusted by some
    ///   constant offsets, dictated, e.g., by window sizes used in the queries
    ///   and the maximal out-of-ordedness of data in the input streams.
    ///
    /// * `retain_value_func` - given the value received from the `bounds_stream`
    ///   at the last clock cycle and a value, returns `true` if the value should be
    ///   retained in the trace and `false` if it should be discarded.
    ///
    /// * `n` - the number of values to preserve.
    #[track_caller]
    pub fn accumulate_integrate_trace_retain_values_top_n<TS, RV>(
        &self,
        bounds_stream: &Stream<C, TypedBox<TS, DynData>>,
        retain_value_func: RV,
        n: usize,
    ) where
        TS: DBData + Erase<DynData>,
        RV: Fn(&B::Val, &TS) -> bool + Clone + Send + Sync + 'static,
    {
        self.inner()
            .dyn_accumulate_integrate_trace_retain_values_top_n(
                WithFactory::<B::Val>::FACTORY,
                &bounds_stream.inner_data(),
                Box::new(move |ts: &DynData| {
                    let metadata = MetaItem::String(format!("{ts:?}"));
                    let ts = clone_box(ts);
                    let retain_val_func = retain_value_func.clone();
                    Filter::new(Box::new(move |v: &B::DynV| {
                        retain_val_func(unsafe { v.downcast::<B::Val>() }, unsafe {
                            ts.as_ref().downcast::<TS>()
                        })
                    }))
                    .with_metadata(metadata)
                }),
                n,
            );
    }

    /// Similar to `accumulate_integrate_trace_retain_values_top_n`, but keeps the bottom `n` values.
    #[track_caller]
    pub fn accumulate_integrate_trace_retain_values_bottom_n<TS, RV>(
        &self,
        bounds_stream: &Stream<C, TypedBox<TS, DynData>>,
        retain_value_func: RV,
        n: usize,
    ) where
        TS: DBData + Erase<DynData>,
        RV: Fn(&B::Val, &TS) -> bool + Clone + Send + Sync + 'static,
    {
        self.inner()
            .dyn_accumulate_integrate_trace_retain_values_bottom_n(
                WithFactory::<B::Val>::FACTORY,
                &bounds_stream.inner_data(),
                Box::new(move |ts: &DynData| {
                    let metadata = MetaItem::String(format!("{ts:?}"));
                    let ts = clone_box(ts);
                    let retain_val_func = retain_value_func.clone();
                    Filter::new(Box::new(move |v: &B::DynV| {
                        retain_val_func(unsafe { v.downcast::<B::Val>() }, unsafe {
                            ts.as_ref().downcast::<TS>()
                        })
                    }))
                    .with_metadata(metadata)
                }),
                n,
            );
    }
    /// Constructs and returns a untimed trace of this stream.
    ///
    /// The trace is unbounded, meaning that data will not be discarded because
    /// it has a low key or value.  Filter functions set with
    /// [`accumulate_integrate_trace_retain_keys`](Self::accumulate_integrate_trace_retain_keys) or
    /// [`accumulate_integrate_trace_retain_values`](Self::accumulate_integrate_trace_retain_values)
    /// can still discard data.
    ///
    /// The result batch is stored durably for fault tolerance.
    #[track_caller]
    pub fn accumulate_integrate_trace(&self) -> Stream<C, Spine<B>> {
        let factories = BatchReaderFactories::new::<B::Key, B::Val, B::R>();

        self.inner()
            .dyn_accumulate_integrate_trace(&factories)
            .typed()
    }

    /// Shard and integrate a stream.
    ///
    /// Uses streaming exchange to efficiently accumulate changes to the stream within a transaction.
    /// Updates the output integral on transaction commit.
    #[track_caller]
    pub fn shard_accumulate_integrate_trace(&self) -> Stream<C, Spine<B>> {
        let factories = BatchReaderFactories::new::<B::Key, B::Val, B::R>();

        self.inner()
            .dyn_shard_accumulate_integrate_trace(&factories)
            .typed()
    }

    /// Like `shard_accumulate_integrate_trace`, but assigns a "legacy" persistent id to the integral, i.e.,
    /// the same id generated by .shard().accumulate().
    ///
    /// Legacy id: `<pid>.shard.accintegral`
    /// New id: `<pid>.shard_accintegral`
    ///
    /// The legacy id applies only if this call makes the integral.  In the
    /// root circuit, this function, `shard_accumulate_integrate_trace` and
    /// `dyn_shard_accumulate_trace` (which joins, aggregates and `distinct`
    /// use) share one integral per stream.  If one of the other two made the
    /// integral first, this returns that integral, with the new id.  This is
    /// intentional: the stream then has one integral, not two.
    #[track_caller]
    pub fn shard_accumulate_integrate_trace_legacy(&self) -> Stream<C, Spine<B>> {
        let factories = BatchReaderFactories::new::<B::Key, B::Val, B::R>();

        self.inner()
            .dyn_shard_accumulate_integrate_trace_legacy(&factories)
            .typed()
    }

    /// Shard the stream across a range of workers.
    ///
    /// Uses streaming exchange to efficiently accumulate changes to the stream within a transaction.
    /// Updates the output integral on transaction commit.
    #[track_caller]
    pub fn shard_workers_accumulate_integrate_trace(
        &self,
        workers: Range<usize>,
    ) -> Stream<C, Spine<B>> {
        let factories = BatchReaderFactories::new::<B::Key, B::Val, B::R>();

        self.inner()
            .dyn_shard_workers_accumulate_integrate_trace(&factories, workers)
            .typed()
    }

    /// Constructs and returns a untimed trace of this stream.
    ///
    /// Data in the trace with a key less than `lower_key_bound` or value less
    /// than `lower_val_bound` can be discarded, although these bounds can be
    /// lowered later (discarding less data).  Filter functions set with
    /// [`accumulate_integrate_trace_retain_keys`](Self::accumulate_integrate_trace_retain_keys) or
    /// [`accumulate_integrate_trace_retain_values`](Self::accumulate_integrate_trace_retain_values)
    /// can still discard data.
    ///
    /// The result batch is stored durably for fault tolerance.
    ///
    /// Updates the output trace once per transaction, on `flush`.
    pub fn accumulate_integrate_trace_with_bound(
        &self,
        lower_key_bound: TraceBound<<B::Inner as DynBatchReader>::Key>,
        lower_val_bound: TraceBound<<B::Inner as DynBatchReader>::Val>,
    ) -> Stream<C, Spine<B>>
    where
        Spine<B>: SizeOf,
    {
        let factories = BatchReaderFactories::new::<B::Key, B::Val, B::R>();

        self.inner()
            .dyn_accumulate_integrate_trace_with_bound(&factories, lower_key_bound, lower_val_bound)
            .typed()
    }
}
