use crate::{
    Circuit, Runtime, Stream,
    circuit::{
        GlobalNodeId, OwnershipPreference, Scope,
        circuit_builder::StreamId,
        metadata::OperatorLocation,
        operator_traits::{Operator, SinkOperator, SourceOperator},
        runtime::{WorkerLocation, WorkerLocations},
    },
    circuit_cache_key,
    operator::communication::{ExchangeActivity, Mailbox, new_exchange_operators},
    trace::{Batch, deserialize_indexed_wset, merge_batches, serialize_indexed_wset},
};
use arc_swap::ArcSwap;
use crossbeam::atomic::AtomicConsume;
use crossbeam_utils::CachePadded;
use std::{
    borrow::Cow,
    marker::PhantomData,
    mem::MaybeUninit,
    panic::Location,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

type NotifyCallback = dyn Fn() + Send + Sync + 'static;

circuit_cache_key!(GatherId<C, D>((StreamId, usize) => Stream<C, D>));
circuit_cache_key!(local GatherDataId<T>(usize => Arc<GatherData<(T, bool)>>));
circuit_cache_key!(MultihostGatherId<C, D>((GlobalNodeId, usize) => Stream<C, D>));

/// Returns the persistent id of the multihost gather to `receiver_worker` of
/// the stream with persistent id `name`.  A gather to worker 0 keeps the plain
/// `.gather` suffix, for compatibility with existing checkpoints.
fn multihost_gather_persistent_id(name: &str, receiver_worker: usize) -> String {
    if receiver_worker == 0 {
        format!("{name}.gather")
    } else {
        format!("{name}.gather-{receiver_worker}")
    }
}

impl<C, B> Stream<C, B>
where
    C: Circuit,
    B: Send + 'static,
{
    /// See [`Stream::gather`].
    #[track_caller]
    pub fn dyn_gather(&self, factories: &B::Factories, receiver_worker: usize) -> Stream<C, B>
    where
        // FIXME: Remove `Time = ()` restriction currently imposed by `.consolidate()`
        B: Batch<Time = ()> + Send,
    {
        let workers = Runtime::num_workers();
        assert!(receiver_worker < workers);
        if workers == 1 {
            return self.clone();
        }

        let runtime = Runtime::runtime().unwrap();
        if runtime.layout().is_solo() {
            self.dyn_gather_single_host(workers, runtime, factories, receiver_worker)
        } else {
            self.dyn_gather_multihost(factories, receiver_worker)
        }
    }

    #[track_caller]
    fn dyn_gather_single_host(
        &self,
        workers: usize,
        runtime: Runtime,
        factories: &B::Factories,
        receiver_worker: usize,
    ) -> Stream<C, B>
    where
        B: Batch<Time = ()> + Send,
    {
        let location = Location::caller();
        self.circuit()
            .cache_get_or_insert_with(
                GatherId::new((self.stream_id(), receiver_worker)),
                move || {
                    let current_worker = Runtime::worker_index();
                    let gather_id = runtime.sequence_next();

                    let gather = runtime
                        .local_store()
                        .entry(GatherDataId::new(gather_id))
                        .or_insert_with(|| Arc::new(GatherData::new(workers, location)))
                        .value()
                        .clone();

                    // Safety: The current worker is unique
                    let producer = unsafe { GatherProducer::new(gather.clone(), current_worker) };

                    if current_worker == receiver_worker {
                        self.circuit().add_exchange(
                            producer,
                            GatherConsumer::new(gather, factories),
                            self,
                        )
                    } else {
                        self.circuit().add_exchange(
                            producer,
                            EmptyGatherConsumer::new(location, factories),
                            self,
                        )
                    }
                    .set_persistent_id(
                        self.get_persistent_id()
                            .map(|name| format!("{name}.gather-{receiver_worker}"))
                            .as_deref(),
                    )
                },
            )
            .clone()
    }

    #[track_caller]
    fn dyn_gather_multihost(&self, factories: &B::Factories, receiver_worker: usize) -> Stream<C, B>
    where
        B: Batch<Time = ()> + Send,
    {
        let location = Location::caller();
        self.circuit()
            .cache_get_or_insert_with(
                MultihostGatherId::new((self.origin_node_id().clone(), receiver_worker)),
                move || {
                    let factories_clone = factories.clone();
                    let factories_clone2 = factories.clone();
                    let factories_clone3 = factories.clone();

                    let output = self.circuit().region("gather", || {
                        let (sender, receiver) = new_exchange_operators(
                            Some(location),
                            || Vec::new(),
                            move |batch: B, batches: &mut Vec<Mailbox<B>>| {
                                let empty = B::dyn_empty(&factories_clone3);
                                let mut serializer_inner = None;
                                for location in WorkerLocations::new() {
                                    match location {
                                        WorkerLocation::Local => {
                                            batches.push(Mailbox::Plain(empty.clone()))
                                        }
                                        WorkerLocation::Remote => {
                                            batches.push(Mailbox::Tx(serialize_indexed_wset(
                                                &empty,
                                                serializer_inner.get_or_insert_default(),
                                            )))
                                        }
                                    }
                                }
                                if Runtime::runtime()
                                    .unwrap()
                                    .layout()
                                    .local_workers()
                                    .contains(&receiver_worker)
                                {
                                    batches[receiver_worker] = Mailbox::Plain(batch);
                                } else {
                                    batches[receiver_worker] = Mailbox::Tx(serialize_indexed_wset(
                                        &batch,
                                        serializer_inner.get_or_insert_default(),
                                    ));
                                }
                            },
                            move |data| deserialize_indexed_wset(&factories_clone, &data),
                            |batches: &mut Vec<B>, batch: B| batches.push(batch),
                            ExchangeActivity::AllSteps,
                        )
                        .unwrap();

                        self.circuit()
                            .add_exchange(sender, receiver, self)
                            .apply_owned_named("gather shards", move |batches| {
                                merge_batches(&factories_clone2, batches, &None, &None)
                            })
                    });
                    output.set_persistent_id(
                        self.get_persistent_id()
                            .map(|name| multihost_gather_persistent_id(&name, receiver_worker))
                            .as_deref(),
                    )
                },
            )
            .clone()
    }
}

struct GatherData<T> {
    is_valid: Box<[CachePadded<AtomicBool>]>,
    values: Box<[CachePadded<MaybeUninit<T>>]>,
    notify: ArcSwap<Box<NotifyCallback>>,
    location: &'static Location<'static>,
}

impl<T> GatherData<T> {
    fn new(length: usize, location: &'static Location<'static>) -> Self {
        fn noop_notify() {
            if cfg!(debug_assertions) {
                panic!("a notification callback was never set on a gather node");
            }
        }

        let is_valid = (0..length)
            .map(|_| CachePadded::new(AtomicBool::new(false)))
            .collect();

        let mut values = Vec::with_capacity(length);
        // Safety: `CachePadded<MaybeUninit<T>>` is valid to initialize as uninit
        #[allow(clippy::uninit_vec)]
        unsafe {
            values.set_len(length);
        }

        Self {
            is_valid,
            values: values.into_boxed_slice(),
            notify: ArcSwap::new(Arc::new(Box::new(noop_notify))),
            location,
        }
    }

    /// Return the total number of workers
    const fn workers(&self) -> usize {
        self.is_valid.len()
    }

    // Sets the notify callback for this gather operator
    fn set_notify(&self, notify: Box<NotifyCallback>) {
        self.notify.store(Arc::new(notify));
    }

    /// Returns `true` if all channels are filled
    ///
    /// # Safety
    ///
    /// The calling thread must be the gathering thread
    unsafe fn all_channels_ready(&self) -> bool {
        self.is_valid.iter().all(|is_valid| is_valid.load_consume())
    }

    /// Pushes a value to a channel
    ///
    /// # Safety
    ///
    /// `worker` must be a valid and unique channel index
    unsafe fn push(&self, worker: usize, value: T) {
        if cfg!(debug_assertions) {
            assert!(worker < self.values.len());

            // There shouldn't be any value stored within the channel when we're pushing
            let currently_filled = self.is_valid[worker].load_consume();
            assert!(!currently_filled);
        }

        unsafe {
            // Write the value to the slot
            (*(self.values.as_ptr().add(worker) as *mut CachePadded<MaybeUninit<T>>)).write(value);

            // Mark the slot as valid
            self.is_valid
                .get_unchecked(worker)
                .store(true, Ordering::Release);
        }

        // Notify any subscriber
        (self.notify.load())();
    }

    /// Pops a value from a channel
    ///
    /// # Safety
    ///
    /// - `worker` must be valid channel index
    /// - This must only be called from the gather thread
    /// - `worker`'s channel must be initialized
    unsafe fn pop(&self, worker: usize) -> T {
        debug_assert!(worker < self.values.len());

        unsafe {
            let slot_is_valid = self.is_valid.get_unchecked(worker);

            // Load the value currently stored in the channel (and synchronize against
            // previous writes)
            let is_valid = slot_is_valid.load_consume();
            debug_assert!(is_valid);

            // Read the value from the channel
            let value = self.values.get_unchecked(worker).assume_init_read();

            // Set the slot to be invalid
            slot_is_valid.store(false, Ordering::Relaxed);

            value
        }
    }
}

impl<T> Drop for GatherData<T> {
    fn drop(&mut self) {
        if cfg!(debug_assertions) && !std::thread::panicking() {
            assert!(
                !self.is_valid.iter().any(|is_valid| is_valid.load_consume()),
                "dropped a GatherData with values stored in its channel",
            );
        }

        assert!(self.is_valid.len() == self.values.len());
        for idx in 0..self.is_valid.len() {
            if self.is_valid[idx].load_consume() {
                // Safety: The value is initialized
                unsafe { self.values[idx].assume_init_drop() };
            }
        }
    }
}

unsafe impl<T: Send> Send for GatherData<T> {}
unsafe impl<T: Send> Sync for GatherData<T> {}

struct GatherProducer<T> {
    gather: Arc<GatherData<(T, bool)>>,
    worker: usize,

    // Used to notify the consumer that the current worker has been flushed.
    flushed: bool,
}

impl<T> GatherProducer<T> {
    /// Create a new `GatherProducer`
    ///
    /// # Safety
    ///
    /// `worker` must be inbounds and unique within `gather`'s channels
    const unsafe fn new(gather: Arc<GatherData<(T, bool)>>, worker: usize) -> Self {
        Self {
            gather,
            worker,
            flushed: false,
        }
    }
}

impl<T> Operator for GatherProducer<T>
where
    T: 'static,
{
    fn name(&self) -> Cow<'static, str> {
        Cow::Borrowed("GatherProducer")
    }

    fn location(&self) -> OperatorLocation {
        Some(self.gather.location)
    }

    fn fixedpoint(&self, _scope: Scope) -> bool {
        true
    }

    fn flush(&mut self) {
        self.flushed = true;
    }
}

impl<T> SinkOperator<T> for GatherProducer<T>
where
    T: Clone + Send + 'static,
{
    async fn eval(&mut self, input: &T) {
        // Safety: `worker` is guaranteed to be a valid & unique worker index
        unsafe { self.gather.push(self.worker, (input.clone(), self.flushed)) };
        self.flushed = false;
    }

    async fn eval_owned(&mut self, input: T) {
        // Safety: `worker` is guaranteed to be a valid & unique worker index
        unsafe { self.gather.push(self.worker, (input, self.flushed)) };
        self.flushed = false;
    }

    fn input_preference(&self) -> OwnershipPreference {
        OwnershipPreference::PREFER_OWNED
    }
}

struct GatherConsumer<T: Batch> {
    factories: T::Factories,
    gather: Arc<GatherData<(T, bool)>>,

    /// The number of workers that have flushed their outputs during the current clock cycle.
    flush_count: usize,

    /// Set after flush_count has reached the number of workers and `flush` was called.
    flush_complete: bool,
}

impl<T: Batch> GatherConsumer<T> {
    fn new(gather: Arc<GatherData<(T, bool)>>, factories: &T::Factories) -> Self {
        Self {
            gather,
            factories: factories.clone(),
            flush_count: 0,
            flush_complete: false,
        }
    }
}

impl<T: Batch + 'static> Operator for GatherConsumer<T> {
    fn name(&self) -> Cow<'static, str> {
        Cow::Borrowed("GatherConsumer")
    }

    fn location(&self) -> OperatorLocation {
        Some(self.gather.location)
    }

    fn is_async(&self) -> bool {
        true
    }

    fn register_ready_callback<F>(&mut self, callback: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.gather.set_notify(Box::new(callback));
    }

    fn ready(&self) -> bool {
        // Safety: This is the gather thread
        unsafe { self.gather.all_channels_ready() }
    }

    fn fixedpoint(&self, _scope: Scope) -> bool {
        true
    }

    fn flush(&mut self) {
        self.flush_complete = false;
    }

    fn is_flush_complete(&self) -> bool {
        self.flush_complete
    }
}

impl<T> SourceOperator<T> for GatherConsumer<T>
where
    T: Batch<Time = ()> + 'static,
{
    async fn eval(&mut self) -> T {
        // Safety: This is the gather thread
        debug_assert!(unsafe { self.gather.all_channels_ready() });

        let result = merge_batches(
            &self.factories,
            (0..self.gather.workers()).map(|worker| {
                let (batch, flushed) = unsafe { self.gather.pop(worker) };
                if flushed {
                    self.flush_count += 1;
                }
                batch
            }),
            &None,
            &None,
        );

        if self.flush_count == Runtime::num_workers() {
            self.flush_count = 0;
            self.flush_complete = true;
        }

        result
    }
}

/// The consumer half of the gather operator that's given to all
/// the workers who aren't the target of the gather, simply yields
/// an empty trace on each clock cycle
struct EmptyGatherConsumer<T: Batch> {
    factories: T::Factories,
    location: &'static Location<'static>,
    __type: PhantomData<T>,
}

impl<T: Batch> EmptyGatherConsumer<T> {
    fn new(location: &'static Location<'static>, factories: &T::Factories) -> Self {
        Self {
            factories: factories.clone(),
            location,
            __type: PhantomData,
        }
    }
}

impl<T: Batch + 'static> Operator for EmptyGatherConsumer<T> {
    fn name(&self) -> Cow<'static, str> {
        Cow::Borrowed("EmptyGatherConsumer")
    }

    fn location(&self) -> OperatorLocation {
        Some(self.location)
    }

    fn fixedpoint(&self, _scope: Scope) -> bool {
        true
    }
}

impl<T> SourceOperator<T> for EmptyGatherConsumer<T>
where
    T: Batch<Time = ()> + 'static,
{
    async fn eval(&mut self) -> T {
        T::dyn_empty(&self.factories)
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use crate::{
        Circuit, RootCircuit, operator::Generator, typed_batch::OrdZSet,
        utils::test::multihost::run_on_hosts,
    };

    /// Checks that one stream gathered to two workers on multihost builds
    /// without a duplicate persistent id.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn multihost_gather_to_two_workers() {
        run_on_hosts(4, 2, || {
            let (circuit, (first, other)) = RootCircuit::build(|circuit| {
                let stream =
                    circuit.add_source(Generator::new(|| OrdZSet::<u64>::from_keys((), vec![])));
                stream.set_persistent_id(Some("stream"));
                Ok((
                    stream.gather(0).get_persistent_id(),
                    stream.gather(2).get_persistent_id(),
                ))
            })
            .unwrap();
            assert_eq!(first.as_deref(), Some("stream.gather"));
            assert_eq!(other.as_deref(), Some("stream.gather-2"));
            circuit.transaction().unwrap();
        });
    }
}
