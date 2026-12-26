//! A job queue that dispatches work to a pool of tokio tasks while preserving
//! output ordering.
//!
//! Connectors use this to parse record batches in parallel: several worker
//! tasks parse concurrently, but their results are consumed in the order the
//! jobs were enqueued, so records reach the circuit in their original order.
//!
//! The jobs run on [`PARSER_POOL`], not on the Tokio runtime, so a long job
//! does not block the other tasks of the runtime.
//!
//! A panic in a job or in the consumer continues in the next [`JobQueue::push_job`],
//! [`JobQueue::flush`] or [`JobQueue::discard`]. Nothing after the panic is consumed.

use std::{
    any::Any,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::{Arc, LazyLock, Mutex},
    thread,
};

use futures::{FutureExt, channel::oneshot};
use tokio::{
    spawn,
    sync::{OwnedSemaphorePermit, Semaphore},
    task::{JoinHandle, yield_now},
};

use super::cpu_pool::PARSER_POOL;

/// The limit on the jobs of all queues that are waiting, running, or waiting
/// for the consumer: two per core.
///
/// A job of a dropped queue that the pool has already taken counts until it
/// ends, because it holds its input until then.
///
/// The pool runs one job per core, so more jobs do not parse faster, but each
/// holds its input and its output in memory. One queue with a worker per core
/// does not reach this limit. Many queues together do.
static IN_FLIGHT: LazyLock<Arc<Semaphore>> = LazyLock::new(|| {
    Arc::new(Semaphore::new(
        2 * thread::available_parallelism().map_or(1, |n| n.get()),
    ))
});

/// A job queue that dispatches work to a pool of tokio tasks.
///
/// While the jobs can complete out-of-order, their outputs are consumed in the same order
/// they were enqueued. This is useful for implementing parallel parsing, where parsed
/// records must be fed into the circuit in the order they were received.
/*
                          sync
   ┌─────────────────────────────────────────────────────────┐
   │                           ┌───────┐                     │
   │                        ┌─►│worker1├────────┐            │
   │              jobs      │  └───────┘        │            │
   ▼          ┌─┬─┬─┬─┬─┬─┐ │  ┌───────┐        │       ┌────┴───┐
producer  ─┬─►│ │ │ │ │ │ ├─┼─►│worker2├────┐   │       │consumer│
           │  └─┴─┴─┴─┴─┴─┘ │  └───────┘    │   │       └────────┘
           │                │  ┌───────┐    │   │            ▲
           │                └─►│worker3├──┐ │   │            │
           │                   └───────┘  ▼ ▼   ▼            │
           │                             ┌─┬─┬─┬─┬─┬─┐       │
           └────────────────────────────►│ │ │ │ │ │ ├───────┘
                                         └─┴─┴─┴─┴─┴─┘
                                          completions

* Producer adds jobs to the job queue. A job consists of an input value and
  a completion one-shot channel where the worker will send the output of the job.

* The receiving side of the channel is pushed to the completions queue.

* Worker tasks dequeue jobs from the jobs queue, run each job on PARSER_POOL,
  and send the result to the one-shot channel associated with each job. The consumer receives the next
  item from the completion queue and waits for the output of the job.

* When the producer needs to wait for all jobs in the queue to complete, it
  sends a special Sync message to the completions queue. Upon receiving
  this message, the consumer sends an acknowledgement to the sync channel.
*/
pub struct JobQueue<I, O> {
    /// The producer side of the job queue.
    job_sender: async_channel::Sender<Job<I, O>>,

    /// The producer side of the completions queue.
    completion_sender: async_channel::Sender<Completion<O>>,

    /// Limits the jobs in flight; can be shared with other queues.
    in_flight: Arc<Semaphore>,

    /// The receiving side of the sync channel.
    sync_receiver: async_channel::Receiver<()>,

    /// Worker tasks.
    workers: Vec<JoinHandle<()>>,

    /// Consumer task.
    consumer: JoinHandle<()>,

    /// The first panic, until the producer resumes it.
    panic: Arc<Mutex<Option<Panic>>>,

    /// True after the drop. The consumer holds this lock while it consumes.
    closed: Arc<Mutex<bool>>,
}

type Panic = Box<dyn Any + Send>;

/// A job, its completion channel, and its share of the in-flight permit.
type Job<I, O> = (
    I,
    oneshot::Sender<thread::Result<O>>,
    Option<Arc<OwnedSemaphorePermit>>,
);

// Every message in the completions channel contains the receiving side of the
// oneshot channel that will contain the result of the completed job, or a special
// Sync message.
enum Completion<O> {
    // The permit keeps the job in the in-flight count until it is consumed.
    // The job holds the other share until it has run.
    Completion(
        oneshot::Receiver<thread::Result<O>>,
        Option<Arc<OwnedSemaphorePermit>>,
    ),
    Sync,
}

impl<I, O> JobQueue<I, O>
where
    I: Send + 'static,
    O: Send + 'static,
{
    /// Create a job queue.
    ///
    /// # Arguments
    ///
    /// * `num_workers` - the number of jobs that can run at the same time. Must be >0.
    /// * `worker_builder` - a closure that returns a closure that each worker will execute for each job.
    ///   The outer closure is needed to allocate any resources needed by the worker.
    ///   The inner closure runs on [`PARSER_POOL`].
    /// * `consumer_func` - closure that the consumer will execute for each completed job.
    pub fn new(
        num_workers: usize,
        worker_builder: impl Fn() -> Box<dyn FnMut(I) -> O + Send>,
        consumer_func: impl FnMut(O) + Send + 'static,
    ) -> Self {
        Self::with_in_flight_limit(
            num_workers,
            IN_FLIGHT.clone(),
            worker_builder,
            consumer_func,
        )
    }

    /// Create a job queue that takes one permit from `in_flight` for each job,
    /// from `push_job` until the consumer has run.
    fn with_in_flight_limit(
        num_workers: usize,
        in_flight: Arc<Semaphore>,
        worker_builder: impl Fn() -> Box<dyn FnMut(I) -> O + Send>,
        mut consumer_func: impl FnMut(O) + Send + 'static,
    ) -> Self {
        assert_ne!(num_workers, 0);

        // The jobs queue length is equal to the number of workers. This way, workers don't get
        // starved, but we also don't queue more data than necessary to keep the workers busy.
        // TODO: does it make sense to make queue length separately configurable?
        let (job_sender, job_receiver) = async_channel::bounded::<Job<I, O>>(num_workers);

        // The completion queue can contain at most one message per worker + one message per
        // job in the jobs queue plus the Sync message.
        let (completion_sender, completion_receiver) = async_channel::bounded(2 * num_workers + 1);
        let (sync_sender, sync_receiver) = async_channel::bounded(1);

        let consumer_jobs = job_receiver.clone();
        let workers = (0..num_workers)
            .map(move |_| {
                let mut worker_fn = worker_builder();

                let job_receiver = job_receiver.clone();
                spawn(async move {
                    loop {
                        let Ok((input, completion_sender, permit)) = job_receiver.recv().await
                        else {
                            return;
                        };
                        // The closure goes to the pool with the job and comes back with the result.
                        // The pool runs it also after the queue is dropped, so
                        // it keeps the permit until it has run.
                        let result = AssertUnwindSafe(PARSER_POOL.run(move || {
                            let result = worker_fn(input);
                            drop(permit);
                            (worker_fn, result)
                        }))
                        .catch_unwind()
                        .await;
                        let result = match result {
                            Ok((returned_fn, result)) => {
                                worker_fn = returned_fn;
                                result
                            }
                            // The panic took the closure, so this worker stops.
                            Err(panic) => {
                                let _ = completion_sender.send(Err(panic));
                                return;
                            }
                        };
                        if completion_sender.send(Ok(result)).is_err() {
                            return;
                        };
                        // The send can wake the consumer into this thread's LIFO slot,
                        // which other tokio workers cannot steal from. Without a yield,
                        // the consumer waits until this worker runs out of jobs, while
                        // the bounded completion queue stalls the producer.
                        yield_now().await;
                    }
                })
            })
            .collect();

        let panic = Arc::new(Mutex::new(None));
        let consumer_panic = panic.clone();
        let closed = Arc::new(Mutex::new(false));
        let consumer_closed = closed.clone();
        let consumer = spawn(async move {
            loop {
                match completion_receiver.recv().await {
                    Err(_) => {
                        return;
                    }
                    Ok(Completion::Completion(receiver, _permit)) => match receiver.await {
                        Ok(Ok(v)) => {
                            // After `discard` or the drop, the caller pushes entries that must come last.
                            let closed = consumer_closed.lock().unwrap_or_else(|e| e.into_inner());
                            if *closed {
                                continue;
                            }
                            if let Err(panic) = catch_unwind(AssertUnwindSafe(|| consumer_func(v)))
                            {
                                *consumer_panic.lock().unwrap() = Some(panic);
                                break;
                            }
                        }
                        // With the consumer gone, `flush` returns.
                        Ok(Err(panic)) => {
                            *consumer_panic.lock().unwrap() = Some(panic);
                            break;
                        }
                        Err(_) => continue,
                    },
                    Ok(Completion::Sync) => {
                        if sync_sender.send(()).await.is_err() {
                            return;
                        }
                    }
                }
            }
            // After a panic, the queued jobs and completions hold shared permits until they are dropped.
            consumer_jobs.close();
            while consumer_jobs.try_recv().is_ok() {}
            completion_receiver.close();
            while completion_receiver.try_recv().is_ok() {}
        });

        Self {
            job_sender,
            completion_sender,
            in_flight,
            sync_receiver,
            workers,
            consumer,
            panic,
            closed,
        }
    }

    /// Resumes the stored panic, if any.
    fn resume_panic(&self) {
        // Release the lock first, so that the panic does not poison it.
        let panic = self.panic.lock().unwrap().take();
        if let Some(panic) = panic {
            resume_unwind(panic);
        }
    }

    /// Push a new job to the queue. Blocks until there is space in the queue
    /// and the number of jobs in flight is below the limit.
    ///
    /// # Panics
    ///
    /// If an earlier job or the consumer panicked.
    pub async fn push_job(&self, job: I) {
        self.resume_panic();
        // The semaphore is never closed.
        let permit = self.in_flight.clone().acquire_owned().await.ok();
        let permit = permit.map(Arc::new);
        let (completion_sender, completion_receiver) = oneshot::channel();
        let _ = self
            .job_sender
            .send((job, completion_sender, permit.clone()))
            .await;
        let _ = self
            .completion_sender
            .send(Completion::Completion(completion_receiver, permit))
            .await;
    }

    /// Wait for all previously queued jobs to complete.
    ///
    /// # Panics
    ///
    /// If a job or the consumer panicked.
    pub async fn flush(&self) {
        let _ = self.completion_sender.send(Completion::Sync).await;
        let _ = self.sync_receiver.recv().await;
        self.resume_panic();
    }

    /// Wait for all previously queued jobs to complete, but consume no more output.
    ///
    /// # Panics
    ///
    /// If a job or the consumer panicked.
    pub async fn discard(&self) {
        *self.closed.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.flush().await;
    }
}

impl<I, O> Drop for JobQueue<I, O> {
    fn drop(&mut self) {
        // Waits for the output that the consumer is consuming now.
        *self.closed.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.consumer.abort();
        for worker in self.workers.drain(..) {
            worker.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    };

    /// For each mix of workers and permits, the producer gets the panic, and only job 0 is consumed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn panic_reaches_the_producer_for_each_limit() {
        for _ in 0..20 {
            for workers in [1, 2, 3, 8] {
                for permits in [1, 2, 3, 5, 32] {
                    let in_flight = Arc::new(tokio::sync::Semaphore::new(permits));
                    let result = push_with_a_panicking_job(workers, in_flight.clone(), 64).await;
                    assert_eq!(
                        result,
                        (Some("job 1 failed".to_string()), vec![0]),
                        "{workers} workers, {permits} permits"
                    );
                }
            }
        }
    }

    /// Job 1 panics. Returns the panic that the producer got, and the consumed outputs.
    async fn push_with_a_panicking_job(
        workers: usize,
        in_flight: Arc<tokio::sync::Semaphore>,
        jobs: u32,
    ) -> (Option<String>, Vec<u32>) {
        use futures::FutureExt;

        let consumed = Arc::new(Mutex::new(Vec::new()));
        let consumed_clone = consumed.clone();
        let job_queue = super::JobQueue::with_in_flight_limit(
            workers,
            in_flight,
            || {
                Box::new(|i: u32| {
                    if i == 1 {
                        panic!("job 1 failed");
                    }
                    i
                })
            },
            move |i| consumed_clone.lock().unwrap().push(i),
        );
        let produce = async {
            for i in 0..jobs {
                job_queue.push_job(i).await;
            }
            job_queue.flush().await;
        };
        let panic = tokio::time::timeout(
            Duration::from_secs(20),
            std::panic::AssertUnwindSafe(produce).catch_unwind(),
        )
        .await
        .expect("the producer hung")
        .err()
        .map(|panic| panic.downcast_ref::<&str>().unwrap().to_string());
        let consumed = consumed.lock().unwrap().clone();
        (panic, consumed)
    }

    /// A panic of the consumer reaches the producer, and the consumer stops.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn consumer_panic_reaches_the_producer() {
        use futures::FutureExt;

        let consumed = Arc::new(Mutex::new(Vec::new()));
        let consumed_clone = consumed.clone();
        let job_queue = super::JobQueue::new(
            2,
            || Box::new(|i: u32| i),
            move |i| {
                if i == 1 {
                    panic!("consumer failed");
                }
                consumed_clone.lock().unwrap().push(i);
            },
        );
        let produce = async {
            for i in 0..8 {
                job_queue.push_job(i).await;
            }
            job_queue.flush().await;
        };
        let panic = tokio::time::timeout(
            Duration::from_secs(20),
            std::panic::AssertUnwindSafe(produce).catch_unwind(),
        )
        .await
        .expect("the producer hung")
        .err()
        .map(|panic| panic.downcast_ref::<&str>().unwrap().to_string());
        assert_eq!(panic.as_deref(), Some("consumer failed"));
        assert_eq!(*consumed.lock().unwrap(), vec![0]);
    }

    /// Nothing is consumed after the drop returns.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn nothing_is_consumed_after_drop() {
        let (started_sender, started) = std::sync::mpsc::channel();
        let consumed = Arc::new(Mutex::new(Vec::new()));
        let consumed_clone = consumed.clone();
        let job_queue = super::JobQueue::new(
            1,
            || Box::new(|i: u32| i),
            move |i| {
                let _ = started_sender.send(());
                std::thread::sleep(Duration::from_millis(300));
                consumed_clone.lock().unwrap().push(i);
            },
        );
        job_queue.push_job(0).await;
        job_queue.push_job(1).await;
        tokio::task::spawn_blocking(move || started.recv().unwrap())
            .await
            .unwrap();
        drop(job_queue);
        let at_drop = consumed.lock().unwrap().clone();
        tokio::time::sleep(Duration::from_millis(1000)).await;
        assert_eq!(*consumed.lock().unwrap(), at_drop);
    }

    /// `discard` waits for the jobs, so a panic after a good output is not lost.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn discard_gets_the_panic_of_a_running_job() {
        use futures::FutureExt;
        use std::sync::atomic::{AtomicBool, Ordering};
        let released = Arc::new(AtomicBool::new(false));
        let released_clone = released.clone();
        let consumed = Arc::new(Mutex::new(Vec::new()));
        let consumed_clone = consumed.clone();
        let job_queue = super::JobQueue::new(
            1,
            move || {
                let released = released_clone.clone();
                Box::new(move |i: u32| {
                    while !released.load(Ordering::Acquire) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    assert_ne!(i, 1, "job 1 failed");
                    i
                })
            },
            move |i| consumed_clone.lock().unwrap().push(i),
        );
        job_queue.push_job(0).await;
        job_queue.push_job(1).await;
        let closed = job_queue.closed.clone();
        // The deadline makes a `discard` that does not close the queue fail, not hang.
        std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !*closed.lock().unwrap() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            released.store(true, Ordering::Release);
        });
        let panicked = std::panic::AssertUnwindSafe(job_queue.discard())
            .catch_unwind()
            .await
            .is_err();
        drop(job_queue);
        assert!(panicked, "discard lost the panic");
        assert!(consumed.lock().unwrap().is_empty());
    }

    /// After a job panic, a producer that does not push again keeps no permits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn panic_frees_the_permits_without_the_producer() {
        use std::sync::atomic::{AtomicBool, Ordering};
        for workers in [1, 2] {
            let limit = Arc::new(tokio::sync::Semaphore::new(4));
            let gate = Arc::new(AtomicBool::new(false));
            let gate_clone = gate.clone();
            let job_queue = super::JobQueue::with_in_flight_limit(
                workers,
                limit.clone(),
                move || {
                    let gate = gate_clone.clone();
                    Box::new(move |i: u32| {
                        while !gate.load(Ordering::Acquire) {
                            std::thread::sleep(Duration::from_millis(1));
                        }
                        assert_ne!(i, 0, "job 0 failed");
                        i
                    })
                },
                |_| {},
            );
            // Each worker runs a job, and one more waits in the job channel.
            for i in 0..=workers as u32 {
                job_queue.push_job(i).await;
            }
            gate.store(true, Ordering::Release);
            let released = tokio::time::timeout(Duration::from_secs(5), async {
                while limit.available_permits() != 4 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            let available = limit.available_permits();
            drop(job_queue);
            assert!(
                released.is_ok(),
                "{workers} workers: the stopped queue keeps {} of 4 permits",
                4 - available
            );
        }
    }

    /// A long job does not stop the other tasks of the runtime, even on a
    /// runtime with one thread.
    #[tokio::test(flavor = "current_thread")]
    async fn long_job_does_not_block_runtime() {
        let job_queue = super::JobQueue::new(
            1,
            || {
                Box::new(|ms: u64| {
                    std::thread::sleep(Duration::from_millis(ms));
                    ms
                })
            },
            |_| (),
        );
        job_queue.push_job(2000).await;

        let start = Instant::now();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            start.elapsed() < Duration::from_millis(1000),
            "a timer waited {:?} for the job",
            start.elapsed()
        );

        job_queue.flush().await;
    }

    /// Two queues that share a limit of 2 never have more than 2 jobs between
    /// `push_job` and the consumer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn in_flight_limit_is_shared() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let limit = Arc::new(tokio::sync::Semaphore::new(2));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max = Arc::new(AtomicUsize::new(0));

        let queue = || {
            let (started, consumed, max) = (in_flight.clone(), in_flight.clone(), max.clone());
            super::JobQueue::with_in_flight_limit(
                4,
                limit.clone(),
                move || {
                    let (started, max) = (started.clone(), max.clone());
                    Box::new(move |_: u32| {
                        let now = started.fetch_add(1, Ordering::SeqCst) + 1;
                        max.fetch_max(now, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(2));
                    })
                },
                move |()| {
                    consumed.fetch_sub(1, Ordering::SeqCst);
                },
            )
        };
        let queues = [Arc::new(queue()), Arc::new(queue())];

        let producers = queues.clone().map(|queue| {
            tokio::spawn(async move {
                for i in 0..50 {
                    queue.push_job(i).await;
                }
                queue.flush().await;
            })
        });
        for producer in producers {
            producer.await.unwrap();
        }

        assert_eq!(in_flight.load(Ordering::SeqCst), 0);
        assert!(max.load(Ordering::SeqCst) <= 2, "{max:?} jobs in flight");
    }

    /// A job that runs when its queue is dropped keeps its permit until it ends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_queue_keeps_the_permit_of_a_running_job() {
        let limit = Arc::new(tokio::sync::Semaphore::new(1));
        let (started_sender, started) = std::sync::mpsc::channel();
        let (end, end_receiver) = std::sync::mpsc::channel::<()>();
        let end_receiver = Arc::new(Mutex::new(end_receiver));

        let queue = super::JobQueue::with_in_flight_limit(
            1,
            limit.clone(),
            move || {
                let (started_sender, end_receiver) = (started_sender.clone(), end_receiver.clone());
                Box::new(move |()| {
                    started_sender.send(()).unwrap();
                    let _ = end_receiver.lock().unwrap().recv();
                })
            },
            |()| (),
        );
        queue.push_job(()).await;
        tokio::task::spawn_blocking(move || started.recv().unwrap())
            .await
            .unwrap();

        drop(queue);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(limit.available_permits(), 0);

        drop(end);
        let permit = tokio::time::timeout(Duration::from_secs(10), limit.acquire()).await;
        assert!(permit.is_ok(), "the job did not release its permit");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_job_queue() {
        let result = Arc::new(Mutex::new(Vec::new()));
        let result_clone = result.clone();

        let job_queue = super::JobQueue::new(
            6,
            || Box::new(|i: u32| i),
            move |i| result_clone.lock().unwrap().push(i),
        );

        for i in 0..100_000 {
            job_queue.push_job(i).await;
        }

        job_queue.flush().await;

        let expected: Vec<u32> = (0..100_000).collect();

        assert_eq!(&*result.lock().unwrap(), &*expected);
    }
}
