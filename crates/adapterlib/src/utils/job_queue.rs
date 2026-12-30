//! A job queue that dispatches work to a pool of tokio tasks while preserving
//! output ordering.
//!
//! Connectors use this to parse record batches in parallel: several worker
//! tasks parse concurrently, but their results are consumed in the order the
//! jobs were enqueued, so records reach the circuit in their original order.
//!
//! The jobs run on [`PARSER_POOL`], not on the Tokio runtime, so a long job
//! does not block the other tasks of the runtime.

use std::{
    sync::{Arc, LazyLock},
    thread,
};

use futures::channel::oneshot;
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
}

/// A job, its completion channel, and its share of the in-flight permit.
type Job<I, O> = (I, oneshot::Sender<O>, Option<Arc<OwnedSemaphorePermit>>);

// Every message in the completions channel contains the receiving side of the
// oneshot channel that will contain the result of the completed job, or a special
// Sync message.
enum Completion<O> {
    // The permit keeps the job in the in-flight count until it is consumed.
    // The job holds the other share until it has run.
    Completion(oneshot::Receiver<O>, Option<Arc<OwnedSemaphorePermit>>),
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
                        let (returned_fn, result) = PARSER_POOL
                            .run(move || {
                                let result = worker_fn(input);
                                drop(permit);
                                (worker_fn, result)
                            })
                            .await;
                        worker_fn = returned_fn;
                        if completion_sender.send(result).is_err() {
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

        let consumer = spawn(async move {
            loop {
                match completion_receiver.recv().await {
                    Err(_) => {
                        return;
                    }
                    Ok(Completion::Completion(receiver, _permit)) => {
                        let Ok(v) = receiver.await else {
                            continue;
                        };
                        consumer_func(v);
                    }
                    Ok(Completion::Sync) => {
                        if sync_sender.send(()).await.is_err() {
                            return;
                        }
                    }
                }
            }
        });

        Self {
            job_sender,
            completion_sender,
            in_flight,
            sync_receiver,
            workers,
            consumer,
        }
    }

    /// Push a new job to the queue. Blocks until there is space in the queue
    /// and the number of jobs in flight is below the limit.
    pub async fn push_job(&self, job: I) {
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
    pub async fn flush(&self) {
        let _ = self.completion_sender.send(Completion::Sync).await;
        let _ = self.sync_receiver.recv().await;
    }
}

impl<I, O> Drop for JobQueue<I, O> {
    fn drop(&mut self) {
        self.consumer.abort();
        for worker in self.workers.drain(..) {
            worker.abort();
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::JobQueue;
    use crate::test::{async_wait, completes, recv};
    use futures::{FutureExt, channel::oneshot};
    use std::{
        pin::pin,
        sync::{Arc, Mutex, mpsc},
    };
    use tokio::{
        sync::Semaphore,
        task::{AbortHandle, JoinHandle},
    };

    /// A job, or the work of a consumer, that runs until the test releases it.
    struct Held {
        started: oneshot::Sender<()>,
        release: mpsc::Receiver<()>,
    }

    impl Held {
        fn new() -> (Self, oneshot::Receiver<()>, mpsc::Sender<()>) {
            let (started_sender, started) = oneshot::channel();
            let (release_sender, release) = mpsc::channel();
            let held = Self {
                started: started_sender,
                release,
            };
            (held, started, release_sender)
        }

        /// Reports the start, then blocks the thread until the test releases it.
        fn run(self) {
            self.started.send(()).unwrap();
            recv("the release", &self.release);
        }
    }

    /// A long job does not stop the other tasks of the runtime, even on a
    /// runtime with one thread.
    #[tokio::test(flavor = "current_thread")]
    async fn long_job_does_not_block_runtime() {
        let job_queue = JobQueue::new(1, || Box::new(Held::run), |()| ());
        let (job, started, release) = Held::new();
        job_queue.push_job(job).await;
        completes("the start of the job", started).await.unwrap();

        // This task runs while the job does. A job on the runtime thread waits for the release
        // in vain, and drops its receiver.
        release.send(()).expect("the job blocked the runtime");
        job_queue.flush().await;
    }

    /// Two queues share a limit of 2, and a job counts from `push_job` until its consumer has run.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn in_flight_limit_is_shared() {
        let limit = Arc::new(Semaphore::new(2));
        let held_in_job =
            JobQueue::with_in_flight_limit(4, limit.clone(), || Box::new(Held::run), |()| ());
        let held_in_consumer =
            JobQueue::with_in_flight_limit(4, limit.clone(), || Box::new(|held| held), Held::run);

        // The consumer first: a held job keeps a thread of the pool, which has only one on a
        // machine with one core, and the job of the consumer needs one too.
        let (first, first_started, release_first) = Held::new();
        held_in_consumer.push_job(first).await;
        completes("the start of the consumer", first_started)
            .await
            .unwrap();
        let (second, second_started, release_second) = Held::new();
        held_in_job.push_job(second).await;
        completes("the start of the job", second_started)
            .await
            .unwrap();

        let (third, _third_started, release_third) = Held::new();
        let mut third_push = pin!(held_in_job.push_job(third));
        assert!(third_push.as_mut().now_or_never().is_none());
        release_first.send(()).unwrap();
        completes("the push of the third job", third_push).await;

        release_second.send(()).unwrap();
        release_third.send(()).unwrap();
        held_in_job.flush().await;
        held_in_consumer.flush().await;
        assert_eq!(limit.available_permits(), 2);
    }

    /// A job that runs when its queue is dropped keeps its permit until it ends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_queue_keeps_the_permit_of_a_running_job() {
        let limit = Arc::new(Semaphore::new(1));
        let queue =
            JobQueue::with_in_flight_limit(1, limit.clone(), || Box::new(Held::run), |()| ());
        let (job, started, release) = Held::new();
        queue.push_job(job).await;
        completes("the start of the job", started).await.unwrap();

        let tasks: Vec<AbortHandle> = queue
            .workers
            .iter()
            .chain([&queue.consumer])
            .map(JoinHandle::abort_handle)
            .collect();
        drop(queue);
        async_wait("the tasks of the queue to end", || async {
            tasks.iter().all(AbortHandle::is_finished)
        })
        .await
        .unwrap();
        assert_eq!(limit.available_permits(), 0);

        release.send(()).unwrap();
        let permit = completes("the permit of the job", limit.acquire()).await;
        assert!(permit.is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_job_queue() {
        let result = Arc::new(Mutex::new(Vec::new()));
        let result_clone = result.clone();

        let job_queue = JobQueue::new(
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
