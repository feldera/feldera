use dbsp::circuit::{CircuitConfig, CircuitStorageConfig, StorageConfig, StorageOptions};
use dbsp::utils::Tup2;
use dbsp::{
    AsyncDBSPHandle, DBSPHandle, OrdZSet, OutputHandle, PoolConfig, Runtime, RuntimePool,
    ZSetHandle, zset,
};
use futures::{FutureExt, future::join_all};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn pool(threads: usize) -> RuntimePool {
    RuntimePool::start(
        PoolConfig::with_threads(threads)
            .with_merger_threads(2)
            .with_cache_mib(8),
    )
    .unwrap()
}

fn circuit(config: CircuitConfig) -> (DBSPHandle, (ZSetHandle<u64>, OutputHandle<OrdZSet<u64>>)) {
    Runtime::init_circuit(config, |c| {
        let (stream, input) = c.add_input_zset::<u64>();
        Ok((input, stream.distinct().output()))
    })
    .unwrap()
}

fn async_circuit(
    config: CircuitConfig,
) -> (AsyncDBSPHandle, (ZSetHandle<u64>, OutputHandle<OrdZSet<u64>>)) {
    Runtime::init_circuit_async(config, |c| {
        let (stream, input) = c.add_input_zset::<u64>();
        Ok((input, stream.distinct().output()))
    })
    .unwrap()
}

#[test]
fn pooled_and_dedicated_retractions_match() {
    let pool = pool(2);
    let mut queries = (0..8)
        .map(|_| async_circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone())))
        .collect::<Vec<_>>();
    let (mut dedicated, (input, output)) = async_circuit(CircuitConfig::with_workers(2));
    for data in [
        vec![Tup2(1, 1), Tup2(2, 2)],
        vec![Tup2(2, -1)],
        vec![Tup2(1, -1), Tup2(2, -1)],
    ] {
        input.append(&mut data.clone());
        for (_, (input, _)) in &mut queries {
            input.append(&mut data.clone());
        }
        futures::executor::block_on(async {
            let (dedicated_result, pooled_results) = futures::join!(
                dedicated.transaction(),
                join_all(queries.iter_mut().map(|(h, _)| h.transaction()))
            );
            dedicated_result.unwrap();
            for result in pooled_results {
                result.unwrap();
            }
        });
        let expected = output.consolidate();
        for (_, (_, output)) in &queries {
            assert_eq!(output.consolidate(), expected);
        }
    }
    assert_eq!(pool.stats().registered_circuits, 8);
    drop(queries);
    assert_eq!(pool.stats().registered_circuits, 0);
}

#[test]
fn context_and_affinity_are_per_circuit() {
    let pool = pool(2);
    let observations = Arc::new(Mutex::new(Vec::new()));
    let mut handles = Vec::new();
    for id in 0..6 {
        let observations = observations.clone();
        let (handle, _) = Runtime::init_circuit(
            CircuitConfig::with_workers(1)
                .with_runtime_pool(pool.clone())
                .with_splitter_chunk_size_records(id + 1),
            move |c| {
                let thread = std::thread::current().id();
                assert_eq!(Runtime::worker_index(), 0);
                let (stream, input) = c.add_input_zset::<u64>();
                stream.inspect(move |_| {
                    assert_eq!(std::thread::current().id(), thread);
                    assert_eq!(Runtime::worker_index(), 0);
                    assert_eq!(Runtime::num_workers(), 1);
                    assert_eq!(
                        dbsp::circuit::splitter_output_chunk_size(),
                        (id + 1) as usize
                    );
                    observations.lock().unwrap().push((id, thread));
                });
                Ok(input)
            },
        )
        .unwrap();
        handles.push(handle);
    }
    for _ in 0..3 {
        for h in &mut handles {
            h.transaction().unwrap();
        }
    }
    let seen = observations.lock().unwrap();
    assert!(seen.len() >= 18);
    let threads: std::collections::HashSet<_> = seen.iter().map(|(_, t)| t).collect();
    assert_eq!(threads.len(), 2);
}

#[test]
fn invalid_configuration_and_unsupported_operations_are_nonfatal() {
    let pool = pool(1);
    assert!(
        Runtime::init_circuit(
            CircuitConfig::with_workers(2).with_runtime_pool(pool.clone()),
            |_| Ok(())
        )
        .is_err()
    );
    assert!(
        Runtime::init_circuit(
            CircuitConfig::with_workers(1)
                .with_runtime_pool(pool.clone())
                .with_max_rss_bytes(Some(1024)),
            |_| Ok(())
        )
        .is_err()
    );
    assert!(
        Runtime::run(
            CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
            |_| {}
        )
        .is_err()
    );
    let (mut query, _) = circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    assert!(query.create_bootstrap_circuit().is_err());
    assert!(query.checkpoint().run().is_err());
    assert!(query.list_checkpoints().is_err());
    query.transaction().unwrap();
}

#[test]
fn constructor_and_execution_errors_leave_peers_alive() {
    let pool = pool(1);
    let result = Runtime::init_circuit(
        CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
        |_| -> Result<(), anyhow::Error> { anyhow::bail!("constructor failed") },
    );
    assert!(result.is_err());
    let (mut bad, _) = circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    let (mut good, _) = circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    // A step outside a transaction is a scheduler error.
    assert!(matches!(
        bad.step(),
        Err(dbsp::Error::Scheduler(
            dbsp::SchedulerError::StepWithoutTransaction
        ))
    ));
    good.transaction().unwrap();
    assert_eq!(pool.stats().registered_circuits, 1);
}

#[test]
fn drop_one_circuit_and_shutdown_pool() {
    let pool = pool(1);
    let (one, _) = circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    let (mut two, _) = circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    drop(one);
    two.transaction().unwrap();
    pool.shutdown().unwrap();
    assert!(two.transaction().is_err());
    assert!(
        Runtime::init_circuit(
            CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
            |_| Ok(())
        )
        .is_err()
    );
    pool.shutdown().unwrap();
    assert_eq!(pool.stats().registered_circuits, 0);
}

#[test]
fn dropped_async_future_is_drained_before_next_transaction() {
    let pool = pool(1);
    let (mut query, (input, output)) =
        async_circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool));
    input.push(1, 1);
    let _ = query.transaction().now_or_never();
    // The first transaction remains pending even if its future was dropped.
    futures::executor::block_on(query.commit_progress()).unwrap();
    assert_eq!(output.consolidate(), zset! {1 => 1});
    input.push(2, 1);
    futures::executor::block_on(query.transaction()).unwrap();
    assert_eq!(output.consolidate(), zset! {2 => 1});
}

#[test]
fn foreground_panic_stops_pool_and_wakes_async_callers() {
    let pool = pool(1);
    let (mut bad, _) = Runtime::init_circuit_async(
        CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
        |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(|_| panic!("injected operator panic"));
            Ok(input)
        },
    )
    .unwrap();
    let (mut good, _) =
        async_circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    futures::executor::block_on(async {
        let (bad, good) = futures::join!(bad.transaction(), good.transaction());
        assert!(bad.is_err());
        assert!(good.is_err());
    });
    pool.shutdown().unwrap();
}

/// A blocking command must fail once a peer's panic fails the pool, even if
/// the pool thread that owns the command's circuit is busy and so can neither
/// reply nor drop the reply channel.  Only the pool's panic signal can end
/// that wait.
#[test]
fn foreground_panic_wakes_blocking_callers_of_busy_circuits() {
    let pool = pool(2);
    let (entered_sender, entered_receiver) = std::sync::mpsc::channel();
    let (release_sender, release_receiver) = std::sync::mpsc::channel::<()>();
    let release_receiver = Arc::new(Mutex::new(release_receiver));
    // Registered first, so it runs on the first pool thread and the panicking
    // circuit on the second.
    let (mut busy, _) = Runtime::init_circuit(
        CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
        move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| {
                let _ = entered_sender.send(());
                // Blocks the pool thread until the test releases it.
                let _ = release_receiver.lock().unwrap().recv();
            });
            Ok(input)
        },
    )
    .unwrap();
    let (mut bad, _) = Runtime::init_circuit(
        CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
        |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(|_| panic!("injected operator panic"));
            Ok(input)
        },
    )
    .unwrap();

    busy.start_transaction().unwrap();
    // Step on another thread, so that a hang fails the test instead of
    // stalling it forever.
    let (result_sender, result_receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = result_sender.send(busy.step());
    });
    entered_receiver
        .recv_timeout(Duration::from_secs(30))
        .expect("the busy circuit's operator never ran");

    assert!(bad.transaction().is_err());
    let result = result_receiver
        .recv_timeout(Duration::from_secs(30))
        .expect("a blocking step hung after a peer's panic failed the pool");
    assert!(
        matches!(
            result,
            Err(dbsp::Error::Runtime(dbsp::RuntimeError::WorkerPanic { .. }))
        ),
        "expected WorkerPanic, got {result:?}"
    );

    // Let the busy operator return, so that shutdown can join its thread.
    drop(release_sender);
    pool.shutdown().unwrap();
}

fn storage(path: &std::path::Path) -> CircuitStorageConfig {
    CircuitStorageConfig::for_config(
        StorageConfig {
            path: path.to_string_lossy().into_owned(),
            cache: Default::default(),
        },
        StorageOptions {
            min_spill_size: Some(feldera_types::size::ConfigSize::ZERO),
            min_step_spill_size: Some(feldera_types::size::ConfigSize::ZERO),
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn shared_mergers_spill_independent_circuits() {
    let temp = tempfile::tempdir().unwrap();
    let pool = pool(2);
    let mut queries = (0..4)
        .map(|id| {
            let path = temp.path().join(format!("circuit-{id}"));
            std::fs::create_dir_all(&path).unwrap();
            async_circuit(
                CircuitConfig::with_workers(1)
                    .with_runtime_pool(pool.clone())
                    .with_storage(Some(storage(&path))),
            )
        })
        .collect::<Vec<_>>();
    for round in 0..24 {
        for (id, (_, (input, _))) in queries.iter_mut().enumerate() {
            input.push(id as u64 * 1000 + round, 1);
        }
        futures::executor::block_on(async {
            for result in join_all(queries.iter_mut().map(|(h, _)| h.transaction())).await {
                result.unwrap();
            }
        });
        for (id, (_, (_, output))) in queries.iter().enumerate() {
            assert_eq!(output.consolidate(), zset! {id as u64 * 1000 + round => 1});
        }
    }
    for (h, _) in &mut queries {
        futures::executor::block_on(h.start_compaction()).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !futures::executor::block_on(h.is_compaction_complete()).unwrap() {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    drop(queries.remove(0));
    for (h, _) in &mut queries {
        futures::executor::block_on(h.transaction()).unwrap();
    }
    drop(queries);
    assert_eq!(pool.stats().registered_circuits, 0);
    pool.shutdown().unwrap();
}

#[test]
fn transactions_yield_between_steps_but_not_inside_a_step() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let pool = pool(1);
    let events = Arc::new(Mutex::new(Vec::new()));
    let (entered, entry) = crossbeam::channel::bounded(1);
    let (release, released) = crossbeam::channel::bounded(1);
    let once = Arc::new(AtomicBool::new(false));
    let a_events = events.clone();
    let (mut a, input) = Runtime::init_circuit_async(
        CircuitConfig::with_workers(1)
            .with_runtime_pool(pool.clone())
            .with_splitter_chunk_size_records(1),
        move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            let indexed = stream.map_index(|x| (0u64, *x));
            let joined = indexed.join(&indexed, |_, left, right| (*left, *right));
            joined.inspect(move |_| {
                a_events.lock().unwrap().push('A');
                if !once.swap(true, Ordering::SeqCst) {
                    entered.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(30)).unwrap();
                }
            });
            Ok(input)
        },
    )
    .unwrap();
    let b_events = events.clone();
    let (mut b, _) = Runtime::init_circuit_async(
        CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
        move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| b_events.lock().unwrap().push('B'));
            Ok(input)
        },
    )
    .unwrap();
    input.append(&mut (0..16).map(|x| Tup2(x, 1)).collect());
    assert!(a.transaction().now_or_never().is_none());
    entry.recv_timeout(Duration::from_secs(30)).unwrap();
    assert!(b.transaction().now_or_never().is_none());
    assert_eq!(*events.lock().unwrap(), vec!['A']);
    release.send(()).unwrap();
    // Administrative commands run in FIFO order behind transactions whose futures were dropped.
    futures::executor::block_on(a.commit_progress()).unwrap();
    futures::executor::block_on(b.commit_progress()).unwrap();
    let events = events.lock().unwrap();
    let b_index = events.iter().position(|event| *event == 'B').unwrap();
    assert!(b_index > 0);
    assert!(
        events[b_index + 1..].contains(&'A'),
        "expected A to resume after B: {events:?}"
    );
}

#[test]
fn distinct_pool_threads_run_concurrently() {
    let pool = pool(2);
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let barrier = barrier.clone();
        let (handle, _) = Runtime::init_circuit_async(
            CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
            move |c| {
                let (stream, input) = c.add_input_zset::<u64>();
                stream.inspect(move |_| {
                    barrier.wait();
                });
                Ok(input)
            },
        )
        .unwrap();
        handles.push(handle);
    }
    futures::executor::block_on(async {
        for result in join_all(handles.iter_mut().map(AsyncDBSPHandle::transaction)).await {
            result.unwrap();
        }
    });
}

#[test]
fn synchronous_transactions_can_run_inside_an_executor() {
    let pool = pool(1);
    for config in [
        CircuitConfig::with_workers(1),
        CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
    ] {
        let (mut query, _) = circuit(config);
        futures::executor::block_on(async {
            query.transaction().unwrap();
        });
    }
}

#[test]
fn async_profile_matches_blocking_profile() {
    use dbsp::circuit::metadata::STATE_RECORDS_COUNT;

    let pool = pool(1);
    let (mut sync_query, (sync_input, _)) =
        circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    let (mut async_query, (async_input, _)) =
        async_circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    sync_input.append(&mut vec![Tup2(1, 1), Tup2(2, 1), Tup2(3, 1)]);
    async_input.append(&mut vec![Tup2(1, 1), Tup2(2, 1), Tup2(3, 1)]);
    sync_query.transaction().unwrap();
    futures::executor::block_on(async_query.transaction()).unwrap();
    let blocking = sync_query.retrieve_profile().unwrap();
    let pooled = futures::executor::block_on(async_query.retrieve_profile()).unwrap();
    assert_eq!(
        pooled
            .attribute_total_as_count(&STATE_RECORDS_COUNT)
            .unwrap(),
        blocking
            .attribute_total_as_count(&STATE_RECORDS_COUNT)
            .unwrap()
    );
    assert!(
        pooled
            .attribute_total_as_count(&STATE_RECORDS_COUNT)
            .unwrap()
            > 0
    );
    assert!(pooled.total_used_bytes().unwrap().bytes > 0);
    drop(sync_query);
    drop(async_query);
    pool.shutdown().unwrap();
}

#[test]
fn constructor_panic_and_repeated_registration_release_resources() {
    let pool = pool(1);
    for _ in 0..20 {
        let (handle, _) = circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
        drop(handle);
    }
    assert_eq!(pool.stats().registered_circuits, 0);
    let result = Runtime::init_circuit(
        CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
        |c| -> Result<(), anyhow::Error> {
            let (stream, _) = c.add_input_zset::<u64>();
            stream.distinct();
            panic!("injected constructor panic");
        },
    );
    assert!(result.is_err());
    pool.shutdown().unwrap();
    assert_eq!(pool.stats().registered_circuits, 0);
}

#[test]
fn shutdown_releases_queued_registrations() {
    let pool = pool(1);
    let (entered, entry) = crossbeam::channel::bounded(1);
    let (release, released) = crossbeam::channel::bounded(1);
    let first_pool = pool.clone();
    let first = std::thread::spawn(move || {
        Runtime::init_circuit(
            CircuitConfig::with_workers(1).with_runtime_pool(first_pool),
            move |_| {
                entered.send(()).unwrap();
                released.recv_timeout(Duration::from_secs(30)).unwrap();
                Ok(())
            },
        )
    });
    entry.recv_timeout(Duration::from_secs(30)).unwrap();
    let second_pool = pool.clone();
    let (finished, finish) = crossbeam::channel::bounded(1);
    let second = std::thread::spawn(move || {
        let result = Runtime::init_circuit(
            CircuitConfig::with_workers(1).with_runtime_pool(second_pool),
            |_| Ok(()),
        );
        finished.send(result.is_err()).unwrap();
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while pool.stats().registered_circuits < 2 {
        assert!(std::time::Instant::now() < deadline);
        std::thread::yield_now();
    }
    let shutdown_pool = pool.clone();
    let shutdown = std::thread::spawn(move || shutdown_pool.shutdown().unwrap());
    assert!(finish.recv_timeout(Duration::from_secs(30)).unwrap());
    release.send(()).unwrap();
    drop(first.join().unwrap());
    second.join().unwrap();
    shutdown.join().unwrap();
    assert_eq!(pool.stats().registered_circuits, 0);
}

#[test]
fn dropping_a_peer_from_a_pool_worker_defers_cleanup() {
    let pool = pool(1);
    let (mut peer, (input, _)) =
        circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    input.push(1, 1);
    peer.transaction().unwrap();
    let peer = Arc::new(Mutex::new(Some(peer)));
    let (mut owner, _) = Runtime::init_circuit(
        CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
        move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| {
                drop(peer.lock().unwrap().take());
            });
            Ok(input)
        },
    )
    .unwrap();
    owner.transaction().unwrap();
    owner.commit_progress().unwrap();
    assert_eq!(pool.stats().registered_circuits, 1);
}

#[tokio::test(flavor = "current_thread")]
async fn last_owner_can_be_dropped_from_an_async_executor() {
    let (mut query, _) = async_circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool(1)));
    query.transaction().await.unwrap();
    drop(query);
}

#[test]
fn concurrent_shutdown_callers_wait_for_workers() {
    let pool = pool(1);
    let (entered, entry) = crossbeam::channel::bounded(1);
    let (release, released) = crossbeam::channel::bounded(1);
    let (mut query, _) = Runtime::init_circuit(
        CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
        move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| {
                entered.send(()).unwrap();
                released.recv_timeout(Duration::from_secs(30)).unwrap();
            });
            Ok(input)
        },
    )
    .unwrap();
    let cancellation = query.runtime().cancellation_token();
    let transaction = std::thread::spawn(move || query.transaction());
    entry.recv_timeout(Duration::from_secs(30)).unwrap();
    let first_pool = pool.clone();
    let first = std::thread::spawn(move || first_pool.shutdown().unwrap());
    futures::executor::block_on(cancellation.cancelled());
    let (started, start) = crossbeam::channel::bounded(1);
    let (finished, finish) = crossbeam::channel::bounded(1);
    let second = std::thread::spawn(move || {
        started.send(()).unwrap();
        pool.shutdown().unwrap();
        finished.send(()).unwrap();
    });
    start.recv_timeout(Duration::from_secs(30)).unwrap();
    let returned_early = finish.recv_timeout(Duration::from_millis(100)).is_ok();
    release.send(()).unwrap();
    first.join().unwrap();
    second.join().unwrap();
    assert!(transaction.join().unwrap().is_err());
    assert!(
        !returned_early,
        "shutdown returned before the worker exited"
    );
}

#[test]
fn dropped_retrieve_profile_async_does_not_corrupt_or_deadlock() {
    let pool = pool(1);
    let (mut query, (input, output)) =
        async_circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    input.push(10, 1);
    futures::executor::block_on(query.transaction()).unwrap();
    assert_eq!(output.consolidate(), zset! {10 => 1});

    // Drop several async profile requests mid-flight; none may block the pool
    // worker or leave stale responses for subsequent commands.
    for _ in 0..8 {
        let _ = query.retrieve_profile().now_or_never();
    }

    input.push(20, 1);
    futures::executor::block_on(query.transaction()).unwrap();
    assert_eq!(output.consolidate(), zset! {20 => 1});

    let profile = futures::executor::block_on(query.retrieve_profile()).unwrap();
    assert!(profile.total_used_bytes().is_ok());

    drop(query);
    pool.shutdown().unwrap();
}

#[test]
fn pooled_circuit_joins_aux_threads_and_rejects_after_kill() {
    use crossbeam::sync::Parker;
    use std::sync::atomic::{AtomicBool, Ordering};

    let pool = pool(1);
    let (query, _) = circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    let runtime = query.runtime().clone();
    let exited = Arc::new(AtomicBool::new(false));
    let exited_clone = exited.clone();
    let (started_tx, started_rx) = crossbeam::channel::bounded(1);
    runtime
        .spawn_aux_thread("pooled-aux-test", Parker::new(), move |parker| {
            let _ = started_tx.send(());
            while !Runtime::kill_in_progress() {
                parker.park();
            }
            exited_clone.store(true, Ordering::SeqCst);
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();

    // Dropping the circuit must unpark and join its auxiliary thread.
    drop(query);
    assert!(
        exited.load(Ordering::SeqCst),
        "pooled circuit aux thread was not joined on drop"
    );

    // After pool shutdown, spawning an aux thread must fail with Killed.
    let (query2, _) = circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    let runtime2 = query2.runtime().clone();
    pool.shutdown().unwrap();
    assert!(matches!(
        runtime2.spawn_aux_thread("late-aux", Parker::new(), |_| {}),
        Err(dbsp::SchedulerError::Killed)
    ));
}

#[test]
fn pool_config_knobs_and_persistent_mode_validation() {
    use dbsp::circuit::Mode;
    use feldera_types::config::dev_tweaks::{BufferCacheAllocationStrategy, BufferCacheStrategy};
    use feldera_types::size::ConfigSize;

    let pool = RuntimePool::start(
        PoolConfig::with_threads(2)
            .with_merger_threads(1)
            .with_cache_mib(8)
            .with_reserved_memory_bytes(1024 * 1024)
            .with_buffer_cache_strategy(BufferCacheStrategy::S3Fifo)
            .with_buffer_max_buckets(4)
            .with_buffer_cache_allocation_strategy(
                BufferCacheAllocationStrategy::SharedPerWorkerPair,
            )
            .with_fbuf_slab_size_per_class(ConfigSize::from_bytes(64 * 1024))
            .with_adaptive_bloom_filter(true),
    )
    .unwrap();

    // Persistent mode and per-circuit adaptive_bloom_filter must be rejected.
    let mut persistent = CircuitConfig::with_workers(1).with_runtime_pool(pool.clone());
    persistent.mode = Mode::Persistent;
    assert!(Runtime::init_circuit(persistent, |_| Ok(())).is_err());

    let mut per_circuit_bloom = CircuitConfig::with_workers(1).with_runtime_pool(pool.clone());
    per_circuit_bloom.dev_tweaks.adaptive_bloom_filter = Some(true);
    assert!(Runtime::init_circuit(per_circuit_bloom, |_| Ok(())).is_err());

    // Pooled circuit inherits the pool's shared adaptive Bloom filter manager.
    let (mut query, _) = circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    assert!(query.runtime().bloom_filter_max_modules().is_some());
    query.transaction().unwrap();
    drop(query);
    pool.shutdown().unwrap();
}

#[test]
fn constructor_panic_returns_worker_panic_info() {
    let pool = pool(1);
    let result = Runtime::init_circuit(
        CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
        |_| -> Result<(), anyhow::Error> {
            panic!("constructor boom");
        },
    );
    match result {
        Err(dbsp::Error::Runtime(dbsp::RuntimeError::WorkerPanic { panic_info })) => {
            assert!(
                !panic_info.is_empty(),
                "expected recorded panic_info on constructor panic"
            );
            assert!(
                panic_info
                    .iter()
                    .any(|(_, _, info)| info.to_string().contains("constructor boom")),
                "expected constructor panic message, got {panic_info:?}"
            );
        }
        other => panic!("expected WorkerPanic, got {other:?}"),
    }
    pool.shutdown().unwrap();
}

#[test]
fn shutdown_from_pool_worker_returns_unsupported_error() {
    let pool = pool(1);
    let worker_pool = pool.clone();
    let shutdown_result = Arc::new(Mutex::new(None));
    let result_slot = shutdown_result.clone();
    let (mut query, _) = Runtime::init_circuit(
        CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()),
        move |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            stream.inspect(move |_| {
                *result_slot.lock().unwrap() = Some(worker_pool.shutdown());
            });
            Ok(input)
        },
    )
    .unwrap();
    query.transaction().unwrap();
    let res = shutdown_result.lock().unwrap().take().unwrap();
    assert!(matches!(
        res,
        Err(dbsp::Error::Runtime(
            dbsp::RuntimeError::UnsupportedPoolOperation(_)
        ))
    ));
    drop(query);
    pool.shutdown().unwrap();
}

#[test]
fn dedicated_fatal_command_error_joins_workers_and_releases_storage_lock() {
    use crossbeam::sync::Parker;
    use std::sync::atomic::{AtomicBool, Ordering};

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("dedicated");
    std::fs::create_dir_all(&path).unwrap();

    let (mut handle, _) = circuit(
        CircuitConfig::with_workers(1)
            .with_splitter_chunk_size_records(1)
            .with_storage(Some(storage(&path))),
    );
    let aux_exited = Arc::new(AtomicBool::new(false));
    let aux_exited_clone = aux_exited.clone();
    let (started_tx, started_rx) = crossbeam::channel::bounded(1);
    handle
        .runtime()
        .spawn_aux_thread("dedicated-aux-join-test", Parker::new(), move |parker| {
            let _ = started_tx.send(());
            while !Runtime::kill_in_progress() {
                parker.park();
            }
            // Brief sleep so kill_async (non-joining) would observe false.
            std::thread::sleep(Duration::from_millis(50));
            aux_exited_clone.store(true, Ordering::SeqCst);
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();

    // Stepping outside a transaction fails with a fatal scheduler error and
    // must join workers and aux threads (rather than detaching them via
    // kill_async) so the storage directory lock is released immediately.
    assert!(matches!(
        handle.step(),
        Err(dbsp::Error::Scheduler(
            dbsp::SchedulerError::StepWithoutTransaction
        ))
    ));
    assert!(
        aux_exited.load(Ordering::SeqCst),
        "dedicated fatal error returned without joining aux threads"
    );
    drop(handle);

    // Reopening the same storage directory succeeds immediately only if the
    // previous runtime's worker threads and storage lock were cleanly released.
    let (mut reopened, _) =
        circuit(CircuitConfig::with_workers(1).with_storage(Some(storage(&path))));
    reopened.transaction().unwrap();
    reopened.kill().unwrap();
}

#[test]
fn output_handle_outliving_spilled_pooled_circuit_does_not_deadlock() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("spilled");
    std::fs::create_dir_all(&path).unwrap();
    let pool = pool(1);

    let (mut query, (input, output)) = Runtime::init_circuit(
        CircuitConfig::with_workers(1)
            .with_runtime_pool(pool.clone())
            .with_storage(Some(storage(&path))),
        |c| {
            let (stream, input) = c.add_input_zset::<u64>();
            Ok((input, stream.distinct().accumulate_output()))
        },
    )
    .unwrap();
    for i in 0..16 {
        input.push(i, 1);
        query.transaction().unwrap();
    }
    // Keep `output` alive across circuit drop and pool shutdown.
    drop(query);
    pool.shutdown().unwrap();
    assert!(!output.concat().consolidate().is_empty());
}

#[test]
fn cpu_profiler_runtime_idle_is_isolated_across_pooled_circuits() {
    let pool = pool(1);
    let (mut first, (in1, _)) =
        circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    let (mut second, (in2, _)) =
        circuit(CircuitConfig::with_workers(1).with_runtime_pool(pool.clone()));
    first.enable_cpu_profiler().unwrap();
    second.enable_cpu_profiler().unwrap();

    in1.push(1, 1);
    in2.push(2, 1);
    first.transaction().unwrap();
    second.transaction().unwrap();

    // Drop the most recently constructed circuit, then step and profile the
    // first circuit; its context switch must still install its own RuntimeIdle.
    drop(second);
    in1.push(3, 1);
    first.transaction().unwrap();
    let profile = first.retrieve_profile().unwrap();
    assert!(profile.total_used_bytes().unwrap().bytes > 0);
    assert!(first.runtime_elapsed() > Duration::ZERO);

    drop(first);
    pool.shutdown().unwrap();
}

#[test]
fn pooled_kill_and_drop_wait_for_slow_aux_thread_and_release_storage_lock() {
    use crossbeam::sync::Parker;
    use dbsp::storage::dirlock::LockedDirectory;
    use std::sync::atomic::{AtomicBool, Ordering};

    let temp = tempfile::tempdir().unwrap();
    let pool = pool(1);

    for use_kill in [true, false] {
        let path = temp.path().join(if use_kill { "kill" } else { "drop" });
        std::fs::create_dir_all(&path).unwrap();

        let (mut query, (input, _)) = circuit(
            CircuitConfig::with_workers(1)
                .with_runtime_pool(pool.clone())
                .with_storage(Some(storage(&path))),
        );
        // Trigger a transaction so spine merger tasks are active too.
        input.push(1, 1);
        query.transaction().unwrap();

        let runtime = query.runtime().clone();
        let exited = Arc::new(AtomicBool::new(false));
        let exited_clone = exited.clone();
        let (started_tx, started_rx) = crossbeam::channel::bounded(1);
        runtime
            .spawn_aux_thread("slow-pooled-aux", Parker::new(), move |parker| {
                let _ = started_tx.send(());
                while !Runtime::kill_in_progress() {
                    parker.park();
                }
                std::thread::sleep(Duration::from_millis(50));
                exited_clone.store(true, Ordering::SeqCst);
            })
            .unwrap();
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        drop(runtime);

        if use_kill {
            query.kill().unwrap();
        } else {
            drop(query);
        }

        assert!(
            exited.load(Ordering::SeqCst),
            "slow aux thread had not exited when {} returned",
            if use_kill { "kill()" } else { "drop()" }
        );
        let lock = LockedDirectory::new_blocking(&path, Duration::ZERO)
            .expect("storage directory lock was still held after teardown");
        drop(lock);
    }

    pool.shutdown().unwrap();
}
