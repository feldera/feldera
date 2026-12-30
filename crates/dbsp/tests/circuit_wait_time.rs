//! With the clocks of the system, a circuit with nothing to wait for reports
//! CPU time and no wait time.
//!
//! The tests of `profile.rs` check the numbers, with a scripted clock.
#![deny(clippy::disallowed_methods)]

use dbsp::circuit::{
    Circuit,
    metadata::{CIRCUIT_CPU_TIME_SECONDS, CIRCUIT_WAIT_TIME_SECONDS, MetaItem, MetricId},
};
use dbsp::{Runtime, operator::Generator, typed_batch::OrdZSet, utils::Tup2};
use std::time::Duration;

/// A single worker whose operators never block does not park in a step, so the
/// wait is exactly zero.
#[test]
fn a_circuit_with_nothing_to_wait_for_reports_no_wait_time() {
    let (mut handle, ()) = Runtime::init_circuit(1, |circuit| {
        let source = circuit.add_source(Generator::new(|| {
            OrdZSet::from_keys((), (0..64u64).map(|key| Tup2(key, 1)).collect())
        }));
        source.shard().integrate().apply(|_| ());
        Ok(())
    })
    .unwrap();
    handle.enable_cpu_profiler().unwrap();
    for _ in 0..20 {
        handle.transaction().unwrap();
    }
    let profile = handle.retrieve_profile().unwrap();
    handle.kill().unwrap();

    let total = |metric: &MetricId| {
        profile
            .worker_profiles
            .iter()
            .flat_map(|worker| worker.attribute_profile(metric).into_values())
            .map(|item| match item {
                MetaItem::Duration(duration) => duration,
                other => panic!("expected a duration, got {other:?}"),
            })
            .sum::<Duration>()
    };
    assert_eq!(total(&CIRCUIT_WAIT_TIME_SECONDS), Duration::ZERO);
    assert!(total(&CIRCUIT_CPU_TIME_SECONDS) > Duration::ZERO);
}
