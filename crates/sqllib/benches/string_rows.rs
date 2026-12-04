//! CPU and memory cost of `SqlString` columns in joins and merges.
//!
//! The rows have the shape of the SSB denormalization (`lineorder_flat`): a
//! fact row joins a dimension row, and the output row copies 7 short strings
//! from the dimension and 2 from the fact. Each dimension row matches
//! `--fanout` fact rows, so the output rows share the dimension strings.
//!
//! | phase     | measures                                                      |
//! |-----------|---------------------------------------------------------------|
//! | merge     | `merge_batches` of `--batches` output batches, one thread    |
//! | drop      | drop of the merged inputs and output                         |
//! | backfill  | a join and an integral of its output in one transaction,     |
//! |           | with `--workers` workers and their mergers                   |
//!
//! Each phase reports wall time and process CPU time per output row. The merge
//! phase also reports the live heap bytes per row of its input batches, which
//! counts a string that rows share once.
//!
//! ```text
//! cargo bench -p feldera-sqllib --bench string_rows
//! cargo bench -p feldera-sqllib --bench string_rows -- --facts 4000000 --fanout 200 --workers 8
//! ```

use dbsp::{
    OrdZSet, Runtime,
    circuit::CircuitConfig,
    utils::{Tup2, Tup4, Tup8, Tup10},
};
use feldera_sqllib::SqlString;
use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicIsize, Ordering::Relaxed};
use std::time::Instant;

/// Counts live heap bytes while `COUNTING` is set, to measure the memory of
/// a batch. `SizeOf` cannot do it: it counts a shared string once per row.
struct CountingAlloc;

static COUNTING: AtomicBool = AtomicBool::new(false);
static LIVE: AtomicIsize = AtomicIsize::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if COUNTING.load(Relaxed) {
            LIVE.fetch_add(layout.size() as isize, Relaxed);
        }
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if COUNTING.load(Relaxed) {
            LIVE.fetch_sub(layout.size() as isize, Relaxed);
        }
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if COUNTING.load(Relaxed) {
            LIVE.fetch_add(new_size as isize - layout.size() as isize, Relaxed);
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

type S = SqlString;
/// A dimension row: key, then name, address, city, nation, region, phone,
/// and market segment, as in the SSB customer table.
type Dim = Tup8<i64, S, S, S, S, S, S, S>;
/// A fact row: order key, dimension key, order priority, ship mode.
type Fact = Tup4<i64, i64, S, S>;
/// A join output row: order key, the 2 fact strings, the 7 dimension strings.
type Out = Tup10<i64, S, S, S, S, S, S, S, S, S>;

struct Args {
    facts: u64,
    fanout: u64,
    batches: u64,
    workers: usize,
    step: u64,
}

impl Args {
    fn parse() -> Self {
        let mut args = Self {
            facts: 4_000_000,
            fanout: 200,
            batches: 16,
            workers: 8,
            step: 100_000,
        };
        let argv: Vec<String> = std::env::args().skip(1).collect();
        let mut it = argv.iter();
        while let Some(flag) = it.next() {
            let mut value = || -> u64 {
                it.next()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_else(|| panic!("{flag} wants a number"))
            };
            match flag.as_str() {
                "--facts" => args.facts = value(),
                "--fanout" => args.fanout = value(),
                "--batches" => args.batches = value(),
                "--workers" => args.workers = value() as usize,
                "--step" => args.step = value(),
                "--bench" => {}
                other => panic!("unknown argument {other}"),
            }
        }
        args
    }
}

/// SplitMix64.
fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// Random text of `min..=max` characters.
fn text(seed: u64, min: u64, max: u64) -> S {
    let len = min + mix(seed) % (max - min + 1);
    let s: String = (0..len)
        .map(|i| (b'a' + (mix(seed ^ (i << 32)) % 26) as u8) as char)
        .collect();
    S::from_ref(&s)
}

fn pick<'a>(seed: u64, choices: &[&'a str]) -> &'a str {
    choices[(mix(seed) % choices.len() as u64) as usize]
}

const NATIONS: &[&str] = &["ALGERIA", "ARGENTINA", "BRAZIL", "CANADA", "UNITED KINGDOM"];
const REGIONS: &[&str] = &["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"];
const SEGMENTS: &[&str] = &[
    "AUTOMOBILE",
    "BUILDING",
    "FURNITURE",
    "MACHINERY",
    "HOUSEHOLD",
];
const PRIORITIES: &[&str] = &["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECI", "5-LOW"];
const SHIPMODES: &[&str] = &["AIR", "FOB", "MAIL", "RAIL", "REG AIR", "SHIP", "TRUCK"];

fn dim(key: u64) -> Dim {
    let nation = pick(key ^ 1, NATIONS);
    Tup8(
        key as i64,
        S::from_ref(&format!("Customer#{key:09}")),
        text(key ^ 2, 10, 25),
        S::from_ref(&format!("{:9}{}", &nation[..nation.len().min(9)], key % 10)),
        S::from_ref(nation),
        S::from_ref(pick(key ^ 3, REGIONS)),
        S::from_ref(&format!(
            "{:02}-{:03}-{:03}-{:04}",
            key % 25 + 10,
            key % 1000,
            key % 997,
            key % 9999
        )),
        S::from_ref(pick(key ^ 4, SEGMENTS)),
    )
}

fn fact(order: u64, dims: u64) -> Fact {
    Tup4(
        order as i64,
        (mix(order) % dims) as i64,
        S::from_ref(pick(order ^ 5, PRIORITIES)),
        S::from_ref(pick(order ^ 6, SHIPMODES)),
    )
}

fn join(f: &Fact, d: &Dim) -> Out {
    Tup10(
        f.0,
        f.2.clone(),
        f.3.clone(),
        d.1.clone(),
        d.2.clone(),
        d.3.clone(),
        d.4.clone(),
        d.5.clone(),
        d.6.clone(),
        d.7.clone(),
    )
}

/// Process CPU time in seconds, all threads.
fn cpu_seconds() -> f64 {
    // SAFETY: `getrusage` only writes the struct it is given.
    unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        let seconds = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
        seconds(usage.ru_utime) + seconds(usage.ru_stime)
    }
}

fn report(phase: &str, rows: u64, wall: f64, cpu: f64) {
    println!(
        "{phase:<9} {rows:>10} rows  wall {wall:>7.3} s  cpu {cpu:>7.3} s  {:>7.1} ns/row wall  {:>7.1} ns/row cpu",
        wall * 1e9 / rows as f64,
        cpu * 1e9 / rows as f64,
    );
}

fn measure<T>(f: impl FnOnce() -> T) -> (T, f64, f64) {
    let (wall, cpu) = (Instant::now(), cpu_seconds());
    let result = f();
    (result, wall.elapsed().as_secs_f64(), cpu_seconds() - cpu)
}

fn main() {
    let args = Args::parse();
    let dims = (args.facts / args.fanout).max(1);
    println!(
        "facts {} dims {dims} fanout {} batches {} workers {} size_of::<SqlString>() {}",
        args.facts,
        args.fanout,
        args.batches,
        args.workers,
        size_of::<SqlString>()
    );
    let dim_rows: Vec<Dim> = (0..dims).map(dim).collect();

    // Merge: output batches whose rows share the dimension strings.
    let per_batch = args.facts / args.batches;
    COUNTING.store(true, Relaxed);
    let batches: Vec<OrdZSet<Out>> = (0..args.batches)
        .map(|b| {
            let rows = (b * per_batch..(b + 1) * per_batch)
                .map(|o| {
                    let f = fact(o, dims);
                    Tup2(join(&f, &dim_rows[f.1 as usize]), 1)
                })
                .collect();
            OrdZSet::from_keys((), rows)
        })
        .collect();
    let rows = per_batch * args.batches;
    // The fact strings are new per row, the dimension strings are shared.
    let input_bytes = LIVE.load(Relaxed);
    let inputs = batches.clone();
    COUNTING.store(false, Relaxed);
    let (merged, wall, cpu) = measure(|| OrdZSet::merge_batches(inputs));
    report("merge", rows, wall, cpu);
    println!(
        "          heap of the input batches {:>6.1} bytes/row",
        input_bytes as f64 / rows as f64
    );
    let ((), wall, cpu) = measure(|| {
        drop(black_box(merged));
        drop(black_box(batches));
    });
    report("drop", rows, wall, cpu);

    // Backfill: join and integrate in one transaction, like the SSB commit.
    let (mut dbsp, (fact_input, dim_input)) =
        Runtime::init_circuit(CircuitConfig::with_workers(args.workers), |circuit| {
            let (facts, fact_input) = circuit.add_input_zset::<Fact>();
            let (dims, dim_input) = circuit.add_input_zset::<Dim>();
            let facts = facts.map_index(|f| (f.1, f.clone()));
            let dims = dims.map_index(|d| (d.0, d.clone()));
            let out = facts.join(&dims, |_key, f, d| join(f, d));
            // Shard and keep the output, as the next join of a chain does.
            out.map_index(|o| (o.0, o.clone()))
                .accumulate_integrate_trace();
            Ok((fact_input, dim_input))
        })
        .expect("failed to build the circuit");

    let mut dim_batch: Vec<Tup2<Dim, i64>> = dim_rows.into_iter().map(|d| Tup2(d, 1)).collect();
    let fact_batches: Vec<Vec<Tup2<Fact, i64>>> = (0..args.facts.div_ceil(args.step))
        .map(|s| {
            (s * args.step..((s + 1) * args.step).min(args.facts))
                .map(|o| Tup2(fact(o, dims), 1))
                .collect()
        })
        .collect();
    let ((), wall, cpu) = measure(|| {
        dbsp.start_transaction().unwrap();
        dim_input.append(&mut dim_batch);
        for mut batch in fact_batches {
            fact_input.append(&mut batch);
            dbsp.step().unwrap();
        }
        dbsp.commit_transaction().unwrap();
    });
    report("backfill", args.facts, wall, cpu);
    dbsp.kill().unwrap();
}
