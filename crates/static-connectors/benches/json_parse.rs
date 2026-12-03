//! JSON to row parse of a 20-column record, with the keys in four orders.
//! Many producers send keys in a fixed order that is not the column order.

// The row fields are only written, as the connector writes them.
#![allow(dead_code)]

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use feldera_sqllib::SqlString;
use feldera_types::deserialize_table_record;
use feldera_types::format::json::JsonFlavor;
use feldera_types::serde_with_context::{DeserializeWithContext, SqlSerdeConfig};
use std::hint::black_box;

// Pipelines allocate through jemalloc.
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const ROWS: usize = 1000;

#[derive(Debug)]
pub struct Row {
    c00: Option<i64>,
    c01: Option<SqlString>,
    c02: Option<i64>,
    c03: Option<SqlString>,
    c04: Option<i64>,
    c05: Option<SqlString>,
    c06: Option<i64>,
    c07: Option<SqlString>,
    c08: Option<i64>,
    c09: Option<SqlString>,
    c10: Option<i64>,
    c11: Option<SqlString>,
    c12: Option<i64>,
    c13: Option<SqlString>,
    c14: Option<i64>,
    c15: Option<SqlString>,
    c16: Option<i64>,
    c17: Option<SqlString>,
    c18: Option<i64>,
    c19: Option<SqlString>,
}

deserialize_table_record!(Row["Row", 20] {
    (c00, "id", false, Option<i64>, |_| Some(None)),
    (c01, "name", false, Option<SqlString>, |_| Some(None)),
    (c02, "amount", false, Option<i64>, |_| Some(None)),
    (c03, "city", false, Option<SqlString>, |_| Some(None)),
    (c04, "zip", false, Option<i64>, |_| Some(None)),
    (c05, "email", false, Option<SqlString>, |_| Some(None)),
    (c06, "age", false, Option<i64>, |_| Some(None)),
    (c07, "status", false, Option<SqlString>, |_| Some(None)),
    (c08, "score", false, Option<i64>, |_| Some(None)),
    (c09, "country", false, Option<SqlString>, |_| Some(None)),
    (c10, "balance", false, Option<i64>, |_| Some(None)),
    (c11, "phone", false, Option<SqlString>, |_| Some(None)),
    (c12, "visits", false, Option<i64>, |_| Some(None)),
    (c13, "tier", false, Option<SqlString>, |_| Some(None)),
    (c14, "orders", false, Option<i64>, |_| Some(None)),
    (c15, "region", false, Option<SqlString>, |_| Some(None)),
    (c16, "points", false, Option<i64>, |_| Some(None)),
    (c17, "language", false, Option<SqlString>, |_| Some(None)),
    (c18, "year", false, Option<i64>, |_| Some(None)),
    (c19, "currency", false, Option<SqlString>, |_| Some(None))
});

const COLUMNS: [&str; 20] = [
    "id", "name", "amount", "city", "zip", "email", "age", "status", "score", "country", "balance",
    "phone", "visits", "tier", "orders", "region", "points", "language", "year", "currency",
];

/// One JSON object with the keys in `order`.
fn record(row: usize, order: &[&str]) -> String {
    let fields: Vec<String> = order
        .iter()
        .map(|name| {
            let column = COLUMNS.iter().position(|c| c == name).unwrap();
            if column % 2 == 0 {
                format!("\"{name}\":{}", row * 31 + column)
            } else {
                format!("\"{name}\":\"{name}-{row}\"")
            }
        })
        .collect();
    format!("{{{}}}", fields.join(","))
}

/// `ROWS` JSON objects with the keys in `order`.
fn records(order: &[&str]) -> Vec<String> {
    (0..ROWS).map(|row| record(row, order)).collect()
}

fn parse(c: &mut Criterion) {
    let config = SqlSerdeConfig::from(JsonFlavor::Default);
    let mut sorted = COLUMNS;
    sorted.sort_unstable();
    let mut group = c.benchmark_group("json_parse");
    group.throughput(Throughput::Elements(ROWS as u64));
    // Postgres jsonb: shorter keys first, then bytewise.
    let mut jsonb = COLUMNS;
    jsonb.sort_unstable_by_key(|name| (name.len(), *name));
    // Worst case: no fixed key order, a new shuffle in each row.
    let shuffled: Vec<String> = (0..ROWS)
        .map(|row| {
            let mut order = COLUMNS;
            let mut state = (row as u64)
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            for i in (1..order.len()).rev() {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                order.swap(i, (state >> 33) as usize % (i + 1));
            }
            record(row, &order)
        })
        .collect();
    for (name, input) in [
        ("column_order", records(&COLUMNS)),
        ("alphabetical_order", records(&sorted)),
        ("jsonb_order", records(&jsonb)),
        ("shuffled_order", shuffled),
    ] {
        group.bench_function(name, |b| {
            b.iter(|| {
                for line in &input {
                    let mut deserializer = serde_json::Deserializer::from_str(line);
                    let row = Row::deserialize_with_context(&mut deserializer, &config).unwrap();
                    black_box(row);
                }
            })
        });
    }
    group.finish();
}

criterion_group!(benches, parse);
criterion_main!(benches);
