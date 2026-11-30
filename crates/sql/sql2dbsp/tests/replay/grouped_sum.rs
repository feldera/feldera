use dbsp::{
    typed_batch::{IndexedZSetReader, SpineSnapshot},
    utils::*,
    OutputHandle,
};
use feldera_sqllib::{SqlString, WSet};

type Totals = OutputHandle<SpineSnapshot<WSet<Tup2<i32, i64>>>>;
type Errors = OutputHandle<SpineSnapshot<WSet<Tup3<SqlString, SqlString, SqlString>>>>;

// The handle tuple follows the optimized circuit's sink order.
fn main() {
    let (mut circuit, (input, first, second)) = sql_pipeline::circuit(1usize.into()).unwrap();
    let outputs: [&dyn std::any::Any; 2] = [&first, &second];
    let totals = outputs
        .iter()
        .find_map(|h| h.downcast_ref::<Totals>())
        .unwrap();
    let errors = outputs
        .iter()
        .find_map(|h| h.downcast_ref::<Errors>())
        .unwrap();
    let steps = [
        (10, 1, vec![(7, 10, 1)]),
        (15, 1, vec![(7, 10, -1), (7, 25, 1)]),
        (10, -1, vec![(7, 15, 1), (7, 25, -1)]),
        (15, -1, vec![(7, 15, -1)]),
    ];
    for (value, weight, expected) in steps {
        input.push(Tup2::new(7, value), weight);
        circuit.transaction().unwrap();
        let delta = totals.take_from_worker(0).unwrap().consolidate();
        let rows: Vec<_> = delta
            .iter()
            .map(|(key, (), weight)| (key.0, key.1, weight))
            .collect();
        assert_eq!(rows, expected);
        assert!(errors
            .take_from_worker(0)
            .unwrap()
            .consolidate()
            .iter()
            .next()
            .is_none());
        println!("{rows:?}");
    }
}
