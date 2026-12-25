# Tests the spreadsheet example from the packaged demos

import unittest

from feldera import PipelineBuilder
from tests import TEST_CLIENT, runs_on_gen2
from tests.platform.helper import PipelineTestCase, wait_for_records


# The Gen-2 form of the UDFs in `11-spreadsheet.udf.rs`.
GEN2_UDFS = """
use std::collections::{BTreeMap, VecDeque};

use chrono::DateTime;
use feldera_udf::prelude::*;
use xlformula_engine::types::{Boolean, Error, Formula, Value};
use xlformula_engine::{NoCustomFunction, calculate, parse_formula};

fn parse_as_value(input: &str) -> Value {
    if let Ok(number) = input.parse::<f32>() {
        return Value::Number(number);
    }
    if let Ok(boolean) = input.parse::<bool>() {
        return Value::Boolean(if boolean { Boolean::True } else { Boolean::False });
    }
    if let Ok(date) = DateTime::parse_from_rfc3339(input) {
        return Value::Date(date);
    }
    Value::Text(input.to_string())
}

fn cell_reference_to_id(reference: &str) -> Option<i64> {
    let mut col = 0;
    let mut row = 0;
    for c in reference.chars() {
        if c.is_ascii_alphabetic() {
            col = col * 26 + (c.to_ascii_uppercase() as i64 - 'A' as i64);
        } else if c.is_ascii_digit() {
            row = row * 10 + (c as i64 - '0' as i64);
        } else {
            return None;
        }
    }
    Some(col + row * 26)
}

fn id_to_cell_reference(id: i64) -> String {
    format!("{}{}", (b'A' + (id % 26) as u8) as char, id / 26)
}

fn mentioned_ids(cell: &str) -> Vec<Option<i64>> {
    let formula = parse_formula::parse_string_to_formula(cell, None::<NoCustomFunction>);
    let mut formulas = VecDeque::from([formula]);
    let mut ids = vec![];
    while let Some(formula) = formulas.pop_front() {
        match formula {
            Formula::Reference(reference) => ids.push(cell_reference_to_id(&reference)),
            Formula::Iterator(iterator) => formulas.extend(iterator),
            Formula::Operation(expression) => formulas.extend(expression.values),
            Formula::Value(_) => {}
        }
    }
    ids.sort_unstable();
    ids
}

#[feldera_udf]
pub fn mentions(cells: &StringArray) -> ListArray {
    let mut ids = ListBuilder::new(Int64Builder::new());
    for cell in cells {
        ids.append_value(mentioned_ids(cell.unwrap_or("")));
    }
    ids.finish()
}

#[feldera_udf]
pub fn cell_value(cells: &StringArray, ids: &ListArray, values: &ListArray) -> StringArray {
    let mut computed = StringBuilder::new();
    for (row, cell) in cells.iter().enumerate() {
        let mut context = BTreeMap::new();
        if ids.is_valid(row) && values.is_valid(row) {
            let (ids, values) = (ids.value(row), values.value(row));
            assert_eq!(ids.len(), values.len());
            for (id, value) in ids.as_primitive::<Int64Type>().iter().zip(values.as_string::<i32>()) {
                if let (Some(id), Some(value)) = (id, value) {
                    context.insert(id_to_cell_reference(id), parse_as_value(value));
                }
            }
        }
        let value_of = |reference: String| {
            context.get(&reference).cloned().unwrap_or(Value::Error(Error::Value))
        };
        let formula =
            parse_formula::parse_string_to_formula(cell.unwrap_or(""), None::<NoCustomFunction>);
        let result = calculate::calculate_formula(formula, Some(&value_of));
        computed.append_value(calculate::result_to_string(result));
    }
    computed.finish()
}
"""


def make_value(id: int, raw: str, computed: str) -> dict:
    return {
        "id": id,
        "background": 0,
        "raw_value": raw,
        "computed_value": computed,
        "insert_delete": 1,
    }


class TestUDF(PipelineTestCase):
    def test_local(self):
        dir = "../crates/pipeline-manager/demos/sql/"
        # Read the file ../crates/pipeline-manager/demos/sql/10-spreadsheet.sql
        with open(dir + "11-spreadsheet.sql", "r") as f:
            sql = f.read()
        with open(dir + "11-spreadsheet.udf.rs", "r") as f:
            udfs = f.read()
        if runs_on_gen2():
            udfs = GEN2_UDFS
        with open(dir + "11-spreadsheet.udf.toml", "r") as f:
            toml = f.read()

        pipeline = PipelineBuilder(
            TEST_CLIENT,
            name=self.register_for_cleanup("test_spreadsheet"),
            sql=sql,
            udf_rust=udfs,
            udf_toml=toml,
        ).create_or_replace()

        pipeline.start_paused()
        out = pipeline.listen("spreadsheet_view")
        pipeline.resume()

        expected = [
            make_value(0, "=A39999999", "42"),
            make_value(1, "=A0", "42"),
            make_value(2, "=A0+B0", "84"),
            make_value(12, "Reference", "Reference"),
            make_value(13, "Logic", "Logic"),
            make_value(14, "Functions", "Functions"),
            make_value(15, "Datetime", "Datetime"),
            make_value(39, "=XOR(0,1)", "TRUE"),
            make_value(40, "=ABS(-1)", "1"),
            make_value(41, "2019-03-01T02:00:00.000Z", "2019-03-01T02:00:00.000Z"),
            make_value(65, "=2>=1", "TRUE"),
            make_value(66, "=AVERAGE(1,2,3,1,2,3)", "2"),
            make_value(67, "2019-08-30T02:00:00.000Z", "2019-08-30T02:00:00.000Z"),
            make_value(91, "=OR(1>1,1<>1)", "FALSE"),
            make_value(92, "={1,2,3}+{1,2,3}", "{2,4,6}"),
            make_value(93, "=DAYS(P1, P2)", "-182"),
            make_value(117, '=AND("test","True", 1, true)', "TRUE"),
            make_value(118, "=SUM(1,2,3)", "6"),
            make_value(119, "=P1+5", "2019-03-06 02:00:00 +00:00"),
            make_value(170, "=PRODUCT(ABS(1),2*1, 3,4*1)", "24"),
            make_value(196, '=RIGHT("apple", 3)', "ple"),
            make_value(222, '=LEFT("apple", 3)', "app"),
            make_value(1039999974, "42", "42"),
        ]

        wait_for_records(out, len(expected))
        pipeline.stop(force=True)

        output = sorted(out.to_dict(), key=lambda x: x["id"])
        assert output == expected


if __name__ == "__main__":
    unittest.main()
