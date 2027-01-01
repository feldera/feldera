use arrow::array::RecordBatch;
use arrow::error::ArrowError;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use comfy_table::{Cell, Table};

pub(crate) fn create_table(results: &[RecordBatch]) -> Result<Table, ArrowError> {
    let options = FormatOptions::default().with_display_error(true);
    let mut table = Table::new();
    table.load_preset("||--+-++|    ++++++");

    if results.is_empty() {
        return Ok(table);
    }

    let schema = results[0].schema();

    let mut header = Vec::new();
    for field in schema.fields() {
        header.push(Cell::new(field.name()));
    }
    table.set_header(header);

    for batch in results {
        let formatters = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options))
            .collect::<Result<Vec<_>, ArrowError>>()?;

        for row in 0..batch.num_rows() {
            let mut cells = Vec::new();
            for formatter in &formatters {
                const CELL_MAX_LENGTH: usize = 64;
                let mut content = formatter.value(row).to_string();
                if content.len() > CELL_MAX_LENGTH {
                    content.truncate(content.floor_char_boundary(CELL_MAX_LENGTH));
                    content.push_str("...");
                }
                cells.push(Cell::new(content));
            }
            table.add_row(cells);
        }
    }

    Ok(table)
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use arrow::array::{RecordBatch, StringArray};
    use std::sync::Arc;

    #[test]
    fn truncates_multi_byte_cells_at_char_boundary() {
        // Byte 64 falls inside a 2-, 3- and 4-byte character.
        let values = [
            format!("a{}", "é".repeat(40)),
            "€".repeat(22),
            format!("ab{}", "😀".repeat(17)),
        ];
        let column = Arc::new(StringArray::from(values.to_vec()));
        let batch = RecordBatch::try_from_iter([("s", column as _)]).unwrap();
        let table = super::create_table(&[batch]).unwrap().to_string();
        for (value, kept) in values.iter().zip([32, 21, 17]) {
            let prefix: String = value.chars().take(kept).collect();
            assert!(table.contains(&format!("{prefix}...")), "{table}");
        }
    }
}
