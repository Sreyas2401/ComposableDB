use anyhow::Result;
use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::Schema;
use comfy_table::{ContentArrangement, Table, presets::UTF8_FULL};

pub struct QueryOutput {
    table: Table,
    max_rows: usize,
    total_rows: usize,
}

impl QueryOutput {
    pub fn new(schema: Option<&Schema>, max_rows: usize) -> Self {
        let mut table = Table::new();
        table
            .load_style(UTF8_FULL)
            .set_content_arrangement(ContentArrangement::Dynamic);
        let mut output = Self {
            table,
            max_rows,
            total_rows: 0,
        };
        if let Some(schema) = schema {
            output.set_header(schema);
        }
        output
    }

    pub fn set_header(&mut self, schema: &Schema) {
        if self.table.header().is_none() && !schema.fields().is_empty() {
            self.table.set_header(
                schema
                    .fields()
                    .iter()
                    .map(|field| terminal_text(field.name()))
                    .collect::<Vec<_>>(),
            );
        }
    }

    pub fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        self.set_header(batch.schema_ref());
        let count = self
            .max_rows
            .saturating_sub(self.total_rows)
            .min(batch.num_rows());
        self.total_rows += batch.num_rows();
        if count == 0 || batch.num_columns() == 0 {
            return Ok(());
        }

        let options = FormatOptions::default().with_null("NULL");
        let columns = batch
            .columns()
            .iter()
            .map(|column| ArrayFormatter::try_new(column.as_ref(), &options))
            .collect::<Result<Vec<_>, _>>()?;

        for row in 0..count {
            let cells = columns
                .iter()
                .map(|column| terminal_text(&column.value(row).to_string()))
                .collect::<Vec<_>>();
            self.table.add_row(cells);
        }
        Ok(())
    }

    pub fn print(self) {
        if self.table.header().is_some() {
            println!("{}", self.table);
        }
        if self.table.header().is_some() && self.total_rows > self.max_rows {
            println!(
                "Rows: {} (showing first {})",
                self.total_rows, self.max_rows
            );
        } else {
            println!("Rows: {}", self.total_rows);
        }
    }
}

fn terminal_text(value: &str) -> String {
    let mut text = String::new();
    for ch in value.chars() {
        if ch.is_control() && ch != '\n' {
            text.extend(ch.escape_default());
        } else {
            text.push(ch);
        }
    }
    text
}
