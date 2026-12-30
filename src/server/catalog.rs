use std::sync::Arc;

use anyhow::Result;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;

pub(super) fn demo_context() -> Result<SessionContext> {
    let context = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("region", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["east", "east", "west"])),
            Arc::new(Int64Array::from(vec![10, 20, 5])),
        ],
    )?;
    context.register_table(
        "sales",
        Arc::new(MemTable::try_new(schema, vec![vec![batch]])?),
    )?;
    Ok(context)
}
