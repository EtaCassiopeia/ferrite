# Task 45: DataFusion TableProvider for workflow_journal

**Phase**: 4 - Observability & Query Layer
**Depends on**: 44 (DataFusion TableProvider for workflow_instances)
**Blocks**: 46 (Arrow Flight SQL server)
**Estimated size**: Medium PR

---

## Objective

Create a `JournalTableProvider` that exposes the `workflow_journal` SQLite table as a virtual Arrow table in DataFusion. BLOB columns (output, error) are deserialized to JSON TEXT for SQL queryability. Filter pushdown on `workflow_id` ensures efficient querying when investigating a specific workflow's execution history.

## What to Implement

### Arrow Schema Definition

Define the Arrow schema for the journal table in `ferrite-datafusion/src/journal_table.rs`:

```rust
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use std::sync::Arc;

/// Arrow schema for the workflow_journal virtual table.
pub fn workflow_journal_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("workflow_id", DataType::Utf8, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("entry_type", DataType::Utf8, false),
        Field::new("step_name", DataType::Utf8, true),
        Field::new(
            "started_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new(
            "completed_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("output_json", DataType::Utf8, true),
        Field::new("error_json", DataType::Utf8, true),
        Field::new("trace_context", DataType::Utf8, true),
        Field::new("duration_ms", DataType::Float64, true),
    ]))
}
```

### JournalTableProvider

```rust
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::Result as DFResult;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use async_trait::async_trait;
use std::any::Any;
use std::sync::Arc;

/// A DataFusion TableProvider backed by ferrite's SQLite workflow_journal table.
pub struct JournalTableProvider {
    backend: Arc<dyn ferrite_core::backend::QueryableBackend>,
    schema: SchemaRef,
}

impl JournalTableProvider {
    pub fn new(backend: Arc<dyn ferrite_core::backend::QueryableBackend>) -> Self {
        Self {
            backend,
            schema: workflow_journal_schema(),
        }
    }
}

#[async_trait]
impl TableProvider for JournalTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|f| classify_journal_pushdown(f))
            .collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let where_clause = journal_filters_to_sql(filters);
        let limit_clause = limit.map(|l| format!(" LIMIT {l}")).unwrap_or_default();
        let order_clause = " ORDER BY workflow_id, seq";

        let columns = match projection {
            Some(indices) => indices
                .iter()
                .map(|i| self.schema.field(*i).name().clone())
                .collect::<Vec<_>>()
                .join(", "),
            None => build_select_list(),
        };

        let query = format!(
            "SELECT {columns} FROM workflow_journal{where_clause}{order_clause}{limit_clause}"
        );

        Ok(Arc::new(JournalExec::new(
            self.backend.clone(),
            query,
            self.schema.clone(),
            projection.cloned(),
        )))
    }
}

/// Build the SELECT column list, converting BLOB columns to JSON in SQL.
fn build_select_list() -> String {
    // Most columns are selected as-is. The output and error columns
    // need special handling since they may be stored as BLOB (MessagePack).
    // The backend's query_journal_raw handles the deserialization.
    "workflow_id, seq, entry_type, step_name, started_at, completed_at, \
     output, error, trace_context"
        .to_string()
}
```

### Filter Pushdown for Journal

```rust
/// Classify filter pushdown support for journal columns.
fn classify_journal_pushdown(expr: &Expr) -> TableProviderFilterPushDown {
    match expr {
        Expr::BinaryExpr(binary) => {
            match &*binary.left {
                Expr::Column(col) if col.name == "workflow_id" => {
                    TableProviderFilterPushDown::Exact
                }
                Expr::Column(col) if col.name == "entry_type" => {
                    TableProviderFilterPushDown::Exact
                }
                Expr::Column(col) if col.name == "seq" => {
                    TableProviderFilterPushDown::Exact
                }
                _ => TableProviderFilterPushDown::Unsupported,
            }
        }
        Expr::InList(in_list) => {
            if let Expr::Column(col) = &*in_list.expr {
                if col.name == "workflow_id" || col.name == "entry_type" {
                    return TableProviderFilterPushDown::Exact;
                }
            }
            TableProviderFilterPushDown::Unsupported
        }
        _ => TableProviderFilterPushDown::Unsupported,
    }
}

/// Convert journal filter expressions to SQL WHERE clause.
fn journal_filters_to_sql(filters: &[Expr]) -> String {
    let conditions: Vec<String> = filters
        .iter()
        .filter_map(|f| expr_to_sql(f))  // Reuse from task 44
        .collect();

    if conditions.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conditions.join(" AND "))
    }
}
```

### BLOB-to-JSON Deserialization

The key challenge is that `output` and `error` columns may be stored as MessagePack BLOBs in SQLite. The `QueryableBackend` implementation handles this conversion:

```rust
/// Row type returned from raw journal queries.
#[derive(Debug, Clone)]
pub struct JournalRow {
    pub workflow_id: String,
    pub seq: i64,
    pub entry_type: String,
    pub step_name: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub output_json: Option<String>,
    pub error_json: Option<String>,
    pub trace_context: Option<String>,
    pub duration_ms: Option<f64>,
}

// In ferrite-sqlite/src/backend.rs:
impl QueryableBackend for SqliteBackend {
    async fn query_journal_raw(&self, sql: &str) -> Result<Vec<JournalRow>> {
        self.pool.call(move |conn| {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map([], |row| {
                // Read BLOB columns and convert to JSON
                let output_blob: Option<Vec<u8>> = row.get("output")?;
                let error_blob: Option<Vec<u8>> = row.get("error")?;

                let output_json = output_blob.and_then(|blob| {
                    // Try MessagePack first, then fall back to raw UTF-8
                    rmp_serde::from_slice::<serde_json::Value>(&blob)
                        .map(|v| serde_json::to_string(&v).unwrap_or_default())
                        .or_else(|_| String::from_utf8(blob.clone()).map(Ok).unwrap_or(Ok(
                            format!("<binary {} bytes>", blob.len())
                        )))
                        .ok()
                });

                let error_json = error_blob.and_then(|blob| {
                    rmp_serde::from_slice::<serde_json::Value>(&blob)
                        .map(|v| serde_json::to_string(&v).unwrap_or_default())
                        .or_else(|_| String::from_utf8(blob.clone()).map(Ok).unwrap_or(Ok(
                            format!("<binary {} bytes>", blob.len())
                        )))
                        .ok()
                });

                // Compute duration if both timestamps exist
                let started: Option<String> = row.get("started_at")?;
                let completed: Option<String> = row.get("completed_at")?;
                let duration_ms = match (started.as_deref(), completed.as_deref()) {
                    (Some(s), Some(c)) => {
                        let start = DateTime::parse_from_rfc3339(s).ok()?;
                        let end = DateTime::parse_from_rfc3339(c).ok()?;
                        Some((end - start).num_milliseconds() as f64)
                    }
                    _ => None,
                };

                Ok(JournalRow {
                    workflow_id: row.get("workflow_id")?,
                    seq: row.get("seq")?,
                    entry_type: row.get("entry_type")?,
                    step_name: row.get("step_name")?,
                    started_at: started.and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
                        .map(|dt| dt.with_timezone(&Utc)),
                    completed_at: completed.and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
                        .map(|dt| dt.with_timezone(&Utc)),
                    output_json,
                    error_json,
                    trace_context: row.get("trace_context")?,
                    duration_ms,
                })
            })?;

            rows.collect::<Result<Vec<_>, _>>()
        }).await
    }
}
```

### Row-to-Arrow Conversion for Journal

```rust
use arrow::array::{
    ArrayRef, Float64Array, Int64Array, StringBuilder,
    TimestampMicrosecondArray,
};
use arrow::record_batch::RecordBatch;

/// Convert journal rows to an Arrow RecordBatch.
fn journal_rows_to_record_batch(
    rows: &[JournalRow],
    schema: &SchemaRef,
) -> DFResult<RecordBatch> {
    let mut wf_id_builder = StringBuilder::new();
    let mut seq_builder = Int64Array::builder(rows.len());
    let mut type_builder = StringBuilder::new();
    let mut name_builder = StringBuilder::new();
    let mut started_builder = TimestampMicrosecondArray::builder(rows.len());
    let mut completed_builder = TimestampMicrosecondArray::builder(rows.len());
    let mut output_builder = StringBuilder::new();
    let mut error_builder = StringBuilder::new();
    let mut trace_builder = StringBuilder::new();
    let mut duration_builder = Float64Array::builder(rows.len());

    for row in rows {
        wf_id_builder.append_value(&row.workflow_id);
        seq_builder.append_value(row.seq);
        type_builder.append_value(&row.entry_type);
        append_option_str(&mut name_builder, row.step_name.as_deref());

        match row.started_at {
            Some(ts) => started_builder.append_value(ts.timestamp_micros()),
            None => started_builder.append_null(),
        }
        match row.completed_at {
            Some(ts) => completed_builder.append_value(ts.timestamp_micros()),
            None => completed_builder.append_null(),
        }

        append_option_str(&mut output_builder, row.output_json.as_deref());
        append_option_str(&mut error_builder, row.error_json.as_deref());
        append_option_str(&mut trace_builder, row.trace_context.as_deref());

        match row.duration_ms {
            Some(d) => duration_builder.append_value(d),
            None => duration_builder.append_null(),
        }
    }

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(wf_id_builder.finish()) as ArrayRef,
            Arc::new(seq_builder.finish()),
            Arc::new(type_builder.finish()),
            Arc::new(name_builder.finish()),
            Arc::new(started_builder.finish().with_timezone("UTC")),
            Arc::new(completed_builder.finish().with_timezone("UTC")),
            Arc::new(output_builder.finish()),
            Arc::new(error_builder.finish()),
            Arc::new(trace_builder.finish()),
            Arc::new(duration_builder.finish()),
        ],
    )?;

    Ok(batch)
}
```

### Registration with SessionContext

Update the registration function from task 44:

```rust
/// Register all ferrite table providers with a DataFusion session.
pub fn register_ferrite_tables(
    ctx: &SessionContext,
    backend: Arc<dyn QueryableBackend>,
) -> DFResult<()> {
    ctx.register_table(
        "workflow_instances",
        Arc::new(WorkflowTableProvider::new(backend.clone())),
    )?;
    ctx.register_table(
        "workflow_journal",
        Arc::new(JournalTableProvider::new(backend.clone())),
    )?;
    Ok(())
}
```

### Example Queries

These queries should work once both table providers are registered:

```sql
-- Timeline of a specific workflow's steps
SELECT seq, entry_type, step_name, started_at, completed_at, duration_ms
FROM workflow_journal
WHERE workflow_id = 'wf-abc123'
ORDER BY seq;

-- Find the slowest steps across all workflows
SELECT step_name, AVG(duration_ms) as avg_ms, MAX(duration_ms) as max_ms
FROM workflow_journal
WHERE entry_type = 'run' AND duration_ms IS NOT NULL
GROUP BY step_name
ORDER BY avg_ms DESC
LIMIT 10;

-- Join workflows with their journal to find stuck workflows
SELECT w.id, w.name, w.status, MAX(j.seq) as last_seq, MAX(j.completed_at) as last_activity
FROM workflow_instances w
JOIN workflow_journal j ON w.id = j.workflow_id
WHERE w.status = 'running'
GROUP BY w.id, w.name, w.status
HAVING MAX(j.completed_at) < datetime('now', '-1 hour');

-- Inspect the output of a specific step
SELECT workflow_id, step_name, output_json
FROM workflow_journal
WHERE workflow_id = 'wf-abc123' AND step_name = 'llm_response';
```

## Design Notes

- The `duration_ms` column is computed from `started_at` and `completed_at`. It is not stored in SQLite but calculated during row conversion. This is a derived virtual column that makes latency analysis much simpler in SQL.
- BLOB-to-JSON conversion uses a try-chain: first attempt MessagePack deserialization (the default ferrite format), then try raw UTF-8, then fall back to a placeholder string. This ensures the column is always queryable text, never raw binary.
- Journal results are always ordered by `(workflow_id, seq)` by default. This natural ordering matches the journal's chronological nature and helps DataFusion avoid unnecessary sorts.
- Filter pushdown on `workflow_id` is the most important optimization. Most queries will filter by workflow, and the SQLite index on `(workflow_id, seq)` makes this very fast.
- Filter pushdown on `entry_type` allows efficient queries like "find all LLM calls" (`entry_type = 'run'` with `step_name LIKE '%llm%'`).
- The `trace_context` column is exposed as-is (JSON text). It can be parsed in SQL using DataFusion's JSON functions or extracted client-side.

## Acceptance Criteria

- [ ] `JournalTableProvider` implements `TableProvider` with correct 10-column Arrow schema
- [ ] Filter pushdown reports `Exact` for `workflow_id`, `entry_type`, and `seq`
- [ ] Filter pushdown reports `Unsupported` for other columns
- [ ] `scan()` generates correct SQL with WHERE clause from pushed-down filters
- [ ] Journal results are ordered by `(workflow_id, seq)` by default
- [ ] BLOB `output` column is deserialized to JSON text in the Arrow `output_json` column
- [ ] BLOB `error` column is deserialized to JSON text in the Arrow `error_json` column
- [ ] Non-deserializable BLOBs produce a fallback placeholder string, not an error
- [ ] `duration_ms` is correctly computed from `started_at` and `completed_at`
- [ ] `duration_ms` is NULL when either timestamp is missing
- [ ] Both table providers are registered via `register_ferrite_tables()`
- [ ] Unit test: query journal for a specific workflow_id, verify filter pushdown produces correct SQL
- [ ] Unit test: BLOB deserialization produces correct JSON for MessagePack, UTF-8, and binary data
- [ ] Integration test: run workflow with 5 steps, query journal via DataFusion, verify 5 rows with correct step_name and seq values
- [ ] Integration test: JOIN query between workflow_instances and workflow_journal returns correct results
