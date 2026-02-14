# Task 44: DataFusion TableProvider for workflow_instances

**Phase**: 4 - Observability & Query Layer
**Depends on**: Phase 2 complete (specifically 05 SQLite schema, 07 SQLite backend)
**Blocks**: 45 (DataFusion TableProvider for workflow_journal), 46 (Arrow Flight SQL server)
**Estimated size**: Large PR

---

## Objective

Create the `ferrite-datafusion` crate with a `WorkflowTableProvider` that implements DataFusion's `TableProvider` trait, exposing the `workflow_instances` SQLite table as a virtual Arrow-based table. This enables SQL queries over workflow data using DataFusion's query engine, with filter pushdown for efficient querying of large workflow databases.

## What to Implement

### Crate Setup: `ferrite-datafusion/Cargo.toml`

```toml
[package]
name = "ferrite-datafusion"
version.workspace = true
edition.workspace = true

[dependencies]
ferrite-core = { path = "../ferrite-core" }
datafusion = "44"
arrow = { version = "54", features = ["prettyprint"] }
arrow-schema = "54"
async-trait = "0.1"
tokio = { workspace = true }
serde_json = { workspace = true }
chrono = { workspace = true }
tracing = { workspace = true }
```

### Arrow Schema Definition

Define the Arrow schema for the `workflow_instances` table in `ferrite-datafusion/src/workflow_table.rs`:

```rust
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use std::sync::Arc;

/// Arrow schema for the workflow_instances virtual table.
pub fn workflow_instances_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("run_id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, false),
        Field::new("input_json", DataType::Utf8, true),
        Field::new("output_json", DataType::Utf8, true),
        Field::new("error_json", DataType::Utf8, true),
        Field::new(
            "created_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new(
            "updated_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new(
            "completed_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("parent_workflow_id", DataType::Utf8, true),
        Field::new("journal_count", DataType::Int64, true),
    ]))
}
```

### WorkflowTableProvider

```rust
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::Result as DFResult;
use datafusion::execution::context::SessionState;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use async_trait::async_trait;
use std::any::Any;
use std::sync::Arc;

/// A DataFusion TableProvider backed by ferrite's SQLite workflow_instances table.
pub struct WorkflowTableProvider {
    /// The SQLite backend used to query workflow data.
    backend: Arc<dyn ferrite_core::backend::Backend>,
    /// Cached schema reference.
    schema: SchemaRef,
}

impl WorkflowTableProvider {
    pub fn new(backend: Arc<dyn ferrite_core::backend::Backend>) -> Self {
        Self {
            backend,
            schema: workflow_instances_schema(),
        }
    }
}

#[async_trait]
impl TableProvider for WorkflowTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// Indicate which filters can be pushed down to the SQLite layer.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|f| classify_pushdown(f))
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        // Convert DataFusion filters to SQL WHERE clauses
        let where_clause = filters_to_sql(filters);
        let limit_clause = limit.map(|l| format!(" LIMIT {l}")).unwrap_or_default();

        // Build the projected column list
        let columns = match projection {
            Some(indices) => indices
                .iter()
                .map(|i| self.schema.field(*i).name().clone())
                .collect::<Vec<_>>()
                .join(", "),
            None => "*".to_string(),
        };

        let query = format!(
            "SELECT {columns} FROM workflow_instances{where_clause}{limit_clause}"
        );

        Ok(Arc::new(WorkflowExec::new(
            self.backend.clone(),
            query,
            self.schema.clone(),
            projection.cloned(),
        )))
    }
}
```

### Filter Pushdown Logic

```rust
/// Classify whether a filter expression can be pushed down to SQLite.
fn classify_pushdown(expr: &Expr) -> TableProviderFilterPushDown {
    match expr {
        // Equality filters on indexed columns
        Expr::BinaryExpr(binary) => {
            match (&*binary.left, &binary.op) {
                (Expr::Column(col), _)
                    if col.name == "id"
                        || col.name == "status"
                        || col.name == "name"
                        || col.name == "parent_workflow_id" =>
                {
                    TableProviderFilterPushDown::Exact
                }
                _ => TableProviderFilterPushDown::Unsupported,
            }
        }
        Expr::InList(in_list) => {
            if let Expr::Column(col) = &*in_list.expr {
                if col.name == "status" || col.name == "id" {
                    return TableProviderFilterPushDown::Exact;
                }
            }
            TableProviderFilterPushDown::Unsupported
        }
        _ => TableProviderFilterPushDown::Unsupported,
    }
}

/// Convert DataFusion filter expressions to a SQL WHERE clause fragment.
fn filters_to_sql(filters: &[Expr]) -> String {
    let conditions: Vec<String> = filters
        .iter()
        .filter_map(|f| expr_to_sql(f))
        .collect();

    if conditions.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conditions.join(" AND "))
    }
}

/// Convert a single DataFusion Expr to a SQL string.
/// Returns None if the expression cannot be converted.
fn expr_to_sql(expr: &Expr) -> Option<String> {
    match expr {
        Expr::BinaryExpr(binary) => {
            let left = expr_to_sql(&binary.left)?;
            let right = expr_to_sql(&binary.right)?;
            let op = match binary.op {
                datafusion::logical_expr::Operator::Eq => "=",
                datafusion::logical_expr::Operator::NotEq => "!=",
                datafusion::logical_expr::Operator::Lt => "<",
                datafusion::logical_expr::Operator::LtEq => "<=",
                datafusion::logical_expr::Operator::Gt => ">",
                datafusion::logical_expr::Operator::GtEq => ">=",
                _ => return None,
            };
            Some(format!("{left} {op} {right}"))
        }
        Expr::Column(col) => Some(col.name.clone()),
        Expr::Literal(scalar) => Some(format!("'{}'", scalar)),
        _ => None,
    }
}
```

### WorkflowExec (Physical Execution Plan)

```rust
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    RecordBatchStream, SendableRecordBatchStream,
};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::execution::TaskContext;
use arrow::array::{
    ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray,
};
use arrow::record_batch::RecordBatch;
use futures::stream;

#[derive(Debug)]
struct WorkflowExec {
    backend: Arc<dyn ferrite_core::backend::Backend>,
    query: String,
    schema: SchemaRef,
    projection: Option<Vec<usize>>,
    properties: PlanProperties,
}

impl WorkflowExec {
    fn new(
        backend: Arc<dyn ferrite_core::backend::Backend>,
        query: String,
        schema: SchemaRef,
        projection: Option<Vec<usize>>,
    ) -> Self {
        let projected_schema = match &projection {
            Some(indices) => Arc::new(schema.project(indices).unwrap()),
            None => schema.clone(),
        };
        let properties = PlanProperties::new(
            EquivalenceProperties::new(projected_schema),
            datafusion::physical_plan::Partitioning::UnknownPartitioning(1),
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        );

        Self {
            backend,
            query,
            schema,
            projection,
            properties,
        }
    }
}

impl DisplayAs for WorkflowExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "WorkflowExec: {}", self.query)
    }
}

impl ExecutionPlan for WorkflowExec {
    fn name(&self) -> &str {
        "WorkflowExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.properties.output_ordering().schema().clone()
    }

    fn properties(&self) -> &PlanProperties {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let backend = self.backend.clone();
        let query = self.query.clone();
        let schema = self.schema.clone();

        // Execute the SQL query against the backend and convert to RecordBatch
        let stream = futures::stream::once(async move {
            let rows = backend.query_workflows_raw(&query).await
                .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;

            rows_to_record_batch(&rows, &schema)
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}
```

### Row-to-Arrow Conversion

```rust
use arrow::array::StringBuilder;

/// Convert raw workflow rows into an Arrow RecordBatch.
fn rows_to_record_batch(
    rows: &[WorkflowRow],
    schema: &SchemaRef,
) -> DFResult<RecordBatch> {
    let mut id_builder = StringBuilder::new();
    let mut run_id_builder = StringBuilder::new();
    let mut name_builder = StringBuilder::new();
    let mut status_builder = StringBuilder::new();
    let mut input_builder = StringBuilder::new();
    let mut output_builder = StringBuilder::new();
    let mut error_builder = StringBuilder::new();
    let mut created_at_builder = TimestampMicrosecondArray::builder(rows.len());
    let mut updated_at_builder = TimestampMicrosecondArray::builder(rows.len());
    let mut completed_at_builder = TimestampMicrosecondArray::builder(rows.len());
    let mut parent_builder = StringBuilder::new();
    let mut journal_count_builder = Int64Array::builder(rows.len());

    for row in rows {
        id_builder.append_value(&row.id);
        run_id_builder.append_value(&row.run_id);
        name_builder.append_value(&row.name);
        status_builder.append_value(&row.status);
        append_option_str(&mut input_builder, row.input_json.as_deref());
        append_option_str(&mut output_builder, row.output_json.as_deref());
        append_option_str(&mut error_builder, row.error_json.as_deref());
        created_at_builder.append_value(row.created_at.timestamp_micros());
        updated_at_builder.append_value(row.updated_at.timestamp_micros());
        match row.completed_at {
            Some(ts) => completed_at_builder.append_value(ts.timestamp_micros()),
            None => completed_at_builder.append_null(),
        }
        append_option_str(&mut parent_builder, row.parent_workflow_id.as_deref());
        match row.journal_count {
            Some(c) => journal_count_builder.append_value(c),
            None => journal_count_builder.append_null(),
        }
    }

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(id_builder.finish()) as ArrayRef,
            Arc::new(run_id_builder.finish()),
            Arc::new(name_builder.finish()),
            Arc::new(status_builder.finish()),
            Arc::new(input_builder.finish()),
            Arc::new(output_builder.finish()),
            Arc::new(error_builder.finish()),
            Arc::new(created_at_builder.finish().with_timezone("UTC")),
            Arc::new(updated_at_builder.finish().with_timezone("UTC")),
            Arc::new(completed_at_builder.finish().with_timezone("UTC")),
            Arc::new(parent_builder.finish()),
            Arc::new(journal_count_builder.finish()),
        ],
    )?;

    Ok(batch)
}

fn append_option_str(builder: &mut StringBuilder, value: Option<&str>) {
    match value {
        Some(v) => builder.append_value(v),
        None => builder.append_null(),
    }
}
```

### Backend Extension for Raw Queries

Add a method to the Backend trait (or as a SQLite-specific extension) for raw queries needed by DataFusion:

```rust
// In ferrite-core/src/backend.rs (or a new query extension trait)

/// Row type returned from raw workflow queries.
#[derive(Debug, Clone)]
pub struct WorkflowRow {
    pub id: String,
    pub run_id: String,
    pub name: String,
    pub status: String,
    pub input_json: Option<String>,
    pub output_json: Option<String>,
    pub error_json: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    pub parent_workflow_id: Option<String>,
    pub journal_count: Option<i64>,
}

/// Extension trait for queryable backends.
#[async_trait]
pub trait QueryableBackend: Backend {
    /// Execute a raw SQL query and return workflow rows.
    async fn query_workflows_raw(&self, sql: &str) -> Result<Vec<WorkflowRow>>;

    /// Execute a raw SQL query and return journal rows.
    async fn query_journal_raw(&self, sql: &str) -> Result<Vec<JournalRow>>;
}
```

### Registration with DataFusion SessionContext

```rust
use datafusion::execution::context::SessionContext;

/// Register ferrite table providers with a DataFusion session.
pub fn register_ferrite_tables(
    ctx: &SessionContext,
    backend: Arc<dyn QueryableBackend>,
) -> DFResult<()> {
    ctx.register_table(
        "workflow_instances",
        Arc::new(WorkflowTableProvider::new(backend.clone())),
    )?;
    // Journal table registered in task 45
    Ok(())
}
```

## Design Notes

- The `WorkflowTableProvider` is a read-only view over SQLite data. It does not support INSERT, UPDATE, or DELETE -- workflows are managed through the ferrite engine API, not SQL.
- Filter pushdown converts DataFusion `Expr` filters into SQL WHERE clauses that SQLite executes. This is critical for performance: without pushdown, DataFusion would load all rows and filter in-process.
- We push down filters on `id`, `status`, `name`, and `parent_workflow_id` because these columns are indexed in the SQLite schema. Other filters (e.g., on `created_at`) are evaluated by DataFusion after loading.
- BLOB columns (`input`, `output`, `error`) are deserialized to JSON TEXT in the Arrow schema. This makes them queryable with SQL string functions and avoids exposing raw MessagePack/binary data.
- The `journal_count` column is a computed field (COUNT of journal entries). It may be loaded lazily or via a subquery depending on performance needs.
- The `QueryableBackend` trait extends `Backend` with raw query capabilities needed only by the DataFusion layer. This keeps the core `Backend` trait clean.
- We use DataFusion 44+ which uses the `Session` trait in `TableProvider::scan`. The implementation follows the current DataFusion API surface.

## Acceptance Criteria

- [ ] `ferrite-datafusion` crate compiles with `datafusion`, `arrow`, and `ferrite-core` dependencies
- [ ] `WorkflowTableProvider` implements `TableProvider` with correct Arrow schema
- [ ] `schema()` returns all 12 columns with correct Arrow data types
- [ ] `table_type()` returns `TableType::Base`
- [ ] Filter pushdown reports `Exact` for `id`, `status`, `name`, `parent_workflow_id`
- [ ] Filter pushdown reports `Unsupported` for non-indexed columns
- [ ] `scan()` generates correct SQL query with WHERE clause from pushed-down filters
- [ ] `scan()` respects column projection (only loads requested columns)
- [ ] `scan()` respects LIMIT pushdown
- [ ] `WorkflowExec` converts SQLite rows to Arrow `RecordBatch` correctly
- [ ] Timestamp columns are correctly converted to Arrow `TimestampMicrosecond` with UTC timezone
- [ ] Nullable columns (output_json, completed_at, etc.) produce correct Arrow null values
- [ ] `register_ferrite_tables()` registers the table with a DataFusion `SessionContext`
- [ ] Unit test: query `SELECT * FROM workflow_instances WHERE status = 'running'` returns correct results
- [ ] Unit test: query with projection `SELECT id, name FROM workflow_instances` only fetches those columns
- [ ] Integration test: insert 100 workflows via engine, query via DataFusion, verify row count and values
