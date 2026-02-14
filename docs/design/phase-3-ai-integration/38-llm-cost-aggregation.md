# Task 38: LLM Cost Aggregation Queries

**Phase**: 3 - AI Agent Integration
**Depends on**: 37 (ctx.run_with_metadata)
**Blocks**: 39 (AI agent examples)
**Estimated size**: Small PR

---

## Objective

Implement `engine.workflow_cost(workflow_id)`, a query method that reads journal entries for a given workflow, extracts `LlmStepMetadata` from the `metadata` column, and aggregates token counts and costs. Returns a `WorkflowCost` struct with totals and a per-model breakdown. This gives users instant visibility into the LLM cost of any workflow without external tooling.

## What to Implement

### `ferrite-core/src/cost.rs`

#### WorkflowCost struct

```rust
use std::collections::HashMap;
use serde::{Serialize, Deserialize};

/// Aggregated LLM cost information for a single workflow.
///
/// Produced by `engine.workflow_cost(workflow_id)`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowCost {
    /// The workflow ID this cost is for.
    pub workflow_id: String,

    /// Total prompt tokens across all LLM steps.
    pub prompt_tokens: u64,

    /// Total completion tokens across all LLM steps.
    pub completion_tokens: u64,

    /// Total tokens (prompt + completion) across all LLM steps.
    pub total_tokens: u64,

    /// Total estimated cost in USD across all LLM steps.
    pub estimated_usd: f64,

    /// Number of LLM steps that contributed to this total.
    pub step_count: u64,

    /// Per-model breakdown of token usage and cost.
    pub by_model: HashMap<String, ModelCost>,
}

/// Token usage and cost for a single model within a workflow.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelCost {
    /// The model identifier.
    pub model: String,

    /// Total prompt tokens for this model.
    pub prompt_tokens: u64,

    /// Total completion tokens for this model.
    pub completion_tokens: u64,

    /// Total tokens for this model.
    pub total_tokens: u64,

    /// Estimated cost in USD for this model.
    pub estimated_usd: f64,

    /// Number of steps using this model.
    pub step_count: u64,
}

impl WorkflowCost {
    /// Create an empty cost record for a workflow.
    pub fn empty(workflow_id: impl Into<String>) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            prompt_tokens: 0,
            completion_tokens: 0,
            total_tokens: 0,
            estimated_usd: 0.0,
            step_count: 0,
            by_model: HashMap::new(),
        }
    }

    /// Add an LLM step's metadata to the running totals.
    pub fn add_step(&mut self, meta: &LlmStepMetadata) {
        self.prompt_tokens += meta.prompt_tokens;
        self.completion_tokens += meta.completion_tokens;
        self.total_tokens += meta.total_tokens;
        self.estimated_usd += meta.estimated_cost_usd;
        self.step_count += 1;

        let model_cost = self.by_model
            .entry(meta.model.clone())
            .or_insert_with(|| ModelCost {
                model: meta.model.clone(),
                prompt_tokens: 0,
                completion_tokens: 0,
                total_tokens: 0,
                estimated_usd: 0.0,
                step_count: 0,
            });

        model_cost.prompt_tokens += meta.prompt_tokens;
        model_cost.completion_tokens += meta.completion_tokens;
        model_cost.total_tokens += meta.total_tokens;
        model_cost.estimated_usd += meta.estimated_cost_usd;
        model_cost.step_count += 1;
    }
}
```

### `ferrite-core/src/backend.rs` (trait addition)

Add a method to the `Backend` trait for reading journal metadata:

```rust
#[async_trait]
pub trait Backend: Send + Sync {
    // ... existing methods ...

    /// Read all journal entries with non-null metadata for a workflow.
    /// Used by cost aggregation queries.
    async fn read_journal_metadata(
        &self,
        workflow_id: &str,
    ) -> Result<Vec<JournalMetadataEntry>>;
}

/// Lightweight journal entry containing only the metadata column.
#[derive(Debug, Clone)]
pub struct JournalMetadataEntry {
    pub seq: u64,
    pub step_name: Option<String>,
    pub metadata: serde_json::Value,
}
```

### `ferrite-sqlite/src/cost.rs`

#### SQLite implementation

```rust
use ferrite_core::backend::JournalMetadataEntry;
use ferrite_core::error::DurableError;
use rusqlite::params;

impl SqliteBackend {
    /// Read journal metadata entries for cost aggregation.
    /// Uses a read-only connection to avoid contention with writes.
    pub(crate) async fn read_journal_metadata_impl(
        &self,
        workflow_id: &str,
    ) -> Result<Vec<JournalMetadataEntry>, DurableError> {
        let wf_id = workflow_id.to_string();

        self.read_pool.call(move |conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT seq, step_name, metadata
                 FROM workflow_journal
                 WHERE workflow_id = ?1
                   AND metadata IS NOT NULL
                 ORDER BY seq ASC"
            )?;

            let entries = stmt.query_map(params![wf_id], |row| {
                let metadata_str: String = row.get(2)?;
                let metadata: serde_json::Value = serde_json::from_str(&metadata_str)
                    .map_err(|e| rusqlite::Error::FromSqlConversionFailure(
                        2, rusqlite::types::Type::Text, Box::new(e)
                    ))?;

                Ok(JournalMetadataEntry {
                    seq: row.get(0)?,
                    step_name: row.get(1)?,
                    metadata,
                })
            })?.collect::<Result<Vec<_>, _>>()?;

            Ok(entries)
        }).await.map_err(|e| DurableError::Backend(Box::new(e)))
    }
}
```

#### Alternative: Pure SQL aggregation

For large journals, aggregate directly in SQL using `json_extract()`:

```rust
impl SqliteBackend {
    /// Aggregate LLM costs directly in SQL for efficiency.
    pub(crate) async fn aggregate_llm_costs_sql(
        &self,
        workflow_id: &str,
    ) -> Result<WorkflowCost, DurableError> {
        let wf_id = workflow_id.to_string();

        self.read_pool.call(move |conn| {
            // Aggregate totals
            let mut stmt = conn.prepare_cached(
                "SELECT
                    COALESCE(SUM(json_extract(metadata, '$.prompt_tokens')), 0) as prompt_tokens,
                    COALESCE(SUM(json_extract(metadata, '$.completion_tokens')), 0) as completion_tokens,
                    COALESCE(SUM(json_extract(metadata, '$.total_tokens')), 0) as total_tokens,
                    COALESCE(SUM(json_extract(metadata, '$.estimated_cost_usd')), 0.0) as cost,
                    COUNT(*) as step_count
                 FROM workflow_journal
                 WHERE workflow_id = ?1
                   AND metadata IS NOT NULL
                   AND json_extract(metadata, '$.type') = 'llm'"
            )?;

            let (prompt_tokens, completion_tokens, total_tokens, estimated_usd, step_count) =
                stmt.query_row(params![wf_id], |row| {
                    Ok((
                        row.get::<_, u64>(0)?,
                        row.get::<_, u64>(1)?,
                        row.get::<_, u64>(2)?,
                        row.get::<_, f64>(3)?,
                        row.get::<_, u64>(4)?,
                    ))
                })?;

            // Per-model breakdown
            let mut model_stmt = conn.prepare_cached(
                "SELECT
                    json_extract(metadata, '$.model') as model,
                    COALESCE(SUM(json_extract(metadata, '$.prompt_tokens')), 0),
                    COALESCE(SUM(json_extract(metadata, '$.completion_tokens')), 0),
                    COALESCE(SUM(json_extract(metadata, '$.total_tokens')), 0),
                    COALESCE(SUM(json_extract(metadata, '$.estimated_cost_usd')), 0.0),
                    COUNT(*)
                 FROM workflow_journal
                 WHERE workflow_id = ?1
                   AND metadata IS NOT NULL
                   AND json_extract(metadata, '$.type') = 'llm'
                 GROUP BY json_extract(metadata, '$.model')"
            )?;

            let by_model: HashMap<String, ModelCost> = model_stmt
                .query_map(params![wf_id], |row| {
                    let model: String = row.get(0)?;
                    Ok((model.clone(), ModelCost {
                        model,
                        prompt_tokens: row.get(1)?,
                        completion_tokens: row.get(2)?,
                        total_tokens: row.get(3)?,
                        estimated_usd: row.get(4)?,
                        step_count: row.get(5)?,
                    }))
                })?
                .collect::<Result<HashMap<_, _>, _>>()?;

            Ok(WorkflowCost {
                workflow_id: wf_id,
                prompt_tokens,
                completion_tokens,
                total_tokens,
                estimated_usd,
                step_count,
                by_model,
            })
        }).await.map_err(|e| DurableError::Backend(Box::new(e)))
    }
}
```

### `ferrite-core/src/engine.rs` (additions)

#### Engine::workflow_cost() method

```rust
impl Engine {
    /// Query the total LLM cost for a workflow.
    ///
    /// Reads journal entries with LLM metadata and aggregates token counts
    /// and cost estimates. Returns a `WorkflowCost` struct with totals and
    /// a per-model breakdown.
    ///
    /// This uses a read-only connection and can be called while the workflow
    /// is still running for real-time cost monitoring.
    ///
    /// # Example
    ///
    /// ```rust
    /// let cost = engine.workflow_cost("wf-research-123").await?;
    /// println!("Total: {} tokens, ${:.4}", cost.total_tokens, cost.estimated_usd);
    /// for (model, mc) in &cost.by_model {
    ///     println!("  {}: {} tokens, ${:.4}", model, mc.total_tokens, mc.estimated_usd);
    /// }
    /// ```
    pub async fn workflow_cost(
        &self,
        workflow_id: &str,
    ) -> Result<WorkflowCost, DurableError> {
        let entries = self.backend.read_journal_metadata(workflow_id).await?;

        let mut cost = WorkflowCost::empty(workflow_id);

        for entry in &entries {
            // Try to parse as LlmStepMetadata
            if let Ok(meta) = serde_json::from_value::<LlmStepMetadata>(entry.metadata.clone()) {
                cost.add_step(&meta);
            }
            // Non-LLM metadata entries are silently skipped
        }

        Ok(cost)
    }

    /// Query LLM costs for multiple workflows at once.
    ///
    /// More efficient than calling `workflow_cost()` in a loop because
    /// it can batch the database reads.
    pub async fn workflows_cost(
        &self,
        workflow_ids: &[&str],
    ) -> Result<Vec<WorkflowCost>, DurableError> {
        let mut results = Vec::with_capacity(workflow_ids.len());
        for &wf_id in workflow_ids {
            results.push(self.workflow_cost(wf_id).await?);
        }
        Ok(results)
    }
}
```

### `ferrite-core/src/lib.rs` (update)

```rust
pub mod cost;
// ... existing modules ...
```

## Design Notes

- **Read-only connection**: Cost queries use the read connection pool (not the write pool), ensuring they do not contend with workflow execution. This is important for real-time cost monitoring while workflows are running.

- **Two aggregation strategies**: The Rust-side aggregation (`read_journal_metadata` + `WorkflowCost::add_step()`) is simpler and more portable. The SQL-side aggregation (`aggregate_llm_costs_sql`) is faster for large journals because it avoids deserializing every metadata entry. Implementations should prefer SQL aggregation when the backend supports `json_extract()` (SQLite does; Postgres has `jsonb` operators).

- **Non-LLM metadata is silently skipped**: The cost query filters for `LlmStepMetadata` entries only. Custom metadata attached by `ctx.run_with_metadata()` for non-LLM purposes is ignored. This makes the API safe to call even if the workflow mixes LLM and non-LLM metadata.

- **Real-time monitoring**: Because `workflow_cost()` reads from the journal, it can be called while the workflow is still running. Each completed LLM step's metadata is visible immediately. This enables dashboards that show accumulating cost in real-time.

- **WorkflowCost is Serialize**: The struct implements `Serialize` + `Deserialize` so it can be returned from API endpoints or stored for historical analysis.

## Acceptance Criteria

- [ ] `WorkflowCost` struct with prompt_tokens, completion_tokens, total_tokens, estimated_usd, step_count, by_model
- [ ] `ModelCost` struct with per-model breakdown
- [ ] `WorkflowCost::add_step()` correctly accumulates LlmStepMetadata
- [ ] `Backend::read_journal_metadata()` trait method defined
- [ ] SQLite implementation reads metadata entries from the journal
- [ ] `engine.workflow_cost(workflow_id)` returns aggregated costs
- [ ] Non-LLM metadata entries are silently skipped
- [ ] Cost query uses read-only connection (no write contention)
- [ ] Per-model breakdown correctly groups by model name
- [ ] Empty workflow returns `WorkflowCost` with zero values
- [ ] `engine.workflows_cost()` queries multiple workflows
- [ ] SQL-based aggregation using `json_extract()` is implemented (or documented as optimization path)
- [ ] Unit test: aggregate costs from multiple LLM steps
- [ ] Unit test: per-model breakdown with mixed models (gpt-4o + claude-sonnet)
- [ ] Unit test: empty workflow returns zero-value WorkflowCost
- [ ] Unit test: non-LLM metadata entries are skipped
- [ ] Unit test: cost query works while workflow is still running (partial results)
- [ ] Integration test: full workflow with LLM metadata, then query costs
