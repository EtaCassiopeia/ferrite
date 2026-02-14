# Phase 4: Observability & Query Layer

**Goal**: Full production observability (tracing, metrics, structured logs) and a SQL query layer over workflow data via DataFusion and Arrow Flight SQL.

**Duration estimate**: Weeks 11-13

**Deliverable**: Workflows emit distributed traces that survive suspension/resume cycles, export Prometheus metrics, produce structured logs with workflow context, and expose their data through a standards-compliant SQL interface queryable from tools like DBeaver and Tableau.

---

## Tasks (in order)

| # | Task | Depends On | Key Files |
|---|------|-----------|-----------|
| 40 | [OpenTelemetry trace context capture](./40-otel-trace-capture.md) | Phase 2 complete | `ferrite-core/src/tracing.rs`, `ferrite-sqlite/src/schema.rs` |
| 41 | [Trace context restoration on resume](./41-trace-context-restore.md) | 40 | `ferrite-core/src/tracing.rs`, `ferrite-core/src/worker.rs` |
| 42 | [Prometheus metrics](./42-prometheus-metrics.md) | Phase 2 complete | `ferrite-core/src/metrics.rs` |
| 43 | [Structured logging with workflow context](./43-structured-logging.md) | Phase 2 complete | `ferrite-core/src/worker.rs`, `ferrite-core/src/ctx.rs` |
| 44 | [DataFusion TableProvider for workflow_instances](./44-datafusion-workflows.md) | Phase 2 complete | `ferrite-datafusion/src/workflow_table.rs` |
| 45 | [DataFusion TableProvider for workflow_journal](./45-datafusion-journal.md) | 44 | `ferrite-datafusion/src/journal_table.rs` |
| 46 | [Arrow Flight SQL server](./46-flight-sql-server.md) | 45 | `ferrite-datafusion/src/flight.rs` |
| 47 | [USDT probe points (feature-gated)](./47-usdt-probes.md) | Phase 2 complete | `ferrite-core/src/probes.rs` |

---

## Dependency Graph

```
Phase 2 (complete)
  |
  +---> 40 ---> 41          (OTel trace capture & restore)
  |
  +---> 42                   (Prometheus metrics, independent)
  |
  +---> 43                   (Structured logging, independent)
  |
  +---> 44 ---> 45 ---> 46  (DataFusion + Flight SQL pipeline)
  |
  +---> 47                   (USDT probes, independent)
```

Tasks 40, 42, 43, 44, and 47 can all begin in parallel once Phase 2 is complete. Task 41 depends on 40. Tasks 45 and 46 form a sequential chain starting from 44.

---

## Key Dependencies (external crates)

| Crate | Version | Purpose |
|-------|---------|---------|
| `opentelemetry` | 0.28+ | Trace context propagation and span management |
| `opentelemetry-otlp` | 0.28+ | OTLP exporter for traces |
| `tracing-opentelemetry` | 0.29+ | Bridge between `tracing` and OTel |
| `metrics` | 0.24+ | Metrics facade (or `prometheus-client`) |
| `metrics-exporter-prometheus` | 0.16+ | Prometheus exposition format |
| `datafusion` | 44+ | SQL query engine over Arrow data |
| `arrow` | 54+ | Arrow RecordBatch construction |
| `arrow-flight` | 54+ | Flight SQL protocol implementation |
| `tonic` | 0.12+ | gRPC server for Flight SQL |
| `probe` | 0.5+ | USDT static tracepoints |

---

## Exit Criteria

After completing Phase 4, the following must work:

### Distributed Tracing
```rust
// A workflow started with an active OTel context captures the trace
let engine = Engine::builder()
    .backend(SqliteBackend::open("./ferrite.db").await?)
    .build()
    .await?;

engine.register("traced_workflow", traced_workflow);
engine.start().await?;

// Start workflow -- trace context is captured automatically
let handle = engine.start_workflow("wf-1", "traced_workflow", input).await?;

// Kill process, restart, workflow resumes --
// the resumed execution appears under the SAME trace in Jaeger/Tempo
```

### Prometheus Metrics
```
# curl http://localhost:9090/metrics
ferrite_workflows_total{name="order_process"} 1547
ferrite_workflows_active 23
ferrite_step_duration_seconds_bucket{step="charge_card",le="0.1"} 1420
ferrite_journal_entries_total 48291
```

### SQL Query Layer
```sql
-- Connected via DBeaver to localhost:50051 (Flight SQL)
SELECT w.id, w.name, w.status, COUNT(j.seq) as steps
FROM workflow_instances w
JOIN workflow_journal j ON w.id = j.workflow_id
WHERE w.status = 'running'
GROUP BY w.id, w.name, w.status
ORDER BY steps DESC;
```

### USDT Probes
```bash
# bpftrace one-liner to trace step latencies
sudo bpftrace -e '
  usdt:./target/release/my_app:ferrite:step_complete {
    printf("workflow=%s step=%s latency=%dns\n",
      str(arg0), str(arg1), arg2);
  }
'
```

Additionally:
- All log lines from workflow execution include `workflow.id`, `workflow.name`, and step context fields.
- Trace context survives workflow suspension and restoration across processes.
- DataFusion table providers support filter pushdown for `workflow_id` and `status`.
- Flight SQL server is compatible with any Arrow Flight SQL client.
- USDT probes compile to NOPs when the `ebpf` feature is disabled.
