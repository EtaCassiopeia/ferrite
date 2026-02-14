# Phase 6: Distribution (Future)

**Goal**: Transform ferrite from a single-node embedded library into a distributed durable execution system with consensus-based replication, partitioned workflow routing, multi-node recovery, and production observability via eBPF.

**Duration estimate**: Weeks 18-24+

**Depends on**: Phase 5 (Hardening & Production) complete

**Deliverable**: A multi-node ferrite cluster where workflows are partitioned across nodes, state is replicated via Raft consensus, node failures trigger automatic recovery of orphaned workflows by surviving nodes, and a companion eBPF tool provides zero-overhead production observability. This phase is marked as **Future** -- it extends ferrite beyond its initial single-node design into a distributed system.

---

## Tasks (in order)

| # | Task | Depends On | Key Files |
|---|------|-----------|-----------|
| 56 | [OpenRaft integration](./56-openraft-integration.md) | 53 (ConsensusProvider trait) | `ferrite-core/src/raft/`, `ferrite-core/src/consensus_raft.rs` |
| 57 | [Partitioned workflow routing](./57-partitioned-routing.md) | 56 | `ferrite-core/src/router_partitioned.rs` |
| 58 | [Multi-node recovery](./58-multi-node-recovery.md) | 56, 57 | `ferrite-core/src/recovery_distributed.rs` |
| 59 | [ferrite-trace eBPF companion tool](./59-ferrite-trace-ebpf.md) | 47 (USDT probes) | `ferrite-trace/src/main.rs` |

---

## Dependency Graph

```
Phase 5 (complete)
  │
  ├─ 53 (ConsensusProvider / TaskRouter traits)
  │    │
  │    └─ 56 (OpenRaft integration -- implements ConsensusProvider)
  │         │
  │         ├─ 57 (Partitioned routing -- implements TaskRouter)
  │         │    │
  │         │    └─ 58 (Multi-node recovery)
  │         │
  │         └─ 58 (Multi-node recovery -- also depends on 56 directly)
  │
  └─ 47 (USDT probes from Phase 4)
       │
       └─ 59 (ferrite-trace eBPF tool -- independent of 56-58)
```

---

## Exit Criteria

After completing Phase 6, the following must hold:

### Multi-Node Cluster

```rust
// Node 1
let engine = Engine::builder()
    .backend(PostgresBackend::connect("postgres://db/ferrite").await?)
    .consensus(OpenRaftConsensus::new(raft_config_node1).await?)
    .router(PartitionedRouter::new(partition_config).await?)
    .build()
    .await?;

engine.register("my_workflow", my_workflow);
engine.start().await?;

// Node 2 (same code, different config)
let engine = Engine::builder()
    .backend(PostgresBackend::connect("postgres://db/ferrite").await?)
    .consensus(OpenRaftConsensus::new(raft_config_node2).await?)
    .router(PartitionedRouter::new(partition_config).await?)
    .build()
    .await?;

engine.register("my_workflow", my_workflow);
engine.start().await?;
```

- Workflows are automatically partitioned across nodes.
- Starting a workflow on any node routes it to the correct partition leader.
- Journal writes are replicated via Raft before acknowledgment.

### Node Failure Recovery

```
[Node A] owns partitions 0-3, running workflows wf-1, wf-2, wf-3
[Node B] owns partitions 4-7, running workflows wf-4, wf-5

Node A crashes.

[Node B] detects failure via Raft heartbeat timeout.
[Node B] takes ownership of partitions 0-3.
[Node B] runs recovery for wf-1, wf-2, wf-3.
[Node B] continues executing all 5 workflows.
```

- Partition reassignment happens automatically.
- Fencing tokens prevent split-brain execution.
- Recovered workflows replay from the replicated journal.

### eBPF Observability

```bash
$ ferrite-trace --pid 12345

 Workflow         Step         Latency    Status
 ────────────────────────────────────────────────
 order-123        validate     1.2ms      OK
 order-123        charge       45.3ms     OK
 order-456        validate     0.8ms      Running

 Journal writes/sec:  1,247
 Active workflows:    23
 Timer polls/sec:     100
```

- Zero overhead when not attached.
- Real-time visibility into production workflows.
- No code changes required in the ferrite application.
