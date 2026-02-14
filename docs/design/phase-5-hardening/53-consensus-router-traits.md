# Task 53: ConsensusProvider and TaskRouter Trait Definitions

**Phase**: 5 - Hardening & Production
**Depends on**: Phase 3 (AI Agent Integration), Phase 4 (Observability)
**Blocks**: 54 (API documentation), Phase 6 (Distribution)
**Estimated size**: Small PR

---

## Objective

Define the API-only trait boundaries that will enable future distribution (Phase 6) without implementing any actual distributed behavior. ConsensusProvider abstracts over consensus algorithms (Raft, Paxos, etc.), and TaskRouter abstracts over workflow-to-node routing. Both traits ship with no-op implementations (NoOpConsensus, LocalRouter) that preserve current single-node behavior. This is a seam -- the architecture is ready for distribution, but no distributed code exists yet.

## What to Implement

### `ferrite-core/src/consensus.rs`

```rust
use async_trait::async_trait;
use serde::{Serialize, Deserialize};

/// Unique identifier for a node in the cluster.
pub type NodeId = String;

/// An entry proposed to the consensus log.
/// This is the unit of replication -- every state change goes through consensus.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ConsensusEntry {
    /// A journal entry was appended.
    JournalAppend {
        workflow_id: String,
        seq: u64,
        entry_type: String,
        data: Vec<u8>,
    },
    /// A workflow's status changed.
    WorkflowStatusChange {
        workflow_id: String,
        from: String,
        to: String,
    },
    /// A timer was created or fired.
    TimerEvent {
        timer_id: String,
        workflow_id: String,
        event_type: TimerEventType,
    },
    /// A signal was delivered to a workflow.
    SignalDelivery {
        workflow_id: String,
        signal_name: String,
        payload: Vec<u8>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TimerEventType {
    Created,
    Fired,
    Cancelled,
}

/// Trait for consensus providers.
///
/// In single-node mode, this is a no-op (NoOpConsensus).
/// In distributed mode, this is backed by a Raft implementation (e.g., OpenRaft).
///
/// The consensus provider is responsible for:
/// 1. Proposing entries to the replicated log
/// 2. Reporting leadership status
///
/// All state mutations in ferrite go through `propose()` before being applied
/// to the local Backend. This ensures all nodes see the same sequence of events.
#[async_trait]
pub trait ConsensusProvider: Send + Sync + 'static {
    /// Propose an entry to the consensus log.
    /// Returns when the entry is committed (replicated to a majority).
    /// In single-node mode, this returns immediately.
    async fn propose(&self, entry: ConsensusEntry) -> Result<(), ConsensusError>;

    /// Check if this node is the current leader.
    /// In single-node mode, always returns true.
    fn is_leader(&self) -> bool;

    /// Get this node's ID.
    fn node_id(&self) -> &NodeId;

    /// Get the current leader's node ID, if known.
    fn leader_id(&self) -> Option<NodeId>;
}

/// Errors from the consensus layer.
#[derive(Debug, thiserror::Error)]
pub enum ConsensusError {
    #[error("not the leader (leader is {leader:?})")]
    NotLeader { leader: Option<NodeId> },

    #[error("consensus timeout after {0:?}")]
    Timeout(std::time::Duration),

    #[error("consensus internal error: {0}")]
    Internal(String),
}

/// No-op consensus provider for single-node deployments.
/// All proposals succeed immediately. This node is always the leader.
pub struct NoOpConsensus {
    node_id: NodeId,
}

impl NoOpConsensus {
    pub fn new() -> Self {
        Self {
            node_id: "local".to_string(),
        }
    }
}

impl Default for NoOpConsensus {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl ConsensusProvider for NoOpConsensus {
    async fn propose(&self, _entry: ConsensusEntry) -> Result<(), ConsensusError> {
        // Single node: no replication needed, always succeeds
        Ok(())
    }

    fn is_leader(&self) -> bool {
        true // Single node is always leader
    }

    fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    fn leader_id(&self) -> Option<NodeId> {
        Some(self.node_id.clone())
    }
}
```

### `ferrite-core/src/router.rs`

```rust
use async_trait::async_trait;
use super::consensus::NodeId;

/// Request that can be routed to a specific node.
#[derive(Debug, Clone)]
pub enum RoutableRequest {
    StartWorkflow {
        workflow_id: String,
        workflow_name: String,
        input: Vec<u8>,
    },
    Signal {
        workflow_id: String,
        signal_name: String,
        payload: Vec<u8>,
    },
    Cancel {
        workflow_id: String,
    },
    GetStatus {
        workflow_id: String,
    },
}

/// Response from a routed request.
#[derive(Debug, Clone)]
pub enum RoutableResponse {
    WorkflowStarted { workflow_id: String },
    SignalDelivered,
    Cancelled,
    Status { workflow_id: String, status: String },
    Error(String),
}

/// Trait for routing workflow operations to the correct node.
///
/// In single-node mode, this always routes to the local node (LocalRouter).
/// In distributed mode, this uses consistent hashing or range partitioning
/// to route workflow IDs to their owning partition leader.
///
/// The TaskRouter is consulted for every workflow operation. If the operation
/// should be handled locally, it returns the local node ID. If it should be
/// forwarded, it handles the forwarding transparently.
#[async_trait]
pub trait TaskRouter: Send + Sync + 'static {
    /// Determine which node owns a given workflow ID.
    fn route(&self, workflow_id: &str) -> NodeId;

    /// Forward a request to a remote node.
    /// Returns the response from the remote node.
    /// In single-node mode, this is never called (all routes are local).
    async fn forward(
        &self,
        node: &NodeId,
        request: RoutableRequest,
    ) -> Result<RoutableResponse, RouterError>;

    /// Check if a workflow ID is owned by the local node.
    fn is_local(&self, workflow_id: &str) -> bool;

    /// Get the list of all known nodes in the cluster.
    fn known_nodes(&self) -> Vec<NodeId>;
}

/// Errors from the routing layer.
#[derive(Debug, thiserror::Error)]
pub enum RouterError {
    #[error("node {0} is unreachable")]
    NodeUnreachable(NodeId),

    #[error("request timed out forwarding to {0}")]
    Timeout(NodeId),

    #[error("routing error: {0}")]
    Internal(String),
}

/// Local-only router for single-node deployments.
/// All workflows route to the local node. Forward is never called.
pub struct LocalRouter {
    node_id: NodeId,
}

impl LocalRouter {
    pub fn new() -> Self {
        Self {
            node_id: "local".to_string(),
        }
    }
}

impl Default for LocalRouter {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl TaskRouter for LocalRouter {
    fn route(&self, _workflow_id: &str) -> NodeId {
        self.node_id.clone() // Everything is local
    }

    async fn forward(
        &self,
        node: &NodeId,
        _request: RoutableRequest,
    ) -> Result<RoutableResponse, RouterError> {
        // Should never be called in single-node mode
        Err(RouterError::Internal(format!(
            "LocalRouter cannot forward to {node} -- single-node mode"
        )))
    }

    fn is_local(&self, _workflow_id: &str) -> bool {
        true // Everything is local
    }

    fn known_nodes(&self) -> Vec<NodeId> {
        vec![self.node_id.clone()]
    }
}
```

### Engine Integration Point

Show where these traits plug into the Engine (API only, no behavioral change):

```rust
// ferrite-core/src/engine.rs (modifications)

pub struct EngineBuilder {
    backend: Option<Arc<dyn Backend>>,
    consensus: Option<Arc<dyn ConsensusProvider>>,
    router: Option<Arc<dyn TaskRouter>>,
    // ... existing fields
}

impl EngineBuilder {
    /// Set the consensus provider. Defaults to NoOpConsensus.
    pub fn consensus(mut self, consensus: impl ConsensusProvider) -> Self {
        self.consensus = Some(Arc::new(consensus));
        self
    }

    /// Set the task router. Defaults to LocalRouter.
    pub fn router(mut self, router: impl TaskRouter) -> Self {
        self.router = Some(Arc::new(router));
        self
    }

    pub async fn build(self) -> Result<Engine> {
        let consensus = self.consensus.unwrap_or_else(|| Arc::new(NoOpConsensus::new()));
        let router = self.router.unwrap_or_else(|| Arc::new(LocalRouter::new()));
        // ... rest of build
    }
}
```

### `ferrite-core/src/lib.rs` exports

```rust
pub mod consensus;
pub mod router;

pub use consensus::{ConsensusProvider, ConsensusEntry, ConsensusError, NoOpConsensus, NodeId};
pub use router::{TaskRouter, RoutableRequest, RoutableResponse, RouterError, LocalRouter};
```

## Design Notes

- **API-only, no behavior change**: This task defines traits and no-op implementations. The Engine continues to work exactly as before. The NoOpConsensus and LocalRouter are zero-cost abstractions that the compiler can inline away.

- **ConsensusEntry as the unit of replication**: Every state mutation (journal append, status change, timer event, signal delivery) is expressed as a ConsensusEntry. In distributed mode, these entries go through Raft before being applied. In single-node mode, they're applied directly.

- **TaskRouter separates routing from execution**: The Engine doesn't need to know whether a workflow is local or remote. It asks the router, and the router either says "handle it locally" or forwards it. This clean separation makes distribution transparent.

- **Prepared for Phase 6**: Task 56 (OpenRaft integration) implements ConsensusProvider. Task 57 (Partitioned routing) implements TaskRouter. These traits are designed to be implementable without changing the Engine's core logic.

- **NodeId as String**: Using a simple String rather than a structured type keeps the API flexible. In Phase 6, node IDs could be URIs, UUIDs, or hostnames.

- **Default to no-op in builder**: The Engine builder defaults to NoOpConsensus and LocalRouter. Users who don't configure distribution get exactly the same behavior as before, with zero overhead.

## Acceptance Criteria

- [ ] `ConsensusProvider` trait defined with `propose()` and `is_leader()` methods
- [ ] `ConsensusEntry` enum covers all state mutation types
- [ ] `NoOpConsensus` implements ConsensusProvider (always leader, propose succeeds)
- [ ] `TaskRouter` trait defined with `route()`, `forward()`, and `is_local()` methods
- [ ] `RoutableRequest` and `RoutableResponse` enums cover all workflow operations
- [ ] `LocalRouter` implements TaskRouter (everything is local)
- [ ] `ConsensusError` and `RouterError` error types defined
- [ ] Engine builder accepts optional consensus and router
- [ ] Engine defaults to NoOpConsensus and LocalRouter
- [ ] All existing tests pass unchanged (no behavioral change)
- [ ] `cargo doc` produces documentation for all new types
- [ ] Unit test: NoOpConsensus always returns Ok and is_leader=true
- [ ] Unit test: LocalRouter always returns local node and is_local=true
