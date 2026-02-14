# Task 56: OpenRaft Integration

**Phase**: 6 - Distribution (Future)
**Depends on**: 53 (ConsensusProvider and TaskRouter trait definitions)
**Blocks**: 57 (Partitioned workflow routing), 58 (Multi-node recovery)
**Estimated size**: X-Large PR

---

## Objective

Implement the ConsensusProvider trait using OpenRaft, a Raft consensus library for Rust. This provides replicated, linearizable state for ferrite's journal, workflow records, timers, and signals. Every state mutation is proposed to the Raft log, replicated to a majority of nodes, and then applied to the local Backend. This is the foundation for all distributed features in Phase 6.

## What to Implement

### `ferrite-core/src/raft/mod.rs`

Module structure:

```rust
pub mod log_storage;
pub mod state_machine;
pub mod network;
pub mod config;

pub use config::RaftConfig;
```

### `ferrite-core/src/raft/config.rs`

```rust
use openraft::Config as OpenRaftConfig;

/// Configuration for the Raft consensus layer.
pub struct RaftConfig {
    /// This node's unique identifier.
    pub node_id: u64,

    /// Addresses of all nodes in the cluster.
    /// Format: `[(node_id, "host:port"), ...]`
    pub members: Vec<(u64, String)>,

    /// Raft heartbeat interval.
    pub heartbeat_interval_ms: u64,

    /// Raft election timeout range.
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,

    /// Maximum entries per append-entries RPC.
    pub max_payload_entries: u64,
}

impl RaftConfig {
    pub fn to_openraft_config(&self) -> OpenRaftConfig {
        OpenRaftConfig {
            heartbeat_interval: self.heartbeat_interval_ms,
            election_timeout_min: self.election_timeout_min_ms,
            election_timeout_max: self.election_timeout_max_ms,
            max_payload_entries: self.max_payload_entries,
            ..Default::default()
        }
    }
}
```

### `ferrite-core/src/raft/log_storage.rs`

Implements OpenRaft's `RaftLogStorage` trait, storing Raft log entries in the Backend:

```rust
use openraft::storage::{RaftLogStorage, LogState};
use openraft::{Entry, LogId, Vote};

/// Ferrite's implementation of Raft log storage.
///
/// Raft log entries are stored in a dedicated table in the Backend.
/// This is separate from the workflow journal -- the Raft log contains
/// ConsensusEntry values that, when applied, produce journal writes.
pub struct FerriteLogStorage {
    backend: Arc<dyn Backend>,
    // In-memory cache of recent log entries for fast access
    cache: RwLock<BTreeMap<u64, Entry<FerriteTypeConfig>>>,
    vote: RwLock<Option<Vote<u64>>>,
}

impl FerriteLogStorage {
    pub fn new(backend: Arc<dyn Backend>) -> Self {
        Self {
            backend,
            cache: RwLock::new(BTreeMap::new()),
            vote: RwLock::new(None),
        }
    }
}

#[async_trait]
impl RaftLogStorage<FerriteTypeConfig> for FerriteLogStorage {
    async fn get_log_state(&mut self) -> Result<LogState<FerriteTypeConfig>, StorageError> {
        // Read last log ID and last purged log ID from backend
        let last_log = self.backend.get_raft_last_log_id().await
            .map_err(|e| StorageError::IO { source: e.into() })?;
        let last_purged = self.backend.get_raft_last_purged().await
            .map_err(|e| StorageError::IO { source: e.into() })?;
        Ok(LogState { last_log_id: last_log, last_purged_log_id: last_purged })
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), StorageError> {
        self.backend.save_raft_vote(vote).await
            .map_err(|e| StorageError::IO { source: e.into() })?;
        *self.vote.write().unwrap() = Some(vote.clone());
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, StorageError> {
        let cached = self.vote.read().unwrap().clone();
        if cached.is_some() {
            return Ok(cached);
        }
        self.backend.read_raft_vote().await
            .map_err(|e| StorageError::IO { source: e.into() })
    }

    async fn append<I>(&mut self, entries: I, callback: openraft::storage::LogFlushed<FerriteTypeConfig>)
    -> Result<(), StorageError>
    where
        I: IntoIterator<Item = Entry<FerriteTypeConfig>> + Send,
    {
        let entries: Vec<_> = entries.into_iter().collect();

        // Persist to backend
        for entry in &entries {
            self.backend.append_raft_log_entry(entry).await
                .map_err(|e| StorageError::IO { source: e.into() })?;
        }

        // Update cache
        let mut cache = self.cache.write().unwrap();
        for entry in entries {
            cache.insert(entry.log_id.index, entry);
        }

        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> Result<(), StorageError> {
        self.backend.truncate_raft_log(log_id.index).await
            .map_err(|e| StorageError::IO { source: e.into() })?;

        let mut cache = self.cache.write().unwrap();
        cache.split_off(&log_id.index);
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId<u64>) -> Result<(), StorageError> {
        self.backend.purge_raft_log(log_id.index).await
            .map_err(|e| StorageError::IO { source: e.into() })?;

        let mut cache = self.cache.write().unwrap();
        *cache = cache.split_off(&(log_id.index + 1));
        Ok(())
    }
}
```

### `ferrite-core/src/raft/state_machine.rs`

Applies committed Raft entries to the local Backend:

```rust
use openraft::storage::RaftStateMachine;
use crate::consensus::ConsensusEntry;

/// Ferrite's Raft state machine.
///
/// When a ConsensusEntry is committed (replicated to a majority),
/// the state machine applies it to the local Backend. This is where
/// journal appends, workflow status changes, timer events, and signal
/// deliveries actually happen.
pub struct FerriteStateMachine {
    backend: Arc<dyn Backend>,
    last_applied: RwLock<Option<LogId<u64>>>,
    snapshot_index: RwLock<u64>,
}

impl FerriteStateMachine {
    pub fn new(backend: Arc<dyn Backend>) -> Self {
        Self {
            backend,
            last_applied: RwLock::new(None),
            snapshot_index: RwLock::new(0),
        }
    }
}

#[async_trait]
impl RaftStateMachine<FerriteTypeConfig> for FerriteStateMachine {
    async fn applied_state(&mut self)
    -> Result<(Option<LogId<u64>>, StoredMembership<u64, ()>), StorageError>
    {
        let last_applied = self.last_applied.read().unwrap().clone();
        let membership = self.backend.get_raft_membership().await
            .map_err(|e| StorageError::IO { source: e.into() })?;
        Ok((last_applied, membership))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<FerriteResponse>, StorageError>
    where
        I: IntoIterator<Item = Entry<FerriteTypeConfig>> + Send,
    {
        let mut responses = Vec::new();

        for entry in entries {
            let log_id = entry.log_id;

            match entry.payload {
                EntryPayload::Normal(consensus_entry) => {
                    let response = self.apply_entry(consensus_entry).await
                        .map_err(|e| StorageError::IO { source: e.into() })?;
                    responses.push(response);
                }
                EntryPayload::Membership(membership) => {
                    self.backend.save_raft_membership(&membership).await
                        .map_err(|e| StorageError::IO { source: e.into() })?;
                    responses.push(FerriteResponse::Ok);
                }
                _ => {
                    responses.push(FerriteResponse::Ok);
                }
            }

            *self.last_applied.write().unwrap() = Some(log_id);
        }

        Ok(responses)
    }

    // Snapshot methods for log compaction...
}

impl FerriteStateMachine {
    async fn apply_entry(&self, entry: ConsensusEntry) -> Result<FerriteResponse> {
        match entry {
            ConsensusEntry::JournalAppend { workflow_id, seq, entry_type, data } => {
                let journal_entry: JournalEntry = deserialize(&data)?;
                self.backend.append_journal_entry(&workflow_id, &journal_entry).await?;
                Ok(FerriteResponse::Ok)
            }
            ConsensusEntry::WorkflowStatusChange { workflow_id, to, .. } => {
                let status = WorkflowStatus::from_str(&to)?;
                self.backend.update_workflow_status(&workflow_id, status).await?;
                Ok(FerriteResponse::Ok)
            }
            ConsensusEntry::TimerEvent { timer_id, workflow_id, event_type } => {
                match event_type {
                    TimerEventType::Created => {
                        // Timer creation applied to backend
                    }
                    TimerEventType::Fired => {
                        // Timer fired, resume workflow
                    }
                    TimerEventType::Cancelled => {
                        // Timer cancelled
                    }
                }
                Ok(FerriteResponse::Ok)
            }
            ConsensusEntry::SignalDelivery { workflow_id, signal_name, payload } => {
                self.backend.deliver_signal(&workflow_id, &signal_name, &payload).await?;
                Ok(FerriteResponse::Ok)
            }
        }
    }
}
```

### `ferrite-core/src/raft/network.rs`

Raft network transport using tonic gRPC:

```rust
use openraft::network::{RaftNetwork, RaftNetworkFactory};
use tonic::transport::Channel;

/// gRPC-based Raft network transport.
pub struct FerriteRaftNetwork {
    channels: RwLock<HashMap<u64, Channel>>,
    addresses: HashMap<u64, String>,
}

impl FerriteRaftNetwork {
    pub fn new(members: Vec<(u64, String)>) -> Self {
        Self {
            channels: RwLock::new(HashMap::new()),
            addresses: members.into_iter().collect(),
        }
    }

    async fn get_channel(&self, target: u64) -> Result<Channel> {
        // Lazy connection establishment with caching
        if let Some(channel) = self.channels.read().unwrap().get(&target) {
            return Ok(channel.clone());
        }

        let addr = self.addresses.get(&target)
            .ok_or_else(|| anyhow::anyhow!("unknown node {target}"))?;

        let channel = Channel::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await?;

        self.channels.write().unwrap().insert(target, channel.clone());
        Ok(channel)
    }
}

#[async_trait]
impl RaftNetworkFactory<FerriteTypeConfig> for FerriteRaftNetwork {
    type Network = FerriteRaftConnection;

    async fn new_client(&mut self, target: u64, _node: &()) -> Self::Network {
        FerriteRaftConnection {
            target,
            channel: self.get_channel(target).await.ok(),
        }
    }
}

pub struct FerriteRaftConnection {
    target: u64,
    channel: Option<Channel>,
}

#[async_trait]
impl RaftNetwork<FerriteTypeConfig> for FerriteRaftConnection {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<FerriteTypeConfig>,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<FerriteTypeConfig>> {
        // Serialize and send via gRPC
        let channel = self.channel.as_ref()
            .ok_or_else(|| RPCError::Unreachable(Unreachable::new(&self.target)))?;
        // ... gRPC call
        todo!()
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<FerriteTypeConfig>,
    ) -> Result<InstallSnapshotResponse<u64>, RPCError<FerriteTypeConfig>> {
        todo!()
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
    ) -> Result<VoteResponse<u64>, RPCError<FerriteTypeConfig>> {
        todo!()
    }
}
```

### `ferrite-core/src/consensus_raft.rs`

The ConsensusProvider implementation backed by OpenRaft:

```rust
use openraft::Raft;
use crate::consensus::{ConsensusProvider, ConsensusEntry, ConsensusError, NodeId};

/// ConsensusProvider implementation using OpenRaft.
pub struct OpenRaftConsensus {
    raft: Raft<FerriteTypeConfig>,
    node_id: u64,
}

impl OpenRaftConsensus {
    pub async fn new(config: RaftConfig) -> Result<Self> {
        let openraft_config = Arc::new(config.to_openraft_config());
        let log_storage = FerriteLogStorage::new(backend.clone());
        let state_machine = FerriteStateMachine::new(backend.clone());
        let network = FerriteRaftNetwork::new(config.members.clone());

        let raft = Raft::new(
            config.node_id,
            openraft_config,
            network,
            log_storage,
            state_machine,
        ).await?;

        // Initialize cluster if this is the first node
        if config.members.len() == 1 {
            let members = config.members.iter().map(|(id, _)| (*id, ())).collect();
            raft.initialize(members).await?;
        }

        Ok(Self {
            raft,
            node_id: config.node_id,
        })
    }
}

#[async_trait]
impl ConsensusProvider for OpenRaftConsensus {
    async fn propose(&self, entry: ConsensusEntry) -> Result<(), ConsensusError> {
        let result = self.raft.client_write(entry).await;
        match result {
            Ok(_) => Ok(()),
            Err(e) => {
                if let Some(forward) = e.forward_to_leader() {
                    Err(ConsensusError::NotLeader {
                        leader: forward.leader_id.map(|id| id.to_string()),
                    })
                } else {
                    Err(ConsensusError::Internal(e.to_string()))
                }
            }
        }
    }

    fn is_leader(&self) -> bool {
        self.raft.current_leader().map(|l| l == self.node_id).unwrap_or(false)
    }

    fn node_id(&self) -> &NodeId {
        // Store as string on construction to avoid repeated allocation
        &self.node_id.to_string()
    }

    fn leader_id(&self) -> Option<NodeId> {
        self.raft.current_leader().map(|l| l.to_string())
    }
}
```

### Backend Extensions

New methods needed on the Backend trait for Raft storage:

```rust
// Additions to ferrite-core/src/backend.rs
#[async_trait]
pub trait Backend: Send + Sync + 'static {
    // ... existing methods ...

    // Raft log storage
    async fn append_raft_log_entry(&self, entry: &RaftLogEntry) -> Result<()>;
    async fn get_raft_last_log_id(&self) -> Result<Option<LogId>>;
    async fn get_raft_last_purged(&self) -> Result<Option<LogId>>;
    async fn truncate_raft_log(&self, from_index: u64) -> Result<()>;
    async fn purge_raft_log(&self, up_to_index: u64) -> Result<()>;

    // Raft vote storage
    async fn save_raft_vote(&self, vote: &Vote) -> Result<()>;
    async fn read_raft_vote(&self) -> Result<Option<Vote>>;

    // Raft membership storage
    async fn save_raft_membership(&self, membership: &Membership) -> Result<()>;
    async fn get_raft_membership(&self) -> Result<Membership>;
}
```

## Design Notes

- **OpenRaft as the consensus library**: OpenRaft is a well-maintained, async-native Raft implementation in Rust. It separates storage, state machine, and network into distinct traits, which maps cleanly onto ferrite's architecture.

- **ConsensusEntry is the Raft payload**: Every state mutation is wrapped in a ConsensusEntry and proposed to Raft. Raft replicates it, and the state machine applies it to the Backend. This ensures all nodes see the same sequence of state changes.

- **State machine applies to Backend**: The FerriteStateMachine does not maintain its own state -- it applies entries to the existing Backend (SQLite or Postgres). This means the Backend is the source of truth, and Raft ensures consistency across nodes.

- **gRPC for Raft network**: tonic provides a robust, async gRPC implementation. The Raft RPCs (AppendEntries, InstallSnapshot, Vote) are simple request-response patterns that map well to gRPC unary calls.

- **Lazy channel creation**: gRPC channels are created on first use and cached. This avoids connection storms on startup and handles nodes joining later.

- **Feature-gated**: All Raft-related code should be behind a `"distributed"` feature flag. Single-node users never compile OpenRaft, tonic, or any distribution code.

- **Backend trait extension**: The Raft storage methods are added to the Backend trait. For single-node deployments (SQLite without Raft), these methods can return `Err(Unsupported)` or panic. They are only called when the distributed feature is active.

## Acceptance Criteria

- [ ] `FerriteLogStorage` implements OpenRaft's `RaftLogStorage` trait
- [ ] `FerriteStateMachine` implements OpenRaft's `RaftStateMachine` trait
- [ ] State machine correctly applies ConsensusEntry variants to Backend
- [ ] gRPC network transport connects nodes and handles Raft RPCs
- [ ] `OpenRaftConsensus` implements `ConsensusProvider` trait from Task 53
- [ ] Leader election works with 3-node cluster
- [ ] Log replication works: propose on leader, verify on followers
- [ ] `propose()` returns `NotLeader` error when called on follower
- [ ] Node restart replays Raft log and catches up
- [ ] Feature-gated behind `"distributed"` feature flag
- [ ] Integration test: 3-node cluster, propose entries, verify replication
- [ ] Integration test: kill leader, verify new leader elected
- [ ] Integration test: partition healing, follower catches up
- [ ] Backend trait extended with Raft storage methods
- [ ] Postgres backend implements Raft storage methods
