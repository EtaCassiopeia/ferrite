# Task 57: Partitioned Workflow Routing

**Phase**: 6 - Distribution (Future)
**Depends on**: 56 (OpenRaft integration)
**Blocks**: 58 (Multi-node recovery)
**Estimated size**: Large PR

---

## Objective

Implement hash-based partitioning of workflow IDs to nodes, fulfilling the TaskRouter trait defined in Task 53. Workflows are deterministically assigned to partitions, and partitions are assigned to nodes. When a workflow operation arrives at any node, the router determines the correct partition owner and either handles it locally or forwards it via gRPC. Partition rebalancing occurs automatically when nodes join or leave the cluster.

## What to Implement

### `ferrite-core/src/router_partitioned.rs`

#### Partition Map

```rust
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use siphasher::SipHasher;

/// Number of virtual partitions. Must be a power of 2.
/// Higher values give more granular load balancing but more metadata overhead.
const DEFAULT_NUM_PARTITIONS: u32 = 256;

/// Maps partitions to their owning nodes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionMap {
    /// Number of partitions (power of 2).
    num_partitions: u32,

    /// partition_id -> node_id mapping.
    assignments: HashMap<u32, u64>,

    /// The epoch (version) of this partition map. Incremented on every rebalance.
    epoch: u64,
}

impl PartitionMap {
    /// Create an initial partition map distributing partitions evenly across nodes.
    pub fn new(num_partitions: u32, nodes: &[u64]) -> Self {
        assert!(num_partitions.is_power_of_two(), "num_partitions must be a power of 2");
        assert!(!nodes.is_empty(), "must have at least one node");

        let mut assignments = HashMap::new();
        for partition in 0..num_partitions {
            let node_idx = partition as usize % nodes.len();
            assignments.insert(partition, nodes[node_idx]);
        }

        Self {
            num_partitions,
            assignments,
            epoch: 1,
        }
    }

    /// Determine which partition owns a workflow ID.
    pub fn partition_for(&self, workflow_id: &str) -> u32 {
        let mut hasher = SipHasher::new();
        workflow_id.hash(&mut hasher);
        let hash = hasher.finish();
        (hash % self.num_partitions as u64) as u32
    }

    /// Get the node that owns a specific partition.
    pub fn node_for_partition(&self, partition: u32) -> Option<u64> {
        self.assignments.get(&partition).copied()
    }

    /// Get the node that owns a specific workflow ID.
    pub fn node_for_workflow(&self, workflow_id: &str) -> Option<u64> {
        let partition = self.partition_for(workflow_id);
        self.node_for_partition(partition)
    }

    /// Get all partitions owned by a specific node.
    pub fn partitions_for_node(&self, node_id: u64) -> Vec<u32> {
        self.assignments.iter()
            .filter(|(_, &node)| node == node_id)
            .map(|(&partition, _)| partition)
            .collect()
    }

    /// Rebalance partitions after a node joins.
    pub fn add_node(&mut self, node_id: u64) {
        let all_nodes: Vec<u64> = {
            let mut nodes: Vec<u64> = self.assignments.values().copied().collect();
            nodes.push(node_id);
            nodes.sort();
            nodes.dedup();
            nodes
        };

        // Redistribute partitions evenly
        for partition in 0..self.num_partitions {
            let node_idx = partition as usize % all_nodes.len();
            self.assignments.insert(partition, all_nodes[node_idx]);
        }

        self.epoch += 1;
    }

    /// Rebalance partitions after a node leaves.
    /// Its partitions are redistributed among remaining nodes.
    pub fn remove_node(&mut self, node_id: u64) {
        let remaining_nodes: Vec<u64> = {
            let mut nodes: Vec<u64> = self.assignments.values()
                .copied()
                .filter(|&n| n != node_id)
                .collect();
            nodes.sort();
            nodes.dedup();
            nodes
        };

        assert!(!remaining_nodes.is_empty(), "cannot remove last node");

        // Reassign orphaned partitions round-robin
        let orphaned: Vec<u32> = self.assignments.iter()
            .filter(|(_, &n)| n == node_id)
            .map(|(&p, _)| p)
            .collect();

        for (i, partition) in orphaned.iter().enumerate() {
            let new_owner = remaining_nodes[i % remaining_nodes.len()];
            self.assignments.insert(*partition, new_owner);
        }

        self.epoch += 1;
    }
}
```

#### PartitionedRouter

```rust
use crate::router::{TaskRouter, RoutableRequest, RoutableResponse, RouterError};
use crate::consensus::NodeId;
use tonic::transport::Channel;

/// TaskRouter implementation that routes workflows to partition owners.
pub struct PartitionedRouter {
    local_node_id: u64,
    partition_map: RwLock<PartitionMap>,
    /// gRPC channels to other nodes.
    channels: RwLock<HashMap<u64, Channel>>,
    /// Node address directory.
    addresses: HashMap<u64, String>,
}

impl PartitionedRouter {
    pub async fn new(config: PartitionConfig) -> Result<Self> {
        let partition_map = PartitionMap::new(
            config.num_partitions,
            &config.members.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        );

        Ok(Self {
            local_node_id: config.local_node_id,
            partition_map: RwLock::new(partition_map),
            channels: RwLock::new(HashMap::new()),
            addresses: config.members.into_iter().collect(),
        })
    }

    /// Update the partition map (called when membership changes).
    pub fn update_partition_map(&self, new_map: PartitionMap) {
        *self.partition_map.write().unwrap() = new_map;
    }

    /// Get a gRPC channel to a remote node, creating one if needed.
    async fn get_channel(&self, node_id: u64) -> Result<Channel, RouterError> {
        if let Some(channel) = self.channels.read().unwrap().get(&node_id) {
            return Ok(channel.clone());
        }

        let addr = self.addresses.get(&node_id)
            .ok_or_else(|| RouterError::NodeUnreachable(node_id.to_string()))?;

        let channel = Channel::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_timeout(std::time::Duration::from_secs(5))
            .timeout(std::time::Duration::from_secs(30))
            .connect()
            .await
            .map_err(|e| RouterError::NodeUnreachable(format!("{node_id}: {e}")))?;

        self.channels.write().unwrap().insert(node_id, channel.clone());
        Ok(channel)
    }
}

#[async_trait]
impl TaskRouter for PartitionedRouter {
    fn route(&self, workflow_id: &str) -> NodeId {
        let map = self.partition_map.read().unwrap();
        let node = map.node_for_workflow(workflow_id)
            .unwrap_or(self.local_node_id);
        node.to_string()
    }

    async fn forward(
        &self,
        node: &NodeId,
        request: RoutableRequest,
    ) -> Result<RoutableResponse, RouterError> {
        let node_id: u64 = node.parse()
            .map_err(|_| RouterError::Internal(format!("invalid node ID: {node}")))?;

        let channel = self.get_channel(node_id).await?;

        // Create gRPC client and forward the request
        let mut client = FerriteRouterClient::new(channel);

        let grpc_request = match request {
            RoutableRequest::StartWorkflow { workflow_id, workflow_name, input } => {
                ferrite_proto::StartWorkflowRequest {
                    workflow_id,
                    workflow_name,
                    input,
                }
            }
            RoutableRequest::Signal { workflow_id, signal_name, payload } => {
                // ... map to gRPC request
                todo!()
            }
            RoutableRequest::Cancel { workflow_id } => {
                todo!()
            }
            RoutableRequest::GetStatus { workflow_id } => {
                todo!()
            }
        };

        // Send via gRPC and map response
        let response = client.start_workflow(grpc_request).await
            .map_err(|e| RouterError::Internal(e.to_string()))?;

        Ok(RoutableResponse::WorkflowStarted {
            workflow_id: response.into_inner().workflow_id,
        })
    }

    fn is_local(&self, workflow_id: &str) -> bool {
        let map = self.partition_map.read().unwrap();
        map.node_for_workflow(workflow_id) == Some(self.local_node_id)
    }

    fn known_nodes(&self) -> Vec<NodeId> {
        self.addresses.keys().map(|id| id.to_string()).collect()
    }
}
```

#### gRPC Service for Forwarded Requests

```rust
// Proto definition (ferrite-core/proto/router.proto)
//
// service FerriteRouter {
//   rpc StartWorkflow(StartWorkflowRequest) returns (StartWorkflowResponse);
//   rpc DeliverSignal(DeliverSignalRequest) returns (DeliverSignalResponse);
//   rpc CancelWorkflow(CancelWorkflowRequest) returns (CancelWorkflowResponse);
//   rpc GetWorkflowStatus(GetStatusRequest) returns (GetStatusResponse);
// }

/// gRPC server that handles forwarded workflow requests.
pub struct FerriteRouterService {
    engine: Arc<Engine>,
}

#[tonic::async_trait]
impl FerriteRouter for FerriteRouterService {
    async fn start_workflow(
        &self,
        request: tonic::Request<StartWorkflowRequest>,
    ) -> Result<tonic::Response<StartWorkflowResponse>, tonic::Status> {
        let req = request.into_inner();
        let input: serde_json::Value = serde_json::from_slice(&req.input)
            .map_err(|e| tonic::Status::invalid_argument(e.to_string()))?;

        self.engine.start_workflow(&req.workflow_id, &req.workflow_name, input)
            .await
            .map_err(|e| tonic::Status::internal(e.to_string()))?;

        Ok(tonic::Response::new(StartWorkflowResponse {
            workflow_id: req.workflow_id,
        }))
    }

    // ... other RPC implementations
}
```

### Engine Integration

Modify the Engine to use the router for workflow operations:

```rust
// In engine.rs
impl Engine {
    pub async fn start_workflow<I: Serialize>(
        &self,
        workflow_id: &str,
        workflow_name: &str,
        input: I,
    ) -> Result<WorkflowHandle> {
        // Check if this workflow should be handled locally
        if self.router.is_local(workflow_id) {
            // Handle locally (existing path)
            self.start_workflow_local(workflow_id, workflow_name, input).await
        } else {
            // Forward to the owning node
            let node = self.router.route(workflow_id);
            let input_bytes = serde_json::to_vec(&input)?;
            let response = self.router.forward(&node, RoutableRequest::StartWorkflow {
                workflow_id: workflow_id.to_string(),
                workflow_name: workflow_name.to_string(),
                input: input_bytes,
            }).await?;
            // Return a remote handle that polls the remote node for results
            Ok(WorkflowHandle::remote(workflow_id, node))
        }
    }
}
```

## Design Notes

- **Hash-based partitioning with SipHash**: SipHash provides good distribution and is DoS-resistant. The partition count is a power of 2 for fast modulo operations. 256 partitions is a reasonable default -- enough granularity for clusters up to ~50 nodes.

- **Partition map as replicated state**: The partition map is replicated via Raft consensus. When a node joins or leaves, the leader proposes a new partition map. All nodes apply the same map, ensuring consistent routing.

- **Two-tier mapping**: workflow_id -> partition (via hash, immutable) -> node (via partition map, mutable). This separation means workflows never need to be re-hashed; only the partition-to-node mapping changes on rebalance.

- **Forwarding is transparent**: From the user's perspective, they can start a workflow on any node. The router silently forwards to the correct owner. This is important for load balancers that distribute requests round-robin.

- **gRPC for forwarding**: The same gRPC infrastructure used for Raft RPCs is reused for workflow forwarding. This keeps the dependency set small and the network protocol consistent.

- **Partition rebalancing is minimal disruption**: When a node leaves, only its partitions are redistributed. Existing assignments for healthy nodes don't change. This minimizes the number of workflows that need to be migrated.

- **Remote WorkflowHandle**: When a workflow is forwarded, the returned handle polls the remote node for the result. This is a new handle type that wraps gRPC calls instead of local channels.

## Acceptance Criteria

- [ ] `PartitionMap` correctly hashes workflow IDs to partitions
- [ ] `PartitionMap` distributes partitions evenly across nodes
- [ ] `PartitionedRouter` implements `TaskRouter` trait
- [ ] `route()` returns the correct owning node for a workflow ID
- [ ] `is_local()` correctly identifies local vs. remote workflows
- [ ] `forward()` sends requests to remote nodes via gRPC
- [ ] gRPC router service handles forwarded requests
- [ ] Node join triggers partition rebalancing
- [ ] Node leave triggers partition redistribution
- [ ] Partition map epoch tracks version for consistency
- [ ] Engine transparently routes operations through the router
- [ ] Integration test: 3-node cluster, workflow started on non-owner node, forwarded correctly
- [ ] Integration test: node added, partitions rebalanced, new workflows routed to new node
- [ ] Integration test: node removed, orphaned partitions redistributed
- [ ] Hash distribution is uniform (chi-squared test on 10K workflow IDs)
