//! RPC-facing network shim and per-worker execution components.
//!
//! Inspired by reth_node_ethereum crate. TN does not run reth's devp2p networking, but reth's
//! RPC builder needs `NetworkInfo`/`PeersInfo` implementations to serve the `net`, `web3`, and
//! `eth` namespaces. [`WorkerNetwork`] is that shim: it answers with the chain id, a
//! status headed at the canonical tip, and a peer count that a background task refreshes every 15
//! seconds by polling the worker's libp2p network handle. The reth-specific node record and ENR
//! are deliberate no-ops. The chain spec is held behind an `Arc`, so cloning the shim is cheap.
//!
//! [`WorkerComponents`] bundles what the node keeps per worker: the retained RPC handle,
//! the worker's transaction pool, and the [`WorkerNetwork`] (retained so the node can start its
//! peer-count task once the worker's swarm exists, and drive its sync flags).

use crate::{ChainSpec, RethEnv, WorkerTxPool};
use enr::secp256k1::SecretKey;
use futures::{FutureExt as _, StreamExt as _};
use jsonrpsee::{core::RpcResult, types::ErrorObjectOwned};
use parking_lot::RwLock;
use reth_chainspec::ChainSpec as RethChainSpec;
use reth_network_api::{EthProtocolInfo, NetworkError, NetworkInfo, NetworkStatus, PeersInfo};
use reth_network_peers::{Enr, NodeRecord, PeerId as RethPeerId};
use reth_rpc_builder::RpcServerHandle;
use std::{
    net::{IpAddr, SocketAddr},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tn_types::{TaskSpawner, MIN_PROTOCOL_BASE_FEE};
use tn_worker::WorkerNetworkHandle;

/// Execution components on a per-worker basis.
#[derive(Debug)]
pub struct WorkerComponents {
    /// The RPC listeners retained across worker-count changes until process shutdown.
    rpc_handle: RpcServerHandle,
    /// The worker's transaction pool.
    pool: WorkerTxPool,
    /// Relay late admissions to worker 0 while this worker has no batch builder.
    pool_handoff: Option<tokio::task::JoinHandle<()>>,
    /// The RPC network shim, kept so the node can start its peer-count task and update its
    /// sync flags.
    network: WorkerNetwork,
}

impl WorkerComponents {
    /// Create a new instance of [Self].
    pub fn new(rpc_handle: RpcServerHandle, pool: WorkerTxPool, network: WorkerNetwork) -> Self {
        Self { rpc_handle, pool, pool_handoff: None, network }
    }

    /// Return the RPC handle only while this worker is active.
    pub fn rpc_handle(&self) -> Option<&RpcServerHandle> {
        self.network.rpc_admission.is_active().then_some(&self.rpc_handle)
    }

    /// Close admission and hand all admitted transactions to an active worker.
    ///
    /// A removed worker has no batch builder. Close admission before updating its shim and fee.
    /// Keep its listeners bound: jsonrpsee's graceful stop can retain a listener indefinitely
    /// while an unfinished HTTP request drains, preventing a fixed-port reactivation (#1505).
    /// Read-only RPC queries remain available while transaction submissions are rejected.
    ///
    /// Subscribe to admissions before the gate closes, because a submission that passed the gate
    /// can still land after it. A spawned relay drains the pool once and then hands every late
    /// admission to `destination`, so the caller never waits on the pool size. A relay still alive
    /// from an earlier epoch keeps running. The empty pool survives for reactivation. Parked
    /// transactions are migrated under the destination fee, even if the removed slot's fallback
    /// fee promotes them locally.
    pub fn deactivate(&mut self, destination: &WorkerTxPool) {
        let relay_needed = self.pool_handoff.as_ref().is_none_or(|task| task.is_finished());
        let admissions = relay_needed.then(|| self.pool.admitted_transactions());
        self.network.rpc_admission.set_state(WorkerRpcState::Inactive);
        self.network.set_syncing(true);
        self.pool.set_epoch_base_fee(MIN_PROTOCOL_BASE_FEE);
        admissions.into_iter().for_each(|admissions| {
            let pool = self.pool.clone();
            let destination = destination.clone();
            self.pool_handoff = Some(tokio::spawn(async move {
                pool.migrate_transactions_to(&destination).await;
                admissions
                    .for_each(|()| pool.migrate_transactions_to(&destination).map(drop))
                    .await;
            }));
        });
    }

    /// Refresh the pool's epoch fee before reopening transaction admission.
    ///
    /// Listeners and modules stay attached to the same pool and endpoints across removals.
    /// Reactivation never binds a socket and cannot depend on a client's connection lifetime.
    /// Stop the retired-pool relay first; transactions already handed off remain with the active
    /// worker. A move in flight completes or is dropped whole, and the source copy is removed only
    /// after the destination holds it, so the abort can neither lose nor duplicate a transaction.
    pub fn reactivate(&mut self, base_fee: u64) {
        self.pool_handoff.take().into_iter().for_each(|task| task.abort());
        self.pool.set_epoch_base_fee(base_fee);
        self.network.rpc_admission.set_state(WorkerRpcState::Active);
    }

    /// Return a reference to the worker's transaction pool.
    pub fn pool(&self) -> WorkerTxPool {
        self.pool.clone()
    }

    /// Return the worker network inteface (RPC helper) for this worker.
    pub fn worker_network(&self) -> &WorkerNetwork {
        &self.network
    }
}

impl Drop for WorkerComponents {
    /// Stop the relay when the retained worker components leave the node.
    fn drop(&mut self) {
        self.pool_handoff.take().into_iter().for_each(|task| task.abort());
    }
}

/// A type that implements traits used by Reth for it's RPC.
/// Traits are filled out to provide data for net, web3 and eth namespaces when available.
/// The node record and ENR are no-ops: they only identify a devp2p node, which TN does not run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WorkerNetwork {
    /// Chainspec
    chain_spec: Arc<RethChainSpec>,
    /// Track our peer count for queries.
    peer_count: Arc<RwLock<usize>>,
    /// Set once the task that writes `peer_count` is spawned, so the count has one writer.
    peer_count_started: Arc<AtomicBool>,
    /// App version.
    version: &'static str,
    /// Consensus catch-up state backing `eth_syncing` (issue #1231).
    sync_flags: Arc<RwLock<SyncFlags>>,
    /// Transaction admission shared with every transport's submission handlers.
    rpc_admission: WorkerRpcAdmission,
    /// Execution env backing the `network_status` head; `None` only in tests (issue #1231).
    reth_env: Option<RethEnv>,
}

/// Whether a worker is accepting RPC transaction submissions for the current committee.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WorkerRpcState {
    /// The worker belongs to the committee and accepts transactions.
    Active,
    /// The worker was removed and has no batch builder.
    Inactive,
}

/// Shared admission gate for a worker's retained RPC listeners.
#[derive(Debug, Clone)]
pub(crate) struct WorkerRpcAdmission(Arc<RwLock<WorkerRpcState>>);

impl Default for WorkerRpcAdmission {
    fn default() -> Self {
        Self(Arc::new(RwLock::new(WorkerRpcState::Active)))
    }
}

impl WorkerRpcAdmission {
    /// Publish a committee activation or removal to the RPC handlers.
    pub(crate) fn set_state(&self, state: WorkerRpcState) {
        *self.0.write() = state;
    }

    /// Return whether this worker is accepting transactions.
    fn is_active(&self) -> bool {
        *self.0.read() == WorkerRpcState::Active
    }

    /// Reject submissions to an inactive worker before decoding or delegating to reth.
    pub(crate) fn ensure_active(&self) -> RpcResult<()> {
        self.is_active()
            .then_some(())
            .ok_or_else(|| ErrorObjectOwned::owned(-32000, "worker is inactive", None::<()>))
    }
}

/// Sync flags backing the shim's `eth_syncing` answers.
///
/// `syncing` starts true while startup synchronization is pending, then the node manager
/// drives it from the consensus node-mode watch. `completed_initial_sync` latches on the
/// first caught-up report so `is_initially_syncing` distinguishes the first catch-up of
/// this process from a later mid-epoch fall-behind.
#[derive(Debug)]
struct SyncFlags {
    /// True during startup synchronization or while catching up on consensus output.
    syncing: bool,
    /// True once the node has reported caught-up at least once.
    completed_initial_sync: bool,
}

impl Default for SyncFlags {
    fn default() -> Self {
        Self { syncing: true, completed_initial_sync: false }
    }
}

impl WorkerNetwork {
    /// Return the admission gate captured by this worker's submission handlers.
    pub(crate) fn rpc_admission(&self) -> WorkerRpcAdmission {
        self.rpc_admission.clone()
    }

    /// Create an RPC network shim that reports syncing until the node publishes its mode.
    ///
    /// Peer tracking starts separately through [`Self::spawn_peer_count`] once the worker's swarm
    /// exists, so RPC can bind before the node's networks start.
    pub fn new(chain_spec: ChainSpec, version: &'static str, reth_env: RethEnv) -> Self {
        Self {
            chain_spec: chain_spec.reth_chain_spec(),
            peer_count: Arc::new(RwLock::new(0)),
            peer_count_started: Arc::new(AtomicBool::new(false)),
            version,
            sync_flags: Arc::new(RwLock::new(SyncFlags::default())),
            rpc_admission: WorkerRpcAdmission::default(),
            reth_env: Some(reth_env),
        }
    }

    /// Create a test instance that does not track peers.
    ///
    /// The peer count stays zero. Tests that build an RPC server use this so they
    /// do not need a live worker network handle.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn new_for_test(chain_spec: ChainSpec) -> Self {
        Self {
            chain_spec: chain_spec.reth_chain_spec(),
            peer_count: Arc::new(RwLock::new(0)),
            peer_count_started: Arc::new(AtomicBool::new(false)),
            version: "test",
            sync_flags: Arc::new(RwLock::new(SyncFlags::default())),
            rpc_admission: WorkerRpcAdmission::default(),
            reth_env: None,
        }
    }

    /// Record whether the node is catching up on consensus output (issue #1231).
    ///
    /// The node manager drives this from the consensus node-mode watch; the stock reth
    /// `eth_syncing` handler reads it back through [`NetworkInfo::is_syncing`]. The first
    /// caught-up report latches `completed_initial_sync`, so a later mid-epoch fall-behind
    /// reports as syncing but no longer as initially syncing. Both flags report syncing
    /// before the first node-mode update, including while startup epoch records are fetched.
    /// Nothing in TN's RPC surface consumes the
    /// initial-sync distinction today: `eth_syncing` reads only `is_syncing`.
    pub fn set_syncing(&self, syncing: bool) {
        let mut flags = self.sync_flags.write();
        flags.completed_initial_sync = flags.completed_initial_sync || !syncing;
        flags.syncing = syncing;
    }

    /// Spawn the task that refreshes the peer count `net_peerCount` reports, every 15 seconds.
    ///
    /// The count comes from the worker's process-lifetime swarm, so the task belongs on the
    /// node's `spawner` and runs until the node stops; on an epoch spawner it would end at the
    /// next boundary. Only the first call spawns: a later one returns `false` and leaves the
    /// running task as the count's only writer.
    pub fn spawn_peer_count(
        &self,
        spawner: &TaskSpawner,
        worker_network: WorkerNetworkHandle,
    ) -> bool {
        if self.peer_count_started.swap(true, Ordering::AcqRel) {
            return false;
        }
        let peer_count = self.peer_count.clone();
        let name = format!("Worker {} Network Peers", worker_network.worker_id());
        spawner.spawn_task(name, async move {
            loop {
                if let Ok(peers) = worker_network.connected_peers_count().await {
                    let mut guard = peer_count.write();
                    *guard = peers;
                }
                tokio::time::sleep(Duration::from_secs(15)).await;
            }
        });
        true
    }
}

/// reth's default devp2p discovery port (`reth_discv4::DEFAULT_DISCOVERY_PORT`), reported by the
/// `net_` stubs below. TN runs no devp2p network, so nothing listens on it.
const DEVP2P_DEFAULT_PORT: u16 = 30303;

impl NetworkInfo for WorkerNetwork {
    // TN Unused
    fn local_addr(&self) -> SocketAddr {
        (IpAddr::from(std::net::Ipv4Addr::UNSPECIFIED), DEVP2P_DEFAULT_PORT).into()
    }

    #[allow(deprecated, reason = "EthProtocolInfo::difficulty is deprecated")]
    async fn network_status(&self) -> Result<NetworkStatus, NetworkError> {
        // The head is the canonical tip from the execution env (issue #1231). Test shims
        // have no env; the genesis hash is the true tip of their fresh chain.
        let head = self
            .reth_env
            .as_ref()
            .map(|env| env.canonical_tip().hash())
            .unwrap_or_else(|| self.chain_spec.genesis_hash());
        Ok(NetworkStatus {
            client_version: self.version.to_string(), // web3_clientVersion
            // TN speaks no eth wire protocol, so `eth_protocolVersion` has no real value
            // to report; this is a fixed placeholder, and `capabilities` is honestly empty.
            protocol_version: 1,
            eth_protocol_info: EthProtocolInfo {
                difficulty: None,
                network: self.chain_id(),
                genesis: self.chain_spec.genesis_hash(),
                head,
                config: self.chain_spec.genesis().config.clone(),
            },
            capabilities: vec![],
        })
    }

    // eth_chainId AND net_version
    fn chain_id(&self) -> u64 {
        self.chain_spec.chain().id()
    }

    // eth_syncing
    fn is_syncing(&self) -> bool {
        self.sync_flags.read().syncing
    }

    fn is_initially_syncing(&self) -> bool {
        let flags = self.sync_flags.read();
        flags.syncing && !flags.completed_initial_sync
    }
}

impl PeersInfo for WorkerNetwork {
    // net_peerCount
    fn num_connected_peers(&self) -> usize {
        *self.peer_count.read()
    }

    // TN Unused
    fn local_node_record(&self) -> NodeRecord {
        NodeRecord::new(self.local_addr(), RethPeerId::random())
    }

    // TN Unused
    fn local_enr(&self) -> Enr<SecretKey> {
        let sk = SecretKey::from_slice(&[0xcd; 32]).expect("secret key derived from static slice");
        Enr::builder().build(&sk).expect("ENR builds from key")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use tn_types::{test_genesis, TaskManager, B256};

    /// Build a shim over the test genesis without a live worker network handle.
    fn test_network() -> WorkerNetwork {
        WorkerNetwork {
            chain_spec: Arc::new(test_genesis().into()),
            peer_count: Arc::new(RwLock::new(0)),
            peer_count_started: Arc::new(AtomicBool::new(false)),
            version: "test",
            sync_flags: Arc::new(RwLock::new(SyncFlags::default())),
            rpc_admission: WorkerRpcAdmission::default(),
            reth_env: None,
        }
    }

    /// `network_status` heads at the canonical tip when an execution env is present
    /// (issue #1231). A fresh chain's tip is its genesis block, whose hash is non-zero,
    /// so the non-zero assert also pins that the head is no longer left defaulted.
    #[tokio::test]
    async fn test_network_status_head_is_canonical_tip() -> eyre::Result<()> {
        let tmp_dir = TempDir::new()?;
        let task_manager = TaskManager::default();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let reth_env = RethEnv::new_for_temp_chain(chain, tmp_dir.path(), &task_manager, None)?;
        let network = WorkerNetwork { reth_env: Some(reth_env.clone()), ..test_network() };

        let status = network.network_status().await?;
        assert_eq!(status.eth_protocol_info.head, reth_env.canonical_tip().hash());
        assert_ne!(status.eth_protocol_info.head, B256::ZERO);

        Ok(())
    }

    /// Without an execution env (`new_for_test`) the head falls back to the genesis hash,
    /// the true tip of a fresh chain (issue #1231).
    #[tokio::test]
    async fn test_network_status_head_falls_back_to_genesis() -> eyre::Result<()> {
        let network = test_network();
        let status = network.network_status().await?;
        assert_eq!(status.eth_protocol_info.head, network.chain_spec.genesis_hash());
        Ok(())
    }

    /// `is_syncing` follows the recorded state and the initial-sync latch covers only the
    /// first catch-up of the process (issue #1231).
    #[test]
    fn test_sync_flags_follow_recorded_state() {
        let network = test_network();
        assert!(network.is_syncing());
        assert!(network.is_initially_syncing());

        // A node that starts behind is initially syncing.
        network.set_syncing(true);
        assert!(network.is_syncing());
        assert!(network.is_initially_syncing());

        network.set_syncing(false);
        assert!(!network.is_syncing());
        assert!(!network.is_initially_syncing());

        // A later fall-behind reports syncing, but the initial sync is over.
        network.set_syncing(true);
        assert!(network.is_syncing());
        assert!(!network.is_initially_syncing());
    }
}
