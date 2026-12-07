//! Engine mod for TN Node
//!
//! This module contains all execution layer implementations for worker and primary nodes.
//!
//! The worker's execution components track the canonical tip to construct blocks for the worker to
//! propose. The execution state is also used to validate proposed blocks from other peers.
//!
//! The engine for the primary executes consensus output, extends the canonical tip, and updates the
//! final state of the chain.
//!
//! The methods in this module are thread-safe wrappers for the inner type that contains logic.

use self::inner::ExecutionNodeInner;
use crate::health::WorkerReadiness;
use builder::ExecutionNodeBuilder;
use readiness::WorkerReadinessState;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    net::SocketAddr,
    num::NonZeroUsize,
    sync::Arc,
};
use tn_config::{Config, PidLock};
use tn_exex::ExExInstallFn;
use tn_reth::{
    error::StateReadResult, system_calls::EpochState, CanonStateNotificationStream, RethConfig,
    RethDb, RethEnv, WorkerTxPool,
};
use tn_rpc::EngineToPrimary;
use tn_types::{
    gas_accumulator::{BaseFeeContainer, GasAccumulator, WorkerBaseFee},
    repack_monitor::RepackMonitor,
    BatchSender, BatchValidation, BlsPublicKey, BootstrapServer, ConsensusHeaderDigest,
    ConsensusOutput, EngineUpdate, Epoch, ExecHeader, NodeMode, Noticer, SealedHeader, TaskSpawner,
    WorkerId, B256,
};
use tn_worker::WorkerNetworkHandle;
use tokio::sync::{mpsc, RwLock};
mod builder;
mod inner;
mod readiness;
pub use tn_reth::worker::*;

/// The struct used to build the execution nodes.
///
/// Used to build the node until upstream reth supports
/// broader node customization.
pub struct TnBuilder {
    /// The node configuration.
    pub node_config: RethConfig,
    /// Telcoin Network config.
    pub tn_config: Config,
    /// Enable Prometheus metrics.
    ///
    /// The metrics will be served at the given interface and port.
    pub metrics: Option<SocketAddr>,
    /// Optional healthcheck listener bind. `None` starts no listener.
    ///
    /// A bare port binds IPv4 loopback; an explicit socket address binds that interface (a
    /// wildcard has to be written out). The liveness route responds unconditionally;
    /// `/health/workers` reports transaction acceptance and `/health/network` reports cached
    /// swarm reachability and established-peer counts, returning 503 while not-ready. Read from
    /// `--healthcheck` / `HEALTHCHECK_TCP_PORT`. A bind failure fails node startup (#1689).
    pub healthcheck: Option<crate::health::HealthcheckBind>,
    /// Export each epoch's final execution state to a snapshot pack when set.
    pub enable_state_export: bool,
    /// Maximum completed export bundles to retain, or unlimited when absent.
    ///
    /// Only applied when `enable_state_export` is set.
    state_export_keep: Option<NonZeroUsize>,
    /// Watch executed batches for cross-producer transaction re-packing (issue #1259) when set.
    ///
    /// Default off: a node that does not opt in builds no window and hashes nothing.
    pub enable_repack_monitor: bool,
    /// A reference to the long lived reth DB for the node.
    pub reth_db: RethDb,
    /// Registered ExEx install functions.
    ///
    /// Each entry is a `(name, notification_channel_capacity, install_fn)` tuple.
    /// These are consumed during node startup to spawn ExEx tasks on the
    /// node-level task manager, each with its own bounded notification channel of
    /// the given capacity.
    pub exex_fns: Vec<(String, usize, ExExInstallFn)>,
    /// Optional process-local bootstrap dial hints, taking precedence over the network config.
    /// An explicitly empty map selects the chain's default set (`Config::bootstrap_servers`, else
    /// the genesis committee file's).
    bootstrap_peers: Option<BTreeMap<BlsPublicKey, BootstrapServer>>,
    /// The datadir lock, when the caller took it before opening the execution database (so a
    /// second node is refused before it touches the live node's database). The node holds it for
    /// its lifetime; see `launch_node`.
    pid_lock: Option<PidLock>,
}

impl TnBuilder {
    /// Create a builder with the required execution configuration and database.
    ///
    /// Metrics, health checks, state exports, and the repack monitor are disabled. Export
    /// retention is unlimited, and no execution extensions are registered.
    /// No bootstrap override is configured.
    pub fn new(node_config: RethConfig, tn_config: Config, reth_db: RethDb) -> Self {
        Self {
            node_config,
            tn_config,
            metrics: None,
            healthcheck: None,
            enable_state_export: false,
            state_export_keep: None,
            enable_repack_monitor: false,
            reth_db,
            exex_fns: Vec::new(),
            bootstrap_peers: None,
            pid_lock: None,
        }
    }

    /// Hand the node the datadir lock the caller already holds (taken before the execution
    /// database was opened), instead of having the node take it itself.
    pub fn with_pid_lock(mut self, pid_lock: PidLock) -> Self {
        self.pid_lock = Some(pid_lock);
        self
    }

    /// Take the datadir lock handed over with [`Self::with_pid_lock`], if any.
    pub fn take_pid_lock(&mut self) -> Option<PidLock> {
        self.pid_lock.take()
    }

    /// Set the maximum completed export bundles to retain, or leave retention unlimited.
    ///
    /// This limit is only applied when `enable_state_export` is set.
    pub fn with_state_export_keep(mut self, keep: Option<NonZeroUsize>) -> Self {
        self.state_export_keep = keep;
        self
    }

    /// Return the maximum completed export bundles to retain, or `None` for unlimited.
    ///
    /// This limit is only applied when `enable_state_export` is set.
    pub fn state_export_keep(&self) -> Option<NonZeroUsize> {
        self.state_export_keep
    }

    /// Set the process-local bootstrap override without persisting it to disk.
    pub fn with_bootstrap_peers(
        mut self,
        peers: Option<BTreeMap<BlsPublicKey, BootstrapServer>>,
    ) -> Self {
        self.bootstrap_peers = peers;
        self
    }

    /// Return the process-local bootstrap override, if supplied.
    pub fn bootstrap_peers(&self) -> Option<&BTreeMap<BlsPublicKey, BootstrapServer>> {
        self.bootstrap_peers.as_ref()
    }

    /// Register an Execution Extension (ExEx) plugin.
    ///
    /// ExExes are long-running tasks that receive notifications about the full
    /// transaction lifecycle: certificate accepted, consensus committed, and
    /// chain executed.
    ///
    /// The notification channel uses the default capacity
    /// ([`tn_exex::exex_channel_capacity`]); use [`install_exex_with_capacity`]
    /// to size it for a heavyweight ExEx on a high-throughput chain.
    ///
    /// [`install_exex_with_capacity`]: Self::install_exex_with_capacity
    pub fn install_exex<F, Fut>(&mut self, name: impl Into<String>, install_fn: F) -> &mut Self
    where
        F: FnOnce(tn_exex::TnExExContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = eyre::Result<()>> + Send + 'static,
    {
        self.install_exex_with_capacity(name, tn_exex::exex_channel_capacity(), install_fn)
    }

    /// Register an ExEx plugin with an explicit notification channel capacity.
    ///
    /// A larger capacity lets a persistently-slightly-slow ExEx absorb bursts
    /// without dropping notifications (which would surface as
    /// [`TnExExNotification::Lagged`](tn_exex::TnExExNotification::Lagged) and
    /// force a replay). See [`install_exex`](Self::install_exex) for the default.
    pub fn install_exex_with_capacity<F, Fut>(
        &mut self,
        name: impl Into<String>,
        capacity: usize,
        install_fn: F,
    ) -> &mut Self
    where
        F: FnOnce(tn_exex::TnExExContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = eyre::Result<()>> + Send + 'static,
    {
        self.exex_fns.push((name.into(), capacity, Box::new(|ctx| Box::pin(install_fn(ctx)))));
        self
    }
}

impl std::fmt::Debug for TnBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TnBuilder")
            .field("node_config", &self.node_config)
            .field("tn_config", &self.tn_config)
            .field("metrics", &self.metrics)
            .field("healthcheck", &self.healthcheck)
            .field("exex_count", &self.exex_fns.len())
            .finish_non_exhaustive()
    }
}

/// Lifecycle of a worker's persistent execution components.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerState {
    /// The worker has never been activated in this process.
    Uninitialized,
    /// The pool and listeners are retained, but transaction admission is closed.
    Stopped,
    /// The worker's transaction admission is open.
    Running,
}

/// Wrapper for the inner execution node components.
#[derive(Clone, Debug)]
pub struct ExecutionNode {
    /// Process-lifetime execution components, including initialized worker RPC servers.
    internal: Arc<RwLock<ExecutionNodeInner>>,
    /// Current epoch membership and shutdown state for worker readiness probes.
    worker_readiness: Arc<RwLock<WorkerReadinessState>>,
}

impl ExecutionNode {
    /// Create a new instance of `Self`.
    pub fn new(tn_builder: &TnBuilder, reth_env: RethEnv) -> eyre::Result<Self> {
        let inner = ExecutionNodeBuilder::new(tn_builder, reth_env).build()?;

        Ok(ExecutionNode {
            internal: Arc::new(RwLock::new(inner)),
            worker_readiness: Arc::new(RwLock::new(WorkerReadinessState::default())),
        })
    }

    /// Execution engine to produce blocks after consensus.
    pub async fn start_engine(
        &self,
        rx_output: mpsc::Receiver<ConsensusOutput>,
        rx_shutdown: Noticer,
        gas_accumulator: GasAccumulator,
        repack_monitor: RepackMonitor,
        engine_update_tx: mpsc::Sender<EngineUpdate>,
    ) -> eyre::Result<()> {
        let guard = self.internal.read().await;
        guard
            .start_engine(rx_output, rx_shutdown, gas_accumulator, repack_monitor, engine_update_tx)
            .await
    }

    /// Initialize the worker's transaction pool and public RPC.
    ///
    /// This method can run before startup synchronization. Call
    /// [`Self::spawn_worker_peer_count`] separately once the worker's swarm exists.
    /// Only call this for [`WorkerState::Uninitialized`], in consecutive worker id order.
    /// Existing workers must use [`Self::restart_worker_rpc`] to reuse their components.
    /// Invalid worker ids return an error before creating a pool or binding RPC listeners.
    ///
    /// `base_fee` is the worker's shared epoch base-fee container: the pool receives the
    /// live container so canonical updates always charge the current epoch's fee (issue
    /// #1262). `worker_base_fee` is the worker's per-query epoch base-fee handle: the RPC
    /// server keeps it so `eth_feeHistory` resolves the worker's current fee on every quote,
    /// surviving worker-count changes (#1282).
    pub async fn initialize_worker_components<EP>(
        &self,
        worker_id: WorkerId,
        engine_to_primary: EP,
        base_fee: BaseFeeContainer,
        worker_base_fee: WorkerBaseFee,
    ) -> eyre::Result<()>
    where
        EP: EngineToPrimary + Send + Sync + 'static,
    {
        let mut guard = self.internal.write().await;
        guard
            .initialize_worker_components(worker_id, engine_to_primary, base_fee, worker_base_fee)
            .await
    }

    /// Update the pending base fee on a worker's transaction pool.
    ///
    /// Called every epoch so the pool charges the accumulator's current base fee for the worker,
    /// including on the respawn path where [`Self::initialize_worker_components`] is skipped.
    pub async fn set_worker_base_fee(
        &self,
        worker_id: WorkerId,
        base_fee: u64,
    ) -> eyre::Result<()> {
        let guard = self.internal.read().await;
        guard.set_worker_base_fee(worker_id, base_fee)
    }

    /// Start the task that keeps one worker's `net_peerCount` current, using its own handle.
    ///
    /// The task runs on the node's task spawner for the rest of the process (issue #1438): the
    /// node calls this for worker 0 as soon as the node networks exist, and for any other worker
    /// at its first initialization. Returns `false`, and spawns nothing, when the worker's task
    /// already runs, so each worker's count has exactly one writer. Errors for an uninitialized
    /// worker.
    pub async fn spawn_worker_peer_count(
        &self,
        worker_id: WorkerId,
        network_handle: WorkerNetworkHandle,
    ) -> eyre::Result<bool> {
        let guard = self.internal.read().await;
        guard.spawn_worker_peer_count(worker_id, network_handle)
    }

    /// Push the node's consensus catch-up state into every worker's RPC network shim.
    ///
    /// The epoch manager's node-mode watch task drives this on every mode change so the
    /// stock `eth_syncing` handler answers from live consensus state (issue #1231).
    pub async fn set_workers_syncing(&self, syncing: bool) {
        let guard = self.internal.read().await;
        guard.set_workers_syncing(syncing)
    }

    /// Returns true if worker components have already been initialized.
    pub async fn are_workers_initialized(&self) -> bool {
        !self.internal.read().await.workers.is_empty()
    }

    /// Close transaction admission for initialized workers outside the current committee.
    ///
    /// Hand pending and parked transactions to worker 0, including late in-flight admissions.
    /// Each removed worker spawns a relay that moves them off this lock, so epoch entry does not
    /// wait on the retired pool's size. Retain empty pools for reactivation. Normal destination
    /// validation and capacity apply.
    pub async fn deactivate_workers_above(&self, active_workers: usize) {
        let mut guard = self.internal.write().await;
        let destination =
            guard.workers.first().filter(|_| active_workers > 0).map(WorkerComponents::pool);
        destination.into_iter().for_each(|destination| {
            guard
                .workers
                .iter_mut()
                .skip(active_workers)
                .for_each(|worker| worker.deactivate(&destination));
        });
    }

    /// Refresh an initialized worker's fee and reopen admission on its retained RPC listeners.
    pub async fn restart_worker_rpc(&self, worker_id: WorkerId, base_fee: u64) -> eyre::Result<()> {
        let mut guard = self.internal.write().await;
        guard
            .workers
            .get_mut(usize::from(worker_id))
            .map(|worker| worker.reactivate(base_fee))
            .ok_or_else(|| eyre::eyre!("cannot restart uninitialized worker {worker_id}"))
    }

    /// Return whether a worker needs initial construction, reactivation, or task refresh.
    pub async fn worker_state(&self, worker_id: WorkerId) -> WorkerState {
        self.internal.read().await.workers.get(usize::from(worker_id)).map_or(
            WorkerState::Uninitialized,
            |worker| {
                if worker.rpc_handle().is_some() {
                    WorkerState::Running
                } else {
                    WorkerState::Stopped
                }
            },
        )
    }

    /// Return true only while the worker is active and its RPC listeners are running.
    ///
    /// Backs the `/health/workers` readiness endpoint. A retained pool alone does not make a
    /// removed worker ready to accept transactions.
    /// Use [`Self::worker_state`] to decide whether initial construction is needed: stopped
    /// workers retain their components and must be restarted rather than initialized again.
    pub async fn is_worker_running(&self, worker_id: WorkerId) -> bool {
        self.worker_state(worker_id).await == WorkerState::Running
    }

    /// Set the current committee's worker range and shutdown signal before worker startup.
    pub(crate) async fn start_worker_readiness_epoch(&self, workers: usize, shutdown: Noticer) {
        self.worker_readiness.write().await.start_epoch(workers, shutdown);
    }

    /// Snapshot initialized workers and their current epoch's accepting state.
    ///
    /// Removed workers remain visible with a false accepting flag. Active workers accept only
    /// after their RPC listeners bind, until consensus shuts down their epoch, and only while
    /// the node's `mode` admits submissions (issue #1514).
    pub(crate) async fn worker_readiness(&self, mode: NodeMode) -> Vec<WorkerReadiness> {
        let engine = self.internal.read().await;
        self.worker_readiness
            .read()
            .await
            .snapshot(engine.workers.iter().map(|worker| worker.rpc_handle().is_some()), mode)
    }

    /// Start the worker's batch builder for the epoch.
    pub async fn start_batch_builder(
        &self,
        worker_id: WorkerId,
        block_provider_sender: BatchSender,
        task_spawner: &TaskSpawner,
        base_fee: u64,
        epoch: Epoch,
    ) -> eyre::Result<()> {
        let guard = self.internal.read().await;
        guard.start_batch_builder(worker_id, block_provider_sender, task_spawner, base_fee, epoch)
    }

    /// Batch validator
    pub async fn new_batch_validator(
        &self,
        worker_id: &WorkerId,
        base_fee: u64,
        epoch: Epoch,
    ) -> Arc<dyn BatchValidation> {
        let guard = self.internal.read().await;
        guard.new_batch_validator(worker_id, base_fee, epoch)
    }

    /// Retrieve the last executed block from the database to restore consensus.
    pub async fn last_executed_output(&self) -> eyre::Result<ConsensusHeaderDigest> {
        let guard = self.internal.read().await;
        guard.last_executed_output()
    }

    /// Return a vector of the last 'number' executed block headers.
    pub async fn last_executed_blocks(&self, number: u64) -> eyre::Result<Vec<ExecHeader>> {
        let guard = self.internal.read().await;
        guard.last_executed_blocks(number)
    }

    /// Return a vector of the last 'number' executed block headers.
    /// These are the execution blocks finalized after consensus output, i.e. it
    /// skips all the "intermediate" blocks and is just the final block from a consensus output.
    pub async fn last_executed_output_blocks(
        &self,
        number: u64,
    ) -> eyre::Result<Vec<SealedHeader>> {
        let guard = self.internal.read().await;
        guard.last_executed_output_blocks(number)
    }

    /// Return a receiver for canonical blocks.
    pub async fn canonical_block_stream(&self) -> CanonStateNotificationStream {
        let guard = self.internal.read().await;
        let reth_env = guard.get_reth_env();
        reth_env.canonical_block_stream()
    }

    /// Return the reth execution env.
    pub async fn get_reth_env(&self) -> RethEnv {
        let guard = self.internal.read().await;
        guard.get_reth_env()
    }

    /// Return an HTTP client for submitting transactions to the RPC.
    pub async fn worker_http_client(
        &self,
        worker_id: &WorkerId,
    ) -> eyre::Result<Option<jsonrpsee::http_client::HttpClient>> {
        let guard = self.internal.read().await;
        guard.worker_http_client(worker_id)
    }

    /// Return an owned instance of the worker's transaction pool.
    pub async fn get_worker_transaction_pool(
        &self,
        worker_id: &WorkerId,
    ) -> eyre::Result<WorkerTxPool> {
        let guard = self.internal.read().await;
        guard.get_worker_transaction_pool(worker_id)
    }

    /// Return an owned instance of all the worker's transaction pools.
    pub async fn get_all_worker_transaction_pools(&self) -> Vec<WorkerTxPool> {
        let guard = self.internal.read().await;
        guard.get_worker_transaction_pools()
    }

    /// Return an HTTP local address for submitting transactions to the RPC.
    pub async fn worker_http_local_address(
        &self,
        worker_id: &WorkerId,
    ) -> eyre::Result<Option<SocketAddr>> {
        let guard = self.internal.read().await;
        guard.worker_http_local_address(worker_id)
    }

    /// Read [EpochState] from the canonical tip.
    ///
    /// The committee arrays this returns mutate mid-epoch: a governance `burn` swap-and-pops the
    /// ejected validator out of the CURRENT epoch's stored committees immediately, so tip reads
    /// before and after the burn disagree. Epoch-scoped consensus reads must use
    /// [`Self::epoch_state_at_epoch_start_from_tip`] / [`Self::validators_for_epochs_at_block`]
    /// instead; the tip read remains correct for point-in-time queries (its `epoch` scalar is
    /// boundary-written-once).
    pub async fn epoch_state_from_canonical_tip(&self) -> eyre::Result<EpochState> {
        let guard = self.internal.read().await;
        guard.epoch_state_from_canonical_tip()
    }

    /// Read the current epoch's [EpochState] pinned to the previous epoch's closing block
    /// (genesis for epoch 0), returning the pin header alongside it.
    ///
    /// The bootstrap `tip` is the caller's, not a fresh sample: the pin derives from the epoch
    /// number and `blockHeight` read AT `tip`, both of which `concludeEpoch` rewrites at every
    /// boundary, so only a caller-held sample makes a retried read provably resolve one pin.
    pub async fn epoch_state_at_epoch_start_from_tip(
        &self,
        tip: &SealedHeader,
    ) -> StateReadResult<(EpochState, SealedHeader)> {
        let guard = self.internal.read().await;
        guard.epoch_state_at_epoch_start_from_tip(tip)
    }

    /// Read committee validator keys for epoch, pinned to `header`'s state.
    ///
    /// Every committee-keys read the engine exposes is PINNED: an unpinned (canonical-tip)
    /// variant would make the result depend on when the caller runs relative to a mid-epoch
    /// governance burn. Callers must choose their pin explicitly. The `_at_header` variants serve
    /// the entry path, which already holds the epoch-start header;
    /// [`Self::validators_for_epochs_at_block`] serves callers holding only a `BlockNumHash` (the
    /// epoch-record close). [`Self::epoch_state_from_canonical_tip`] still exposes tip-read
    /// committee fields, for point-in-time queries only.
    pub async fn validators_for_epoch_at_header(
        &self,
        epoch: u32,
        header: &SealedHeader,
    ) -> StateReadResult<Vec<BlsPublicKey>> {
        let guard = self.internal.read().await;
        guard.validators_for_epoch_at_header(epoch, header)
    }

    /// Read several epochs' committee validator keys, pinned to `header`'s state.
    ///
    /// The whole batch executes against ONE pinned EVM and the returned key sets are ordered to
    /// match `epochs`; each set decodes like [`Self::validators_for_epoch_at_header`].
    pub async fn validators_for_epochs_at_header(
        &self,
        epochs: &[Epoch],
        header: &SealedHeader,
    ) -> StateReadResult<Vec<Vec<BlsPublicKey>>> {
        let guard = self.internal.read().await;
        guard.validators_for_epochs_at_header(epochs, header)
    }

    /// Read several epochs' committee validator keys, pinned to the block identified by
    /// `block_hash`.
    ///
    /// The by-hash sibling of [`Self::validators_for_epochs_at_header`]: ONE header lookup and
    /// ONE pinned EVM for the whole batch, so every returned set provably derives from the same
    /// block rather than from two independently-resolved reads.
    pub async fn validators_for_epochs_at_block(
        &self,
        epochs: &[Epoch],
        block_hash: B256,
    ) -> StateReadResult<Vec<Vec<BlsPublicKey>>> {
        let guard = self.internal.read().await;
        guard.validators_for_epochs_at_block(epochs, block_hash)
    }

    /// Read the BLS keys of the committee-eligible validator pool (`PendingActivation`,
    /// `Active` and `PendingExit`), pinned to `header`'s state.
    ///
    /// This is the pool the epoch-closing committee draw shuffles, read for peer tracking rather
    /// than consensus. The read is best-effort: an undecodable key is skipped with a warning,
    /// duplicates are removed, and registry or provider failures are returned classified so the
    /// caller can log and skip. Like the committee reads above, it holds the engine read lock
    /// while the registry calls run; the lock's writers are epoch-entry and epoch-close steps,
    /// never block execution.
    pub async fn committee_eligible_keys_at_header(
        &self,
        header: &SealedHeader,
    ) -> StateReadResult<BTreeSet<BlsPublicKey>> {
        let guard = self.internal.read().await;
        guard.committee_eligible_keys_at_header(header)
    }
}
