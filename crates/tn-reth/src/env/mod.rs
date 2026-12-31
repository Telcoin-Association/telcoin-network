//! The [`RethEnv`] for telcoin network internal API.
//!
//! This module owns the facade every other TN crate uses to reach reth. The facade's
//! methods are split across submodules: `epoch` (epoch boundaries and ConsensusRegistry
//! reads), `execution` (block building and atomic canonicalization of consensus
//! output), `genesis` (chain genesis and temp chains), `helpers` (read APIs), and
//! `rpc` (RPC server support).
//!
//! # Construction invariants
//!
//! - [`RethEnv::new`] MUST run inside a tokio runtime: `init_provider_factory` captures
//!   `tokio::runtime::Handle::current()`, which panics outside one.
//! - Opening an env initializes genesis in the database when absent (`init_genesis_with_settings`),
//!   always from the LOCAL chain spec in the supplied config — genesis is never fetched from the
//!   network.
//! - Opening an env settles the datadir's storage format first (`layout::settle`): a new datadir
//!   gets the config's format for new datadirs, an existing one keeps its own.
//! - Every env installs a [`TxBodySource`] on its static files, which resolves the transactions a
//!   pointer datadir stores by batch position (`tx_bodies`); it reads consensus packs once
//!   [`RethEnv::attach_tx_packs`] gives it them.
//! - [`RethEnv::new`] has two process-global side effects (base-fee address pinning and metrics
//!   registration) — see its docs.
//! - Opening an env loads the datadir's restored-state floor marker when one exists (a datadir
//!   bootstrapped from a snapshot); pinned state reads below the floor are refused — see
//!   `RethEnv::read_only_state_db` in this module.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use reth_chainspec::ChainSpec as RethChainSpec;
use reth_db_common::init::init_genesis_with_settings;
use reth_node_core::node_config::NodeConfig;
use reth_provider::{
    providers::{BlockchainProvider, StaticFileProvider, TxBodyResolver},
    ProviderError, ProviderFactory, ProviderResult, StateProviderBox, StateProviderFactory as _,
    StaticFileProviderFactory as _,
};
use reth_revm::{database::StateProviderDatabase, State};
use reth_rpc_builder::config::RethRpcServerConfig as _;
use tn_config::GOVERNANCE_SAFE_ADDRESS;
use tn_types::{
    gas_accumulator::{BaseFeeContainer, GasAccumulator},
    Address, SealedHeader, TaskManager, TaskSpawner,
};
use tracing::{debug, info, warn};

use crate::{
    error::RestoredStateFloorError,
    evm::TnEvmConfig,
    rpc_tx_forward::{SanitizeRules, TxForwardConfig, TxForwarder},
    traits::TelcoinNode,
    RethConfig, RethDb, TNPrimitives, WorkerTxPool, BASEFEE_ADDRESS,
};

pub(crate) mod database;
mod epoch;
mod exec_cache;
mod execution;
// The fixtures are tn-lmdb datadirs, and storage v2 runs on the tn-lmdb build only.
#[cfg(all(test, not(feature = "mdbx")))]
mod format_freeze_tests;
mod genesis;
mod helpers;
mod layout;
mod output_overlay;
#[cfg(test)]
mod persist_bench;
mod replay;
mod rpc;
pub(crate) mod tx_bodies;
#[cfg(test)]
mod tx_body_read_bench;

pub use exec_cache::ExecutionCacheStats;
#[cfg(any(feature = "test-utils", test))]
pub use execution::SAVED_TX_POSITIONS_KEPT;
pub use execution::{
    BlockBuildTimings, BuiltBlock, OutputBuildScope, PersistedBatchSink, PersistedBatches,
    RecoveredBatch,
};
pub use layout::{DatadirFormat, StorageLayout, TxBodies};
pub use output_overlay::OutputTrieOverlay;
#[cfg(any(feature = "test-utils", test))]
pub use tx_bodies::MemoryBatches;
pub use tx_bodies::{
    ChainPacks, EpochBatches, PackBatches, PackOpenError, PackSource, TxBodyCacheFill, TxBodyError,
    TxBodyErrorKind, TxBodySource, TxPackCoverageError, TX_BODY_CACHE_BYTES,
};

/// This is a wrapped abstraction around Reth.
///
/// It should allow the telcoin app to access the required functionality without
/// leaking Reth internals all over the codebase (this makes staying up to date
/// VERY time consuming).
///
/// `RethEnv` wraps its fields in an `Arc<RethEnvInner>` so that cloning is cheap
/// (just an `Arc` bump) and the type is trivially `Send + Sync`.
#[derive(Clone)]
pub struct RethEnv {
    /// The inner state wrapped in an Arc for cheap cloning and thread safety.
    inner: Arc<RethEnvInner>,
}

/// Inner state for [`RethEnv`].
///
/// This struct holds all the actual fields and is wrapped in an `Arc` by `RethEnv`.
struct RethEnvInner {
    /// The type that holds all information needed to launch the node's engine.
    ///
    /// The [NodeConfig] is reth-specific and holds many helper functions that
    /// help TN stay in-sync with the Ethereum community.
    node_config: NodeConfig<RethChainSpec>,
    /// Type that fetches data from the database.
    blockchain_provider: BlockchainProvider<TelcoinNode>,
    /// The type to configure the EVM for execution.
    evm_config: TnEvmConfig,
    /// The type to spawn tasks.
    task_spawner: TaskSpawner,
    /// The snapshot's final block `B` — the first block whose state this datadir holds — when it
    /// was bootstrapped from a snapshot; `None` on a normally-synced node.
    ///
    /// Loaded once from the [`RESTORED_STATE_FLOOR_FILE`] marker at construction. The restore
    /// imports state ONLY at `B`: window headers below `B` carry real, resolvable hashes but no
    /// state and no history, and blocks below the window are zero-hash placeholders. So
    /// `read_only_state_db` (the shared state constructor every pinned read goes through)
    /// refuses every pin below the floor: reth's checkpoint-less history walk would otherwise
    /// answer such reads `Ok(None)` per account, silently reading every account as "never
    /// written".
    restored_state_floor: Option<u64>,
    /// The `--forward-txs` relay, `None` when RPC submissions go to the local pool.
    ///
    /// Built once and shared by every worker's RPC server (`get_rpc_server`), so all lanes use
    /// one ordered target list, one connection pool per target and one metrics set.
    tx_forwarder: Option<Arc<TxForwarder>>,
    /// The cross-block execution cache between block builds (`env/exec_cache.rs`): checked out
    /// by each block build and saved back, anchored at the built block's hash, only when the
    /// build succeeds.
    execution_cache: parking_lot::Mutex<exec_cache::ExecutionCacheSlot>,
    /// The receiver of the batches each persist stored by position, once installed
    /// (`RethEnv::set_persisted_batch_sink`, see `env/execution.rs`).
    persisted_batch_sink: std::sync::OnceLock<Arc<dyn PersistedBatchSink>>,
    /// The datadir's format, settled at the open (`layout::settle`).
    datadir_format: DatadirFormat,
    /// The resolver installed on the static files, which reads the transactions a pointer
    /// datadir stores by position (`tx_bodies`).
    tx_bodies: Arc<TxBodySource>,
    /// The fill of `tx_bodies`'s decoded-batch cache, which every persist that stores batches by
    /// position feeds (`RethEnv::cache_persisted_batches`), once installed: in a pointer datadir
    /// once its batches have a source (packs attached, or a test build's memory batches).
    tx_body_cache_fill: std::sync::OnceLock<TxBodyCacheFill>,
    /// Lets one `RethEnv::replay_epoch_close` run at a time across every clone of this env; an
    /// overlapping call is refused with `TnRethError::EpochCloseReplayBusy`, not queued.
    epoch_close_replay_gate: parking_lot::Mutex<()>,
    /// TEST-ONLY: number of pending injected pre-commit persist faults.
    ///
    /// While non-zero, each call to `RethEnv::persist_executed_output` consumes one count
    /// and fails with a `TnRethError::Provider` before touching the database, simulating a
    /// node-local storage fault on the durable write. Armed via
    /// `RethEnv::inject_persist_provider_faults` (see `env/execution.rs`).
    #[cfg(any(feature = "test-utils", test))]
    persist_fault_injections: std::sync::atomic::AtomicU32,
    /// TEST-ONLY: number of pending injected LATE (post-`save_blocks`) persist faults.
    ///
    /// While non-zero, each call to `RethEnv::persist_executed_output` consumes one count
    /// and fails with a `TnRethError::Provider` AFTER `save_blocks` has advanced the
    /// process-wide static-file writers, immediately before the database commit, simulating
    /// a node-local fault on the marker writes or the commit itself. Armed via
    /// `RethEnv::inject_late_persist_provider_faults` (see `env/execution.rs`).
    #[cfg(any(feature = "test-utils", test))]
    persist_late_fault_injections: std::sync::atomic::AtomicU32,
    /// TEST-ONLY: how many times `RethEnv::persist_executed_output` has been entered.
    ///
    /// Incremented on entry, before any injected fault is consumed, so the value is the
    /// number of persist ATTEMPTS the engine's bounded retry actually made. Read through
    /// `RethEnv::persist_attempt_count` (see `env/execution.rs`).
    #[cfg(any(feature = "test-utils", test))]
    persist_attempts: std::sync::atomic::AtomicU32,
    /// TEST-ONLY: the transaction positions the last persist attempts handed to the block writer,
    /// oldest first. Read through `RethEnv::saved_tx_positions` (see `env/execution.rs`).
    #[cfg(any(feature = "test-utils", test))]
    saved_tx_positions: parking_lot::Mutex<std::collections::VecDeque<SavedTxPositions>>,
}

/// TEST-ONLY: the transaction positions one persist attempt handed to the block writer.
#[cfg(any(feature = "test-utils", test))]
type SavedTxPositions = Vec<Option<Arc<[u32]>>>;

impl std::fmt::Debug for RethEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RethEnv, config: {:?}", self.node_config())
    }
}

/// Set the basefee address.  This will only work on the first call and should be during program
/// initialization. Calling more than once will do nothing, not calling early can lead to an unset
/// basefee address and a chain fork.
///
/// `None` pins the `GOVERNANCE_SAFE_ADDRESS` default. It is passed by the temp-chain and
/// snapshot-restore constructors (genesis tooling, `db load-state`, and tests) — see the
/// `BASEFEE_ADDRESS` docs in `lib.rs` for the first-write-wins hazard. The production node start
/// (`crates/node/src/manager/node.rs`) always supplies a configured address, because the config
/// layer declares `parameters.basefee_address` as a required key.
fn set_basefee_address(address: Option<Address>) {
    // Ignore the error. Should probably panic on error but this will break some test environments.
    let _ = BASEFEE_ADDRESS.set(address.unwrap_or(GOVERNANCE_SAFE_ADDRESS));
}

/// File name, relative to the datadir root, of the restored-state floor marker.
///
/// `SnapshotRestorer::import_chain_scaffold` (`snapshot.rs`) writes it — before any chain data
/// commits — with the snapshot's final block number (the first block whose state the datadir
/// holds), and [`RethEnv::new`] reads it on
/// every construction over the datadir. The file is absent on a normally-synced node. It sits at
/// the datadir root (beside `db` and `static_files`) so any whole-datadir copy carries it.
const RESTORED_STATE_FLOOR_FILE: &str = "restored-state-floor";

impl RethEnv {
    /// Produce a new wrapped Reth environment from a config, DB path and task manager.
    ///
    /// This method MUST be called from within a tokio runtime: `init_provider_factory`
    /// captures `tokio::runtime::Handle::current()` for the provider's task runtime,
    /// which panics outside one. Construction also initializes genesis in the database
    /// when it is absent, from the LOCAL chain spec inside `reth_config` — never from
    /// the network.
    ///
    /// # Process-global side effects
    ///
    /// 1. Pins the base-fee recipient: the FIRST call in the process writes the `BASEFEE_ADDRESS`
    ///    `OnceLock` (passing `None` pins `GOVERNANCE_SAFE_ADDRESS`); on every later call
    ///    `basefee_address` is silently ignored. See the static's docs in `lib.rs` for why a
    ///    `None`-first ordering forks the node.
    /// 2. Registers this crate's block-building metric series (`crate::metrics::init`) with
    ///    whatever global metrics recorder is installed right now; the series bind to that recorder
    ///    on first use, so this must run after `tn_metrics::install_recorder` (see `metrics.rs`) or
    ///    the counters stay on the noop recorder.
    /// 3. With `--forward-txs`, registers the forwarding metric series the same way, and building
    ///    an `https://` target's client installs rustls's `ring` crypto provider as the process
    ///    default when none is installed yet.
    pub fn new(
        reth_config: &RethConfig,
        task_manager: &TaskManager,
        database: RethDb,
        basefee_address: Option<Address>,
        gas_accumulator: GasAccumulator,
    ) -> eyre::Result<Self> {
        // Fail fast on a pruning configuration before any database work happens. Every RethEnv in
        // the process funnels through here, and every pinned read this env goes on to serve
        // resolves historical state through `read_only_state_db`, which reth can only answer from
        // the pinned block while the history covering it is intact.
        reth_config.ensure_archive_mode()?;

        let node_config = reth_config.0.clone();
        let evm_config = TnEvmConfig::new(reth_config.0.chain.clone(), gas_accumulator)?;
        let tx_bodies = TxBodySource::new(reth_config.tx_body_cache_bytes());
        #[cfg(any(feature = "test-utils", test))]
        let tx_bodies = match reth_config.memory_batches() {
            Some(memory) => tx_bodies.with_memory_batches(memory),
            None => tx_bodies,
        };
        let tx_bodies = Arc::new(tx_bodies);
        let (provider_factory, datadir_format) = Self::init_provider_factory(
            &node_config,
            database,
            reth_config.new_datadir_format(),
            &tx_bodies,
        )?;
        let blockchain_provider = BlockchainProvider::new(provider_factory)?;
        let task_spawner = task_manager.get_spawner();
        let restored_state_floor = Self::read_restored_state_floor(&node_config)?;
        set_basefee_address(basefee_address);
        // baseline the block-building counters at zero now, while the recorder is known to be
        // installed, so a node that never drops a transaction still exports both series
        crate::metrics::init();
        let tx_forwarder = Self::new_tx_forwarder(reth_config.tx_forward(), &node_config)?;
        let execution_cache = exec_cache::ExecutionCacheSlot::new(&node_config.chain.genesis);

        let env = Self {
            inner: Arc::new(RethEnvInner {
                node_config,
                blockchain_provider,
                evm_config,
                task_spawner,
                restored_state_floor,
                tx_forwarder,
                execution_cache: parking_lot::Mutex::new(execution_cache),
                persisted_batch_sink: std::sync::OnceLock::new(),
                datadir_format,
                tx_bodies,
                tx_body_cache_fill: std::sync::OnceLock::new(),
                epoch_close_replay_gate: parking_lot::Mutex::new(()),
                #[cfg(any(feature = "test-utils", test))]
                persist_fault_injections: std::sync::atomic::AtomicU32::new(0),
                #[cfg(any(feature = "test-utils", test))]
                persist_late_fault_injections: std::sync::atomic::AtomicU32::new(0),
                #[cfg(any(feature = "test-utils", test))]
                persist_attempts: std::sync::atomic::AtomicU32::new(0),
                #[cfg(any(feature = "test-utils", test))]
                saved_tx_positions: Default::default(),
            }),
        };
        // a test build's stand-in for packs remembers each batch as its persist returns
        #[cfg(any(feature = "test-utils", test))]
        if env.inner.tx_bodies.has_memory_batches() {
            env.install_tx_body_cache_fill()?;
        }
        Ok(env)
    }

    /// The datadir's format: its storage layout and where it keeps its transactions.
    pub fn datadir_format(&self) -> DatadirFormat {
        self.inner.datadir_format
    }

    /// Give the transaction resolver the node's consensus packs: `chain` for the live epoch (held
    /// weakly: the env never keeps the chain open) and `epochs_dir` (the directory holding the
    /// `epoch-{N}` directories) for the closed ones, and fill its decoded-batch cache with the
    /// batches each persist stores by position. Once per env, before anything reads transactions;
    /// a datadir that stores its transactions inline needs neither, and takes nothing.
    ///
    /// First it refuses a datadir whose rows can point into a pack `epochs_dir` lacks
    /// ([`TxPackCoverageError`]): every epoch from the one of the block holding the lowest stored
    /// transaction to the one of the block holding the highest must have its pack's data log. The
    /// node calls this at startup, so a lost pack stops it there.
    pub fn attach_tx_packs(
        &self,
        chain: &tn_storage::consensus::ConsensusChain,
        epochs_dir: PathBuf,
    ) -> eyre::Result<()> {
        if self.inner.datadir_format.tx_bodies == TxBodies::Inline {
            return Ok(());
        }
        self.check_tx_pack_coverage(&epochs_dir)?;
        self.inner.tx_bodies.attach_packs(PackSource::new(ChainPacks::new(chain, epochs_dir)))?;
        #[cfg(any(feature = "test-utils", test))]
        if self.inner.tx_bodies.has_memory_batches() {
            // installed at construction
            return Ok(());
        }
        self.install_tx_body_cache_fill()
    }

    /// Feed the transaction resolver's cache fill from every persist, in a datadir that stores
    /// transactions by position. Once.
    fn install_tx_body_cache_fill(&self) -> eyre::Result<()> {
        if self.inner.datadir_format.tx_bodies == TxBodies::Pointers {
            self.inner
                .tx_body_cache_fill
                .set(TxBodyCacheFill(self.inner.tx_bodies.clone()))
                .map_err(|_| eyre::eyre!("the tx-body cache fill is already installed"))?;
        }
        Ok(())
    }

    /// Build the shared `--forward-txs` relay, or `None` when forwarding is off.
    ///
    /// The clients connect lazily, so an unreachable target does not fail startup. The log
    /// line carries the target count only: the targets are private operator configuration.
    fn new_tx_forwarder(
        config: &TxForwardConfig,
        node_config: &NodeConfig<RethChainSpec>,
    ) -> eyre::Result<Option<Arc<TxForwarder>>> {
        config
            .targets
            .as_ref()
            .map(|targets| {
                let sanitize =
                    config.sanitize.then(|| SanitizeRules::new(node_config.chain.chain.id()));
                let forwarder = TxForwarder::new(
                    targets,
                    sanitize,
                    node_config.rpc.rpc_max_request_size_bytes(),
                )?
                .with_mirror(config.mirror);
                info!(
                    target: "tn::rpc",
                    targets = targets.as_slice().len(),
                    sanitize = config.sanitize,
                    mirror = config.mirror,
                    "forwarding raw transaction submissions"
                );
                Ok(Arc::new(forwarder))
            })
            .transpose()
    }

    /// Whether `eth_sendRawTransaction` and `eth_sendRawTransactionSync` are forwarded to the
    /// `--forward-txs` targets instead of entering this node's pool.
    pub fn forwards_transactions(&self) -> bool {
        self.inner.tx_forwarder.is_some()
    }

    /// Warn, at most once per process, that `--forward-txs` is set on a committee member.
    ///
    /// The flag is meant for public RPC observers. On a committee member it still works, but
    /// transactions submitted to this node's RPC skip its own pool and batches. This is never an
    /// error. Called at the start of every epoch in which the node is a committee member, so a
    /// node promoted after startup is warned too. Returns whether this call logged the warning.
    pub fn warn_if_forwarding_on_committee_member(&self) -> bool {
        let first = self
            .inner
            .tx_forwarder
            .as_ref()
            .is_some_and(|forwarder| forwarder.claim_committee_warning());
        if first {
            warn!(
                target: "tn::rpc",
                "--forward-txs is set on a committee member: RPC submissions bypass this node's pool"
            );
        }
        first
    }

    /// Create a new Reth DB.
    /// Break this out so this can be created upfront and used even on a
    /// restart (when catching up for instance).
    ///
    /// Opens on this build's engine, MDBX or tn-lmdb, and refuses a directory holding the other
    /// engine's database (`database::open_rw`).
    pub fn new_database<P: AsRef<Path>>(
        reth_config: &RethConfig,
        db_path: P,
    ) -> eyre::Result<RethDb> {
        let db_path = db_path.as_ref();
        info!(target: "tn::reth", path = ?db_path, backend = database::BACKEND, "opening database");
        database::open_rw(reth_config, db_path)
    }

    /// Absolute path of the restored-state floor marker inside `node_config`'s datadir root.
    pub(crate) fn restored_state_floor_path(node_config: &NodeConfig<RethChainSpec>) -> PathBuf {
        Self::restored_state_floor_marker(node_config.datadir().data_dir())
    }

    /// Absolute path of the restored-state floor marker under a TN datadir root, for callers
    /// outside this crate that hold only the datadir path: the CLI's failed-import cleanup
    /// removes the marker through this, so an aborted restore cannot leave a stale floor that
    /// poisons a later normal sync of the same datadir.
    pub fn restored_state_floor_marker(datadir: impl AsRef<Path>) -> PathBuf {
        datadir.as_ref().join(RESTORED_STATE_FLOOR_FILE)
    }

    /// Read the datadir's restored-state floor marker, if one exists.
    ///
    /// A missing file is the normal case (`Ok(None)`): the node was not bootstrapped from a
    /// snapshot. An unreadable or unparseable file is a hard error rather than `None` — treating
    /// a corrupt marker as "no floor" would silently re-admit the below-floor pinned reads the
    /// marker exists to refuse.
    fn read_restored_state_floor(
        node_config: &NodeConfig<RethChainSpec>,
    ) -> eyre::Result<Option<u64>> {
        let path = Self::restored_state_floor_path(node_config);
        std::fs::read_to_string(&path)
            .map(Some)
            .or_else(|e| (e.kind() == std::io::ErrorKind::NotFound).then_some(None).ok_or(e))
            .map_err(|e| {
                eyre::eyre!("failed to read restored-state floor marker {}: {e}", path.display())
            })?
            .map(|contents| {
                contents.trim().parse::<u64>().map_err(|e| {
                    eyre::eyre!(
                        "restored-state floor marker {} does not hold a block number: {e}; \
                         delete the file ONLY if this datadir was never bootstrapped from a \
                         snapshot — a restored datadir without its floor silently serves empty \
                         state for pre-snapshot reads",
                        path.display()
                    )
                })
            })
            .transpose()
    }

    /// Persist the datadir's restored-state floor marker: the snapshot's final block `B`, the
    /// only block whose state the restore imports — nothing below it is readable.
    ///
    /// Called by `SnapshotRestorer::import_chain_scaffold` (`snapshot.rs`) BEFORE any chain data
    /// commits, so no restored datadir can exist without its floor. That ordering only survives
    /// a crash if the marker is durable first: the scaffold's mdbx and static-file commits
    /// fsync, while a bare `std::fs::write` can sit in the page cache indefinitely. So this
    /// stages a temp file, fsyncs it, renames it over the final path (a torn marker can never be
    /// observed), and fsyncs the parent directory. The marker is read back by [`RethEnv::new`]
    /// on every later construction over this datadir — never by the env that wrote it:
    /// `SnapshotRestorer`'s own env was built over the pre-scaffold empty datadir and keeps
    /// `None`, and the restore's only pinned read targets the snapshot's final block, which the
    /// floor admits.
    pub(crate) fn write_restored_state_floor(&self, floor: u64) -> eyre::Result<()> {
        let path = Self::restored_state_floor_path(self.node_config());
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, format!("{floor}\n")).map_err(|e| {
            eyre::eyre!("failed to stage restored-state floor marker {}: {e}", tmp.display())
        })?;
        std::fs::File::open(&tmp).and_then(|f| f.sync_all()).map_err(|e| {
            eyre::eyre!("failed to fsync restored-state floor marker {}: {e}", tmp.display())
        })?;
        std::fs::rename(&tmp, &path).map_err(|e| {
            eyre::eyre!("failed to publish restored-state floor marker {}: {e}", path.display())
        })?;
        path.parent()
            .map(|dir| std::fs::File::open(dir).and_then(|d| d.sync_all()))
            .transpose()
            .map(|_| ())
            .map_err(|e| {
                eyre::eyre!(
                    "failed to fsync the datadir holding restored-state floor marker {}: {e}",
                    path.display()
                )
            })
    }

    /// The restored-state floor of a snapshot-restored datadir: block `B`, the snapshot's final
    /// block, read from the marker at construction. `None` on a datadir that was not restored.
    ///
    /// This node did not execute `B` or any block below it: the restore imported `B`'s state and
    /// scaffolded the headers below it. Every block above `B` was executed here.
    pub fn restored_state_floor(&self) -> Option<u64> {
        self.inner.restored_state_floor
    }

    /// Return the lowest block number whose header is guaranteed REAL on this datadir.
    ///
    /// `0` on a normally-synced node: every persisted header is real down to genesis. On a
    /// snapshot-restored datadir, real headers exist only inside the restore window; every block
    /// below it is a scaffold dummy (`ExecHeader::default()` with a zero hash and zero nonce,
    /// `SnapshotRestorer::import_chain_scaffold` in `snapshot.rs`). Backward header walks must
    /// stop here instead of genesis: below this bound the dummy nonces never change, so a walk
    /// keyed on nonce changes (`last_executed_output_blocks` in `tn-node`) would read every
    /// header down to block 0 (O(chain-height) reads inside startup) and hand its caller a
    /// synthetic header (issue #1321).
    ///
    /// Only the snapshot block `B` is persisted (the floor marker), not the window start, so the
    /// bound is derived: the restore admits a window only if it starts at or below
    /// `max(1, B - (BLOCKHASH_ANCESTORS - 1))` (`import_chain_scaffold`), making that expression
    /// the lowest block guaranteed real. The actual window may reach one block lower; stopping
    /// at the guarantee merely trims the walk by that block, while trusting an unpersisted
    /// window start could admit a dummy read.
    pub fn real_header_floor(&self) -> u64 {
        use tn_storage::exec_state_pack::BLOCKHASH_ANCESTORS;
        self.inner
            .restored_state_floor
            .map_or(0, |b| b.saturating_sub(BLOCKHASH_ANCESTORS - 1).max(1))
    }

    /// Initialize the provider factory and related components, and return it with the datadir's
    /// format.
    ///
    /// `new_datadir_format` is the format a new datadir is asked for; an existing datadir keeps
    /// its own (`layout::settle`). `tx_bodies` is installed on the static files as their
    /// transaction resolver.
    fn init_provider_factory(
        node_config: &NodeConfig<RethChainSpec>,
        database: RethDb,
        new_datadir_format: DatadirFormat,
        tx_bodies: &Arc<TxBodySource>,
    ) -> eyre::Result<(ProviderFactory<TelcoinNode>, DatadirFormat)> {
        // Initialize provider factory with static files
        let datadir = node_config.datadir();
        let rocksdb_provider = reth_provider::providers::RocksDBProvider::new(datadir.data_dir())?;
        let runtime = reth_tasks::Runtime::with_existing_handle(tokio::runtime::Handle::current())?;
        let provider_factory = ProviderFactory::new(
            database,
            Arc::clone(&node_config.chain),
            StaticFileProvider::read_write(datadir.static_files())?,
            rocksdb_provider,
            runtime,
        )?;

        // Settle the datadir's storage layout before anything else reads or writes through the
        // factory: the consistency check below prunes static files by the layout's rules, so a
        // datadir it cannot classify safely is refused first.
        let format = layout::settle(&provider_factory, new_datadir_format)?;
        let layout = format.layout;

        // The resolver of the transactions a pointer datadir stores by position, before anything
        // reads one. Installing it writes nothing; an inline datadir never calls it.
        provider_factory
            .static_file_provider()
            .set_tx_body_resolver(tx_bodies.clone() as Arc<dyn TxBodyResolver<TNPrimitives>>)?;

        // Reconcile the storage backends before anything reads or writes through the factory.
        // `persist_executed_output` (env/execution.rs) commits through reth's non-atomic
        // multi-backend commit: static files are made durable, RocksDB commits, then MDBX commits
        // last. The static files' segment threads in `save_blocks` sync each segment and write
        // its configuration (vendored TN-0118), so from the end of `save_blocks` a crash, or a
        // failure before the MDBX commit, durably leaves static files and/or RocksDB one output
        // ahead of the MDBX tip. `check_consistency` heals exactly that direction in place: it
        // prunes the leading backends down to the MDBX stage checkpoints, which
        // `save_blocks` advances inside the same MDBX transaction as the blocks. Without
        // this call the divergence is permanent: every restart re-persists the same block
        // into static files that already hold it, `save_blocks` fails with
        // `UnexpectedStaticFileBlockNumber`, and the engine's `retryable_persist_fault`
        // correctly treats that as terminal (issue #1238).
        //
        // A returned unwind target is the opposite divergence: MDBX committed past a backend
        // that lost data. The commit ordering cannot produce that state; only corruption or
        // manual datadir changes can. Reth's launcher heals it by running an unwind pipeline,
        // but TN has no stage pipeline to unwind MDBX, so refuse to start instead of serving a
        // datadir whose backends disagree.
        //
        // Under reth's storage v2 layout the check also covers the transaction senders and both
        // changeset segments. A snapshot restore must leave each exactly at the stage
        // checkpoints, or startup refuses here: `SnapshotRestorer::import_chain_scaffold` advances
        // them (`snapshot_restores_across_storage_layouts` reopens a restored v2 datadir).
        let (rocksdb_unwind, static_file_unwind) = provider_factory.check_consistency()?;
        [("RocksDB", rocksdb_unwind), ("the static files", static_file_unwind)]
            .into_iter()
            .filter_map(|(backend, target)| {
                target.map(|block| format!("{backend} (unwind target {block})"))
            })
            .reduce(|left, right| format!("{left}, {right}"))
            .map_or(Ok(()), |lagging| {
                Err(eyre::eyre!(
                    "storage consistency check found the database ahead of {lagging}. Startup \
                     cannot heal this direction: the backend lost data, which indicates \
                     corruption or manual datadir changes. Before restarting, restore the \
                     execution database (`db`, `static_files` and any `restored-state-floor`, \
                     all from one stop) from a backup, or rebuild it (`telcoin-network db \
                     reset-execution`). A restore of the whole datadir, or into a new one from \
                     a snapshot, replaces `consensus-db` too: a validator restored that way \
                     stays stopped until the network has closed the epoch it was last in"
                ))
            })?;

        // Initialize genesis if needed, in the settled layout: a new datadir records it in reth's
        // `storage_settings` row with genesis; an existing one keeps its row.
        let genesis_hash = init_genesis_with_settings(&provider_factory, layout.settings())?;
        debug!(target: "tn::execution", chain=%node_config.chain.chain, ?genesis_hash, %layout, "Initialized genesis");

        Ok((provider_factory, format))
    }

    /// Initialize a new transaction pool for worker.
    ///
    /// The `base_fee` container supplies the pool's pending base fee for the worker's current
    /// epoch (issue #1262).
    pub fn init_txn_pool(&self, base_fee: BaseFeeContainer) -> eyre::Result<WorkerTxPool> {
        WorkerTxPool::new(
            self.node_config(),
            self.get_task_spawner(),
            self.blockchain_provider(),
            self.evm_config(),
            base_fee,
        )
    }

    /// Initialize a worker transaction pool WITHOUT its canonical-state maintenance task.
    ///
    /// Test seam for the broadcast-lag recovery path (issue #1236): a lagged pool is one
    /// whose maintenance task missed `Commit` notifications, and reproducing that state
    /// deterministically requires committing canonical blocks while no task is subscribed.
    #[cfg(test)]
    pub(crate) fn init_txn_pool_without_maintenance(
        &self,
        base_fee: BaseFeeContainer,
    ) -> eyre::Result<WorkerTxPool> {
        WorkerTxPool::build(
            self.node_config(),
            self.get_task_spawner(),
            self.blockchain_provider(),
            self.evm_config(),
            base_fee,
        )
    }

    /// Return the reth [`NodeConfig`] this env was built from: chain spec, datadir,
    /// and the database/RPC/pool settings reth derives its helpers from.
    pub(crate) fn node_config(&self) -> &NodeConfig<RethChainSpec> {
        &self.inner.node_config
    }

    /// Return the blockchain provider: the full read stack that layers the canonical
    /// in-memory state (recently executed blocks, canonical head, finalized/safe
    /// tracking) over the committed MDBX + static-file state.
    ///
    /// Contrast with reads through its `database_provider_ro()`, which see one
    /// consistent snapshot of COMMITTED state only and never the in-memory blocks.
    /// The read APIs in `env/helpers.rs` pick between the two per call (e.g. the
    /// canonical head comes from the in-memory state while `last_block_number` is
    /// committed-only), and `heal_finalized_to_persisted_tip` in `env/epoch.rs`
    /// depends on the committed-only view to read the persisted tip.
    pub(crate) fn blockchain_provider(&self) -> &BlockchainProvider<TelcoinNode> {
        &self.inner.blockchain_provider
    }

    /// Return the EVM config used to build and execute TN blocks: the chain spec plus
    /// the shared gas accumulator, wiring the TN handler (base-fee redirection, gas-limit
    /// penalty) and the TN precompiles.
    pub(crate) fn evm_config(&self) -> &TnEvmConfig {
        &self.inner.evm_config
    }

    /// Build the read-only database stack over the state at `header`: state provider →
    /// [`StateProviderDatabase`] → [`State`] with bundle updates enabled.
    ///
    /// This is the shared construction for every pinned, non-committing contract read, and the
    /// ONE enforcement point for the restored-state floor: a pin below the floor is refused
    /// here, before any provider state is touched, as a [`RestoredStateFloorError`] carried in
    /// [`ProviderError::Other`], so every consumer inherits the refusal instead of silently
    /// reading every account as "never written" (the gap `read_contract_at_block` had, #1136).
    /// Taking the full [`SealedHeader`] rather than a bare hash removes the number/hash
    /// ambiguity of the hash-only signature: every production caller resolves the header from
    /// the provider, so the compared number and the resolved hash come from one record. A
    /// hand-built `SealedHeader` can still pair a number with a foreign hash (tests do), so the
    /// floor guards against API misuse, not against forged headers.
    ///
    /// ARCHIVE-MODE ASSUMPTION: the `state_by_block_hash` call below stays deterministic only
    /// because this node never constructs a pruner; with pruning enabled, reth's historical
    /// provider can silently fall back to TIP state for a pinned read. Revisit every consumer
    /// of this constructor before enabling pruning (the full note lives on
    /// `pinned_state_and_env` in `env/epoch.rs`).
    ///
    /// Callers create their own EVM over the returned stack and keep their site-specific mapping
    /// of the [`ProviderResult`] error (node-local provider faults classify differently per
    /// caller). Block-building paths use a different, cached DB stack and must not switch to
    /// this one.
    pub(crate) fn read_only_state_db(
        &self,
        header: &SealedHeader,
    ) -> ProviderResult<State<StateProviderDatabase<StateProviderBox>>> {
        // refuse pins below the restored-state floor before touching the provider: below it the
        // datadir holds headers but no state, and the read would resolve silently to "never
        // written" values instead of failing
        self.inner
            .restored_state_floor
            .filter(|floor| header.number < *floor)
            .map_or(Ok(()), |floor| {
                Err(ProviderError::other(RestoredStateFloorError::new(header.number, floor)))
            })?;
        let state_provider = self.inner.blockchain_provider.state_by_block_hash(header.hash())?;
        let state = StateProviderDatabase::new(state_provider);
        Ok(State::builder().with_database(state).with_bundle_update().build())
    }

    /// Return the task spawner taken from the `TaskManager` passed to
    /// [`RethEnv::new`]; components built on this env (e.g. the worker transaction
    /// pool) use it so their tasks run under the node's task manager.
    pub fn get_task_spawner(&self) -> &TaskSpawner {
        &self.inner.task_spawner
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        payload::TNPayload,
        test_utils::{
            consensus_output_for_tests, execute_payload_and_update_canonical_chain,
            test_genesis_with_consensus_registry,
        },
    };
    use reth_provider::{
        DatabaseProviderFactory as _, StageCheckpointReader as _, StaticFileSegment,
        StaticFileWriter as _,
    };
    use reth_stages_types::StageId;
    use tempfile::TempDir;
    use tn_types::TaskManager;

    /// Regression test for issue #1238: startup must reconcile static files left AHEAD of the
    /// database by a crash inside `persist_executed_output`'s commit window.
    ///
    /// `persist_executed_output` (env/execution.rs) commits through reth's non-atomic
    /// multi-backend commit: the static-file writers finalize first, the MDBX transaction
    /// commits last. A crash between the two durably leaves the headers static file one block
    /// ahead of the MDBX tip. Without `check_consistency` in `init_provider_factory` that
    /// divergence was permanent: every restart re-persisted the same block into static files
    /// that already hold it, `save_blocks` failed with
    /// `ProviderError::UnexpectedStaticFileBlockNumber`, and the engine's
    /// `retryable_persist_fault` correctly treated that as terminal: a crash loop.
    ///
    /// The test persists block 1 through the production path, then reproduces the crash window
    /// for block 2 by hand: `save_blocks` appends block 2 to both backends and makes the static
    /// files durable (each segment's configuration included, vendored TN-0118), the headers
    /// writer's commit publishes its index, and the MDBX transaction is dropped uncommitted. On
    /// disk the static files are durably at 2 while MDBX is at 1, exactly the post-crash state.
    /// A "restart" (a second `RethEnv` over the same datadir) must then (a) construct Ok,
    /// (b) heal the headers static-file tip back to 1 (`check_consistency` prunes the leading
    /// static files down to the MDBX stage checkpoints), and (c) accept block 2 again through
    /// the normal persist path.
    #[tokio::test]
    async fn test_startup_heals_static_files_ahead_of_database() -> eyre::Result<()> {
        let genesis = test_genesis_with_consensus_registry(4);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let tmp = TempDir::new().expect("create temp dir");
        let tm1 = TaskManager::new("consistency check env1");
        let env1 = RethEnv::new_for_temp_chain(chain.clone(), tmp.path(), &tm1, None)?;

        // block 1: execute + durably persist through the production path
        let output1 = consensus_output_for_tests(2, 0, 1, false);
        let payload1 = TNPayload::new_for_test(chain.sealed_genesis_header(), &output1);
        let block1 = execute_payload_and_update_canonical_chain(&env1, payload1, vec![])?;
        let header1 = block1.recovered_block.clone_sealed_header();
        assert_eq!(env1.last_block_number()?, 1, "block 1 must be committed");

        // block 2: build it, then simulate the crash inside the commit window. save_blocks
        // appends block 2 to the static-file writers and the MDBX transaction and leaves the
        // static files durably at 2; the headers writer's commit only publishes its index for
        // the assertion below, and dropping the provider aborts the MDBX transaction, so MDBX
        // stays at 1.
        let output2 = consensus_output_for_tests(2, 0, 2, false);
        let payload2 = TNPayload::new_for_test(header1.clone(), &output2);
        let no_txs: Vec<Vec<u8>> = Vec::new();
        let block2 =
            env1.build_block_from_batch_payload(payload2, &no_txs, &mut OutputTrieOverlay::new())?;
        {
            let provider_rw = env1.blockchain_provider().database_provider_rw()?;
            provider_rw.save_blocks(vec![block2], reth_provider::SaveBlocksMode::Full)?;
            let sf = provider_rw.static_file_provider();
            sf.latest_writer(StaticFileSegment::Headers)?.commit()?;
            // drop WITHOUT provider_rw.commit(): the MDBX transaction aborts
            drop(provider_rw);
        }
        assert_eq!(
            env1.blockchain_provider()
                .static_file_provider()
                .get_highest_static_file_block(StaticFileSegment::Headers),
            Some(2),
            "crash window must leave the headers static file durably at 2"
        );
        // the committed tip reads from the `Finish` checkpoint, so it stays at 1 although the
        // headers static file is at 2; the provider's own `last_block_number`
        // resolves through that static file and would say 2 here
        assert_eq!(env1.last_block_number()?, 1, "the committed tip must ignore the torn header");
        // the MDBX-side oracle is the Headers stage checkpoint: it is exactly what
        // `check_consistency` compares the static-file tip against, and like the `Finish`
        // checkpoint it only moves when the MDBX transaction commits
        let headers_checkpoint = env1
            .blockchain_provider()
            .database_provider_ro()?
            .get_stage_checkpoint(StageId::Headers)?
            .map_or(0, |checkpoint| checkpoint.block_number);
        assert_eq!(headers_checkpoint, 1, "the Headers checkpoint must still be 1 after the abort");
        drop(env1);
        drop(tm1);

        // "restart": reopen the same datadir; (a) construction must succeed
        let tm2 = TaskManager::new("consistency check env2");
        let env2 = RethEnv::new_for_temp_chain(chain, tmp.path(), &tm2, None)?;

        // (b) startup healed the headers static-file tip back to the MDBX tip
        assert_eq!(
            env2.blockchain_provider()
                .static_file_provider()
                .get_highest_static_file_block(StaticFileSegment::Headers),
            Some(1),
            "check_consistency must prune the headers static file back to the MDBX tip"
        );
        assert_eq!(env2.last_block_number()?, 1, "the committed tip must read 1 after the heal");

        // (c) block 2 re-persists cleanly through the production path, the exact step that
        // crash-looped with `UnexpectedStaticFileBlockNumber` before the fix
        let output2 = consensus_output_for_tests(2, 0, 2, false);
        let payload2 = TNPayload::new_for_test(header1, &output2);
        execute_payload_and_update_canonical_chain(&env2, payload2, vec![])?;
        assert_eq!(env2.last_block_number()?, 2, "block 2 must commit after the heal");

        Ok(())
    }
}
