//! Configure reth environment through CLI.
//!
//! This is the only reth CLI/config surface TN exposes: [`RethCommand`] narrows reth's full
//! argument set to RPC, transaction-pool, and database args, and [`RethConfig::new`] fills in
//! the rest of reth's `NodeConfig` with pinned values — no reth payload builder, no dev/debug
//! options, and reth's metrics server never launched (the prometheus endpoint is owned by
//! `tn-metrics`). reth's devp2p networking is not compiled in at all (TN runs its own libp2p
//! stack; see vendor/reth CHANGES.md TN-0008).
//!
//! Security/operational policies enforced here:
//! - RPC namespace allowlist: only the modules in `ALLOWED_MODULES` (eth, net, web3, debug, trace,
//!   rpc) and TN's own `tn` namespace can be enabled, and every module dropped from a selection is
//!   warned about by name. An enabled transport without `--http.api`/`--ws.api`, and an `all` style
//!   selection, resolve to the default set (eth, net, web3, rpc, tn), which deliberately omits the
//!   expensive `debug` and `trace` namespaces: they stay available, but only when named explicitly,
//!   and enabling them warns (see `RethConfig::validate_rpc_modules`). An explicit list is served
//!   as written, so a list without `tn` serves no `tn_*` methods and `none` serves nothing. The IPC
//!   transport has no selection flag; it serves the default set (`RethConfig::ipc_modules`, applied
//!   in `RethEnv::get_rpc_server`). `RethEnv::get_rpc_server` merges the `tn_*` methods into
//!   exactly the transports whose selection includes `tn`.
//! - Pruning is disabled: every `PruningArgs` field is off, so nodes keep full history (archive
//!   mode). Other code relies on this — e.g. ExEx replay treats missing receipts for an existing
//!   block as database corruption (`TnRethError::ReplayReceiptsMissing`), which is only sound
//!   because receipts are never pruned, and every pinned consensus-registry read resolves its state
//!   against fully indexed history. [`RethConfig::ensure_archive_mode`] enforces this at startup
//!   rather than leaving it to the defaults above, and `etc/archive-mode-guard.sh` fails the build
//!   if a pruner entry point is introduced.
//! - Reth's process-global defaults are seeded with TN's values via [`init_reth_defaults`], which
//!   must run before any [`TxPoolArgs`] or reth `RpcServerArgs` is parsed or default-constructed:
//!   the per-sender transaction-pool slot default is raised to
//!   [`TN_TXPOOL_MAX_ACCOUNT_SLOTS_PER_SENDER`] (256, vs reth's 16), the pool's minimal protocol
//!   fee default becomes [`MIN_PROTOCOL_BASE_FEE`] (vs reth's 7 wei), and the default IPC endpoint
//!   becomes TN's [`DEFAULT_IPC_ENDPOINT`] (`tn.ipc`) rather than reth's `reth.ipc`.

use std::{collections::HashSet, path::Path, sync::Arc, time::Duration};

use clap::Parser;
use reth_chainspec::ChainSpec as RethChainSpec;
// The engine-tree defaults, from reth-engine-primitives (reth-tasks has its own
// `DEFAULT_RESERVED_CPU_CORES` with a different value; this is the engine's).
use reth_engine_primitives::{
    DEFAULT_MEMORY_BLOCK_BUFFER_TARGET, DEFAULT_PERSISTENCE_THRESHOLD, DEFAULT_RESERVED_CPU_CORES,
    DEFAULT_SPARSE_TRIE_MAX_STORAGE_TRIES, DEFAULT_SPARSE_TRIE_PRUNE_DEPTH,
};
use reth_node_core::{
    args::{
        DatabaseArgs, DebugArgs, DefaultRpcServerArgs, DefaultTxPoolValues, DevArgs, EngineArgs,
        EraArgs, EraSourceArgs, MetricArgs, PayloadBuilderArgs, PruningArgs, StaticFilesArgs,
        StorageArgs, TxPoolArgs,
    },
    node_config::{NodeConfig, DEFAULT_CROSS_BLOCK_CACHE_SIZE_MB},
};
use reth_rpc_builder::{RethRpcModule, RpcModuleSelection};
use tn_lmdb_reth::GapFill;
use tn_types::{ETHEREUM_BLOCK_GAS_LIMIT_30M, MIN_PROTOCOL_BASE_FEE};
use tracing::{info, warn};

use crate::{
    dirs::path_to_datadir,
    rpc_server_args::{RpcServerArgs, DEFAULT_IPC_ENDPOINT},
    rpc_tx_forward::TxForwardConfig,
    DatadirFormat, StorageLayout, TxBodies, TX_BODY_CACHE_BYTES,
};

/// A wrapper abstraction around a Reth node config.
///
/// The second field carries TN's transaction-forwarding settings (`--forward-txs`,
/// `--sanitize-txs`), which reth's `NodeConfig` has no place for. The third is the storage layout
/// a new datadir gets ([`RethConfig::new_datadir_layout`]). The fourth is tn-lmdb's gap fill,
/// `--db.gap-fill` (off, a width in pages, or auto; [`RethConfig::db_gap_fill`]), which reth's
/// `DatabaseArgs` has no place for. The fifth is where a new datadir keeps its transactions and
/// the decoded-batch cache's budget ([`RethConfig::new_datadir_tx_bodies`],
/// [`RethConfig::tx_body_cache_bytes`]).
#[derive(Clone, Debug)]
pub struct RethConfig(
    pub(crate) NodeConfig<RethChainSpec>,
    pub(crate) TxForwardConfig,
    pub(crate) StorageLayout,
    pub(crate) GapFill,
    pub(crate) TxBodiesConfig,
);

/// Where a new datadir keeps its transactions, and how the env reads those a datadir stores by
/// position (`env::tx_bodies`).
#[derive(Clone, Debug)]
pub(crate) struct TxBodiesConfig {
    /// What a new datadir is asked for ([`TxBodies::for_new_datadirs`] unless chosen).
    new_datadirs: TxBodies,
    /// The decoded-batch cache's budget in bytes ([`TX_BODY_CACHE_BYTES`] unless chosen; 0: none).
    cache_bytes: usize,
    /// Test builds: the `MemoryBatches` to read batches from before any consensus pack, and to
    /// remember every batch a persist stores by position in (temp chains that store transactions
    /// by position use the process-wide one).
    #[cfg(any(test, feature = "test-utils"))]
    memory_batches: Option<Arc<crate::MemoryBatches>>,
}

impl Default for TxBodiesConfig {
    fn default() -> Self {
        Self {
            new_datadirs: TxBodies::for_new_datadirs(),
            cache_bytes: TX_BODY_CACHE_BYTES,
            #[cfg(any(test, feature = "test-utils"))]
            memory_batches: None,
        }
    }
}

/// Reth specific command line args.
#[derive(Debug, Parser, Clone)]
pub struct RethCommand {
    /// All rpc related arguments
    #[clap(flatten)]
    pub rpc: RpcServerArgs,

    /// Transaction-pool arguments with the `--txpool` prefix.
    ///
    /// TN applies the per-transaction byte and gas limits at admission. The byte limit
    /// must fit within the batch protocol's byte limit. Queued and basefee transactions
    /// expire according to `--txpool.lifetime`, with reth's local-origin exemptions unless
    /// `--txpool.nolocals` is set. Private transactions (`--forward-txs-mirror` copies) expire
    /// after the same lifetime from any subpool. A zero lifetime expires at the next timer sweep.
    /// `--txpool.minimum-priority-fee` is unsupported and rejected at pool startup, since
    /// TN's fee policy permits zero-tip transactions.
    #[clap(flatten)]
    pub txpool: TxPoolArgs,

    /// All database related arguments
    #[clap(flatten)]
    pub db: DatabaseArgs,

    /// tn-lmdb only: gap fill, `auto`, `off` or a width in pages (at most 64; 0 is off). Unset, it
    /// is `auto` on Linux and off elsewhere ([`DEFAULT_DB_GAP_FILL`]). A durable commit first
    /// rewrites each gap of at most this many clean pages between two runs of its dirty pages with
    /// the bytes they hold, so the disk takes fewer, larger writes for more bytes written. A width
    /// suits disks that cap I/Os per second (cloud block storage), not local NVMe; `auto` chooses
    /// the width per commit from the disk's measured costs (settling at 0 where filling does not
    /// pay). Refused on MDBX, whose build defaults to off. The rewritten pages include live pages
    /// of the last durable state, so gap fill is safe at a power loss only on a drive that writes
    /// each logical block atomically when the power fails (NVMe, cloud block storage); on any
    /// other drive set `off`, since `auto` also fills while it measures the disk.
    #[arg(long = "db.gap-fill", value_name = "PAGES|auto", help_heading = "Database")]
    pub db_gap_fill: Option<GapFill>,
}

/// The execution database's largest single growth step when `--db.growth-step` is unset: the
/// backend's default (tn-lmdb's `MAX_GROWTH`, 1 GiB; reth's 4 GiB for MDBX). A command that keeps
/// the node's import floor (`db import-epoch`) starts from this, as the node does
/// ([`RethConfig::execution_db_growth_step`]).
pub fn default_execution_db_growth_step() -> u64 {
    #[cfg(not(feature = "mdbx"))]
    let default = tn_lmdb_reth::MAX_GROWTH;
    #[cfg(feature = "mdbx")]
    let default = 4 << 30;
    default
}

/// Parse a size the way the node's `--db.growth-step` is parsed (`4GB`, `512MB`, a number of
/// bytes): by reth's own parser, so a command that takes the node's value reads it the same way.
pub fn parse_db_growth_step(size: &str) -> Result<u64, String> {
    #[derive(Parser)]
    struct Parse {
        #[command(flatten)]
        db: DatabaseArgs,
    }
    let parsed =
        Parse::try_parse_from(["telcoin-network", "--db.growth-step", size]).map_err(|e| {
            std::error::Error::source(&e).map_or_else(|| e.to_string(), |e| e.to_string())
        })?;
    Ok(parsed.db.growth_step.map_or(0, |step| u64::try_from(step).unwrap_or(u64::MAX)))
}

/// The gap fill a node runs with when `--db.gap-fill` is unset.
///
/// [`GapFill::Auto`] on the tn-lmdb build on Linux: a completed commit leaves the same bytes on
/// disk whatever width it picks, it settles at 0 on local NVMe, and it cuts the write I/Os of a
/// durable commit on cloud block storage that caps them per second. It needs a drive that writes
/// each logical block atomically when the power fails, as the drives the hardware requirements
/// name do (the flag's help). Off on the MDBX build, which refuses gap fill, and on other OSes:
/// macOS syncs a commit as ranged msyncs, which mislead the width's cost fit.
pub const DEFAULT_DB_GAP_FILL: GapFill = if cfg!(all(target_os = "linux", not(feature = "mdbx"))) {
    GapFill::Auto
} else {
    GapFill::OFF
};

/// The reth rpc modules an operator may enable at all.
///
/// Disallow admin, txpool: they do not work as expected with TN, or at all. TN's own `tn`
/// module is allowed as well; it cannot live in a const array (see `is_allowed`).
const ALLOWED_MODULES: [RethRpcModule; 6] = [
    RethRpcModule::Eth,
    RethRpcModule::Net,
    RethRpcModule::Web3,
    RethRpcModule::Debug,
    RethRpcModule::Trace,
    RethRpcModule::Rpc,
];

/// The reth modules in the default set, which an absent flag and `--http.api all` expand to.
///
/// `default_modules` adds TN's `tn` module, which cannot live in a const array.
///
/// `debug` and `trace` are allowed but deliberately not part of `all`. They are the two most
/// expensive namespaces to serve, and TN nodes run archive mode by policy, so the whole chain
/// is traceable: an operator writing `all` should not silently pick up namespaces where one
/// request can cost orders of magnitude more than an `eth_*` call. Asking for them by name
/// still works, and warns.
const DEFAULT_MODULES: [RethRpcModule; 4] =
    [RethRpcModule::Eth, RethRpcModule::Net, RethRpcModule::Web3, RethRpcModule::Rpc];

/// Modules that are honoured only when named explicitly, never through `all`.
const EXPENSIVE_MODULES: [RethRpcModule; 2] = [RethRpcModule::Debug, RethRpcModule::Trace];

/// The name that selects TN's own `tn_*` namespace in `--http.api`/`--ws.api`.
pub(crate) const TN_MODULE: &str = "tn";

/// Every module name an operator can select, for the `--http.api`/`--ws.api` help text.
///
/// Reth's own list of names advertises modules TN drops (admin, txpool, ots, ...) and has no
/// entry for `tn`.
pub(crate) const SELECTABLE_MODULE_NAMES: [&str; 7] =
    ["eth", "net", "web3", "rpc", TN_MODULE, "debug", "trace"];

/// The selection entry for TN's own `tn_*` namespace.
///
/// Reth has no variant for `tn`: its parser turns the name into `RethRpcModule::Other("tn")`, and
/// its registry builds nothing for an `Other` module. The entry only decides which transports
/// `RethEnv::get_rpc_server` merges the `tn_*` methods into.
pub(crate) fn tn_module() -> RethRpcModule {
    RethRpcModule::Other(TN_MODULE.to_string())
}

/// Telcoin Network's per-sender transaction pool slot default.
///
/// Reth's own default is 16 (`TXPOOL_MAX_ACCOUNT_SLOTS_PER_SENDER`). The limit is an
/// admission-time anti-spam gate: once a sender already holds this many slots pool-wide, reth
/// rejects further externally-submitted transactions from it. TN raises the default because
/// its expected traffic is dominated by a small number of high-volume senders.
///
/// This is a default, not a floor. Operators override it with `--txpool.max-account-slots`,
/// including back down to reth's 16.
pub const TN_TXPOOL_MAX_ACCOUNT_SLOTS_PER_SENDER: usize = 256;

/// Seed reth's process-global defaults with TN's values.
///
/// Must run before any [`TxPoolArgs`] or reth `RpcServerArgs` is parsed or default-constructed.
/// Reth resolves those defaults out of process-wide `OnceLock`s, and the first read of each lock
/// fixes it for the life of the process, so a late call cannot take effect. The clap defaults and
/// the `Default` impls both read the locks.
///
/// Transaction pool: the per-sender slot default becomes
/// [`TN_TXPOOL_MAX_ACCOUNT_SLOTS_PER_SENDER`] (256, vs reth's 16). Seeding is what makes an
/// explicit `--txpool.max-account-slots 16` reachable: the value clap injects when the flag is
/// absent becomes 256, so an operator-supplied 16 is no longer indistinguishable from an unset
/// flag and needs no sentinel to detect.
///
/// The pool's minimal protocol fee default becomes [`MIN_PROTOCOL_BASE_FEE`] instead of reth's
/// 7 wei, so by default the pool rejects a transaction whose fee cap is below the protocol's
/// minimum base fee. An explicit `--txpool.minimal-protocol-fee` is honoured exactly as given, with
/// no clamp to [`MIN_PROTOCOL_BASE_FEE`] in either direction. A value below it admits transactions
/// that a worker on the EIP-1559 fee strategy never includes, because its base fee never falls
/// that low; they wait in the pool until `--txpool.lifetime` expires them.
///
/// RPC server: the default `ipcpath` becomes TN's [`DEFAULT_IPC_ENDPOINT`] (`tn.ipc`, vs reth's
/// `reth.ipc`). TN's own [`RpcServerArgs`] already carries that default through CLI parsing; the
/// seed covers the construction paths that never parse. Without it, `NodeConfig::default()` fills
/// a temp chain's config with reth's `ipcpath`, and every test env binds a socket at the fixed
/// global path `/tmp/reth.ipc` (issue #1165). TN's `From` impl also fills reth-side fields with
/// `..Default::default()`, which reads the same lock.
///
/// Idempotent, and safe to call from more than one entry point. A call that loses a race, or
/// that arrives after some other code has already read a lock, warns only when an effective
/// default actually differs from TN's, so repeat calls are silent.
pub fn init_reth_defaults() {
    if DefaultTxPoolValues::default()
        .with_max_account_slots(TN_TXPOOL_MAX_ACCOUNT_SLOTS_PER_SENDER)
        .with_minimal_protocol_basefee(MIN_PROTOCOL_BASE_FEE)
        .try_init()
        .is_err()
    {
        // The lock is already taken, so reading it back cannot change the outcome.
        let TxPoolArgs { max_account_slots, minimal_protocol_basefee, .. } = TxPoolArgs::default();
        if max_account_slots != TN_TXPOOL_MAX_ACCOUNT_SLOTS_PER_SENDER
            || minimal_protocol_basefee != MIN_PROTOCOL_BASE_FEE
        {
            warn!(
                target: "tn::reth",
                max_account_slots,
                expected_max_account_slots = TN_TXPOOL_MAX_ACCOUNT_SLOTS_PER_SENDER,
                minimal_protocol_basefee,
                expected_minimal_protocol_basefee = MIN_PROTOCOL_BASE_FEE,
                "reth transaction pool defaults already initialized; TN pool defaults not applied"
            );
        }
    }
    if DefaultRpcServerArgs::default()
        .with_ipcpath(DEFAULT_IPC_ENDPOINT.to_string())
        .try_init()
        .is_err()
    {
        // The lock is already taken, so reading it back cannot change the outcome.
        let effective = reth_node_core::args::RpcServerArgs::default().ipcpath;
        if effective != DEFAULT_IPC_ENDPOINT {
            warn!(
                target: "tn::reth",
                effective = %effective,
                expected = DEFAULT_IPC_ENDPOINT,
                "reth RPC server defaults already initialized; TN IPC endpoint default not applied"
            );
        }
    }
}

impl RethConfig {
    /// Resolve a transport's module selection to the explicit set TN serves on it.
    ///
    /// Modules that do not work as expected with TN (or at all) are dropped. `all`, reth's
    /// code-only `Standard`, and an absent flag on an enabled transport become the default set
    /// (eth, net, web3, rpc, tn). They have to be rewritten here rather than when the server is
    /// built: reth expands `All` to every reth module and `Standard` to a set without `tn`, and
    /// it turns an absent flag into that same standard set, which then cannot be told apart from
    /// an explicit list. An absent flag on a disabled transport stays unset, since a set flag
    /// makes reth warn that the transport is off.
    fn validate_rpc_modules(enabled: bool, mods: &mut Option<RpcModuleSelection>) {
        match &mods {
            Some(RpcModuleSelection::All | RpcModuleSelection::Standard) => {
                // `all` means every module that is safe to serve by default, which excludes
                // the expensive ones. An operator who wants those names them explicitly. The
                // log line is the runtime signal for operators whose `all` enabled debug and
                // trace before this rewrite.
                info!(
                    target: "tn::reth",
                    "The `all` RPC selection enables eth, net, web3, rpc, tn; the expensive debug \
                     and trace modules must be named explicitly"
                );
                *mods = Some(RpcModuleSelection::Selection(default_modules()));
            }
            Some(RpcModuleSelection::Selection(hash_set)) => {
                let new_set: HashSet<RethRpcModule> =
                    hash_set.iter().filter(|module| is_allowed(module)).cloned().collect();
                // Name every dropped module: admin and txpool are unsupported on TN, and
                // anything else is an unknown or mis-cased name reth parsed as `Other`.
                // With debug/trace/tn reachable only by explicit name, a typo that silently
                // cost the namespace would otherwise look like success.
                hash_set.difference(&new_set).for_each(|dropped| {
                    warn!(
                        target: "tn::reth",
                        "Dropping unsupported RPC module `{dropped}` from the selection \
                         (supported: {})",
                        SELECTABLE_MODULE_NAMES.join(", ")
                    );
                });
                EXPENSIVE_MODULES.into_iter().filter(|module| hash_set.contains(module)).for_each(
                    |module| {
                        warn!(
                            target: "tn::reth",
                            "Enabling the {module} RPC module: it is expensive to serve on an \
                             archive node and is not included in `--http.api all`. Do not expose \
                             it publicly without a method allowlist or per-method rate limiting."
                        );
                    },
                );
                *mods = Some(RpcModuleSelection::Selection(new_set));
            }
            None if enabled => {
                *mods = Some(RpcModuleSelection::Selection(default_modules()));
            }
            None => {}
        }
    }

    /// The module selection TN serves on the IPC transport.
    ///
    /// There is no `--ipc.api` flag: reth's `transport_rpc_module_config` fills an enabled IPC
    /// transport with `default_ipc_modules()`, which is every `RethRpcModule` variant, admin
    /// and txpool included, so no operator input reaches that slot and
    /// [`Self::validate_rpc_modules`] never runs on it. `RethEnv::get_rpc_server` rewrites the
    /// slot with this set instead: the unconfigurable full-module default gets the same
    /// treatment as an `all` selection, so a local IPC client sees exactly what an absent flag
    /// or `--http.api all` serves (eth, net, web3, rpc, tn), with nothing expensive enabled
    /// implicitly.
    pub(crate) fn ipc_modules() -> RpcModuleSelection {
        RpcModuleSelection::Selection(default_modules())
    }

    /// Create a new RethConfig wrapper.
    pub fn new<P: AsRef<Path>>(
        reth_config: RethCommand,
        instance: Option<u16>,
        datadir: P,
        with_unused_ports: bool,
        chain: Arc<RethChainSpec>,
    ) -> Self {
        // create a reth DatadirArgs from tn datadir
        let datadir = path_to_datadir(datadir.as_ref());
        // TN's per-sender slot and minimal protocol fee defaults are seeded into reth's global
        // pool defaults by `init_reth_defaults` before parsing, so `txpool` already carries
        // either those defaults or the operator's explicit values. Nothing to override here.
        let RethCommand { mut rpc, txpool, db, db_gap_fill } = reth_config;
        crate::env::database::warn_max_size_is_a_reservation(&db);

        Self::validate_rpc_modules(rpc.http, &mut rpc.http_api);
        Self::validate_rpc_modules(rpc.ws, &mut rpc.ws_api);
        // We don't just use Default for these Reth args.
        // This will force us to look at new options and make sure they are good for our use.
        // Not using the Reth payload builder.
        let builder = PayloadBuilderArgs {
            extra_data: "tn-reth-na".to_string(),
            gas_limit: Some(ETHEREUM_BLOCK_GAS_LIMIT_30M),
            interval: Duration::from_secs(1),
            deadline: Duration::from_secs(1),
            max_payload_tasks: 0,
            max_blobs_per_block: None,
        };
        let debug = DebugArgs {
            terminate: false,
            tip: None,
            max_block: None,
            etherscan: None,
            rpc_consensus_url: None,
            skip_fcu: None,
            skip_new_payload: None,
            reorg_frequency: None,
            reorg_depth: None,
            engine_api_store: None,
            invalid_block_hook: None,
            healthy_node_rpc_url: None,
            ethstats: None,
            startup_sync_state_idle: false,
        };
        // No Reth dev options.
        let dev = DevArgs {
            dev: false,
            block_max_transactions: None,
            block_time: None,
            dev_mnemonic: Default::default(),
        };
        // Ignore Reth pruning for now.
        let pruning = PruningArgs {
            full: false,
            minimal: false,
            block_interval: None,
            sender_recovery_full: false,
            sender_recovery_distance: None,
            sender_recovery_before: None,
            transaction_lookup_full: false,
            transaction_lookup_distance: None,
            transaction_lookup_before: None,
            receipts_full: false,
            receipts_distance: None,
            receipts_before: None,
            account_history_full: false,
            account_history_distance: None,
            account_history_before: None,
            storage_history_full: false,
            storage_history_distance: None,
            storage_history_before: None,
            receipts_log_filter: None,
            receipts_pre_merge: false,
            bodies_pre_merge: false,
            bodies_distance: None,
            bodies_before: None,
        };

        // Parameters for configuring the engine driver.
        #[allow(deprecated)] // deprecated fields
        let engine = EngineArgs {
            persistence_threshold: DEFAULT_PERSISTENCE_THRESHOLD,
            memory_block_buffer_target: DEFAULT_MEMORY_BLOCK_BUFFER_TARGET,
            legacy_state_root_task_enabled: false,
            state_root_task_compare_updates: false,
            state_cache_disabled: false,
            prewarming_disabled: false,
            state_provider_metrics: false,
            cross_block_cache_size: DEFAULT_CROSS_BLOCK_CACHE_SIZE_MB,
            accept_execution_requests_hash: false,
            multiproof_chunking_enabled: false,
            multiproof_chunk_size: 0,
            reserved_cpu_cores: DEFAULT_RESERVED_CPU_CORES,
            state_root_fallback: false,
            precompile_cache_disabled: false,
            always_process_payload_attributes_on_canonical_head: false,
            allow_unwind_canonical_header: false,
            storage_worker_count: None,
            account_worker_count: None,
            disable_proof_v2: false,
            cache_metrics_disabled: false,
            disable_trie_cache: false,
            sparse_trie_prune_depth: DEFAULT_SPARSE_TRIE_PRUNE_DEPTH,
            sparse_trie_max_storage_tries: DEFAULT_SPARSE_TRIE_MAX_STORAGE_TRIES,
            disable_sparse_trie_cache_pruning: false,
            state_root_task_timeout: None,
            // deprecated fields
            caching_and_prewarming_enabled: true,
            parallel_sparse_trie_enabled: false,
            parallel_sparse_trie_disabled: true,
            precompile_cache_enabled: true,
        };

        // metrics args
        //
        // NOTE: dead config in TN's hand-rolled init path - the node never launches reth's
        // metric server. The prometheus endpoint is owned by `tn-metrics` (`--metrics` CLI arg).
        let metrics = MetricArgs {
            prometheus: None,
            push_gateway_url: None,
            push_gateway_interval: Duration::from_mins(5), // reth default
        };

        // static files
        let static_files = StaticFilesArgs {
            blocks_per_file_headers: None,
            blocks_per_file_transactions: None,
            blocks_per_file_receipts: None,
            blocks_per_file_transaction_senders: None,
            blocks_per_file_account_change_sets: None,
            blocks_per_file_storage_change_sets: None,
        };

        // storage
        let storage = StorageArgs { v2: false };

        // Parameters to configure block history syncing.
        let era = EraArgs { enabled: false, source: EraSourceArgs { path: None, url: None } };

        // The forwarding args are TN-only: take them out before `rpc` converts into reth's args,
        // which have no field for them.
        let tx_forward = TxForwardConfig {
            targets: rpc.forward_txs.take(),
            sanitize: rpc.sanitize_txs,
            mirror: rpc.forward_txs_mirror,
        };

        let mut this = NodeConfig {
            config: None,
            chain,
            metrics,
            instance,
            datadir,
            rpc: rpc.into(),
            txpool,
            builder,
            debug,
            db,
            dev,
            pruning,
            engine,
            era,
            static_files,
            storage,
        };
        if with_unused_ports {
            this = this.with_unused_ports();
        }
        // adjust rpc instance ports
        this.adjust_instance_ports();

        Self(
            this,
            tx_forward,
            StorageLayout::for_new_datadirs(),
            db_gap_fill.unwrap_or(DEFAULT_DB_GAP_FILL),
            TxBodiesConfig::default(),
        )
    }

    /// Wrap a reth node config built without a parsed [`RethCommand`] (temp chains, snapshot
    /// restores, tests), with transaction forwarding off.
    pub(crate) fn from_node_config(node_config: NodeConfig<RethChainSpec>) -> Self {
        Self(
            node_config,
            TxForwardConfig::default(),
            StorageLayout::for_new_datadirs(),
            GapFill::OFF,
            TxBodiesConfig::default(),
        )
    }

    /// The storage layout a new datadir gets: [`StorageLayout::for_new_datadirs`] unless
    /// [`Self::with_new_datadir_layout`] chose another. An existing datadir always opens in the
    /// layout it was created with (`env::layout`).
    pub fn new_datadir_layout(&self) -> StorageLayout {
        self.2
    }

    /// This config, giving a new datadir `layout`: for benches and tests that compare the
    /// layouts. The MDBX build refuses v2 when it creates the datadir.
    pub fn with_new_datadir_layout(mut self, layout: StorageLayout) -> Self {
        self.2 = layout;
        self
    }

    /// Where a new datadir keeps its transactions: [`TxBodies::for_new_datadirs`] unless
    /// [`Self::with_new_datadir_tx_bodies`] chose otherwise. Pointers need layout v2: a new v1
    /// datadir stores them inline whatever this says. An existing datadir keeps its own
    /// (`env::layout`).
    pub fn new_datadir_tx_bodies(&self) -> TxBodies {
        self.4.new_datadirs
    }

    /// This config, asking a new datadir for `tx_bodies`: for benches and tests that compare the
    /// formats.
    pub fn with_new_datadir_tx_bodies(mut self, tx_bodies: TxBodies) -> Self {
        self.4.new_datadirs = tx_bodies;
        self
    }

    /// The format a new datadir is asked for: [`Self::new_datadir_layout`] and
    /// [`Self::new_datadir_tx_bodies`].
    pub fn new_datadir_format(&self) -> DatadirFormat {
        DatadirFormat { layout: self.2, tx_bodies: self.4.new_datadirs }
    }

    /// The decoded-batch cache's budget in bytes: [`TX_BODY_CACHE_BYTES`] unless
    /// [`Self::with_tx_body_cache_bytes`] chose otherwise.
    pub fn tx_body_cache_bytes(&self) -> usize {
        self.4.cache_bytes
    }

    /// This config, with a decoded-batch cache of `bytes` (0: none, so every read of a
    /// transaction stored by position reads its pack): for tests and benches.
    pub fn with_tx_body_cache_bytes(mut self, bytes: usize) -> Self {
        self.4.cache_bytes = bytes;
        self
    }

    /// Test builds: the `MemoryBatches` the env reads batches from, if any.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn memory_batches(&self) -> Option<Arc<crate::MemoryBatches>> {
        self.4.memory_batches.clone()
    }

    /// Test builds: this config, with the env reading batches from the process-wide
    /// `MemoryBatches` before any consensus pack and remembering there every batch a persist
    /// stores by position, as temp chains that store transactions by position do.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_memory_batches(mut self, enabled: bool) -> Self {
        self.4.memory_batches = enabled.then(crate::MemoryBatches::global);
        self
    }

    /// Test builds: [`Self::with_memory_batches`] with `memory` in place of the process-wide
    /// `MemoryBatches`, for a test that must read only the batches it put there.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_memory_batches_from(mut self, memory: Arc<crate::MemoryBatches>) -> Self {
        self.4.memory_batches = Some(memory);
        self
    }

    /// tn-lmdb's gap fill (`--db.gap-fill`; [`DEFAULT_DB_GAP_FILL`] when unset, off for a config
    /// built without a parsed [`RethCommand`]), which the database open passes to
    /// the engine (`EnvOptions::gap_fill`). The MDBX build refuses any but off at the open.
    pub fn db_gap_fill(&self) -> GapFill {
        self.3
    }

    /// The largest single growth step of the execution database: `--db.growth-step` when set, else
    /// the backend's default (tn-lmdb's `MAX_GROWTH`, 1 GiB; reth's 4 GiB for MDBX). The consensus
    /// chain keeps this much free beside its own stores when it imports a peer's pack.
    pub fn execution_db_growth_step(&self) -> u64 {
        self.0.db.growth_step.map_or_else(default_execution_db_growth_step, |step| {
            u64::try_from(step).unwrap_or(u64::MAX)
        })
    }

    /// This config, with tn-lmdb's gap fill at `gap_fill`: for benches.
    pub fn with_db_gap_fill(mut self, gap_fill: GapFill) -> Self {
        self.3 = gap_fill;
        self
    }

    /// The node's `--forward-txs` / `--sanitize-txs` settings.
    pub fn tx_forward(&self) -> &TxForwardConfig {
        &self.1
    }

    /// Assert the archive-mode invariant that every pinned historical read depends on.
    ///
    /// Pinned reads (committee membership, epoch records, epoch state, worker fee configs, and
    /// the general pinned contract read) all resolve their state through
    /// `RethEnv::read_only_state_db` — the epoch reads via its `pinned_state_and_env` wrapper,
    /// `read_contract_inner` directly — and reth only serves that state from the requested block
    /// while the history indices covering it are intact.
    ///
    /// Reth catches part of the pruned case loudly: for a pinned block strictly BELOW the
    /// recorded watermark, `HistoricalStateProviderRef` returns
    /// `ProviderError::StateAtBlockPruned` rather than serving the wrong state. That failure is
    /// diagnosable, but it lands in the middle of a consensus read (committee construction, epoch
    /// entry, base-fee seeding), where the reachable outcomes are a stalled epoch transition or a
    /// halted node. Refusing to start is the same fact delivered at the one moment an operator
    /// can still act on it.
    ///
    /// The rest of the pruned case is silent, which is the stronger reason to refuse at startup:
    /// at or above the watermark, a key whose own history shards were pruned away classifies as
    /// `HistoryInfo::MaybeInPlainState` and the read serves PLAIN (tip) state with no error. That
    /// arm is reached only when a prune checkpoint exists, so pruning is the only thing that
    /// substitutes tip state for pinned state.
    ///
    /// Note what this does NOT protect against, since the distinction is easy to lose. Those
    /// watermarks come from the prune checkpoints, so history missing WITHOUT one (an externally
    /// truncated datadir, a snapshot-restored node with no pre-snapshot history) leaves them
    /// unset, and reth neither errors nor falls back to tip: the lookup classifies as
    /// `HistoryInfo::NotYetWritten` and returns `Ok(None)`, so the account or slot reads as never
    /// written. That is a datadir property rather than a configuration one, and this check cannot
    /// see it. For the snapshot-restore half the node now refuses the read instead:
    /// `pinned_state_and_env` rejects any pin below the restored-state floor the restorer
    /// persists (#1131). An externally truncated datadir remains invisible to both. See
    /// `pinned_state_and_env` in `env/epoch.rs` for the full breakdown.
    ///
    /// The check is deliberately conservative. `prune_config` returns `None` exactly when no
    /// pruning was requested, so any `Some` fails here: a per-segment mode, `--full`,
    /// `--minimal`, or a non-default block interval. A configuration that happens to leave
    /// account and storage history intact still fails, because deciding which segments a pinned
    /// read can survive is a review decision, not a startup one.
    ///
    /// Two limits are worth stating. This reads the configuration THIS node was built with, so
    /// it cannot detect a datadir some other binary already pruned; and `prune_config` reflects
    /// only the CLI-derived [`PruningArgs`], not a reth.toml `[prune]` section (TN never loads
    /// one, since `NodeConfig::config` stays `None` and the node hand-rolls its init path rather
    /// than using reth's launcher). The reth.toml residual is covered by
    /// `etc/archive-mode-guard.sh`, which fails the build if a pruner entry point or a reth.toml
    /// load is introduced; the foreign-datadir residual is beyond any check this repo can run.
    pub(crate) fn ensure_archive_mode(&self) -> eyre::Result<()> {
        self.0.prune_config().map_or(Ok(()), |prune_config| {
            Err(eyre::eyre!(
                "pruning is configured ({prune_config:?}) but pinned consensus-registry reads \
                 require archive mode: once history is pruned, reth fails a pinned read with \
                 StateAtBlockPruned, so committee, epoch-record, and epoch-state reads would \
                 break mid-consensus instead of here. Refusing to start"
            ))
        })
    }
}

/// The default module set: `DEFAULT_MODULES` plus TN's `tn` module.
///
/// An enabled transport without a selection flag, an `all` selection, and the IPC transport
/// all resolve to this set.
fn default_modules() -> HashSet<RethRpcModule> {
    DEFAULT_MODULES.into_iter().chain([tn_module()]).collect()
}

/// Whether an operator may enable `module`: one of `ALLOWED_MODULES`, or TN's `tn` module.
///
/// The `tn` match is exact, so a mis-cased `TN` is dropped like any other unknown name.
fn is_allowed(module: &RethRpcModule) -> bool {
    ALLOWED_MODULES.contains(module)
        || matches!(module, RethRpcModule::Other(name) if name == TN_MODULE)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory as _;
    use reth_rpc_builder::RpcModuleSelection;
    use tempfile::TempDir;
    use tn_types::test_genesis;

    /// reth's own per-sender slot default, spelled out rather than imported.
    ///
    /// hard-coding it keeps the assertion below honest if tn's default is ever changed to
    /// coincide with reth's, which is the condition that made 16 unreachable in the first place.
    const RETH_MAX_ACCOUNT_SLOTS_PER_SENDER: usize = 16;

    /// Resolve a selection on an enabled transport through the validator and return the
    /// surviving set.
    fn validated(selection: RpcModuleSelection) -> HashSet<RethRpcModule> {
        let mut mods = Some(selection);
        RethConfig::validate_rpc_modules(true, &mut mods);
        match mods {
            Some(RpcModuleSelection::Selection(set)) => set,
            other => panic!("expected an explicit selection, got {other:?}"),
        }
    }

    /// Parse `args` the way the CLI does, build the node config through [`RethConfig::new`], and
    /// return the HTTP and WS selections it resolved.
    fn resolved_selections(
        args: &[&str],
    ) -> eyre::Result<(Option<RpcModuleSelection>, Option<RpcModuleSelection>)> {
        let tmp_dir = TempDir::new()?;
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let reth_command =
            RethCommand::try_parse_from(std::iter::once("tn-reth").chain(args.iter().copied()))?;
        let config = RethConfig::new(reth_command, None, tmp_dir.path(), true, chain);
        Ok((config.0.rpc.http_api, config.0.rpc.ws_api))
    }

    /// Every module an operator may enable: `ALLOWED_MODULES` plus TN's `tn`.
    fn allowed_set() -> HashSet<RethRpcModule> {
        ALLOWED_MODULES.into_iter().chain([tn_module()]).collect()
    }

    /// A disabled transport keeps an absent flag unset: a set flag would make reth warn that the
    /// selection is ignored because the transport is off.
    #[test]
    fn absent_flag_on_disabled_transport_stays_unset() {
        let mut mods: Option<RpcModuleSelection> = None;
        RethConfig::validate_rpc_modules(false, &mut mods);
        assert!(mods.is_none());
    }

    /// An enabled transport without a flag serves the default set, `tn` included. Left unset,
    /// reth would fill it with its own standard set, which has no `tn` entry.
    #[test]
    fn absent_flag_on_enabled_transport_serves_the_default_set() {
        let mut mods: Option<RpcModuleSelection> = None;
        RethConfig::validate_rpc_modules(true, &mut mods);
        assert_eq!(mods, Some(RpcModuleSelection::Selection(default_modules())));
    }

    /// `--http.api all` must not hand out the expensive namespaces. TN nodes are archive by
    /// policy, so `debug_*` and `trace_*` can walk the whole chain, and an operator writing
    /// `all` is not asking for that.
    #[test]
    fn all_excludes_debug_and_trace() {
        let resolved = validated(RpcModuleSelection::All);

        // equality proves debug/trace absent rather than only the default modules present.
        assert_eq!(resolved, default_modules());
        assert!(resolved.contains(&tn_module()), "`all` must keep the tn namespace");
        for module in EXPENSIVE_MODULES {
            assert!(!resolved.contains(&module), "`all` must not enable {module}");
        }
    }

    /// Naming them explicitly still works: this is a change to what `all` means, not a
    /// capability removal. An operator who needs tracing keeps it, and gets warned.
    #[test]
    fn explicit_debug_and_trace_are_honoured() {
        let resolved = validated(RpcModuleSelection::Selection(HashSet::from([
            RethRpcModule::Eth,
            RethRpcModule::Debug,
            RethRpcModule::Trace,
        ])));

        assert_eq!(
            resolved,
            HashSet::from([RethRpcModule::Eth, RethRpcModule::Debug, RethRpcModule::Trace])
        );
    }

    /// The pre-existing admin/txpool stripping must be unaffected, including when it is mixed
    /// with modules that are allowed.
    #[test]
    fn admin_and_txpool_are_still_stripped() {
        let resolved = validated(RpcModuleSelection::Selection(HashSet::from([
            RethRpcModule::Eth,
            RethRpcModule::Admin,
            RethRpcModule::Txpool,
            RethRpcModule::Debug,
        ])));

        assert_eq!(resolved, HashSet::from([RethRpcModule::Eth, RethRpcModule::Debug]));
        assert!(!resolved.contains(&RethRpcModule::Admin));
        assert!(!resolved.contains(&RethRpcModule::Txpool));
    }

    /// `Standard` cannot be typed (reth parses `standard` as an unknown name), but code can build
    /// it. Reth's `Standard` never contains `tn`, so it resolves to the default set like `all`.
    #[test]
    fn standard_selection_resolves_to_the_default_set() {
        assert_eq!(validated(RpcModuleSelection::Standard), default_modules());
    }

    /// `tn` is selected by name like reth's modules: reth parses it as `Other("tn")` and the
    /// allowlist keeps it.
    #[test]
    fn tn_is_selectable_by_name() -> eyre::Result<()> {
        let (http, _) = resolved_selections(&["--http", "--http.api", "eth,tn"])?;

        assert_eq!(
            http,
            Some(RpcModuleSelection::Selection(HashSet::from([RethRpcModule::Eth, tn_module()])))
        );
        Ok(())
    }

    /// An explicit list is served as written: `eth,net` serves no `tn_*` methods, and `none`
    /// serves nothing at all.
    #[test]
    fn explicit_selection_without_tn_is_literal() -> eyre::Result<()> {
        let (http, ws) =
            resolved_selections(&["--http", "--http.api", "eth,net", "--ws", "--ws.api", "none"])?;

        assert_eq!(
            http,
            Some(RpcModuleSelection::Selection(HashSet::from([
                RethRpcModule::Eth,
                RethRpcModule::Net
            ])))
        );
        assert_eq!(ws, Some(RpcModuleSelection::Selection(HashSet::new())));
        Ok(())
    }

    /// Module names are case-sensitive (only `all` and `none` are not): `TN` parses as a
    /// different unknown module and is dropped with a warning, so no `tn_*` methods are served.
    #[test]
    fn misspelled_tn_is_dropped() -> eyre::Result<()> {
        let (http, _) = resolved_selections(&["--http", "--http.api", "eth,TN"])?;

        assert_eq!(http, Some(RpcModuleSelection::Selection(HashSet::from([RethRpcModule::Eth]))));
        Ok(())
    }

    /// The module lists form a two-way partition of everything an operator may enable: every
    /// allowed module, `tn` included, is either in the default set or in the expensive
    /// explicit-only list, and never both. Subset checks alone would let a new allowed module
    /// ship unclassified (reachable by name, absent from `all`, absent from the expensive
    /// warning) with every test green.
    #[test]
    fn allowed_modules_partition_into_default_and_expensive() {
        let default_set = default_modules();
        let expensive_set = HashSet::from(EXPENSIVE_MODULES);
        assert!(
            default_set.is_disjoint(&expensive_set),
            "a module cannot be both in `all` and explicit-only"
        );

        let classified: HashSet<RethRpcModule> =
            default_set.union(&expensive_set).cloned().collect();
        assert_eq!(
            classified,
            allowed_set(),
            "every allowed module must be classified as default or expensive"
        );
        assert!(classified.iter().all(is_allowed), "every classified module must be allowed");
    }

    /// The validator must be wired into [`RethConfig::new`] for both transports, with each
    /// transport's own enable flag: every other selection test here calls
    /// `validate_rpc_modules` directly, so deleting or crossing the two calls in `new` would
    /// keep them all green while shipping `all` unrewritten or a bare `--http` without `tn`.
    #[test]
    fn validate_rpc_modules_is_wired_into_new() -> eyre::Result<()> {
        let expected = Some(RpcModuleSelection::Selection(default_modules()));

        let (http, ws) =
            resolved_selections(&["--http", "--http.api", "all", "--ws", "--ws.api", "all"])?;
        assert_eq!(http, expected);
        assert_eq!(ws, expected);

        // a bare `--http` resolves to the default set, and the disabled ws transport stays unset.
        let (http, ws) = resolved_selections(&["--http"])?;
        assert_eq!(http, expected);
        assert_eq!(ws, None);
        Ok(())
    }

    /// The names `--help` advertises are exactly the modules an operator can enable: each one
    /// parses to an allowed module, and together they cover the whole allowlist, so the help
    /// text neither lists a name TN drops nor hides one it serves.
    #[test]
    fn selectable_module_names_match_the_allowlist() {
        let parsed: HashSet<RethRpcModule> = SELECTABLE_MODULE_NAMES
            .iter()
            .map(|name| name.parse::<RethRpcModule>().expect("reth parses every module name"))
            .collect();

        assert_eq!(parsed.len(), SELECTABLE_MODULE_NAMES.len(), "names must be distinct");
        for module in &parsed {
            assert!(is_allowed(module), "`{module}` is advertised but dropped");
        }
        assert_eq!(parsed, allowed_set());

        // both selection flags advertise exactly these names.
        let command = RethCommand::command();
        for flag in ["http.api", "ws.api"] {
            let arg = command
                .get_arguments()
                .find(|arg| arg.get_long() == Some(flag))
                .unwrap_or_else(|| panic!("--{flag} is defined"));
            let advertised: Vec<String> = arg
                .get_possible_values()
                .iter()
                .map(|value| value.get_name().to_string())
                .collect();
            assert_eq!(advertised, SELECTABLE_MODULE_NAMES, "--{flag} help text");
        }
    }

    /// IPC has no selection flag, so its slot must resolve to `all`'s expansion rather than
    /// reth's every-module IPC default (admin and txpool included).
    #[test]
    fn ipc_modules_match_the_all_expansion() {
        assert_eq!(
            RethConfig::ipc_modules(),
            RpcModuleSelection::Selection(validated(RpcModuleSelection::All))
        );
    }

    /// An operator-supplied per-sender slot limit must reach the node config untouched.
    ///
    /// [`RethConfig::new`] used to raise reth's default to TN's by sentinel equality against
    /// reth's constant, so an explicit `--txpool.max-account-slots 16` was indistinguishable from
    /// an absent flag and was silently rewritten to 256. The default now arrives through
    /// [`init_reth_defaults`], leaving nothing for this function to override. Restoring that
    /// guard fails this test.
    ///
    /// Only the explicit case is asserted here. What an *absent* flag resolves to depends on
    /// which test in this binary reached reth's process-wide `OnceLock` first, so it is pinned in
    /// the `telcoin-network-cli` integration test that owns its process instead.
    #[test]
    fn explicit_max_account_slots_survives_reth_config_new() {
        assert_ne!(TN_TXPOOL_MAX_ACCOUNT_SLOTS_PER_SENDER, RETH_MAX_ACCOUNT_SLOTS_PER_SENDER);

        let tmp_dir = TempDir::new().expect("tempdir created");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let reth_command = RethCommand::parse_from([
            "tn",
            "--txpool.max-account-slots",
            &RETH_MAX_ACCOUNT_SLOTS_PER_SENDER.to_string(),
        ]);

        let config = RethConfig::new(reth_command, None, tmp_dir.path(), true, chain);

        assert_eq!(config.0.txpool.max_account_slots, RETH_MAX_ACCOUNT_SLOTS_PER_SENDER);
    }

    /// The execution database's growth step the consensus chain's imports keep free is the
    /// configured `--db.growth-step`, else the backend's default largest step.
    #[test]
    fn execution_db_growth_step_is_the_configured_or_default_step() -> eyre::Result<()> {
        let tmp_dir = TempDir::new()?;
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let config = |args: &[&str]| -> eyre::Result<RethConfig> {
            let command = RethCommand::try_parse_from(
                std::iter::once("tn-reth").chain(args.iter().copied()),
            )?;
            Ok(RethConfig::new(command, None, tmp_dir.path(), true, chain.clone()))
        };
        #[cfg(not(feature = "mdbx"))]
        let default = tn_lmdb_reth::MAX_GROWTH;
        #[cfg(feature = "mdbx")]
        let default = 4 << 30;
        assert_eq!(config(&[])?.execution_db_growth_step(), default);
        assert_eq!(config(&["--db.growth-step", "4GB"])?.execution_db_growth_step(), 4 << 30);
        assert_eq!(default_execution_db_growth_step(), default);
        // the parser a command reuses reads what the node reads, and refuses what it refuses
        assert_eq!(parse_db_growth_step("4GB"), Ok(4 << 30));
        assert_eq!(parse_db_growth_step("512MB"), Ok(512 << 20));
        assert_eq!(parse_db_growth_step("4096"), Ok(4096));
        let err = parse_db_growth_step("4XB").expect_err("an unknown unit");
        assert!(err.contains("Invalid unit"), "{err}");
        Ok(())
    }

    /// The TN-only forwarding args reach the config beside reth's `NodeConfig`, which has no
    /// field for them, and a command without them leaves forwarding off.
    #[test]
    fn forward_txs_args_survive_reth_config_new() -> eyre::Result<()> {
        let tmp_dir = TempDir::new()?;
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let reth_command = RethCommand::try_parse_from([
            "tn-reth",
            "--forward-txs",
            "10.0.0.1,10.0.0.2:8566",
            "--sanitize-txs",
            "--forward-txs-mirror",
        ])?;
        let expected = crate::rpc_tx_forward::parse_forward_targets("10.0.0.1,10.0.0.2:8566")?;

        let config = RethConfig::new(reth_command, None, tmp_dir.path(), true, chain.clone());
        assert_eq!(
            config.tx_forward(),
            &TxForwardConfig { targets: Some(expected), sanitize: true, mirror: true }
        );

        let reth_command = RethCommand::try_parse_from(["tn-reth"])?;
        let config = RethConfig::new(reth_command, None, tmp_dir.path(), true, chain);
        assert_eq!(config.tx_forward(), &TxForwardConfig::default());
        Ok(())
    }

    /// The `--instance` port offsets the CLI README documents, checked against the values reth's
    /// `adjust_instance_ports` resolves from TN's defaults: instance 1 keeps the defaults, each
    /// further instance moves HTTP down by one and WebSocket up by two, and the IPC suffix is
    /// appended to the configured path (`/tmp/tn.ipc-2`, not `/tmp/tn-2.ipc`).
    ///
    /// The CLI rejects instance 0 at parse time (`telcoin-network-cli`), so the smallest value
    /// it can hand this function is 1 and the `instance - 1` below never underflows on that path.
    #[test]
    fn instance_port_offsets_match_documented_table() -> eyre::Result<()> {
        let tmp_dir = TempDir::new()?;
        let resolve = |instance: u16| -> eyre::Result<(u16, u16, String)> {
            let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
            let reth_command = RethCommand::try_parse_from(["tn-reth"])?;
            let config =
                RethConfig::new(reth_command, Some(instance), tmp_dir.path(), false, chain);
            Ok((config.0.rpc.http_port, config.0.rpc.ws_port, config.0.rpc.ipcpath))
        };

        assert_eq!(resolve(1)?, (8545, 8546, format!("{DEFAULT_IPC_ENDPOINT}-1")));
        assert_eq!(resolve(2)?, (8544, 8548, format!("{DEFAULT_IPC_ENDPOINT}-2")));
        assert_eq!(resolve(3)?, (8543, 8550, format!("{DEFAULT_IPC_ENDPOINT}-3")));
        Ok(())
    }

    /// Build a config the way `new_for_temp_chain` does, then hand its [`PruningArgs`] to `enable`
    /// so a test can turn on exactly one prune knob.
    ///
    /// Seeds the pool defaults first for the same reason `new_for_temp_chain` does: reaching
    /// `NodeConfig::default` locks reth's process-wide per-sender slot default, and these tests
    /// should not be the thing that pins it at reth's 16 for the rest of the binary.
    fn config_with_pruning(enable: impl FnOnce(&mut PruningArgs)) -> RethConfig {
        init_reth_defaults();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let mut config =
            RethConfig::from_node_config(NodeConfig { chain, ..NodeConfig::default() });
        enable(&mut config.0.pruning);
        config
    }

    /// The config the node actually ships must satisfy the archive-mode invariant, or every node
    /// would refuse to start.
    #[test]
    fn test_archive_mode_accepts_production_config() -> eyre::Result<()> {
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let tmp_dir = TempDir::new()?;
        let reth_command = RethCommand::try_parse_from(["tn-reth"])?;
        RethConfig::new(reth_command, None, tmp_dir.path(), true, chain).ensure_archive_mode()
    }

    /// `new_for_temp_chain` fills its config from `NodeConfig::default()` rather than
    /// [`RethConfig::new`], so that second construction path needs its own coverage: every test env
    /// in the workspace is built through it and passes the same startup guard.
    #[test]
    fn test_archive_mode_accepts_default_node_config() -> eyre::Result<()> {
        config_with_pruning(|_| {}).ensure_archive_mode()
    }

    /// Pruning account history is the knob that directly unpins a pinned read: without the
    /// account-history shards, reth stops resolving the pinned block from its own state.
    #[test]
    fn test_archive_mode_rejects_account_history_pruning() {
        let err = config_with_pruning(|pruning| pruning.account_history_distance = Some(128))
            .ensure_archive_mode()
            .expect_err("account-history pruning must be rejected");
        assert!(err.to_string().contains("archive mode"), "unexpected error: {err}");
    }

    /// Storage history carries the `ConsensusRegistry` slots the committee is decoded from, so
    /// pruning it unpins the registry reads specifically.
    #[test]
    fn test_archive_mode_rejects_storage_history_pruning() {
        let err = config_with_pruning(|pruning| pruning.storage_history_distance = Some(128))
            .ensure_archive_mode()
            .expect_err("storage-history pruning must be rejected");
        assert!(err.to_string().contains("archive mode"), "unexpected error: {err}");
    }

    /// `--full` derives a whole prune-mode set from the chain spec rather than setting a single
    /// segment, so it exercises the composite path through `PruningArgs::prune_config`.
    #[test]
    fn test_archive_mode_rejects_full_node_pruning() {
        let err = config_with_pruning(|pruning| pruning.full = true)
            .ensure_archive_mode()
            .expect_err("full-node pruning must be rejected");
        assert!(err.to_string().contains("archive mode"), "unexpected error: {err}");
    }
}
