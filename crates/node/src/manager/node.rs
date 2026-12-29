//! Node/application-lifetime layer of the epoch manager.
//!
//! This file owns the [`EpochManager`] struct and the resources that live for the entire process:
//! the long-running primary/worker p2p networks, the execution engine, the consensus DB, the
//! consensus chain (epoch pack files), and the app-scoped fetch/collector tasks. It also drives
//! the epoch loop: `run` builds the process-lifetime components, then `run_epochs` repeatedly
//! invokes `run_epoch` until shutdown.
//!
//! Per-epoch orchestration lives in the sibling `run_epoch` module. Code here is concerned with
//! what survives across epochs; code there is concerned with setting up and tearing down a single
//! epoch's consensus components.

use crate::{
    engine::{ExecutionNode, TnBuilder},
    health::HealthcheckServer,
    manager::{
        exex::{run_critical_exex_future, run_isolated_exex_future},
        revote_uncertified_epoch_record_on_startup, spawn_epoch_vote_collector, ExecStateExporter,
    },
    metrics::EpochMetrics,
    network_readiness::{monitor, NetworkReadiness},
    AdmissionSnapshotSource,
};
use eyre::{eyre, WrapErr as _};
use futures::TryStreamExt as _;
use state_sync::{request_missing_packs, spawn_fetch_consensus, spawn_fetch_recent_consensus};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    future::ready,
    sync::Arc,
    time::Duration,
};
use tn_config::{Config, ConfigFmt, ConfigTrait as _, KeyConfig, NetworkConfig, TelcoinDirs};
use tn_network_libp2p::{
    source_admission::SourceAdmissionBudget, types::NetworkEvent, ConsensusNetwork,
};
use tn_primary::{
    network::{PrimaryNetworkHandle, PrimarySyncLedgers},
    ConsensusBusApp, NodeMode, QueChannel,
};
use tn_reth::{system_calls::EpochState, RethDb, RethEnv};
use tn_storage::{
    certificate_pack::CertificatePack, consensus::ConsensusChain, epoch_records::EpochRecordDb,
    open_db, DatabaseType,
};
use tn_types::{
    deconstruct_nonce,
    gas_accumulator::{entry_fee_for_worker, GasAccumulator},
    repack_monitor::RepackMonitor,
    BlsPublicKey, BootstrapServer, Committee, ConsensusHeader, ConsensusHeaderDigest,
    ConsensusNumHash, ConsensusOutput, Database as TNDatabase, EngineUpdate, Epoch, EpochRecord,
    Multiaddr, NetworkPublicKey, P2pNode, Protocol, SealedHeader, ShutdownNotifier, TaskError,
    TaskManager, TaskSpawner, TimestampMs, TimestampSec, WorkerId, DEFAULT_WORKER_ID,
};
// The canonical worker-attribution helper lives in `tn-types` (one implementation, no drift);
// re-export so the crate-internal call sites and tests keep referring to it by bare name.
pub(crate) use tn_types::gas_accumulator::worker_id_from_header;
use tn_worker::{ReportedBatchLedger, WorkerNetworkHandle, WorkerRequest, WorkerResponse};
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info, warn};

mod close_epoch;
mod endpoints;
mod export_retention;
#[cfg(test)]
mod replay_checkpoint_tests;
mod run_epoch;
mod start_epoch;
mod worker_preflight;
pub use close_epoch::build_epoch_record;
use export_retention::StateExportRetention;
use run_epoch::retry_provider_faults;
pub(crate) use run_epoch::RunEpochMode;

/// Name of the process-lifetime [`TaskManager`] that owns tasks outliving any single epoch
/// (p2p networks, engine updates, consensus fetchers).
const NODE_TASK_MANAGER: &str = "Node Task Manager";

/// How long the node's tasks get to exit on the node shutdown, running their graceful exits (the
/// engine drains what it holds), before the node task manager signals its own shutdown to end the
/// rest. Reth's tasks follow only that signal, so a clean stop takes this long.
const NODE_TASK_EXIT_GRACE: Duration = Duration::from_secs(2);

/// The worker's base task manager name. This is used by `fn worker_task_manager_name(id)`.
pub(crate) const WORKER_TASK_BASE: &str = "Worker Task";

/// Capacity of the ExEx → manager `events` channel.
///
/// `FinishedHeight` is latest-wins, so this only needs to absorb a short burst;
/// a small bound is enough and keeps a buggy ExEx from growing it without limit.
const EXEX_EVENT_CAPACITY: usize = 16;

/// Capacity of the manager → engine `to_engine` channel.
///
/// Each item is a full [`ConsensusOutput`] (subdag + batches), and the engine additionally
/// bounds its own backlog at [`tn_engine::MAX_QUEUED_OUTPUTS`], so total in-flight memory is
/// capped at roughly `TO_ENGINE_CAPACITY + MAX_QUEUED_OUTPUTS` outputs. A deep channel here
/// would defeat the engine's bound by buffering the backlog one hop upstream; 64 absorbs
/// bursts (e.g. restart replay) while a persistently full channel backpressures the epoch
/// manager's forwarder instead of consuming memory.
const TO_ENGINE_CAPACITY: usize = 64;

/// Most missing workers a shortfall message lists one by one with their keys.
const LISTED_MISSING_WORKERS: usize = 16;

/// Inputs for one worker swarm, validated before any process-lifetime network is spawned.
struct PreparedWorkerNetwork<Events> {
    /// Worker identity shared by its key derivation, protocols, and network handle.
    worker_id: WorkerId,
    /// This worker's advertised address and optional RPC endpoint.
    p2p: P2pNode,
    /// The persistent event stream at the same index as the worker configuration.
    event_stream: Events,
}

/// Reject an advertised primary identity that differs from the loaded keystore before spawning
/// any process-lifetime network.
fn check_primary_network_key(
    network_key: &NetworkPublicKey,
    key_config: &KeyConfig,
) -> eyre::Result<()> {
    let expected = key_config.primary_network_public_key();
    eyre::ensure!(
        *network_key == expected,
        "node config `node_info.p2p_info.primary.network_key` does not match the key derived \
         from the loaded BLS keystore (expected {expected}, found {network_key}): set this entry \
         to the expected value"
    );
    Ok(())
}

/// Reject multi-worker layouts before the fork, before checking local capacity at either entry
/// point.
fn check_worker_count_fork(
    epoch: Epoch,
    on_chain_workers: usize,
    configured_workers: usize,
) -> eyre::Result<()> {
    eyre::ensure!(
        (configured_workers <= 1 && on_chain_workers <= 1)
            || tn_types::forks::multi_workers_fork_active(epoch),
        "multi-workers fork is not active at epoch {epoch}: local config lists \
         {configured_workers} workers and chain state reports {on_chain_workers}; the pre-fork \
         committee layout requires exactly one worker"
    );
    Ok(())
}

/// Require enough local swarms at startup, allowing operators to provision a future worker
/// increase.
///
/// A shortfall names each missing worker id with the `network_key` its entry needs (see
/// [`missing_worker_entries`]), so the operator can fix `node-info.yaml` from the error alone.
fn check_configured_worker_count(
    epoch: Epoch,
    on_chain_workers: usize,
    configured_workers: usize,
    key_config: &KeyConfig,
) -> eyre::Result<()> {
    check_worker_count_fork(epoch, on_chain_workers, configured_workers)?;
    eyre::ensure!(
        configured_workers != 0,
        "node config `node_info.p2p_info.workers` must configure at least one worker"
    );
    eyre::ensure!(
        on_chain_workers != 0,
        "chain-derived count for epoch {epoch} is 0: at least one worker is required"
    );
    eyre::ensure!(
        configured_workers >= on_chain_workers,
        "node config `node_info.p2p_info.workers` lists {configured_workers} workers but epoch \
         {epoch} requires {on_chain_workers}: {}",
        missing_worker_entries(key_config, configured_workers, on_chain_workers)
    );
    Ok(())
}

/// Describe the `node_info.p2p_info.workers` entries that a config listing `configured` workers
/// lacks to run `required`.
///
/// Names each missing worker id with the `network_key` its entry must carry: the key this node
/// derives for that id from its BLS key, written as node-info.yaml writes it. Past
/// [`LISTED_MISSING_WORKERS`] the remaining ids are named as one range, without keys.
fn missing_worker_entries(key_config: &KeyConfig, configured: usize, required: usize) -> String {
    let mut missing =
        (0..=WorkerId::MAX).skip(configured).take(required.saturating_sub(configured));
    let listed = missing
        .by_ref()
        .take(LISTED_MISSING_WORKERS)
        .map(|worker_id| {
            format!(
                "worker {worker_id} `network_key: {}`",
                key_config.worker_network_public_key(worker_id)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let rest = missing
        .next()
        .map(|first| format!(", and workers {first} to {}", missing.next_back().unwrap_or(first)))
        .unwrap_or_default();
    format!(
        "add an entry to node-info.yaml for each missing worker, with a `network_address` for its \
         swarm and the `network_key` this node derives for it ({listed}{rest}), then restart"
    )
}

/// Remove trailing peer identities that QUIC ignores when binding a listener.
fn listen_address(addr: &Multiaddr) -> Multiaddr {
    let end = addr.iter().enumerate().fold(0, |end, (index, protocol)| {
        if matches!(protocol, Protocol::P2p(_)) {
            end
        } else {
            index + 1
        }
    });
    addr.iter().take(end).collect()
}

/// Validate every worker and pair its configuration with its persistent event stream.
///
/// Runs before either primary or worker swarm construction. Checking the complete layout first
/// prevents a bad later key, address, RPC endpoint, count, or worker id from leaving partially
/// spawned networks. Each advertised key must match the swarm's derived identity, and each worker
/// needs its own listen address, regardless of trailing `/p2p/` identities.
fn prepare_worker_networks<Events: Clone>(
    workers: &[P2pNode],
    event_streams: &[Events],
    key_config: &KeyConfig,
    epoch: Epoch,
    on_chain_workers: usize,
) -> eyre::Result<Vec<PreparedWorkerNetwork<Events>>> {
    let configured = workers.len();
    check_configured_worker_count(epoch, on_chain_workers, configured, key_config)?;
    eyre::ensure!(
        configured <= usize::from(WorkerId::MAX) + 1,
        "node config lists {configured} workers, exceeding the WorkerId range"
    );
    eyre::ensure!(
        configured == event_streams.len(),
        "node config lists {configured} workers but has {} worker event streams",
        event_streams.len()
    );

    let mut addresses = HashSet::with_capacity(configured);
    let mut rpc_endpoints = HashSet::with_capacity(configured);
    workers
        .iter()
        .zip(event_streams)
        .zip(0..=WorkerId::MAX)
        .map(|((p2p, event_stream), worker_id)| {
            eyre::ensure!(
                addresses.insert(listen_address(&p2p.network_address)),
                "node config `node_info.p2p_info.workers[{worker_id}].network_address` ({}) \
                 duplicates an earlier worker's listen address (a differing `/p2p/` suffix is \
                 still the same socket): every worker swarm needs its own address",
                p2p.network_address
            );
            let expected = key_config.worker_network_public_key(worker_id);
            eyre::ensure!(
                p2p.network_key == expected,
                "node config `node_info.p2p_info.workers[{worker_id}].network_key` does not \
                 match the key derived for worker {worker_id} (expected {expected}, found \
                 {}): set this entry to the expected value to match the loaded BLS keystore",
                p2p.network_key
            );
            p2p.rpc.as_ref().map(tn_types::RpcInfo::validate).transpose().wrap_err_with(|| {
                format!(
                    "invalid `node_info.p2p_info.workers[{worker_id}].rpc` endpoint in node config"
                )
            })?;
            if configured > 1 && p2p.rpc.is_none() {
                warn!(target: "epoch-manager", worker_id,
                    "worker advertises no JSON-RPC endpoint: observers cannot forward transactions to this node on this worker's lane; configure it with `keytool set-rpc --worker-id {worker_id} --http URL`");
            }
            p2p.rpc.iter().for_each(|rpc| {
                if !rpc_endpoints.insert(&rpc.http) {
                    warn!(target: "epoch-manager", worker_id, http = %rpc.http,
                        "workers advertise the same JSON-RPC endpoint; ensure the gateway routes transactions to the correct worker");
                }
            });
            Ok(PreparedWorkerNetwork {
                worker_id,
                p2p: p2p.clone(),
                event_stream: event_stream.clone(),
            })
        })
        .collect()
}

/// The long-running owner that oversees epoch transitions.
///
/// One instance exists for the lifetime of the process. It holds the resources that must survive
/// across epochs (p2p network handles, consensus DB, consensus bus, consensus chain) alongside the
/// small amount of cross-epoch carry-over state that the next epoch needs to start correctly -
/// notably [`last_consensus_header`](Self::last_consensus_header) and
/// [`last_forwarded_consensus_number`](Self::last_forwarded_consensus_number). Per-epoch consensus
/// components are built and dropped inside the epoch loop rather than stored here.
#[derive(Debug)]
pub(crate) struct EpochManager<P, DB> {
    /// The builder for node configuration
    builder: TnBuilder,
    /// The data directory
    tn_datadir: P,
    /// Primary network handle.
    primary_network_handle: Option<PrimaryNetworkHandle>,
    /// Worker network handles, indexed by [`WorkerId`](tn_types::WorkerId). Empty until
    /// [`spawn_node_networks`](Self::spawn_node_networks) runs.
    worker_network_handles: Vec<WorkerNetworkHandle>,
    /// Admission snapshots served by `tn_admissionSnapshot` on every RPC server.
    ///
    /// Handed to each [`EngineToPrimaryRpc`](crate::EngineToPrimaryRpc) when it is built, and
    /// given the network handles once [`run`](Self::run) spawns the networks.
    admission_snapshots: AdmissionSnapshotSource,
    /// Key config - loaded once for application lifetime.
    key_config: KeyConfig,
    /// The epoch manager's [ShutdownNotifier] to shutdown all node processes.
    node_shutdown: ShutdownNotifier,
    /// The timestamp to close the current epoch.
    ///
    /// The manager monitors commit timestamps for the epoch boundary through
    /// `ConsensusOutput::reaches_epoch_boundary` (whole seconds; the sub-second
    /// part of a commit never affects the decision). Once an output reaches the
    /// boundary the manager closes the epoch after the engine executes all data.
    epoch_boundary: TimestampSec,
    /// Reth database handle. Held for the whole process so the execution engine can be
    /// recreated without reopening storage.
    reth_db: RethDb,
    /// Consensus database handle. Held for the whole process; shared with the p2p networks
    /// and per-epoch consensus components.
    consensus_db: DB,
    /// Application-scoped consensus bus. Survives epoch boundaries and is reset between epochs via
    /// `reset_for_epoch`; carries `recent_blocks`, node mode, and other cross-component state.
    consensus_bus: ConsensusBusApp,
    /// Persistent event streams for the long-running worker networks, one per configured worker
    /// and indexed by [`WorkerId`](tn_types::WorkerId). Outlive any single epoch so the worker
    /// swarms do not have to be rebuilt on each transition.
    worker_event_streams: Vec<QueChannel<NetworkEvent<WorkerRequest, WorkerResponse>>>,

    /// Final consensus header of the epoch that just closed, carried into the next epoch so it can
    /// be used as the starting point for the new epoch's chain.
    last_consensus_header: Option<ConsensusHeader>,

    /// Highest consensus number actually forwarded to the execution engine (not merely persisted
    /// to the DB). Carried across epochs to avoid waiting on consensus that was stored but never
    /// sent to the engine.
    last_forwarded_consensus_number: u64,

    /// Commit timestamp of the closing output of the epoch whose close this node detected live,
    /// taken when the next `run_epoch` starts to set `tn_epoch_entry_lag_seconds`.
    closing_committed_at: Option<TimestampMs>,

    /// Handle to the epoch pack files that durably store consensus data. Persisted on startup and
    /// at shutdown; read by the fetch tasks that backfill missing epochs.
    consensus_chain: ConsensusChain,

    /// The genesis committee's keys, from the committee file [`new`](Self::new) loads: the
    /// committee of the in-memory epoch-0 record [`run`](Self::run) seeds when no record 0 is
    /// stored ([`epoch_zero_anchor`]).
    genesis_committee: BTreeSet<BlsPublicKey>,

    /// The running epoch's certificate pack while it is open (a proposing node only). Shared with
    /// the epoch's consensus task, which saves into it. Held here rather than by `run_epoch` so it
    /// is sealed however the epoch ends: `finish_epoch` seals it at the epoch's end, and
    /// `finish_stopped_epoch` at a node stop, which drops `run_epoch` wherever it waits.
    certificate_pack: Option<Arc<CertificatePack>>,

    /// The uncommitted batches that each committee key stored on this node through the worker
    /// report path and the gossip prefetch (issue #1794). One ledger for all workers of the node.
    /// A new epoch empties it, a mode-change re-entry into the same epoch keeps it, and
    /// [`Self::process_output`] frees the committed batches. A process restart starts it empty.
    reported_batches: ReportedBatchLedger,

    /// Inbound sync ledgers of the primary network (opening admission and serve budgets),
    /// built once per node process and shared by the network of every epoch, so an epoch
    /// change does not refill the public hold budgets or the per-key serve cap.
    primary_sync_ledgers: PrimarySyncLedgers,

    /// Bootstrap servers used to seed peer discovery on the long-running networks.
    ///
    /// Starts as the chain's default set, the list built into the binary for a named chain
    /// (`--chain`) or else the genesis committee file's, and is replaced at startup by the
    /// network config or CLI selection ([`NetworkConfig::resolve_bootstrap_peers`]).
    bootstrap_servers: BTreeMap<BlsPublicKey, BootstrapServer>,
    /// Hubs maintained by the swarm, excluded from per-epoch dial tasks.
    trusted_peer_keys: HashSet<BlsPublicKey>,

    /// Static version string for the running node, reported by node-info surfaces.
    version_str: &'static str,

    /// Background execution-state exporter. `Some` only when `--enable-state-export` is set;
    /// exports each epoch's final state at the epoch boundary. Stops on drop.
    exec_state_exporter: Option<ExecStateExporter>,

    /// Shared publication and retention state for exports across epoch completion tasks.
    state_export_retention: StateExportRetention,

    /// Prometheus metrics for the epoch lifecycle.
    metrics: EpochMetrics,
}

/// Restore the [`GasAccumulator`]'s gas stats and leader counts after a mid-epoch restart.
///
/// This is the first of three recovery stages (see the module docs on
/// [`tn_types::gas_accumulator`] for the full picture). It runs once at startup, before
/// execution resumes, and performs the following:
///
/// 1. **Worker count** — sizes the accumulator via [`sync_num_workers_from_chain`], reading the
///    on-chain `WorkerConfigs` count at the epoch's first block's parent (the previous epoch's
///    closing block), with the epoch's first block resolved from the pinned epoch state.
/// 2. **Gas stats** — iterates every reth block from the epoch's start height through the finalized
///    tip, extracting the worker id from each block's `difficulty` field and calling
///    [`GasAccumulator::inc_block`] to rebuild per-worker gas totals.
/// 3. **Leader counts** — walks the consensus DB in reverse, counting each leader's committed
///    blocks for rounds that have already been executed (i.e. `leader_round <=
///    last_executed_round`). Rounds beyond the last executed round are intentionally skipped
///    because `EpochManager::replay_missed_consensus` will re-execute them, which increments leader
///    counts through the normal payload-builder path.
///
/// Base fees are NOT restored here: the epoch entry seeding in `run_epoch` owns both the worker
/// count and every worker's base fee for the entered epoch, reading them from the previous
/// epoch's closing-block on-chain record ([`read_base_fees_for_entered_epoch`]) on every entry.
///
/// The restored per-worker gas totals and worker count are consensus-critical, not merely local
/// fee inputs: the next epoch close feeds them into the closing block's on-chain base-fee record
/// (`record_next_epoch_base_fees` in `tn-reth`), so an inaccurate restore here diverges that
/// block's hash from the rest of the fleet.
///
/// Every chain-derived input (the block scan range's start and end, the worker-count read block,
/// and the epoch used to bound leader counting) is pinned to the single finalized
/// [`SealedHeader`]. Startup heals the finalized marker to the persisted canonical tip
/// (`RethEnv::heal_finalized_to_persisted_tip`) before calling this, so on the production path
/// the pinned header IS the canonical tip and the scan misses nothing. `canonical_epoch` is the
/// epoch the caller read from the canonical tip; the guard comparing it against the pinned
/// header's epoch remains as a tripwire: a mismatch after the heal means the two views diverge
/// for a reason the heal could not repair (database inconsistency), so the restore hard-errors
/// rather than rebuilding against the wrong epoch's state. The comparison stays at epoch
/// granularity, so an unhealed mid-epoch lag (possible only for callers that skip the heal,
/// e.g. tests) still passes.
///
/// A scanned header referencing a worker id at or beyond the synced count fails the restore with
/// a descriptive error; the same condition panics in [`GasAccumulator::inc_block`] on the live
/// path.
///
/// If there is no finalized header (fresh genesis), this is a no-op; the epoch entry seeding
/// sizes the accumulator from genesis state.
pub async fn catchup_accumulator(
    reth_env: RethEnv,
    gas_accumulator: &GasAccumulator,
    consensus_chain: &mut ConsensusChain,
    canonical_epoch: Epoch,
) -> eyre::Result<()> {
    if let Some(block) = reth_env.finalized_header()? {
        // Pin the range start and the epoch classification to the SAME sealed header that
        // supplies the range end: the epoch state is read AT the finalized header rather than
        // at the canonical tip, so an inconsistent (finalized, canonical-tip) pair can never
        // yield a silently empty range that drops the restore.
        let epoch_state = reth_env.epoch_state_at_header(&block)?;

        // Cross-view guard: a finalized header pinned in a different epoch than the canonical
        // tip would pin the whole restore (scan range, worker count, leader-count bound) to the
        // wrong epoch's state. The marker commits atomically with the blocks, and startup
        // heals any lag left by a pre-fix database (`RethEnv::heal_finalized_to_persisted_tip`)
        // before this restore runs, so a benign marker lag can no longer reach this comparison
        // — a firing guard means the two views still disagree after the heal: genuine database
        // inconsistency. Investigate the database; do not restart-loop past this.
        if epoch_state.epoch != canonical_epoch {
            return Err(eyre!(
                "startup accumulator restore: finalized header {} pins epoch {} but the \
                 canonical tip reports epoch {canonical_epoch} — the views disagree across an \
                 epoch boundary even though startup heals the finalized marker to the canonical \
                 tip before this restore. This is database inconsistency, not a benign marker \
                 lag; refusing to rebuild gas stats against the wrong epoch's state",
                block.number,
                epoch_state.epoch,
            ));
        }

        // Size the accumulator from the on-chain worker count BEFORE the per-worker writes
        // below, reading at the epoch's first block's parent resolved from the SAME pinned
        // epoch state.
        sync_num_workers_from_chain(&reth_env, gas_accumulator, epoch_state.epoch_info.blockHeight)
            .await?;

        let nonce: u64 = block.nonce.into();
        let (last_executed_epoch, last_executed_round) = deconstruct_nonce(nonce);

        let blocks =
            reth_env.blocks_for_range(epoch_state.epoch_info.blockHeight..=block.number)?;

        // A committed header referencing a worker id at or beyond the synced count means the
        // chain and the `WorkerConfigs` contract disagree about the worker set — fail with
        // context instead of letting `inc_block` panic below.
        if let Some(max_worker_id) = blocks.iter().map(worker_id_from_header).max() {
            let num_workers = gas_accumulator.num_workers();
            if max_worker_id as usize >= num_workers {
                return Err(eyre!(
                    "startup accumulator restore: scanned blocks {}..={} reference worker id \
                     {max_worker_id} but the on-chain WorkerConfigs count at the epoch's start \
                     is {num_workers} (valid ids 0..{num_workers})",
                    epoch_state.epoch_info.blockHeight,
                    block.number,
                ));
            }
        }

        // loop through blocks to accumulate gas stats
        for current in blocks {
            let gas = current.gas_used;
            let limit = current.gas_limit;

            let worker_id = worker_id_from_header(&current);
            gas_accumulator.inc_block(worker_id, gas, limit);
        }

        // count leaders from consensus db for the current epoch
        // NOTE: replay_missed_consensus catches up rounds above last_executed_round.
        // The consensus chain counts only `last_executed_epoch`'s pack (reopening it as the current
        // one if the slot hint lagged): another epoch's leaders would become this epoch's rewards.
        if last_executed_round > 0 && last_executed_epoch == epoch_state.epoch {
            consensus_chain
                .count_leaders(
                    last_executed_epoch,
                    last_executed_round,
                    gas_accumulator.rewards_counter().clone(),
                )
                .await?;
        }
    };

    Ok(())
}

/// Resize the [`GasAccumulator`] to the on-chain worker count for the epoch whose first block is
/// `epoch_first_block`.
///
/// The `WorkerConfigs` contract is the absolute source of truth for the worker count, and the
/// count for epoch E is its state at block `epoch_first_block - 1` - E's first block's parent,
/// i.e. the previous epoch's closing block (`saturating_sub` makes epoch 0 read genesis state).
/// That block is identical for a live producer at the boundary, a restarting node, and a
/// mid-epoch syncing node, and it is immune to mid-epoch `setNumWorkers` writes, which by design
/// only take effect at the next boundary.
///
/// READ-FAILURE POLICY: the count keys every per-worker write, so its failure is classified by
/// [`StateReadError`](tn_reth::error::StateReadError) and BOTH classes halt. There is deliberately
/// no fail-open arm: both callers — [`catchup_accumulator`] at startup and the epoch-0 arm of
/// `run_epoch`'s entry seeding — are ENTERING, so they hold no prior count to keep, and proceeding
/// on an unverifiable one would land worker-id-keyed writes in a wrongly sized accumulator. A
/// [`Provider`](tn_reth::error::StateReadError::Provider) fault is node-local (peers reading the
/// same block may succeed), so it is retried briefly first.
///
/// Reading at the closing block also makes the count value-stable for the whole epoch: a
/// mid-epoch (ModeChange) re-entry re-reads the identical count while the engine may still be
/// executing leftover output, so the resize is a no-op - the value-stability contract on
/// [`GasAccumulator::set_num_workers`]. No caller needs to quiesce execution first.
pub async fn sync_num_workers_from_chain(
    reth_env: &RethEnv,
    gas_accumulator: &GasAccumulator,
    epoch_first_block: u64,
) -> eyre::Result<()> {
    let read_block = epoch_first_block.saturating_sub(1);
    let num_workers = read_num_workers_at_epoch_entry(reth_env, epoch_first_block).await?;

    let current = gas_accumulator.num_workers();
    if current != num_workers {
        info!(
            target: "epoch-manager",
            current,
            on_chain = num_workers,
            read_block,
            "syncing GasAccumulator worker count to on-chain WorkerConfigs"
        );
    }
    gas_accumulator.set_num_workers(num_workers);
    Ok(())
}

/// Read the on-chain worker count for the epoch whose first block is `epoch_first_block`.
///
/// The count is the `WorkerConfigs` state at block `epoch_first_block - 1`, the previous epoch's
/// closing block (`saturating_sub` makes epoch 0 read genesis state). This is the single read
/// behind both consumers of the count: [`sync_num_workers_from_chain`] sizes the
/// [`GasAccumulator`] with it, and the epoch manager stamps it onto the epoch's [`Committee`]
/// (`Committee::number_of_workers`) so header validation and execution agree on the count.
///
/// READ-FAILURE POLICY: both failure classes halt (see [`sync_num_workers_from_chain`]); a
/// [`Provider`](tn_reth::error::StateReadError::Provider) fault is retried briefly first.
///
/// [`Committee`]: tn_types::Committee
pub(super) async fn read_num_workers_at_epoch_entry(
    reth_env: &RethEnv,
    epoch_first_block: u64,
) -> eyre::Result<usize> {
    // `read_block` is derived from the caller's `epoch_first_block`, so the header resolved here is
    // the pin the retry below threads into every attempt.
    let read_block = epoch_first_block.saturating_sub(1);
    let header = reth_env
        .sealed_header_by_number(read_block)
        .wrap_err_with(|| format!("failed to read header {read_block} while syncing worker count"))?
        .ok_or_else(|| eyre!("no header at block {read_block} while syncing worker count"))?;

    let (num_workers, _entries) =
        retry_provider_faults("epoch-entry worker count", &header, |pin| {
            ready(reth_env.get_worker_fee_configs_at_block(pin.hash()))
        })
        .await
        .wrap_err_with(|| {
            format!("failed to read WorkerConfigs at block {read_block} while syncing worker count")
        })?;
    Ok(num_workers)
}

/// Per-worker base fees for an entered epoch, read from the previous epoch's closing block by
/// [`read_base_fees_for_entered_epoch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EpochBaseFees {
    /// The on-chain worker count read from `WorkerConfigs` at the previous epoch's closing block
    /// (i.e. the count for the entered epoch).
    pub num_workers: usize,
    /// One fee per configured worker, indexed by worker id. Every slot is filled: the closing
    /// block records a fee for each `Eip1559` worker and a `Static` worker's fee is its config's
    /// value, so no worker's fee has to be recovered from anywhere else.
    pub fees: Vec<u64>,
}

impl EpochBaseFees {
    /// Install the fees into `gas_accumulator`.
    ///
    /// Resizes the accumulator to `num_workers` FIRST (so every configured slot exists), then
    /// writes every worker's base fee. Gas counters are deliberately untouched — the entered
    /// epoch starts at zero gas.
    ///
    /// Safe to run while the engine is still executing leftover consensus output on a ModeChange
    /// re-entry: both values are pinned to the previous epoch's closing block, so the re-entry
    /// re-reads the identical count — the resize no-ops — and rewrites the identical fees. That
    /// value-stability argument covers ModeChange re-entry ONLY. Where the count moves,
    /// [`GasAccumulator::set_num_workers`] truncates unconditionally (staying above in-flight
    /// worker ids is the CALLER obligation its doc records), with the accepted residual that a
    /// leftover batch from a removed worker would panic in `GasAccumulator::inc_block`.
    ///
    /// A governance shrink takes effect at the boundary, but on the LIVE boundary this resize is
    /// not the one that applies it. `apply_close_time_fee_updates` (in `run_epoch`) is a third
    /// production `set_num_workers` caller alongside this method and
    /// [`sync_num_workers_from_chain`], and it runs first — at close time, off `entries.len()` read
    /// at the very closing block this entry then pins — so the live NewEpoch entry finds the count
    /// already truncated and its own resize no-ops. A shrink therefore reaches production THROUGH
    /// this method only on the closes that skip the close-time update: the two
    /// `close_epoch(None, ..)` recovery closes in `run_epoch` (which carry three shapes between
    /// them — replay-and-close, crash-after-close, and leftover-drain), and the two chain-global
    /// fail-open arms on the close path, which both leave the count untruncated —
    /// `adjust_base_fees`' identity read, which returns before `apply_close_time_fee_updates` is
    /// reached at all, and `apply_close_time_fee_updates`' own config read, which returns without
    /// resizing. On those paths the bound is the boundary-drain
    /// ordering — the closed epoch's output is executed through the boundary before the entry runs.
    pub fn apply(&self, gas_accumulator: &GasAccumulator) {
        gas_accumulator.set_num_workers(self.num_workers);
        for (worker_id, fee) in self.fees.iter().enumerate() {
            gas_accumulator.base_fee(worker_id as WorkerId).set_base_fee(*fee);
        }
    }
}

/// Read the per-worker base fees for `entered` out of the `WorkerConfigs` state pinned at
/// `closing_header`, the previous epoch's closing block.
///
/// ONE state read, O(1) in the epoch's length, replacing the whole-epoch header scan that used to
/// recompute the same values. The closing block's fourth system call (`record_next_epoch_base_fees`
/// in `tn-reth`) writes each `Eip1559` worker's next-epoch fee into its `WorkerConfigs` row as it
/// seats the new committee, so the values this read returns were written exactly once, at the
/// boundary, by the very block being read. That is a strictly stronger pin than re-deriving them:
/// a value written into the closing block's state cannot be recomputed differently by a node with
/// a different view of the epoch's headers. Per-row interpretation (including the never-written
/// word that maps to `MIN_PROTOCOL_BASE_FEE`) lives in
/// [`entry_fee_for_worker`](tn_types::gas_accumulator::entry_fee_for_worker).
///
/// READ-FAILURE POLICY: the fees are a consensus input, so their failure is classified by
/// [`StateReadError`](tn_reth::error::StateReadError) and BOTH classes halt. There is deliberately
/// no fail-open arm — deliberately stricter than the close-time update's chain-global fail-open,
/// which is safe there only because keeping the current fees is a value every committee member
/// computes identically: the node is ENTERING the epoch, so it holds no prior fees to keep, and
/// entering on an unverifiable fee is a consensus-safety failure while halting is a single-node
/// liveness failure. A [`Provider`](tn_reth::error::StateReadError::Provider) fault is node-local
/// (peers reading the same block may succeed), so it is retried briefly first.
///
/// Three guards protect the read (this fn is pub-exported, so callers beyond `run_epoch` exist):
/// - `entered` must be at least 1: epoch 0 has no previous epoch to close, and its entry is seeded
///   by [`sync_num_workers_from_chain`] instead.
/// - `closing_header` must actually be `entered`'s boundary pin: the registry at it must report
///   epoch `entered` beginning at `closing_header.number + 1` (`concludeEpoch` runs INSIDE the
///   closing block, so only that block satisfies this). The check runs the same canonical boundary
///   predicate the snapshot restore's entry-readiness precondition uses
///   ([`RethEnv::get_current_epoch_info_at_header`]) — deliberately ONE predicate for what counts
///   as a closing block. Production upholds it by construction: `run_epoch` passes the pin resolved
///   by `RethEnv::epoch_state_at_epoch_start`, which self-validates.
///
///   The `blockHeight` side of that comparison is trustworthy because a begun epoch always
///   carries a real height: epoch 0 alone is stamped by the registry's constructor at genesis and
///   reports `blockHeight = 0` for the life of the chain, and `RethEnv::get_epoch_info_at_block`
///   rejects a `blockHeight = 0` record for any epoch but 0 as not-yet-begun. Since this guard
///   only ever runs for `entered >= 1`, a zero height cannot reach the comparison as a false
///   match.
/// - The read must return at least one worker (unreachable while the contract clamps its count;
///   mirrors the snapshot side's guard).
pub async fn read_base_fees_for_entered_epoch(
    reth_env: &RethEnv,
    entered: Epoch,
    closing_header: &SealedHeader,
) -> eyre::Result<EpochBaseFees> {
    if entered == 0 {
        return Err(eyre!(
            "epoch 0 has no previous closing block to read base fees from; its entry is seeded \
             via sync_num_workers_from_chain"
        ));
    }

    // Pin check: the header must be the boundary the fees were written at, validated through the
    // same predicate the snapshot restore's entry-readiness precondition runs.
    //
    // Both reads below retry node-local provider faults, threading `closing_header` — a pin the
    // CALLER resolved — as the retry's pin, so no `_from_tip` re-sampling dance is needed: there is
    // nothing per-attempt left to vary.
    let (epoch_at_pin, epoch_info) =
        retry_provider_faults("epoch-entry pin guard", closing_header, |pin| {
            ready(reth_env.get_current_epoch_info_at_header(pin))
        })
        .await
        .wrap_err_with(|| {
            format!(
                "failed to read the registry epoch record at epoch {entered}'s pinned closing \
                 block {} ({:?})",
                closing_header.number,
                closing_header.hash()
            )
        })?;
    if epoch_at_pin != entered || epoch_info.blockHeight != closing_header.number + 1 {
        return Err(eyre!(
            "header {} ({:?}) is not epoch {entered}'s closing-block pin: the registry at it \
             reports epoch {epoch_at_pin} beginning at block {}, expected epoch {entered} \
             beginning at block {}",
            closing_header.number,
            closing_header.hash(),
            epoch_info.blockHeight,
            closing_header.number + 1,
        ));
    }

    let (num_workers, entries) =
        retry_provider_faults("epoch-entry base fees", closing_header, |pin| {
            ready(reth_env.get_worker_fee_configs_at_block(pin.hash()))
        })
        .await
        .wrap_err_with(|| {
            format!(
                "failed to read WorkerConfigs at epoch {entered}'s pinned closing block {} ({:?})",
                closing_header.number,
                closing_header.hash()
            )
        })?;
    // UNREACHABLE BY CONSTRUCTION, and deliberately untested for the same reason as its twin in
    // `tn_reth::snapshot::check_entry_readiness`. See the comment there for the searches that
    // establish it: both writers of `numWorkers` in `WorkerConfigs.sol` floor it at 1, the CLI
    // rejects an empty `--worker-fee-config` list, and a reverted constructor fails genesis
    // creation instead of committing the empty storage that would read back as zero. Kept as the
    // epoch-entry half of that pair, so a zero from a hand-built genesis or a future contract
    // revision names itself here instead of surfacing as an empty accumulator.
    if num_workers == 0 {
        return Err(eyre!(
            "WorkerConfigs at epoch {entered}'s pinned closing block {} reports zero workers; \
             an epoch cannot be entered without at least one worker",
            closing_header.number
        ));
    }

    let fees = entries
        .iter()
        .enumerate()
        .map(|(worker_id, entry)| {
            entry_fee_for_worker(worker_id as WorkerId, entry).map_err(|e| {
                eyre!(
                    "worker {worker_id}: cannot read epoch {entered}'s entry base fee at the \
                     pinned closing block {} ({:?}): {e}",
                    closing_header.number,
                    closing_header.hash()
                )
            })
        })
        .collect::<eyre::Result<Vec<u64>>>()?;

    info!(
        target: "epoch-manager",
        entered,
        closing_block = closing_header.number,
        num_workers,
        ?fees,
        "read entered-epoch base fees from the closing block's on-chain record"
    );

    Ok(EpochBaseFees { num_workers, fees })
}

/// Open the process-lifetime consensus DB, creating its directory if absent.
///
/// The returned handle is meant to be held for the whole process and shared across epochs; it is
/// not reopened per epoch.
pub(crate) fn open_consensus_db<P: TelcoinDirs + 'static>(tn_datadir: &P) -> DatabaseType {
    let consensus_db_path = tn_datadir.consensus_db_path();

    // ensure dir exists
    let _ = std::fs::create_dir_all(&consensus_db_path);
    let db = open_db(&consensus_db_path);

    info!(target: "epoch-manager", ?consensus_db_path, "opened consensus storage");

    db
}

impl<P, DB> EpochManager<P, DB>
where
    P: TelcoinDirs + Clone + 'static,
    DB: TNDatabase,
{
    /// Construct the manager and its process-lifetime state.
    ///
    /// Opens the consensus chain, builds the application-scoped consensus bus, and takes the
    /// chain's default bootstrap servers: the named chain's built-in list, or else the genesis
    /// committee file's. Network handles are left `None` until [`run`](Self::run) spawns the
    /// networks. Panics if the consensus chain cannot be opened, since that is
    /// unrecoverable at startup.
    pub(crate) async fn new(
        builder: TnBuilder,
        tn_datadir: P,
        consensus_db: DB,
        key_config: KeyConfig,
        version_str: &'static str,
    ) -> eyre::Result<Self> {
        // Note this can only fail if the consensus DB is very broken (bad path for instance).
        // So we will panic for now, this will kill the node on startup for a critical error.
        let committee_zero =
            Config::load_from_path::<Committee>(tn_datadir.committee_path(), ConfigFmt::YAML)
                .map_err(|e| {
                    // `{e:#}` prints the whole chain: the top-level message of a decode failure is
                    // only the loader's "bad yaml data" context, and the reason is its cause
                    error!(target: "epoch-manager", "Unable to load committee zero from the genesis committee: {e:#}");
                    eyre::eyre!(
                        "unable to load committee zero (genesis committee), this is fatal: {e:#}"
                    )
                })?;
        // a named chain's servers are built into the binary, so a release can change them; a
        // datadir genesis brings its own in the committee file
        let bootstrap_servers = builder.tn_config.default_bootstrap_servers(&committee_zero);
        let listed = committee_zero.bootstrap_servers();
        if !listed.is_empty() && listed != bootstrap_servers {
            info!(
                target: "epoch-manager",
                listed = listed.len(),
                built_in = bootstrap_servers.len(),
                "the genesis committee file lists other bootstrap servers than the list built in for \
                 this chain; a --chain node dials the built-in list (set bootstrap_peers in \
                 network-config to choose others)"
            );
        }
        let genesis_committee = committee_zero.bls_keys();
        let epochs_db_path = tn_datadir.epochs_db_path();
        let _ = std::fs::create_dir_all(&epochs_db_path);
        // A peer's pack import keeps the execution database's next growth step free beside the
        // consensus stores' own, so the node's writes never fail for the space an import holds.
        let consensus_chain = ConsensusChain::new(epochs_db_path, committee_zero)?
            .with_execution_growth_step(builder.node_config.execution_db_growth_step());
        // A power loss can leave the durable `LatestConsensus` hint ahead of the recovered pack
        // (e.g. meta-only at an epoch boundary); reconcile it to the pack tip so the executor's
        // re-derived output is not refused as non-monotonic on restart.
        consensus_chain.clamp_latest_to_pack().await?;
        // shutdown long-running node components
        let node_shutdown = ShutdownNotifier::new();

        let reth_db = builder.reth_db.clone();

        let consensus_bus =
            ConsensusBusApp::new_with_recent_blocks(builder.tn_config.parameters.gc_depth);
        // one event stream per configured worker, indexed by worker id
        let worker_event_streams = (0..builder.tn_config.node_info.p2p_info.num_workers())
            .map(|_| QueChannel::new())
            .collect();
        // Spawn the state exporter once, only when the feature is enabled.
        let exec_state_exporter =
            builder.enable_state_export.then(ExecStateExporter::spawn).transpose()?;
        let export_root = tn_datadir.consensus_db_path().join("state_exports");
        let state_export_retention =
            StateExportRetention::new(export_root.clone(), builder.state_export_keep());

        // With export enabled, clean up any orphaned temp export dirs left by a crashed/interrupted
        // prior run. Safe here (startup) because no export is in flight; the per-epoch export path
        // only ever clears its own epoch's temp, so it can never delete an in-flight one.
        if exec_state_exporter.is_some() {
            tokio::task::spawn_blocking(move || close_epoch::sweep_stale_tmp_exports(&export_root))
                .await
                .unwrap_or_else(|error| {
                    warn!(target: "tn::snapshot", %error, "stale export cleanup task failed");
                });
            state_export_retention.prune().await;
        }

        Ok(Self {
            builder,
            tn_datadir,
            primary_network_handle: None,
            worker_network_handles: Vec::new(),
            admission_snapshots: AdmissionSnapshotSource::default(),
            key_config,
            node_shutdown,
            epoch_boundary: Default::default(),
            reth_db,
            consensus_db,
            consensus_bus,
            worker_event_streams,
            last_consensus_header: None,
            last_forwarded_consensus_number: 0,
            closing_committed_at: None,
            consensus_chain,
            genesis_committee,
            certificate_pack: None,
            reported_batches: ReportedBatchLedger::new(),
            primary_sync_ledgers: PrimarySyncLedgers::new(),
            bootstrap_servers,
            trusted_peer_keys: HashSet::new(),
            version_str,
            exec_state_exporter,
            state_export_retention,
            metrics: EpochMetrics::default(),
        })
    }

    /// Build the process-lifetime components, then drive the epoch loop until shutdown.
    ///
    /// Startup proceeds in order: create and start the execution engine, bind the healthcheck and
    /// metrics endpoints, then heal any
    /// finalized-marker lag left by a pre-fix database to the persisted canonical tip
    /// (`RethEnv::heal_finalized_to_persisted_tip`, before anything reads the marker), recover
    /// the [`GasAccumulator`] via [`catchup_accumulator`], restore execution state with
    /// [`try_restore_state`](Self::try_restore_state), pin the epoch-start committee, seed fees
    /// for epochs after epoch 0, publish the locally known node mode, and bind worker 0's RPC.
    /// Spawn the long-running p2p networks ([`spawn_node_networks`](Self::spawn_node_networks)),
    /// register bootstrap peers, bind all
    /// p2p listeners, schedule process-lifetime bootstrap dials, spawn the vote collector, and
    /// re-vote durable records. Reuse the startup-pinned committee, seed the in-memory epoch-0
    /// anchor if needed, then poll for peers and sync epoch records within `STARTUP_SYNC_TIMEOUT`.
    /// Refresh the node-mode watch using both committee views before spawning the background record
    /// collector and the engine-update task. It then launches the epoch pack fetch workers before
    /// requesting any missing epoch pack files, followed by the recent-consensus fetch task.
    ///
    /// Finally it selects over two futures: the node task manager running to exit, and the epoch
    /// loop ([`run_epochs`](Self::run_epochs)). Whichever resolves first ends the node; the
    /// consensus chain is persisted and remaining tasks are awaited before returning.
    pub(crate) async fn run(&mut self) -> eyre::Result<()> {
        // Surface any errors that may have been triggered on create.
        self.consensus_chain.persist_current().await?;
        // Main task manager that manages tasks across epochs.
        // Long-running tasks for the lifetime of the node.
        let mut node_task_manager = TaskManager::new(NODE_TASK_MANAGER);
        let node_task_spawner = node_task_manager.get_spawner();
        // Prime the last forwarded consensus number at startup.
        // Normally this is not needed but is a layer of safety in case
        // run_epoch() does not process any output for some reason.
        // Use the same anchor the subscriber numbers new output from (pack ground truth,
        // falling back over the executed tip) rather than the slot-file hint: the hint can be
        // stale after a hard crash, and a low prime would make `wait_for_epoch_boundary`'s
        // continuity check report a spurious gap on the first live output (and the leftover
        // drain re-forward already-executed output).
        // A failed lookup aborts startup here rather than priming from a silently-defaulted
        // height 0.
        self.last_forwarded_consensus_number =
            state_sync::last_consensus_parent(&self.consensus_bus, &self.consensus_chain)
                .await
                .wrap_err(
                    "failed to READ the consensus store while priming the last forwarded \
                     consensus number: this is a storage error, not a missing record - do NOT \
                     delete the chain-data directories",
                )?
                .1;

        info!(target: "epoch-manager", "starting node and launching first epoch");

        // create channels for engine that survive the lifetime of the node
        let (to_engine, for_engine) = mpsc::channel(TO_ENGINE_CAPACITY);

        // Create the epoch gas accumulator with a single worker slot. The on-chain WorkerConfigs
        // contract is the absolute source of truth for the worker count: catchup_accumulator
        // sizes the accumulator from finalized-pinned closing-block state below, and every epoch
        // entry re-seeds the count alongside the base fees from the entered epoch's closing
        // block, so all nodes converge on the governance-set count.
        let gas_accumulator = GasAccumulator::new(1);
        // create channel for engine updates to consensus
        let (engine_update_tx, engine_update_rx) = mpsc::channel(64);

        // Cross-producer re-packing telemetry (issue #1259) is opt-in: without the
        // `--enable-repack-monitor` flag the monitor is the disabled default, builds no
        // window, and hashes nothing. Logged once at startup so operators can confirm the
        // setting across the fleet.
        let repack_monitor =
            self.builder.enable_repack_monitor.then(RepackMonitor::enabled).unwrap_or_default();
        info!(
            target: "engine",
            enabled = repack_monitor.is_enabled(),
            "cross-producer transaction re-packing monitor (issue #1259)"
        );

        // create the engine
        let engine = self.create_engine(&node_task_manager, &gas_accumulator)?;
        engine
            .start_engine(
                for_engine,
                self.node_shutdown.subscribe(),
                gas_accumulator.clone(),
                repack_monitor,
                engine_update_tx,
            )
            .await?;

        // Bind operator endpoints before any startup synchronization waits for peers.
        let (network_readiness_tx, network_readiness_rx) =
            watch::channel(NetworkReadiness::pending());
        if let Some(bind) = self.builder.healthcheck {
            let engine = engine.clone();
            let consensus_bus = self.consensus_bus.clone();
            let worker_ready = move || {
                let engine = engine.clone();
                // Each probe reads the same live mode as RPC admission, so the gateway
                // stops routing to a demoted validator (issue #1514).
                let mode: tn_types::NodeMode = consensus_bus.current_node_mode().into();
                async move { engine.worker_readiness(mode).await }
            };
            // Propagate health bind errors: the operator requested this endpoint (#1689).
            HealthcheckServer::spawn(
                node_task_manager.get_spawner(),
                bind,
                worker_ready,
                network_readiness_rx,
            )
            .await?;
        }

        // Propagate metrics bind errors because the operator requested this endpoint.
        if let Some(addr) = self.builder.metrics {
            let db = self.reth_db.clone();
            let hooks = tn_metrics::MetricsHooks::default()
                .with_hook(move || tn_reth::report_db_metrics(&db));
            tn_metrics::start_metrics_server(
                addr,
                &node_task_manager.get_spawner(),
                self.version_str,
                hooks,
            )
            .await?;

            tn_primary::spawn_bus_metrics_mirror(
                &self.consensus_bus,
                &node_task_manager.get_spawner(),
                self.node_shutdown.subscribe(),
            );
        }

        // Heal a finalized marker left lagging the persisted canonical tip by a pre-fix
        // version (which committed blocks and the marker in separate transactions) BEFORE
        // anything reads the marker: the catchup below pins every chain-derived input to the
        // finalized header. Current versions commit the marker atomically with the blocks, so
        // this is defense-in-depth for old databases.
        let reth_env = engine.get_reth_env().await;
        reth_env.heal_finalized_to_persisted_tip()?;
        // retrieve epoch information from canonical tip on startup
        let EpochState { epoch, epoch_info, .. } = engine.epoch_state_from_canonical_tip().await?;
        debug!(target: "epoch-manager", ?epoch, "retrieved epoch state from canonical tip");
        // Read the raw count independently: fresh genesis has no finalized header, so catchup
        // leaves the accumulator at its initial size. The accumulator also clamps zero to one.
        // Both startup validation and epoch entry must use the authoritative closing-block count.
        let on_chain_workers =
            read_num_workers_at_epoch_entry(&reth_env, epoch_info.blockHeight).await?;
        // The canonical epoch cross-checks the finalized header catchup pins its reads to.
        catchup_accumulator(reth_env, &gas_accumulator, &mut self.consensus_chain, epoch).await?;
        self.try_restore_state(&engine).await?;

        // Pin startup membership and fees to the epoch's closing block before exposing RPC.
        // Catchup restores gas usage, while epoch entry normally supplies these fees later.
        // Epoch 0 keeps the protocol-minimum defaults because it has no preceding close.
        let (committee, _, _, epoch_start_header) =
            self.get_committee_with_epoch_start_info(&engine).await?;
        if committee.epoch() > 0 {
            read_base_fees_for_entered_epoch(
                &engine.get_reth_env().await,
                committee.epoch(),
                &epoch_start_header,
            )
            .await?
            .apply(&gas_accumulator);
        }

        let public_key = self.key_config.primary_public_key();
        let is_committee_member = committee.authority_by_key(&public_key).is_some();
        let initial_mode =
            if is_committee_member { NodeMode::CvvActive } else { NodeMode::Observer };
        // Publish before tn_nodeMode is reachable; the post-sync seed re-applies the record veto.
        seed_node_mode_on_startup(
            self.consensus_chain.epochs(),
            self.consensus_bus.node_mode(),
            &public_key,
            committee.epoch(),
            initial_mode,
        )
        .await;

        // Bind worker 0's RPC before startup synchronization and epoch network setup. Its
        // network shim reports syncing until the first epoch publishes the node's mode.
        engine
            .initialize_worker_components(
                DEFAULT_WORKER_ID,
                self.engine_to_primary_rpc(&engine).await?,
                gas_accumulator.base_fee(DEFAULT_WORKER_ID),
                gas_accumulator.worker_base_fee(DEFAULT_WORKER_ID),
            )
            .await?;

        // read the network config or use the default, then stamp the genesis chain id
        // onto it so every wire protocol and gossip topic is chain-namespaced (issue
        // #765). Genesis is the single source of truth; this one value is read by the
        // network builder, the gossip handles, and the gossip-validation handlers.
        let mut network_config = NetworkConfig::read_config(&self.tn_datadir)?;
        let bootstrap_source = network_config.bootstrap_source(
            self.builder.bootstrap_peers(),
            self.builder.tn_config.bootstrap_servers.is_some(),
        );
        self.bootstrap_servers = network_config
            .resolve_bootstrap_peers(&self.bootstrap_servers, self.builder.bootstrap_peers());
        info!(
            target: "epoch-manager",
            servers = self.bootstrap_servers.len(),
            source = %bootstrap_source,
            "bootstrap peers selected"
        );
        let node_info = &self.builder.tn_config.node_info;
        network_config.validate_committee_peers(&committee, &self.bootstrap_servers)?;
        network_config.validate_local_committee_peer(
            public_key,
            None,
            &node_info.p2p_info.primary,
        )?;
        (0..=WorkerId::MAX).zip(node_info.p2p_info.workers.iter()).try_for_each(
            |(id, worker)| {
                network_config.validate_local_committee_peer(public_key, Some(id), worker)
            },
        )?;
        let trusted_validation_peers = self
            .bootstrap_servers
            .iter()
            .chain(network_config.committee_peers().iter())
            .map(|(key, peer)| (*key, peer.clone()))
            .collect();
        network_config.validate_trusted_nodes(
            &trusted_validation_peers,
            node_info.p2p_info.workers.len(),
            &self.key_config.primary_public_key(),
            &node_info.p2p_info.primary,
            &node_info.p2p_info.workers,
        )?;
        self.trusted_peer_keys = network_config.trusted_nodes().keys().copied().collect();
        if self.bootstrap_servers.is_empty()
            && network_config.committee_peers().is_empty()
            && network_config.trusted_nodes().is_empty()
        {
            warn!(
                target: "epoch-manager",
                "no bootstrap peers, committee peers or trusted nodes are configured, so this node \
                 dials no one and finds peers only if they dial it; set bootstrap_peers in \
                 network-config, pass --bootstrap-peers, or start with --chain"
            );
        }
        network_config.set_chain_id(self.builder.tn_config.genesis().config.chain_id);
        let (primary_address, worker_addresses) = self
            .spawn_node_networks(
                node_task_spawner.clone(),
                &network_config,
                epoch,
                on_chain_workers,
            )
            .await?;
        self.spawn_worker_zero_peer_count(&engine).await?;
        let primary_network_handle = self
            .primary_network_handle
            .as_ref()
            .ok_or_else(|| eyre!("no primary network handle"))?
            .clone();

        // worker 0's rpc was built with this source before any swarm existed and serves snapshots
        // from here on; inactive worker swarms report too, because they keep listening
        self.admission_snapshots.set(
            primary_network_handle.inner_handle().clone(),
            self.worker_network_handles
                .iter()
                .map(|worker| (worker.worker_id(), worker.inner_handle().clone()))
                .collect(),
        )?;

        // Monitor process-lifetime handles before startup issues any network commands.
        let primary = primary_network_handle.inner_handle().clone();
        let workers = self.worker_network_handles.clone();
        node_task_spawner.spawn_task("network-readiness", async move {
            monitor(
                network_readiness_tx,
                move || {
                    let primary = primary.clone();
                    async move { primary.established_peer_count().await }
                },
                move || {
                    workers
                        .iter()
                        .map(|worker| {
                            let worker_id = worker.worker_id();
                            let handle = worker.inner_handle().clone();
                            (worker_id, async move { handle.established_peer_count().await })
                        })
                        .collect()
                },
            )
            .await;
            Ok(())
        });

        // Register bootstrap peers before per-epoch committee updates resolve known peers.
        // Listening and bootstrap dials belong to process startup, before replay can close an
        // epoch without creating consensus. Membership stays per-epoch; readiness and reconnect
        // work continue independently for the entire process.
        primary_network_handle
            .inner_handle()
            .add_bootstrap_peers(
                self.bootstrap_servers
                    .iter()
                    .map(|(key, peer)| (*key, peer.primary.clone()))
                    .collect(),
            )
            .await?;
        primary_network_handle
            .inner_handle()
            .seed_committee_peers(
                network_config
                    .committee_peers()
                    .iter()
                    .filter(|(key, _)| **key != public_key)
                    .map(|(key, peer)| (*key, peer.primary.clone()))
                    .collect(),
            )
            .await?;
        // Validate cached bindings on every swarm before opening any listener or starting dials.
        let committee_peers = network_config.committee_peers();
        let startup_bootstrap = &self.bootstrap_servers;
        let startup_members: HashSet<_> = committee.bls_keys().iter().copied().collect();
        primary_network_handle
            .inner_handle()
            .update_committees(HashSet::new(), startup_members.clone(), HashSet::new())
            .await?;
        let startup_members = &startup_members;
        futures::stream::iter(self.worker_network_handles.iter().map(Ok::<_, eyre::Report>))
            .try_for_each(|network_handle| async move {
                let worker_id = network_handle.worker_id();
                let bootstrap_peers = startup_bootstrap
                    .iter()
                    .filter_map(|(key, peer)| {
                        peer.worker(worker_id).cloned().map(|worker| (*key, worker))
                    })
                    .collect();
                network_handle.inner_handle().add_bootstrap_peers(bootstrap_peers).await?;
                let peers = committee_peers
                    .iter()
                    .filter(|(key, _)| **key != public_key)
                    .filter_map(|(key, peer)| {
                        peer.worker(worker_id).cloned().map(|worker| (*key, worker))
                    })
                    .collect();
                network_handle.inner_handle().seed_committee_peers(peers).await?;
                network_handle
                    .inner_handle()
                    .update_committees(HashSet::new(), startup_members.clone(), HashSet::new())
                    .await
                    .map_err(Into::into)
            })
            .await?;
        primary_network_handle
            .inner_handle()
            .add_trusted_peers(
                network_config
                    .trusted_nodes()
                    .iter()
                    .map(|(bls, node)| (*bls, node.primary().clone()))
                    .collect(),
            )
            .await?;
        info!(target: "epoch-manager", ?primary_address, "listening to {primary_address}");
        primary_network_handle.inner_handle().start_listening(primary_address).await?;
        self.bootstrap_servers
            .keys()
            .chain(network_config.committee_peers().keys())
            .copied()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .filter(|key| !network_config.trusted_nodes().contains_key(key))
            .for_each(|key| {
                self.dial_peer_bls(
                    primary_network_handle.inner_handle().clone(),
                    key,
                    node_task_spawner.clone(),
                );
            });

        let manager = &*self;
        let startup_spawner = &node_task_spawner;
        let trusted_config = &network_config;
        let trusted_nodes = network_config.trusted_nodes();
        let worker_addresses = &worker_addresses;
        futures::stream::iter(self.worker_network_handles.iter().map(Ok::<_, eyre::Report>))
            .try_for_each(|network_handle| async move {
                let worker_id = network_handle.worker_id();
                let bootstrap_peers: BTreeMap<_, _> = manager
                    .bootstrap_servers
                    .iter()
                    // Peers with fewer workers have no swarm for this id.
                    .filter_map(|(key, peer)| {
                        peer.worker(worker_id).cloned().map(|worker| (*key, worker))
                    })
                    .collect();
                network_handle
                    .inner_handle()
                    .add_trusted_peers(trusted_config.trusted_worker_peers(worker_id))
                    .await?;
                let seeded_peers: BTreeMap<_, _> = committee_peers
                    .iter()
                    .filter(|(key, _)| **key != public_key)
                    .filter_map(|(key, peer)| {
                        peer.worker(worker_id).cloned().map(|worker| (*key, worker))
                    })
                    .collect();
                let worker_address = worker_addresses
                    .get(&worker_id)
                    .cloned()
                    .ok_or_else(|| eyre!("no resolved listener for worker {worker_id}"))?;
                network_handle.inner_handle().start_listening(worker_address).await?;
                bootstrap_peers
                    .into_keys()
                    .chain(seeded_peers.into_keys())
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .filter(|key| !trusted_nodes.contains_key(key))
                    .for_each(|key| {
                        manager.dial_peer_bls(
                            network_handle.inner_handle().clone(),
                            key,
                            startup_spawner.clone(),
                        );
                    });
                Ok(())
            })
            .await?;
        // `epoch_vote_topic` and `consensus_output_topic` are committee-only publish topics, so
        // they are subscribed per-epoch in `spawn_primary_network_for_epoch` against a
        // committee-restricted publisher set (alongside `primary_topic`), and intentionally not
        // once here in the process-lifetime path. That makes the network layer drop non-committee
        // messages before re-propagation and refreshes the authorized set on every committee
        // rotation, rather than accepting any publisher once at node start. See issues #898 and
        // #912. `worker_batch_topic` follows the same per-epoch pattern in
        // `spawn_worker_network_for_epoch`, and is additionally gated on node mode: only
        // committee validators subscribe, observers unsubscribe (issue #960).
        spawn_epoch_vote_collector(
            self.consensus_chain.clone(),
            self.consensus_bus.clone(),
            self.key_config.clone(),
            primary_network_handle.clone(),
            node_task_manager.get_spawner(),
            self.node_shutdown.clone(),
        );

        // Re-vote from durable storage on restart (issue #1198): the collector above is armed
        // only by the in-memory `epoch_record_watch`, so a record that a previous process
        // persisted at epoch close but never got a vote quorum for would otherwise stay
        // uncertified forever: no path at head can manufacture the missing certificate.
        revote_uncertified_epoch_record_on_startup(
            self.consensus_chain.epochs(),
            self.consensus_bus.epoch_record_watch(),
        )
        .await;

        // Startup ordering is load-bearing: subscribe the vote collector, re-vote durable records,
        // seed the dummy, sync records, seed the mode, then start background collection. The
        // re-vote hook must never see the uncertifiable dummy, and the two record
        // collectors must not race.
        // Reuse the committee pinned before RPC startup, so a mid-epoch governance burn cannot
        // change the startup membership decision.
        if is_committee_member {
            // Committee dials run concurrently with bounded epoch-record synchronization.
            committee
                .bls_keys()
                .iter()
                .copied()
                .filter(|key| *key != public_key && !self.bootstrap_servers.contains_key(key))
                .for_each(|key| {
                    self.dial_peer_bls(
                        primary_network_handle.inner_handle().clone(),
                        key,
                        node_task_spawner.clone(),
                    );
                });
        }
        if !self.consensus_chain.epochs().contains_epoch(0).await {
            let anchor = epoch_zero_anchor(
                &self.genesis_committee,
                committee.epoch(),
                &committee.bls_keys(),
            )?;
            // This in-memory anchor is neither persisted nor signed. It is replaced at epoch 0's
            // close, by a peer's certified record 0, or, for a node that starts in epoch 1, by the
            // record 0 that epoch's entry rebuilds from the closing block. Until then a downloaded
            // record 1 is checked against the anchor's digest and refused. That is harmless: the
            // startup sync stores records in order, so record 0 replaces the anchor before
            // record 1 is checked.
            self.consensus_chain.epochs().save_dummy_epoch0(anchor).await?;
        }

        state_sync::sync_epoch_records_to_tip(
            &self.consensus_chain,
            &primary_network_handle,
            &self.consensus_bus,
            self.node_shutdown.subscribe(),
        )
        .await?;
        info!(target: "epoch-manager", "startup epoch record sync finished");

        seed_node_mode_on_startup(
            self.consensus_chain.epochs(),
            self.consensus_bus.node_mode(),
            &public_key,
            committee.epoch(),
            initial_mode,
        )
        .await;

        state_sync::spawn_epoch_record_collector(
            self.consensus_chain.clone(),
            primary_network_handle.clone(),
            self.consensus_bus.clone(),
            node_task_manager.get_spawner(),
            self.node_shutdown.subscribe(),
        )
        .await?;

        // spawn task to update the latest execution results for consensus
        self.spawn_engine_update_task(engine_update_rx, &node_task_manager);

        // Spawn ExEx manager and ExEx tasks if any are registered
        if !self.builder.exex_fns.is_empty() {
            let reth_env = engine.get_reth_env().await;
            let canon_stream = reth_env.canonical_block_stream();

            // Subscribe to ConsensusBus broadcast channels for ExEx (fed from the
            // consensus-following path, not the validator hot path).
            let rx_certs = self.consensus_bus.subscribe_exex_certificates();
            let rx_consensus_output = self.consensus_bus.subscribe_exex_consensus_output();

            // Whether ExEx tasks + manager run as critical tasks (operator opt-in
            // via `Config::exex_critical`; default false → isolated, non-critical).
            let exex_critical = self.builder.tn_config.exex_critical;

            let mut exex_txs = Vec::new();
            let mut event_rxs = Vec::new();

            for (name, capacity, install_fn) in self.builder.exex_fns.drain(..) {
                // Clamp an operator-supplied `0` up to `1`: `mpsc::channel(0)`
                // panics, and the capacity from `install_exex_with_capacity` is
                // otherwise unvalidated (ExEx review finding #3).
                let (notif_tx, notif_rx) =
                    mpsc::channel(tn_exex::resolve_exex_channel_capacity(capacity));
                let (event_tx, event_rx) = mpsc::channel(EXEX_EVENT_CAPACITY);

                let ctx = tn_exex::TnExExContext::new(
                    notif_rx,
                    event_tx,
                    reth_env.clone(),
                    self.consensus_chain.clone(),
                );

                let exex_fut = install_fn(ctx);
                let label = format!("exex-{name}");
                let spawner = node_task_manager.get_spawner();
                if exex_critical {
                    // Operator opted in: a load-bearing ExEx. Spawn CRITICAL so a
                    // failure, panic, or clean exit propagates to the task manager
                    // and shuts the node down.
                    spawner.spawn_critical_task(
                        label.clone(),
                        run_critical_exex_future(label, exex_fut),
                    );
                } else {
                    // Default: optional, possibly third-party extension. Spawn
                    // NON-critical (a stop/error/panic must never shut the node
                    // down); panics are contained inside `run_isolated_exex_future`.
                    spawner.spawn_task(label.clone(), run_isolated_exex_future(label, exex_fut));
                }

                exex_txs.push((name, notif_tx));
                event_rxs.push(event_rx);
            }

            // NOTE: `_handle` exposes the minimum finished height across ExExes for
            // future pruning coordination. TN currently runs in archive mode (no
            // pruning), so there is no consumer yet and the handle is intentionally
            // dropped. See `tn_exex::TnExExEvent::FinishedHeight`.
            let (manager, _handle) = tn_exex::TnExExManager::new(
                canon_stream,
                rx_certs,
                rx_consensus_output,
                exex_txs,
                event_rxs,
            );
            // The manager follows the same policy as the ExEx tasks it serves.
            if exex_critical {
                node_task_manager.get_spawner().spawn_critical_task(
                    "exex-manager",
                    run_critical_exex_future("exex-manager".to_string(), manager.run()),
                );
                info!(target: "epoch-manager", "ExEx manager and tasks spawned (critical)");
            } else {
                // Non-critical: if it dies, live ExEx delivery stops (logged
                // loudly) but the node — host to an optional subsystem — stays up.
                node_task_manager.get_spawner().spawn_task(
                    "exex-manager",
                    run_isolated_exex_future("exex-manager".to_string(), manager.run()),
                );
                info!(target: "epoch-manager", "ExEx manager and tasks spawned (isolated, non-critical)");
            }
        }

        node_task_manager.update_tasks();

        info!(target: "epoch-manager", tasks=?node_task_manager, "NODE TASKS\n");

        // spawn three critical workers that will fetch epoch pack files from an epoch work queue.
        // Note, these workers will just go dormant once we have caught up- that's ok.
        for i in 0..3 {
            let shutdown = self.node_shutdown.subscribe();
            let consensus_bus = self.consensus_bus.clone();
            let primary_network_handle = primary_network_handle.clone();
            let consensus_chain = self.consensus_chain.clone();
            node_task_manager.spawn_critical_task(
                format!("epoch-consensus-worker-{i}"),
                async move {
                    spawn_fetch_consensus(
                        shutdown,
                        consensus_bus,
                        primary_network_handle,
                        i,
                        consensus_chain,
                    )
                    .await;
                    Ok(())
                },
            );
        }
        // Request missing pack files only after spawning the workers: the bounded epoch request
        // queue needs live consumers so a backlog larger than its capacity cannot block startup.
        request_missing_packs(&self.consensus_bus, &self.consensus_chain).await;

        // Fire up a app scoped task to fetch rencent consensus.
        // This will not be used by CVVs but won't hurt anything and
        // will be used when not active or catching up and needs to
        // run with app scope (not epoch).
        let shutdown = self.node_shutdown.subscribe();
        let consensus_bus = self.consensus_bus.clone();
        let primary_network_handle = primary_network_handle.clone();
        let consensus_chain = self.consensus_chain.clone();
        let db = self.consensus_db.clone();
        let task_spawner = node_task_manager.get_spawner();
        let rx_consensus_request = consensus_bus.subscribe_consensus_request_queue();
        node_task_manager.spawn_critical_task("fetch-recent-consensus", async move {
            spawn_fetch_recent_consensus(
                db,
                consensus_bus,
                primary_network_handle,
                consensus_chain,
                shutdown,
                task_spawner,
                rx_consensus_request,
            )
            .await;
            Ok(())
        });

        // await all tasks on epoch-task-manager or node shutdown
        let result = tokio::select! {
            // run long-living node tasks
            res = node_task_manager.until_exit(self.node_shutdown.clone()) => {
                match res {
                    Ok(()) => Ok(()),
                    // a fork stop keeps its type, so the process exits with the fork's status
                    Err(e) => Err(e.to_report("Node task shutdown")),
                }
            }

            // loop through short-term epochs
            epoch_result = self.run_epochs(&engine, network_config, to_engine, gas_accumulator) => epoch_result,
        };
        // A node shutdown ends the select by dropping the epoch loop wherever it waits, so the
        // running epoch never reaches its end (`finish_epoch`). `finish_stopped_epoch` makes the
        // epoch's writes durable instead: it seals the certificate pack, persists the current
        // consensus pack and checks the stores, and returns a failure. Then drain the long-lived
        // tasks REGARDLESS of that error.
        // The node's own tasks exit on the node shutdown and get `NODE_TASK_EXIT_GRACE` for their
        // graceful exits (the engine drains what it holds); then `shutdown_tasks` notifies the
        // manager's `local_shutdown` (every task `select!`s on it), which ends the rest, reth's
        // tasks among them, and joins them. That releases the task-held `consensus_chain` clones
        // before `run` returns and `shutdown()` runs. (The worker RPC servers hold one more clone
        // that is NOT a `node_task_manager` task; it is released as the jsonrpsee task
        // winds down after `engine` drops, which `shutdown()` waits out via
        // `wait_until_sole_owner` before `close()` — and if it outlives that wait,
        // `close()` now force-seals rather than leaving the pack unsealed.) Surfacing the
        // storage error before draining (a bare `?`) would skip that drain; the `Drop`
        // fallback is runtime-safe regardless. On a clean stop a storage error is the exit
        // error, and after it a critical task that failed as it stopped (the engine's drain
        // failing to execute or persist what it held); when the loop failed, its own error is
        // (`finish_stopped_epoch` and the drain log what the stop meets then).
        let stop_result = self.finish_stopped_epoch(result.is_err()).await;
        let stopped = node_task_manager.shutdown_tasks(NODE_TASK_EXIT_GRACE).await;
        stop_result?;
        result?;
        match stopped.failed {
            Some(e) => Err(e.to_report("a node task failed as the node stopped")),
            None => Ok(()),
        }
    }

    /// Gracefully close storage handles that would otherwise block a tokio worker on `Drop`.
    ///
    /// `ConsensusChain::close().await` shuts the pack/epoch/latest background threads down via the
    /// async path (oneshot) instead of a blocking `handle.join()`. Call this after [`Self::run`]
    /// returns: `run` has dropped the engine (and thus the worker RPC servers), but reth's
    /// stop-less `RpcServerHandle` releases the servers' `EngineToPrimaryRpc` →
    /// `ConsensusChain` clone only as the jsonrpsee task winds down. So first wait (bounded)
    /// for that clone to drop; then `close()` holds the last reference and seals off-worker. If
    /// it does not release in time, `close()` FORCE-seals under the surviving clone (that clone's
    /// in-flight reads then fail — benign at shutdown) instead of leaving the pack unsealed, so the
    /// next start skips a full WAL recovery. Either way this never stalls a worker.
    pub(crate) async fn shutdown(self) {
        if !self.consensus_chain.wait_until_sole_owner(std::time::Duration::from_secs(2)).await {
            warn!(
                target: "tn::node",
                "consensus chain still shared at shutdown (a clone outlived run()); close() will \
                 fall back to the runtime-safe Drop"
            );
        }
        self.consensus_chain.close().await;
        // Remaining fields (consensus_db, reth_db, network handles, …) drop here; none use the
        // thread-backed-pack blocking-join pattern, so their `Drop` does not stall the worker.
    }

    /// Spawn the process-lifetime primary and worker [`ConsensusNetwork`] swarms.
    ///
    /// Each swarm runs as a critical task until node shutdown. The resulting network handles are
    /// stored on the manager for use by every epoch; the worker handles are seeded with the
    /// starting `epoch` and their task spawners are refreshed on each epoch transition.
    /// The configured worker count must be at least the raw chain count at the previous epoch's
    /// closing block (genesis for epoch 0) before any swarm is created. This includes fresh genesis
    /// where accumulator catchup is a no-op. Worker RPC descriptors and event streams validate
    /// together. The configured primary identity must match the loaded keystore before either
    /// primary or worker swarm construction.
    async fn spawn_node_networks(
        &mut self,
        node_task_spawner: TaskSpawner,
        network_config: &NetworkConfig,
        epoch: Epoch,
        on_chain_workers: usize,
    ) -> eyre::Result<(Multiaddr, BTreeMap<WorkerId, Multiaddr>)> {
        check_primary_network_key(
            &self.builder.tn_config.node_info.p2p_info.primary.network_key,
            &self.key_config,
        )?;
        let workers = prepare_worker_networks(
            &self.builder.tn_config.node_info.p2p_info.workers,
            &self.worker_event_streams,
            &self.key_config,
            epoch,
            on_chain_workers,
        )?;

        // Reject an invalid peer-score config before it is installed into the process-global,
        // first-write-wins `GLOBAL_SCORE_CONFIG` by the `PeerManager` built below
        // (`init_peer_score_config`). This is the boot-path install funnel, so validating here
        // fails the node fast at start with a field-named error rather than letting a
        // `min_score > max_score` or `NaN` bound poison the scoring path and later panic
        // `Score::add`'s `f64::clamp` on the first peer penalty.
        // `ConsensusConfig::new_with_committee` validates the same config for the
        // construction path (tests, epoch transitions); this guard covers the node boot
        // that actually performs the one-time install.
        network_config.peer_config().score_config.validate()?;

        // Reject an outbound-floor factor outside 0.0..=1.0, which would stop the prune from
        // removing peers this node dialed or silently turn the floor off (issue #1939).
        network_config.peer_config().validate()?;

        // Validate the operator-provided kad cadences before installing them into either swarm,
        // so a zero replication interval fails here instead of panicking a critical network task.
        network_config.libp2p_config().validate()?;

        // Include inactive configured workers: their swarms also live for the whole process.
        network_config.validate_process_budget(workers.len().saturating_add(1))?;

        // Reject a key exchange group list this build cannot negotiate before any swarm is built.
        network_config.validate_key_exchange_groups()?;

        // Log the effective key exchange policy once per process start, after the validation.
        info!(
            target: "epoch-manager",
            key_exchange_groups = ?network_config.quic_config().key_exchange_groups,
            require_post_quantum_key_exchange =
                network_config.quic_config().require_post_quantum_key_exchange,
            "effective QUIC key exchange policy"
        );

        // Validate once before constructing any swarm. All workers and the primary
        // share this process-lifetime accounting instance, including across epochs.
        let source_budget =
            network_config.source_admission().map(SourceAdmissionBudget::new).transpose()?;
        // Committee membership is known per epoch, so warn whenever the budget is set.
        if source_budget.is_some() {
            warn!(
                target: "epoch-manager",
                "source admission is enabled: committee peers share its ceilings and are refused while it is full; do not enable it on a validator until protected capacity exists (docs/src/network/source-admission.md)"
            );
        }

        // Resolve operator mappings before any network task starts. Each worker is validated
        // against its own transport key, and retired endpoints are absent from the next record.
        network_config
            .endpoints()
            .workers()
            .keys()
            .all(|id| workers.iter().any(|worker| worker.worker_id == *id))
            .then_some(())
            .ok_or_else(|| eyre!("endpoint mapping references an unknown worker id"))?;
        let primary_key = self.key_config.primary_network_public_key();
        let primary_mapping = network_config.endpoints().primary();
        let primary_address = Self::parse_listener_address_for_swarm(
            "PRIMARY_LISTENER_MULTIADDR",
            primary_key.clone(),
            primary_mapping.and_then(|mapping| mapping.listen()).cloned().unwrap_or_else(|| {
                self.builder.tn_config.node_info.primary_network_address().clone()
            }),
        )?;
        endpoints::validate_listener(&primary_address, &primary_key)?;
        let primary_advertised = endpoints::resolve_advertised(
            primary_mapping,
            self.builder.tn_config.node_info.primary_network_address().clone(),
            &primary_key,
        )
        .await?;
        let key_config = &self.key_config;
        let (workers, worker_addresses, _) =
            futures::stream::iter(workers.into_iter().map(Ok::<_, eyre::Report>))
                .try_fold(
                    (
                        Vec::new(),
                        BTreeMap::new(),
                        HashSet::from([listen_address(&primary_address)]),
                    ),
                    |(mut prepared, mut listeners, mut used), worker| async move {
                        let worker_id = worker.worker_id;
                        let key = key_config.worker_network_public_key(worker_id);
                        let mapping = network_config.endpoints().workers().get(&worker_id);
                        let env_var = endpoints::worker_listener_env_var(worker_id);
                        let listener = Self::parse_listener_address_for_swarm(
                            &env_var,
                            key.clone(),
                            mapping
                                .and_then(|mapping| mapping.listen())
                                .cloned()
                                .unwrap_or_else(|| worker.p2p.network_address.clone()),
                        )?;
                        endpoints::validate_listener(&listener, &key)?;
                        used.insert(listen_address(&listener)).then_some(()).ok_or_else(|| {
                            eyre!("duplicate listener for worker {worker_id}: {listener}")
                        })?;
                        let advertised = endpoints::resolve_advertised(
                            mapping,
                            worker.p2p.network_address.clone(),
                            &key,
                        )
                        .await?;
                        listeners.insert(worker_id, listener);
                        prepared.push((worker, advertised));
                        Ok((prepared, listeners, used))
                    },
                )
                .await?;

        //
        //=== PRIMARY
        //

        // create long-running network task for primary
        let primary_network = ConsensusNetwork::new_for_primary(
            network_config,
            self.consensus_bus.primary_network_events_cloned(),
            self.key_config.clone(),
            self.consensus_db.clone(),
            node_task_spawner.clone(),
            self.builder.tn_config.node_info.primary_network_address().clone(),
        )?
        .with_source_admission_budget(source_budget.clone())
        .with_advertised_addresses(primary_advertised)?;
        let primary_network_handle = primary_network.network_handle();
        let node_shutdown = self.node_shutdown.subscribe();

        // spawn long-running primary network task
        node_task_spawner.spawn_critical_task("Primary Network", async move {
            tokio::select!(
                _ = &node_shutdown => {
                    Ok(())
                },
                res = primary_network.run() => {
                    warn!(target: "epoch-manager", ?res, "primary network stopped");
                    Ok(res?)
                },
            )
        });

        // primary network handle
        self.primary_network_handle =
            Some(PrimaryNetworkHandle::new(primary_network_handle, network_config.chain_id()));

        //
        //=== WORKERS
        //

        // create one long-running swarm per configured worker
        // Epoch entry activates the on-chain worker prefix of these process-lifetime swarms.
        self.worker_network_handles = workers
            .into_iter()
            .map(|(PreparedWorkerNetwork { worker_id, p2p, event_stream }, advertised)| {
                // create long-running network task for this worker
                let worker_network = ConsensusNetwork::new_for_worker(
                    worker_id,
                    network_config,
                    event_stream,
                    self.key_config.clone(),
                    self.consensus_db.clone(),
                    node_task_spawner.clone(),
                    p2p.network_address,
                    p2p.rpc,
                )?
                .with_source_admission_budget(source_budget.clone())
                .with_advertised_addresses(advertised)?;
                let worker_network_handle = worker_network.network_handle();
                let node_shutdown = self.node_shutdown.subscribe();

                // spawn long-running worker network task
                node_task_spawner.spawn_critical_task(
                    format!("Worker Network {worker_id}"),
                    async move {
                        tokio::select!(
                            _ = &node_shutdown => {
                                Ok(())
                            }
                            res = worker_network.run() => {
                                warn!(target: "epoch-manager", ?res, "worker network stopped");
                                Ok(res?)
                            }
                        )
                    },
                );

                // set temporary task spawner - this is updated with each epoch
                Ok(WorkerNetworkHandle::new(
                    worker_network_handle,
                    node_task_spawner.clone(),
                    worker_id,
                    epoch,
                    network_config.chain_id(),
                ))
            })
            .collect::<eyre::Result<Vec<_>>>()?;

        Ok((primary_address, worker_addresses))
    }

    /// Start worker 0's peer-count task as soon as the node networks exist (issue #1438).
    ///
    /// Worker 0's RPC binds before the swarms start, and its `net_peerCount` would read 0 through
    /// startup sync, replay and the peer wait if the count waited for the first epoch. The task
    /// runs on the node's task spawner until the process stops; epoch entry starts no other.
    async fn spawn_worker_zero_peer_count(&self, engine: &ExecutionNode) -> eyre::Result<()> {
        let network_handle = self
            .worker_network_handles
            .get(usize::from(DEFAULT_WORKER_ID))
            .ok_or_else(|| eyre!("no network handle for worker {DEFAULT_WORKER_ID}"))?
            .clone();
        engine.spawn_worker_peer_count(network_handle).await?;
        Ok(())
    }

    /// Loop, starting a new epoch on each iteration until shutdown.
    ///
    /// Begins in [`RunEpochMode::Initial`]; each `run_epoch` call returns the [`RunEpochMode`] to
    /// carry into the next iteration, so the mode threads epoch-to-epoch state (e.g. whether this
    /// is a fresh start or a continuation). Any epoch error aborts the loop. After each epoch
    /// the consensus bus is reset and the task yields so the wrapping select can cancel it on
    /// shutdown; the loop also checks the shutdown notifier before starting the next epoch.
    async fn run_epochs(
        &mut self,
        engine: &ExecutionNode,
        network_config: NetworkConfig,
        to_engine: mpsc::Sender<ConsensusOutput>,
        gas_accumulator: GasAccumulator,
    ) -> eyre::Result<()> {
        // initialize long-running components for node startup
        let mut run_epoch_mode = RunEpochMode::Initial;

        let node_ended_sub = self.node_shutdown.subscribe();

        // loop through epochs
        loop {
            let epoch_result = self
                .run_epoch(
                    engine,
                    &network_config,
                    &to_engine,
                    run_epoch_mode,
                    gas_accumulator.clone(),
                )
                .await;

            // ensure no errors
            run_epoch_mode = epoch_result.inspect_err(|e| {
                error!(target: "epoch-manager", ?e, "epoch returned error");
            })?;

            self.consensus_bus.reset_for_epoch();

            // Need a yield point so the task can be ended by the wrapping select when the node is
            // exiting.
            tokio::task::yield_now().await;

            // Make sure we don't start a new epoch when we are shutting down.
            if node_ended_sub.noticed() {
                break Ok(());
            }
            info!(target: "epoch-manager", "looping run epoch");
        }
    }

    /// Build the execution engine and its underlying reth environment.
    ///
    /// The reth env is wired to the shared `reth_db`, the configured base-fee address, and a clone
    /// of the live gas accumulator so execution, gas/fee accounting, and reward accounting all
    /// observe the same shared state. It is given the consensus packs before anything can read a
    /// transaction (the engine and RPC start after this returns): a datadir that stores its
    /// transactions by their position in the packs resolves them there, and refuses to start when
    /// a pack its rows can point into is missing (`RethEnv::attach_tx_packs`).
    fn create_engine(
        &self,
        engine_task_manager: &TaskManager,
        gas_accumulator: &GasAccumulator,
    ) -> eyre::Result<ExecutionNode> {
        // create execution components (ie - reth env)
        // `parameters.basefee_address` is a required key with no serde default, so this path
        // always carries an explicit address; the `Option` below exists for the temp-chain and
        // snapshot-restore constructors (genesis tooling, `db load-state`, and tests), which pin
        // the governance default.
        let basefee_address = self.builder.tn_config.parameters.basefee_address;
        let reth_env = RethEnv::new(
            &self.builder.node_config,
            engine_task_manager,
            self.reth_db.clone(),
            Some(basefee_address),
            gas_accumulator.clone(),
        )?;
        reth_env.attach_tx_packs(&self.consensus_chain, self.tn_datadir.epochs_db_path())?;
        // Give the consensus bus a canonical-DB fallback for `wait_for_execution` (issue #1036):
        // an execution tip evicted from the in-memory `recent_blocks` ring but still persisted as
        // canonical in the DB must not be misread as a fork. The bus is constructed before the
        // engine exists, so the reader is wired here; a per-epoch rebuild simply refreshes it.
        self.consensus_bus.set_canonical_reader(Arc::new(reth_env.clone()));
        let engine = ExecutionNode::new(&self.builder, reth_env)?;

        Ok(engine)
    }

    /// Prime the consensus bus `recent_blocks` watch from the last executed blocks.
    ///
    /// On restart the in-memory `recent_blocks` history is empty; this backfills it (up to the
    /// watch's capacity) so consensus components can resolve recent consensus number/hash lookups.
    /// Each block's consensus hash is recovered from `parent_beacon_block_root` and its leader
    /// round from the block nonce, so the last consensus round reads the executed tip's leader
    /// round.
    async fn try_restore_state(&self, engine: &ExecutionNode) -> eyre::Result<()> {
        // prime the recent_blocks watch with latest executed blocks
        let block_capacity = self.consensus_bus.recent_blocks_capacity();

        for recent_block in engine.last_executed_output_blocks(block_capacity).await? {
            // On restore, use the block's consensus hash from parent_beacon_block_root and the
            // leader round from the nonce; consensus number/hash lets
            // wait_for_consensus_execution resolve hash lookups.
            let consensus_hash: ConsensusHeaderDigest =
                recent_block.parent_beacon_block_root.unwrap_or_default().into();
            let (epoch, round) = deconstruct_nonce(recent_block.nonce.into());
            let consensus_number = self
                .consensus_chain
                .consensus_header_by_digest(epoch, consensus_hash)
                .await
                .wrap_err_with(|| {
                    format!(
                        "failed to READ the consensus store while priming recent blocks \
                         (block {}, epoch {epoch}): this is a storage error, not a missing \
                         record - do NOT delete the chain-data directories",
                        recent_block.number
                    )
                })?
                .map(|h| h.number)
                .unwrap_or_default();
            let consensus_num_hash = ConsensusNumHash::new(consensus_number, consensus_hash);
            self.consensus_bus.recent_blocks().send_modify(|blocks| {
                blocks.push_latest(round, consensus_num_hash, Some(recent_block))
            });
        }

        // Startup consistency guard against an incomplete state restore. Resolve the executed tip's
        // producing consensus header from the tip's OWN nonce (epoch) and
        // `parent_beacon_block_root` (hash) via `last_executed_consensus_block` — the
        // slot-hint-immune signal — and hand both to `check_restore_consistency`, which
        // decides whether the pair is coherent.
        //
        // The `?` is load-bearing: `last_executed_consensus_block` distinguishes a legitimately
        // absent header (`Ok(None)`) from a failed storage lookup (`Err`), and only the former may
        // reach the guard. Collapsing a read failure into `None` would make this abort with the
        // "incomplete state restore" diagnosis below, which tells the operator to delete their
        // chain-data directories and re-import — catastrophic advice for a datadir that is
        // actually intact.
        let tip = self.consensus_bus.recent_blocks().borrow().latest_execution_block();
        // A read FAILURE fails startup here with a do-not-delete message; only a confirmed
        // absence (`Ok(None)`) reaches `check_restore_consistency`, whose delete-and-reimport
        // instruction is correct for a partial restore but destructive for a merely unreadable
        // store.
        let producing_header =
            state_sync::last_executed_consensus_block(&self.consensus_bus, &self.consensus_chain)
                .await
                .wrap_err_with(|| {
                    let (tip_epoch, _) = deconstruct_nonce(tip.nonce.into());
                    format!(
                        "failed to READ the consensus store while resolving the producing \
                         consensus header for the executed tip (block {}, epoch {tip_epoch}): \
                         this is a storage error, not a missing record - do NOT delete the \
                         chain-data directories; check the consensus-db epoch packs with \
                         `telcoin-network db validate` and `db repair` (a dry run), put back a \
                         damaged past `epoch-N/` from a backup taken after its epoch closed (no \
                         peer sends a past pack again), and retry",
                        tip.number
                    )
                })?;
        check_restore_consistency(&tip, producing_header.as_ref())?;

        Ok(())
    }

    /// Spawn a task to update `ConsensusBus::recent_blocks` every time the engine processes a
    /// consensus output (with or without blocks).
    ///
    /// This is the live counterpart to [`try_restore_state`](Self::try_restore_state): the latter
    /// seeds `recent_blocks` once at startup, this keeps it current thereafter. See
    /// [`forward_engine_updates`] for how the task ends.
    fn spawn_engine_update_task(
        &self,
        engine_update: mpsc::Receiver<EngineUpdate>,
        task_manager: &TaskManager,
    ) {
        task_manager.spawn_critical_task(
            "engine updates for consensus",
            forward_engine_updates(
                engine_update,
                self.consensus_bus.clone(),
                self.node_shutdown.clone(),
            ),
        );
    }
}

/// Push each engine update into `ConsensusBus::recent_blocks` until the engine drops its sender.
///
/// The engine exits on the node's shutdown, so the channel closing while `node_shutdown` is
/// notified is a normal exit. Closing at any other time means the engine is gone: the task returns
/// an error to bring the node down.
async fn forward_engine_updates(
    mut engine_update: mpsc::Receiver<EngineUpdate>,
    consensus_bus: ConsensusBusApp,
    node_shutdown: ShutdownNotifier,
) -> Result<(), TaskError> {
    while let Some((latest_round, consensus_num_hash, latest_executed_block)) =
        engine_update.recv().await
    {
        consensus_bus.recent_blocks().send_modify(|blocks| {
            blocks.push_latest(latest_round, consensus_num_hash, latest_executed_block)
        });
    }
    if node_shutdown.is_notified() {
        debug!(target: "engine", "engine updates ended with the node shutdown");
        return Ok(());
    }
    error!(target: "engine", "engine updates ended, node will exit");
    Err(TaskError::from_message("engine updates ended, node will exit"))
}

/// Refuse to start on an incomplete state restore: reth is populated to a tip past genesis but the
/// consensus store has no record of the consensus output that produced that tip.
///
/// `tip` is reth's canonical execution tip (as seeded into `recent_blocks`), and `producing_header`
/// is the tip's producing consensus header as resolved by
/// [`last_executed_consensus_block`](state_sync::last_executed_consensus_block); `None` when the
/// header is confirmed ABSENT from the consensus store. Storage READ failures the lookup can
/// detect (a sealed static epoch pack that fails to OPEN, with missing-vs-unreadable classified
/// by `PackError::is_missing_static_files`) never reach this guard: the lookup surfaces them as
/// errors and `try_restore_state` fails startup with a distinct do-not-delete message first.
/// Record-level damage inside a pack that still opens, and the current-epoch pack's own reads
/// (the mid-epoch restart path), still resolve as `None` (documented at
/// `consensus_header_by_digest` in `tn-storage`), which is why the message below asks the
/// operator to verify pack readability before deleting anything.
///
/// Invariant relied on: "execution follows consensus" — `save_consensus_output` persists a block's
/// producing consensus HEADER to the consensus store BEFORE that block executes. So any healthy
/// node that has executed block `B > 0` always resolves `B`'s producing header, whether it is
/// running, mid multi-epoch catch-up (epoch RECORDS may lag, but the header does not), or
/// restarting right at/after an epoch boundary (the closing epoch's pack is persisted static before
/// the next opens). Persistence does not guarantee readability: a static pack that fails to OPEN
/// is reported as a read ERROR by the lookup, not as absence, while in-record damage that
/// survives the length-only open check is not yet detectable and still reads as absence. With
/// the detectable read failures excluded, a header absent under a populated reth tip is
/// overwhelmingly a state-only / partial / crashed-mid-import restore, which this rejects.
///
/// Genesis / fresh nodes (`tip.number == 0`) are exempt: the genesis header has no producing
/// consensus output, so `producing_header` is legitimately `None` there.
/// `last_executed_consensus_block` keys on the tip's OWN nonce/`parent_beacon_block_root`, never
/// the slot-hint-derived `consensus_header_latest`, so a legitimate node with a stale/torn resume
/// hint is not flagged.
fn check_restore_consistency(
    tip: &SealedHeader,
    producing_header: Option<&ConsensusHeader>,
) -> eyre::Result<()> {
    if tip.number > 0 && producing_header.is_none() {
        let (tip_epoch, _) = deconstruct_nonce(tip.nonce.into());
        return Err(eyre!(
            "datadir is an incomplete state restore: execution is at block {} (epoch {tip_epoch}) \
             but the consensus store has no record of the consensus that produced it. Before \
             deleting anything, verify the consensus-db epoch pack files are present and \
             readable: damage inside a record can still resolve as a missing record. If the \
             restore is genuinely incomplete, remove the chain-data directories (`db`, \
             `static_files`, and `consensus-db`) under the datadir and re-run `db load-state` \
             with a COMPLETE export bundle; do NOT delete the datadir itself, which holds your \
             node keys. Or start from an empty datadir to sync from genesis.",
            tip.number
        ));
    }
    Ok(())
}

/// Reconcile a locally derived role with the newest known epoch-record committee.
///
/// A record closes its epoch, so `next_committee` belongs to the following epoch. A record at or
/// ahead of the local committee can veto validator status; an older record cannot veto a later
/// admission. An eligible validator must catch up before voting when its local epoch precedes the
/// record, or when `certified`, the epoch of the newest certified record, is at or after its local
/// epoch: the network closed that epoch without this node. Records never promote a local observer
/// or overwrite an inactive validator.
fn node_mode_from_epoch_record(
    initial_mode: NodeMode,
    local_epoch: Epoch,
    public_key: &BlsPublicKey,
    record: Option<&EpochRecord>,
    certified: Option<Epoch>,
) -> NodeMode {
    match initial_mode {
        NodeMode::Observer | NodeMode::CvvInactive => initial_mode,
        NodeMode::CvvActive => {
            let eligible = record.is_none_or(|record| {
                record.epoch.saturating_add(1) < local_epoch
                    || record.next_committee.contains(public_key)
            });
            // The closing block of epoch E moves the canonical tip into E + 1 before record E is
            // written, so a node whose own close completed runs E + 1, never E: a certified record
            // for the local epoch means the network closed it without this node (issue #1792).
            // An uncertified record (the dummy epoch-0 anchor, this node's own) proves nothing
            // about the network, so for it only a later epoch counts.
            if !eligible {
                NodeMode::Observer
            } else if record.is_some_and(|record| record.epoch > local_epoch)
                || certified.is_some_and(|epoch| epoch >= local_epoch)
            {
                NodeMode::CvvInactive
            } else {
                NodeMode::CvvActive
            }
        }
    }
}

/// The in-memory epoch-0 record a node seeds at startup when it stores no record 0, or the refusal
/// to start without one.
///
/// `start_epoch` and `start_committee` are the epoch the node starts in and that epoch's committee,
/// read at the epoch's start. The anchor's `committee` is `genesis_committee`: a peer's certified
/// record 0 is validated against it (`EpochRecordDb::validate_downloaded_record`) and epoch 0's
/// pack is checked against the same committee (`ConsensusChain::epoch_zero_previous`). Its
/// `next_committee` is `start_committee`, which the startup role check reads
/// (`seed_node_mode_on_startup`). Every other field is the default, so a close or a rebuild of
/// record 0 never reuses the anchor as a stored record (`write_epoch_record`).
///
/// - Epoch 0: a new node, or one restarted before epoch 0 closed. Both committees are the genesis
///   committee, since epoch 0's committee is read from the same committee file.
/// - Epoch 1: a node stopped after it executed epoch 0's closing block and before it wrote record 0
///   (issue #1856). `start_committee` is epoch 1's committee, the one record 0 hands over to. The
///   entry into epoch 1 rebuilds record 0 from the closing block (`recover_previous_epoch_record`),
///   unless the startup sync stored a peer's certified record 0 first. The rebuild reads nothing
///   from the anchor.
/// - Epoch 2 and later: refused. Opening epoch 1 requires the real record 0
///   (`resolve_prior_epoch_record`), so a node past epoch 1 without it has an incomplete datadir.
fn epoch_zero_anchor(
    genesis_committee: &BTreeSet<BlsPublicKey>,
    start_epoch: Epoch,
    start_committee: &BTreeSet<BlsPublicKey>,
) -> eyre::Result<EpochRecord> {
    eyre::ensure!(
        start_epoch <= 1,
        "no epoch 0 record is stored, but this node starts in epoch {start_epoch}: every node \
         stores record 0 before it opens epoch 1, so this datadir is incomplete (do NOT delete \
         chain-data - investigate)"
    );
    Ok(EpochRecord {
        epoch: 0,
        committee: genesis_committee.iter().copied().collect(),
        next_committee: start_committee.iter().copied().collect(),
        ..Default::default()
    })
}

/// The newest stored epoch record at or after `floor` that carries a certificate.
///
/// The dummy epoch-0 anchor has none, and neither has this node's own record until its quorum is
/// stored. The walk starts at the newest record and stops at the first certified one: downloaded
/// records always carry their certificate, so this is normally a single lookup.
async fn newest_certified_record(db: &EpochRecordDb, floor: Epoch) -> Option<EpochRecord> {
    let latest = db.latest_record().await?.epoch;
    for epoch in (floor..=latest).rev() {
        if let Some((record, Some(_))) = db.get_epoch_by_number(epoch).await {
            return Some(record);
        }
    }
    None
}

/// Publish the startup role after checking the epoch-start-pinned committee and synced records.
///
/// Missing records preserve the local decision. An unchanged mode does not notify watchers.
async fn seed_node_mode_on_startup(
    db: &EpochRecordDb,
    node_mode: &watch::Sender<NodeMode>,
    public_key: &BlsPublicKey,
    local_epoch: Epoch,
    initial_mode: NodeMode,
) {
    let record = db.latest_record().await;
    let certified = newest_certified_record(db, local_epoch).await.map(|record| record.epoch);
    let selected = node_mode_from_epoch_record(
        initial_mode,
        local_epoch,
        public_key,
        record.as_ref(),
        certified,
    );
    node_mode.send_if_modified(|mode| {
        if std::mem::discriminant(mode) != std::mem::discriminant(&selected) {
            *mode = selected;
            true
        } else {
            false
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{rngs::StdRng, SeedableRng as _};
    use tempfile::TempDir;
    use tn_types::{
        BlsKeypair, BlsSignature, EpochCertificate, EpochRecord, ExecHeader, RpcInfo,
        TnReceiver as _, TnSender as _, B256,
    };

    /// The engine closes its update channel when it exits. During a requested node shutdown that
    /// is a normal exit of the engine-updates task; at any other time the task fails and its
    /// critical exit stops the node.
    #[tokio::test]
    async fn engine_updates_end_fails_only_outside_a_shutdown() {
        let node_shutdown = ShutdownNotifier::new();
        let (engine_update_tx, engine_update_rx) = mpsc::channel(1);
        node_shutdown.notify();
        drop(engine_update_tx);
        let ended =
            forward_engine_updates(engine_update_rx, ConsensusBusApp::new(), node_shutdown).await;
        assert!(ended.is_ok(), "a clean stop is not a failure: {ended:?}");

        let node_shutdown = ShutdownNotifier::new();
        let (engine_update_tx, engine_update_rx) = mpsc::channel(1);
        let mut task_manager = TaskManager::default();
        task_manager.spawn_critical_task(
            "engine updates for consensus",
            forward_engine_updates(engine_update_rx, ConsensusBusApp::new(), node_shutdown.clone()),
        );
        drop(engine_update_tx);
        match task_manager.until_task_ends(node_shutdown).await {
            Err(tn_types::TaskJoinError::CriticalExitError(name, _)) => {
                assert_eq!(name, "engine updates for consensus")
            }
            other => panic!("the engine ending on its own stops the node: {other:?}"),
        }
    }

    /// Startup follows the latest record's next committee for both retiring and joining keys.
    #[tokio::test]
    async fn startup_node_mode_uses_latest_next_committee() -> eyre::Result<()> {
        let temp_dir = TempDir::with_prefix("startup_node_mode_rotation")?;
        let db = EpochRecordDb::open(temp_dir.path())?;
        let mut rng = StdRng::seed_from_u64(1350);
        let retiring_key = *BlsKeypair::generate(&mut rng).public();
        let joining_key = *BlsKeypair::generate(&mut rng).public();
        let previous = EpochRecord {
            committee: vec![retiring_key],
            next_committee: vec![retiring_key],
            ..Default::default()
        };
        let latest = EpochRecord {
            epoch: 1,
            committee: vec![retiring_key],
            next_committee: vec![joining_key],
            parent_hash: previous.digest(),
            ..Default::default()
        };
        db.save_record(previous).await?;
        db.save_record(latest).await?;
        db.persist().await?;

        let (retiring_mode, retiring_rx) = watch::channel(NodeMode::CvvActive);
        seed_node_mode_on_startup(&db, &retiring_mode, &retiring_key, 0, NodeMode::CvvActive).await;
        assert!(matches!(*retiring_rx.borrow(), NodeMode::Observer));
        assert!(retiring_rx.has_changed()?);

        let (joining_mode, joining_rx) = watch::channel(NodeMode::Observer);
        seed_node_mode_on_startup(&db, &joining_mode, &joining_key, 2, NodeMode::CvvActive).await;
        assert!(matches!(*joining_rx.borrow(), NodeMode::CvvActive));
        assert!(joining_rx.has_changed()?);
        Ok(())
    }

    /// Cold genesis preserves both the default and an explicitly configured observer watch.
    #[tokio::test]
    async fn startup_node_mode_preserves_empty_store() -> eyre::Result<()> {
        let temp_dir = TempDir::with_prefix("startup_node_mode_empty")?;
        let db = EpochRecordDb::open(temp_dir.path())?;
        let public_key = worker_key_config().primary_public_key();

        let (default_mode, default_rx) = watch::channel(NodeMode::default());
        seed_node_mode_on_startup(&db, &default_mode, &public_key, 0, NodeMode::CvvActive).await;
        assert!(matches!(*default_rx.borrow(), NodeMode::CvvActive));
        assert!(!default_rx.has_changed()?);

        let (observer_mode, observer_rx) = watch::channel(NodeMode::Observer);
        seed_node_mode_on_startup(&db, &observer_mode, &public_key, 0, NodeMode::Observer).await;
        assert!(matches!(*observer_rx.borrow(), NodeMode::Observer));
        assert!(!observer_rx.has_changed()?);
        Ok(())
    }

    /// A certified record for the local epoch demotes a validator at startup; the dummy epoch-0
    /// anchor at genesis, which is never certified, does not (issue #1792).
    #[tokio::test]
    async fn startup_node_mode_demotes_on_a_certified_record_for_the_local_epoch(
    ) -> eyre::Result<()> {
        let temp_dir = TempDir::with_prefix("startup_node_mode_certified")?;
        let db = EpochRecordDb::open(temp_dir.path())?;
        let public_key = worker_key_config().primary_public_key();
        let genesis = EpochRecord {
            committee: vec![public_key],
            next_committee: vec![public_key],
            ..Default::default()
        };
        db.save_dummy_epoch0(genesis.clone()).await?;

        let (mode, rx) = watch::channel(NodeMode::CvvActive);
        seed_node_mode_on_startup(&db, &mode, &public_key, 0, NodeMode::CvvActive).await;
        assert!(matches!(*rx.borrow(), NodeMode::CvvActive), "the anchor must not demote");

        // a peer's certified record 0 replaces the anchor: epoch 0 closed without this node
        let cert = EpochCertificate {
            epoch_hash: genesis.digest(),
            signature: BlsSignature::default(),
            signed_authorities: Default::default(),
        };
        db.save(genesis, cert).await?;
        seed_node_mode_on_startup(&db, &mode, &public_key, 0, NodeMode::CvvActive).await;
        assert!(matches!(*rx.borrow(), NodeMode::CvvInactive), "{:?}", *rx.borrow());
        // the same record leaves a node that already runs epoch 1 active
        seed_node_mode_on_startup(&db, &mode, &public_key, 1, NodeMode::CvvActive).await;
        assert!(matches!(*rx.borrow(), NodeMode::CvvActive), "{:?}", *rx.borrow());
        Ok(())
    }

    /// Record membership can veto stale local eligibility but never grant eligibility by itself.
    #[test]
    fn epoch_record_mode_respects_committee_precedence() {
        let public_key = worker_key_config().primary_public_key();
        let removed = EpochRecord { epoch: 5, committee: vec![public_key], ..Default::default() };
        let admitted =
            EpochRecord { epoch: 5, next_committee: vec![public_key], ..Default::default() };
        let terminal = EpochRecord { epoch: Epoch::MAX, ..Default::default() };
        [
            (NodeMode::CvvActive, 2, Some(&removed), NodeMode::Observer),
            (NodeMode::CvvActive, 6, Some(&removed), NodeMode::Observer),
            (NodeMode::CvvActive, 7, Some(&removed), NodeMode::CvvActive),
            (NodeMode::CvvActive, 6, Some(&admitted), NodeMode::CvvActive),
            (NodeMode::Observer, 2, Some(&admitted), NodeMode::Observer),
            (NodeMode::CvvInactive, 2, Some(&removed), NodeMode::CvvInactive),
            (NodeMode::CvvActive, 0, None, NodeMode::CvvActive),
            (NodeMode::CvvActive, Epoch::MAX, Some(&terminal), NodeMode::Observer),
        ]
        .into_iter()
        .for_each(|(initial, epoch, record, expected)| {
            // downloaded records carry their certificate
            let certified = record.map(|record| record.epoch);
            let mode = node_mode_from_epoch_record(initial, epoch, &public_key, record, certified);
            assert_eq!(
                std::mem::discriminant(&mode),
                std::mem::discriminant(&expected),
                "{mode:?}"
            );
        });
    }

    /// A retained validator starts catch-up when the record tip proves its local epoch is stale.
    #[test]
    fn epoch_record_mode_demotes_retained_validator_behind_record_tip() {
        let public_key = worker_key_config().primary_public_key();
        let record =
            EpochRecord { epoch: 5, next_committee: vec![public_key], ..Default::default() };
        let genesis = EpochRecord { next_committee: vec![public_key], ..Default::default() };
        [
            (NodeMode::CvvActive, 3, &record, Some(5), NodeMode::CvvInactive),
            (NodeMode::CvvActive, 4, &record, Some(5), NodeMode::CvvInactive),
            // A certified record for the local epoch means the network closed that epoch without
            // this node: the closing block of epoch 5 moves the canonical tip into epoch 6 before
            // record 5 is written, so a node whose own close completed runs epoch 6, never 5.
            (NodeMode::CvvActive, 5, &record, Some(5), NodeMode::CvvInactive),
            // the same record without a certificate (this node's own) proves nothing
            (NodeMode::CvvActive, 5, &record, None, NodeMode::CvvActive),
            (NodeMode::CvvActive, 6, &record, Some(5), NodeMode::CvvActive),
            // the dummy epoch-0 anchor is never certified, so genesis starts active
            (NodeMode::CvvActive, 0, &genesis, None, NodeMode::CvvActive),
            (NodeMode::Observer, 3, &record, Some(5), NodeMode::Observer),
            (NodeMode::CvvInactive, 3, &record, Some(5), NodeMode::CvvInactive),
        ]
        .into_iter()
        .for_each(|(initial, epoch, record, certified, expected)| {
            let mode =
                node_mode_from_epoch_record(initial, epoch, &public_key, Some(record), certified);
            assert_eq!(
                std::mem::discriminant(&mode),
                std::mem::discriminant(&expected),
                "local epoch {epoch}: {mode:?}"
            );
        });
    }

    /// Reproducible BLS public keys, one per seed.
    fn bls_keys(seeds: std::ops::Range<u64>) -> BTreeSet<BlsPublicKey> {
        seeds.map(|seed| *BlsKeypair::generate(&mut StdRng::seed_from_u64(seed)).public()).collect()
    }

    /// A node that starts in epoch 0 without record 0 seeds an anchor with the genesis committee
    /// as both of its committees.
    #[test]
    fn epoch_zero_anchor_in_epoch_zero_is_the_genesis_committee() -> eyre::Result<()> {
        let genesis = bls_keys(0..4);
        let anchor = epoch_zero_anchor(&genesis, 0, &genesis)?;
        let keys: Vec<_> = genesis.into_iter().collect();
        assert_eq!(
            anchor,
            EpochRecord {
                epoch: 0,
                committee: keys.clone(),
                next_committee: keys,
                ..Default::default()
            }
        );
        Ok(())
    }

    /// A node stopped after it executed epoch 0's closing block and before it wrote record 0
    /// starts in epoch 1 (issue #1856). Its anchor carries the genesis committee, which a peer's
    /// record 0 is validated against, and hands over to epoch 1's committee, so a validator that
    /// joined at the close of epoch 0 starts active.
    #[test]
    fn epoch_zero_anchor_in_epoch_one_hands_over_to_the_epoch_one_committee() -> eyre::Result<()> {
        let genesis = bls_keys(0..4);
        // one genesis member left at the close of epoch 0 and one joined
        let epoch_one = bls_keys(1..5);
        let joined = *epoch_one.difference(&genesis).next().expect("a member that joined");
        let anchor = epoch_zero_anchor(&genesis, 1, &epoch_one)?;
        assert_eq!(
            anchor,
            EpochRecord {
                epoch: 0,
                committee: genesis.iter().copied().collect(),
                next_committee: epoch_one.iter().copied().collect(),
                ..Default::default()
            }
        );
        let mode =
            node_mode_from_epoch_record(NodeMode::CvvActive, 1, &joined, Some(&anchor), None);
        assert!(matches!(mode, NodeMode::CvvActive), "{mode:?}");
        Ok(())
    }

    /// A node past epoch 1 without record 0 has an incomplete datadir and refuses to start.
    #[test]
    fn epoch_zero_anchor_refused_in_epoch_two_and_later() {
        let genesis = bls_keys(0..4);
        for epoch in [2, 3, Epoch::MAX] {
            let refused = epoch_zero_anchor(&genesis, epoch, &genesis)
                .expect_err("no anchor is seeded past epoch 1");
            assert!(refused.to_string().contains(&format!("starts in epoch {epoch}")), "{refused}");
        }
    }

    /// Reproducible keys for checking the identity assigned to each prepared swarm.
    pub(super) fn worker_key_config() -> KeyConfig {
        KeyConfig::new_with_testing_key(BlsKeypair::generate(&mut StdRng::seed_from_u64(1315)))
    }

    /// A primary key derived from the loaded keystore passes startup validation.
    #[test]
    fn check_primary_network_key_accepts_matching_key() -> eyre::Result<()> {
        let keys = worker_key_config();
        check_primary_network_key(&keys.primary_network_public_key(), &keys)
    }

    /// Worker keys and primary keys from another keystore fail with pasteable replacement keys.
    #[test]
    fn check_primary_network_key_rejects_mismatched_keys() -> eyre::Result<()> {
        let keys = worker_key_config();
        let other_keys =
            KeyConfig::new_with_testing_key(BlsKeypair::generate(&mut StdRng::seed_from_u64(1374)));
        let expected = keys.primary_network_public_key();
        [keys.worker_network_public_key(DEFAULT_WORKER_ID), other_keys.primary_network_public_key()]
            .into_iter()
            .try_for_each(|network_key| -> eyre::Result<()> {
                let error = check_primary_network_key(&network_key, &keys)
                    .err()
                    .ok_or_else(|| eyre!("expected mismatched primary network key"))?;
                let message = error.to_string();
                assert!(message.contains("node_info.p2p_info.primary.network_key"));
                assert!(message.contains(&format!("expected {expected}, found {network_key}")));
                assert!(message.contains("set this entry to the expected value"));
                assert_eq!(serde_json::to_value(&expected)?, expected.to_string());
                assert_eq!(serde_json::to_value(&network_key)?, network_key.to_string());
                Ok(())
            })
    }

    /// Give each worker a distinct advertised address, derived network key, and RPC endpoint.
    fn worker_p2p(keys: &KeyConfig, worker_id: WorkerId) -> eyre::Result<P2pNode> {
        Ok(P2pNode {
            network_address: format!(
                "/ip4/127.0.{}.1/udp/{}/quic-v1",
                worker_id / 256,
                9000 + worker_id % 256
            )
            .parse()?,
            network_key: keys.worker_network_public_key(worker_id),
            rpc: Some(RpcInfo {
                http: format!("https://worker-{worker_id}.example.com/").parse()?,
                ws: None,
            }),
        })
    }

    /// Every prepared swarm keeps the key, endpoint, worker id, and original event stream aligned.
    #[test]
    fn prepare_worker_networks_preserves_worker_identity_and_event_streams() -> eyre::Result<()> {
        let keys = worker_key_config();
        let workers = [worker_p2p(&keys, 0)?, worker_p2p(&keys, 1)?, worker_p2p(&keys, 2)?];
        let streams: Vec<QueChannel<WorkerId>> =
            workers.iter().map(|_| QueChannel::new()).collect();
        let receivers: Vec<_> = streams.iter().map(QueChannel::subscribe).collect();
        let prepared = prepare_worker_networks(&workers, &streams, &keys, Epoch::MAX, 3)?;

        assert_eq!(prepared.len(), 3);
        assert_ne!(keys.worker_network_public_key(0), keys.worker_network_public_key(1));
        prepared.iter().zip(&workers).zip([0, 1, 2]).try_for_each(
            |((worker, configured), expected_id)| -> eyre::Result<()> {
                assert_eq!(worker.worker_id, expected_id);
                assert_eq!(worker.p2p, *configured);
                worker.event_stream.try_send(worker.worker_id)?;
                Ok(())
            },
        )?;
        receivers.into_iter().zip([0, 1, 2]).try_for_each(
            |(mut receiver, expected_id)| -> eyre::Result<()> {
                assert_eq!(receiver.try_recv()?, expected_id);
                assert!(receiver.try_recv().is_err());
                Ok(())
            },
        )?;
        Ok(())
    }

    /// Private worker lanes and shared RPC gateways are supported configurations, even though
    /// startup warns about their effect on observer forwarding.
    #[test]
    fn prepare_worker_networks_accepts_private_workers_and_shared_gateways() -> eyre::Result<()> {
        let keys = worker_key_config();
        let first = worker_p2p(&keys, 0)?;
        [None, first.rpc.clone()].into_iter().try_for_each(|rpc| -> eyre::Result<()> {
            let second = P2pNode { rpc, ..worker_p2p(&keys, 1)? };
            let workers = [first.clone(), second];
            let prepared = prepare_worker_networks(&workers, &[(), ()], &keys, Epoch::MAX, 2)?;
            assert_eq!(prepared.len(), 2);
            prepared.iter().zip(workers).for_each(|(prepared, configured)| {
                assert_eq!(prepared.p2p, configured);
            });
            Ok(())
        })
    }

    /// Both missing and surplus event streams are rejected instead of silently truncating `zip`.
    #[test]
    fn prepare_worker_networks_rejects_event_stream_count_mismatch() -> eyre::Result<()> {
        let keys = worker_key_config();
        let workers = [worker_p2p(&keys, 0)?];
        [Vec::new(), vec![(), ()]].into_iter().try_for_each(|streams| -> eyre::Result<()> {
            let error = prepare_worker_networks(&workers, &streams, &keys, 0, 1)
                .err()
                .ok_or_else(|| eyre!("expected worker event stream count mismatch"))?;
            assert!(error.to_string().contains("worker event streams"));
            Ok(())
        })
    }

    /// A wrong derived key at any position rejects the complete worker layout.
    #[test]
    fn prepare_worker_networks_rejects_mismatched_network_keys() -> eyre::Result<()> {
        let keys = worker_key_config();
        [0, 1, 2].into_iter().try_for_each(|invalid_id| -> eyre::Result<()> {
            let workers = (0..3)
                .map(|worker_id| {
                    worker_p2p(&keys, worker_id).map(|worker| {
                        if worker_id == invalid_id {
                            P2pNode {
                                network_key: keys.worker_network_public_key((worker_id + 1) % 3),
                                ..worker
                            }
                        } else {
                            worker
                        }
                    })
                })
                .collect::<eyre::Result<Vec<_>>>()?;
            let error = prepare_worker_networks(&workers, &[(); 3], &keys, Epoch::MAX, 3)
                .err()
                .ok_or_else(|| eyre!("expected mismatched worker network key"))?;
            assert!(error
                .to_string()
                .contains(&format!("node_info.p2p_info.workers[{invalid_id}].network_key")));
            assert!(error.to_string().contains(&format!(
                "expected {}, found {}",
                keys.worker_network_public_key(invalid_id),
                keys.worker_network_public_key((invalid_id + 1) % 3)
            )));
            Ok(())
        })
    }

    /// Adjacent and nonadjacent duplicate addresses fail while all worker keys remain valid.
    #[test]
    fn prepare_worker_networks_rejects_duplicate_network_addresses() -> eyre::Result<()> {
        let keys = worker_key_config();
        let first_address = worker_p2p(&keys, 0)?.network_address;
        [1, 2].into_iter().try_for_each(|duplicate_id| -> eyre::Result<()> {
            let workers = (0..3)
                .map(|worker_id| {
                    worker_p2p(&keys, worker_id).map(|worker| {
                        if worker_id == duplicate_id {
                            P2pNode { network_address: first_address.clone(), ..worker }
                        } else {
                            worker
                        }
                    })
                })
                .collect::<eyre::Result<Vec<_>>>()?;
            let error = prepare_worker_networks(&workers, &[(); 3], &keys, Epoch::MAX, 3)
                .err()
                .ok_or_else(|| eyre!("expected duplicate worker network address"))?;
            assert!(error
                .to_string()
                .contains(&format!("node_info.p2p_info.workers[{duplicate_id}].network_address")));
            assert!(error.to_string().contains(&first_address.to_string()));
            Ok(())
        })
    }

    /// Distinct peer identities cannot hide adjacent or nonadjacent duplicate listen addresses.
    #[test]
    fn prepare_worker_networks_rejects_duplicate_listen_addresses() -> eyre::Result<()> {
        let keys = worker_key_config();
        let first_address = worker_p2p(&keys, 0)?.network_address;
        [1, 2].into_iter().try_for_each(|duplicate_id| -> eyre::Result<()> {
            let workers = (0..3)
                .map(|worker_id| {
                    worker_p2p(&keys, worker_id).map(|worker| {
                        let address = if worker_id == duplicate_id {
                            first_address.clone()
                        } else {
                            worker.network_address.clone()
                        };
                        P2pNode {
                            network_address: address
                                .with(Protocol::P2p(worker.network_key.clone().into())),
                            ..worker
                        }
                    })
                })
                .collect::<eyre::Result<Vec<_>>>()?;
            let error = prepare_worker_networks(&workers, &[(); 3], &keys, Epoch::MAX, 3)
                .err()
                .ok_or_else(|| eyre!("expected duplicate worker listen address"))?;
            let configured = workers
                .get(usize::from(duplicate_id))
                .ok_or_else(|| eyre!("expected duplicate worker"))?;
            let message = error.to_string();
            assert!(message
                .contains(&format!("node_info.p2p_info.workers[{duplicate_id}].network_address")));
            assert!(message.contains(&configured.network_address.to_string()));
            assert!(message.contains("listen address"));
            Ok(())
        })
    }

    /// A bad RPC endpoint on a later worker fails preparation of the entire swarm set.
    #[test]
    fn prepare_worker_networks_rejects_later_invalid_rpc() -> eyre::Result<()> {
        let keys = worker_key_config();
        let worker = worker_p2p(&keys, 1)?;
        let workers = [
            worker_p2p(&keys, 0)?,
            P2pNode {
                rpc: Some(RpcInfo { http: "ftp://worker-1.example.com/".parse()?, ws: None }),
                ..worker
            },
        ];
        let error = prepare_worker_networks(&workers, &[(), ()], &keys, Epoch::MAX, 2)
            .err()
            .ok_or_else(|| eyre!("expected invalid RPC endpoint"))?;
        assert!(error.to_string().contains("node_info.p2p_info.workers[1].rpc"));
        Ok(())
    }

    /// Startup still rejects a local shortfall against the raw chain-derived count.
    #[test]
    fn prepare_worker_networks_rejects_chain_count_shortfall() -> eyre::Result<()> {
        let keys = worker_key_config();
        let workers = [worker_p2p(&keys, 0)?];
        let error = prepare_worker_networks(&workers, &[()], &keys, Epoch::MAX, 2)
            .err()
            .ok_or_else(|| eyre!("expected chain worker count shortfall"))?;
        assert!(error.to_string().contains("add an entry to node-info.yaml"), "{error}");
        Ok(())
    }

    /// A shortfall names every missing worker id with the key its entry needs, and no configured
    /// worker (#1400). Past the listed entries the rest are named as one range.
    #[test]
    fn worker_count_shortfall_names_every_missing_worker() -> eyre::Result<()> {
        let keys = worker_key_config();
        let workers = [worker_p2p(&keys, 0)?];
        // `Epoch::MAX` keeps the multi-worker fork active in the adiri lane too
        let error = prepare_worker_networks(&workers, &[()], &keys, Epoch::MAX, 3)
            .err()
            .ok_or_else(|| eyre!("expected chain worker count shortfall"))?
            .to_string();
        let counts = format!("lists 1 workers but epoch {} requires 3", Epoch::MAX);
        assert!(error.contains(&counts), "{error}");
        [1, 2].into_iter().for_each(|worker_id| {
            let entry = format!(
                "worker {worker_id} `network_key: {}`",
                keys.worker_network_public_key(worker_id)
            );
            assert!(error.contains(&entry), "{error} must name {entry}");
        });
        assert!(!error.contains("worker 0 `") && !error.contains("worker 3"), "{error}");

        let many = missing_worker_entries(&keys, 1, 20);
        let last_listed = format!(
            "worker {LISTED_MISSING_WORKERS} `network_key: {}`",
            keys.worker_network_public_key(WorkerId::try_from(LISTED_MISSING_WORKERS)?)
        );
        assert!(many.contains(&last_listed), "{many}");
        assert!(many.contains(", and workers 17 to 19)"), "{many}");
        assert_eq!(many.matches("`network_key: ").count(), LISTED_MISSING_WORKERS, "{many}");
        Ok(())
    }

    /// Operators can provision spare swarms before governance increases the committee count.
    #[test]
    fn prepare_worker_networks_accepts_surplus_workers() -> eyre::Result<()> {
        let keys = worker_key_config();
        let workers = [worker_p2p(&keys, 0)?, worker_p2p(&keys, 1)?];
        let prepared = prepare_worker_networks(&workers, &[(), ()], &keys, Epoch::MAX, 1)?;
        assert_eq!(prepared.len(), 2);
        assert_eq!(prepared.last().map(|worker| worker.worker_id), Some(1));
        Ok(())
    }

    /// Raw zero counts must fail even though the gas accumulator clamps a zero resize to one.
    #[test]
    fn prepare_worker_networks_rejects_zero_worker_counts() -> eyre::Result<()> {
        let keys = worker_key_config();
        let workers = [worker_p2p(&keys, 0)?];
        let chain_error = prepare_worker_networks(&workers, &[()], &keys, 0, 0)
            .err()
            .ok_or_else(|| eyre!("expected zero chain count rejection"))?;
        assert!(chain_error.to_string().contains("chain-derived count for epoch 0 is 0"));
        let config_error = prepare_worker_networks::<()>(&[], &[], &keys, 0, 0)
            .err()
            .ok_or_else(|| eyre!("expected empty worker config rejection"))?;
        assert!(config_error.to_string().contains("at least one worker"));
        Ok(())
    }

    /// Fresh multi-worker genesis uses the chain count even before accumulator catchup can run.
    #[cfg(not(feature = "adiri"))]
    #[test]
    fn prepare_worker_networks_accepts_multi_worker_genesis() -> eyre::Result<()> {
        let keys = worker_key_config();
        let workers = [worker_p2p(&keys, 0)?, worker_p2p(&keys, 1)?];
        let prepared = prepare_worker_networks(&workers, &[(), ()], &keys, 0, 2)?;
        assert_eq!(prepared.len(), 2);
        Ok(())
    }

    /// WorkerId overflow is rejected before per-worker checks, so one cloned entry is enough.
    #[test]
    fn prepare_worker_networks_rejects_worker_id_overflow() -> eyre::Result<()> {
        let keys = worker_key_config();
        let max_workers = usize::from(WorkerId::MAX) + 1;
        let worker = P2pNode { rpc: None, ..worker_p2p(&keys, 0)? };
        let workers = vec![worker; max_workers + 1];
        let streams = vec![(); max_workers + 1];
        let error = prepare_worker_networks(&workers, &streams, &keys, Epoch::MAX, max_workers + 1)
            .err()
            .ok_or_else(|| eyre!("expected WorkerId overflow"))?;
        assert!(error.to_string().contains("WorkerId range"));
        Ok(())
    }

    /// The inclusive WorkerId range reaches its last id without silently truncating the zip.
    /// Each worker is derived twice, making this a costly explicit boundary check.
    #[test]
    #[ignore = "derives 2 x 65,536 worker network keys; run with `cargo nextest run --run-ignored all`"]
    fn prepare_worker_networks_accepts_full_worker_id_range() -> eyre::Result<()> {
        let keys = worker_key_config();
        let max_workers = usize::from(WorkerId::MAX) + 1;
        let workers = (0..=WorkerId::MAX)
            .map(|worker_id| {
                Ok(P2pNode {
                    network_address: format!(
                        "/ip4/127.0.{}.1/udp/{}/quic-v1",
                        worker_id / 256,
                        9000 + worker_id % 256
                    )
                    .parse()?,
                    network_key: keys.worker_network_public_key(worker_id),
                    rpc: None,
                })
            })
            .collect::<eyre::Result<Vec<_>>>()?;
        let streams = vec![(); max_workers];
        let prepared = prepare_worker_networks(&workers, &streams, &keys, Epoch::MAX, max_workers)?;
        assert_eq!(prepared.len(), max_workers);
        assert_eq!(prepared.last().map(|worker| worker.worker_id), Some(WorkerId::MAX));
        Ok(())
    }

    /// A multi-worker local config cannot start any swarms before the fork activates.
    #[cfg(feature = "adiri")]
    #[test]
    fn prepare_worker_networks_rejects_pre_fork_multiple_workers() -> eyre::Result<()> {
        let keys = worker_key_config();
        let workers = [worker_p2p(&keys, 0)?, worker_p2p(&keys, 1)?];
        let single_worker = workers.get(..1).ok_or_else(|| eyre!("expected worker zero"))?;
        [(workers.as_slice(), 2), (workers.as_slice(), 1), (single_worker, 2)]
            .into_iter()
            .try_for_each(|(configured, chain_count)| -> eyre::Result<()> {
                let streams = vec![(); configured.len()];
                let error = prepare_worker_networks(configured, &streams, &keys, 0, chain_count)
                    .err()
                    .ok_or_else(|| eyre!("expected pre-fork multi-worker rejection"))?;
                assert!(error.to_string().contains("multi-workers fork is not active"));
                Ok(())
            })?;
        Ok(())
    }

    /// A tip sealed header at `number` whose nonce encodes `epoch` (upper 32 bits), matching the
    /// payload builder's `nonce = epoch << 32 | round` layout that `deconstruct_nonce` reads back.
    fn tip_at(number: u64, epoch: u32) -> SealedHeader {
        let header =
            ExecHeader { number, nonce: ((epoch as u64) << 32).into(), ..Default::default() };
        SealedHeader::new(header, B256::repeat_byte(0xab))
    }

    #[test]
    fn restore_guard_fires_on_populated_tip_without_producing_header() {
        // reth executed past genesis (block 5, epoch 7) but the tip's producing consensus header is
        // absent from the store — the incomplete-restore signature.
        let err = check_restore_consistency(&tip_at(5, 7), None)
            .expect_err("populated tip with no producing header must be refused");
        let msg = err.to_string();
        assert!(msg.contains("incomplete state restore"), "unexpected error: {msg}");
        assert!(msg.contains("block 5"), "error should name the tip block: {msg}");
        assert!(msg.contains("epoch 7"), "error should name the tip epoch: {msg}");
    }

    #[test]
    fn restore_guard_does_not_fire_at_genesis() {
        // fresh/genesis node: tip is block 0, which has no producing consensus output, so a None
        // header is legitimate and the guard must not fire.
        check_restore_consistency(&tip_at(0, 0), None).expect("genesis tip must not be refused");
    }

    #[test]
    fn restore_guard_does_not_fire_on_consistent_store() {
        // normal populated node: reth is past genesis and the tip's producing header resolves, so
        // the guard must not fire (covers a running node, mid-catch-up, and an epoch-boundary
        // restart — all of which resolve the header per the "execution follows consensus"
        // invariant).
        let header = ConsensusHeader::default();
        check_restore_consistency(&tip_at(5, 7), Some(&header))
            .expect("populated tip with a resolved producing header must not be refused");
    }

    /// Write `committee` as the genesis committee file under `datadir` and open a reth database
    /// there: the on-disk state an `EpochManager` is built from.
    pub(super) fn reth_config_and_db<P>(
        config: &tn_config::Config,
        committee: &tn_types::Committee,
        datadir: &P,
    ) -> eyre::Result<(tn_reth::RethConfig, tn_reth::RethDb)>
    where
        P: tn_config::TelcoinDirs + AsRef<std::path::Path>,
    {
        reth_config_and_db_with_rpc_port(config, committee, datadir, None)
    }

    /// Write `committee` as the genesis committee file and open a reth database under `datadir`.
    /// A fixed `http_port` pins the HTTP port that worker RPC ports derive from; without one,
    /// reth chooses unused RPC ports for testing.
    pub(super) fn reth_config_and_db_with_rpc_port<P>(
        config: &tn_config::Config,
        committee: &tn_types::Committee,
        datadir: &P,
        http_port: Option<u16>,
    ) -> eyre::Result<(tn_reth::RethConfig, tn_reth::RethDb)>
    where
        P: tn_config::TelcoinDirs + AsRef<std::path::Path>,
    {
        use tn_config::{Config, ConfigFmt, ConfigTrait as _};
        use tn_reth::{rpc_server_args::RpcServerArgs, RethCommand, RethConfig, RethEnv};

        tn_reth::init_reth_defaults();
        Config::write_to_path(datadir.committee_path(), committee, ConfigFmt::YAML)?;
        let rpc = RpcServerArgs { http: true, ipcdisable: true, ..Default::default() };
        let node_config = RethConfig::new(
            RethCommand {
                rpc: RpcServerArgs { http_port: http_port.unwrap_or(rpc.http_port), ..rpc },
                txpool: Default::default(),
                db: Default::default(),
                db_gap_fill: None,
            },
            None,
            datadir,
            http_port.is_none(),
            std::sync::Arc::new(config.chain_spec()),
        );
        let reth_db = RethEnv::new_database(&node_config, datadir.as_ref().join("manager-db"))?;
        Ok((node_config, reth_db))
    }
}
