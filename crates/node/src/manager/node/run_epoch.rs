//! Per-epoch orchestration for the node manager.
//!
//! [`EpochManager`] itself lives in the sibling `node` module; this module is the per-epoch
//! orchestrator that drives one epoch's lifecycle from the manager's lifetime-scoped loop.
//!
//! `run_epoch` runs a single epoch start to finish: read the committee and epoch info from chain,
//! open the epoch's pack files, optionally replay consensus output missed before a restart,
//! configure consensus, create the primary and worker consensus components, run until the epoch
//! boundary or shutdown, close the epoch, and clear the epoch-scoped consensus DB tables so the
//! next epoch starts clean. Each epoch's short-running tasks live on their own [`TaskManager`] that
//! is torn down at the boundary; resources owned by the [`EpochManager`] (networks, DBs, channels)
//! persist across epochs.
//!
//! The epoch-start setup and epoch-teardown sequences are split into the child `start` and `close`
//! modules. This module also holds the helpers both of them call back into, `process_output` and
//! `parse_listener_address_for_swarm`, plus the [`RunEpochMode`] /
//! [`ReplayResult`] types that thread control flow through the loop.

use super::worker_preflight::{spawn_worker_count_preflight, WorkerCountPreflight};
use crate::{
    engine::ExecutionNode, manager::EpochManager, metrics::EpochMetrics,
    worker::worker_task_manager_name,
};
use eyre::WrapErr as _;
use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _};
use std::{
    collections::{HashSet, VecDeque},
    future::{ready, Future},
    sync::Arc,
    time::{Duration, Instant},
};
use tn_config::{NetworkConfig, TelcoinDirs};
use tn_executor::subscriber::spawn_subscriber;
use tn_primary::{ConsensusBus, ConsensusBusApp, NodeMode};
use tn_reth::{error::StateReadError, RethEnv};
use tn_storage::{
    certificate_pack::CertificatePack,
    consensus::ConsensusChain,
    epoch_records::EpochRecordDb,
    tables::{KadRecords, NodeBatchesCache, OurNodeBatchesCache, Votes},
};
use tn_types::{
    gas_accumulator::{next_base_fee_for_config, GasAccumulator},
    BlockHash, BlsPublicKey, Committee, ConsensusHeaderDigest, ConsensusOutput,
    Database as TNDatabase, DbTxMut as _, Epoch, EpochDigest, EpochRecord, SealedHeader,
    ShutdownNotifier, TaskJoinError, TaskManager, TnReceiver,
};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

/// Name of the per-epoch [`TaskManager`], created fresh and torn down each epoch.
const EPOCH_TASK_MANAGER: &str = "Epoch Task Manager";
/// How long the epoch's tasks may take to exit on their own once the epoch's shutdown is signalled,
/// before the rest are aborted. Matches the epoch task manager's join wait: epoch handoff must not
/// wait long.
const EPOCH_TASK_EXIT_GRACE: Duration = Duration::from_millis(200);
/// How long aborting and joining the epoch's tasks may take once the exit grace is over
/// ([`TaskManager::abort_and_join_tasks`]). A task still running after it is logged and left to end
/// at its next yield, so a task that outlives its abort, or a long-lived handle that keeps
/// spawning through the epoch's spawner, cannot stop the node at an epoch change.
const EPOCH_TASK_ABORT_BUDGET: Duration = Duration::from_millis(500);

/// Why `run_epoch` is being entered, and on exit what kind of transition just happened.
///
/// The manager's loop (`run_epochs` in the `node` module) passes one in to start an epoch and gets
/// one back describing the boundary that was crossed, then feeds that returned mode into the next
/// iteration. It determines whether to replay missed consensus on entry
/// ([`RunEpochMode::replay_consensus`]). Network bring-up has already completed before the loop.
#[derive(Debug, Copy, Clone)]
pub(crate) enum RunEpochMode {
    /// First epoch after process start. Triggers a consensus replay,
    /// since output validated before the previous shutdown may still need to reach the engine.
    Initial,
    /// The epoch was re-entered for the same committee because the node's role changed mid-epoch
    /// (e.g. a CVV that fell too far behind and must resync, or one that has caught back up)
    /// rather than because the boundary was crossed. No replay: live consensus state is still
    /// trusted.
    ModeChange,
    /// A fresh epoch on an already-running node, entered after the previous epoch closed cleanly
    /// at its boundary. Replays consensus as a safety net against a restart racing the
    /// boundary.
    NewEpoch,
}

impl RunEpochMode {
    /// Whether to re-forward consensus output persisted but possibly unexecuted before a restart.
    ///
    /// Skipped only for [`RunEpochMode::ModeChange`], where the node never went down and live state
    /// is authoritative; the startup ([`RunEpochMode::Initial`]) and boundary-crossing
    /// ([`RunEpochMode::NewEpoch`]) paths both replay because either could follow a crash.
    fn replay_consensus(&self) -> bool {
        match self {
            RunEpochMode::ModeChange => false,
            RunEpochMode::Initial | RunEpochMode::NewEpoch => true,
        }
    }
}

impl<P, DB> EpochManager<P, DB>
where
    P: TelcoinDirs + Clone + 'static,
    DB: TNDatabase,
{
    /// Drive one epoch from setup through teardown.
    ///
    /// Ordered phases:
    /// 1. Build an epoch-scoped [`ConsensusBus`] over the application channels and read the
    ///    committee plus epoch timing from chain (the epoch's primary does not exist yet). Derive
    ///    `self.epoch_boundary`, seed the [`GasAccumulator`]'s worker count and per-worker base
    ///    fees from the previous epoch's closing block (`read_base_fees_for_entered_epoch`; epoch 0
    ///    sizes from genesis state and keeps the MIN defaults), and backfill a dummy epoch-0
    ///    [`EpochRecord`] if missing so later lookups can treat epoch 0 like any other.
    /// 2. Create the per-epoch [`TaskManager`] and open the epoch pack files via `open_epoch_pack`.
    /// 3. If the mode calls for replay, re-forward any missed consensus output. If that replay
    ///    crosses the epoch boundary, close the epoch immediately, write its [`EpochRecord`], clear
    ///    the consensus DB, and return early as [`RunEpochMode::NewEpoch`] — consensus is never
    ///    configured this iteration. Otherwise, block until the engine has executed the last
    ///    replayed output before going live.
    /// 4. Subscribe to consensus output, configure consensus, and create the primary/worker
    ///    components. The previous and next committees' keys are resolved first in ONE batched read
    ///    pinned to the epoch-start header and threaded into both steps as parameters.
    /// 5. Start the primary (if this node is an active CVV), the subscriber, the worker batch
    ///    builder, and the engine batch builder; reattach any orphaned batches.
    /// 6. `tokio::select!` over the exits: node shutdown, a store failure, the epoch boundary
    ///    (`wait_for_epoch_boundary`), the epoch task manager ending early (a CVV resync or a task
    ///    error), and a later epoch's certified record showing this active validator's epoch
    ///    already closed on the network (`certified_record_closed_epoch`; the next start of the
    ///    epoch then catches up). Of these, only the boundary arm closes the epoch and writes its
    ///    [`EpochRecord`]; the replay-and-close (step 3) and leftover-drain (step 7) recovery paths
    ///    write the record on their own closes.
    /// 7. Notify consensus shutdown, abort and drain the epoch task manager, then resolve the
    ///    outcome. On a non-boundary exit, drain leftover output to the engine: if that drain hits
    ///    the boundary, close the epoch and write its [`EpochRecord`] here too. Clear epoch-scoped
    ///    DB tables when a boundary was crossed.
    ///
    /// The returned [`RunEpochMode`] tells the caller (`run_epochs` in the `node` module) which
    /// transition occurred: [`RunEpochMode::NewEpoch`] when the boundary was crossed (advance the
    /// epoch), or [`RunEpochMode::ModeChange`] when the loop exited without crossing it (re-run the
    /// same epoch, typically a role/resync change).
    pub(super) async fn run_epoch(
        &mut self,
        engine: &ExecutionNode,
        network_config: &NetworkConfig,
        to_engine: &mpsc::Sender<ConsensusOutput>,
        epoch_mode: RunEpochMode,
        gas_accumulator: GasAccumulator,
    ) -> eyre::Result<RunEpochMode> {
        // entering the epoch after a live close: the closing output's commit time, for the entry
        // lag recorded once this epoch's consensus has started
        let closing_committed_at = self.closing_committed_at.take();
        info!(target: "epoch-manager", "Starting epoch");
        // counts epoch transitions AND mid-epoch restarts (recovery/flapping signal)
        self.metrics.record_epoch_run(&epoch_mode);

        // Create a new bus wrapping the application channels and adding the epoch specific
        // channels.
        let consensus_bus = ConsensusBus::new_with_app(self.consensus_bus.clone());
        self.last_consensus_header = None;
        // We have not created this epoch's primary yet (no committee) so get it from chain
        // ourselves... Note, any consensus output to replay should be in the same epoch...
        let (committee, epoch_info, epoch_start, epoch_start_header) =
            self.get_committee_with_epoch_start_info(engine).await?;
        self.epoch_boundary = epoch_start + epoch_info.epochDuration as u64;
        debug!(target: "epoch-manager", new_epoch_boundary=self.epoch_boundary, "resetting epoch boundary");
        self.metrics.current.set(committee.epoch() as f64);
        self.metrics.boundary_timestamp_seconds.set(self.epoch_boundary as f64);

        let reth_env = engine.get_reth_env().await;

        // ENTRY-READ INVARIANT: the previous epoch's closing block rules the entire epoch.
        // Every epoch-scoped entry read - committee membership, `epoch_info`, and the fee read
        // below - derives from the ONE pinned header returned by the atomic
        // `epoch_state_at_epoch_start` read above (via `get_committee_with_epoch_start_info`):
        // the previous epoch's closing block, `getEpochInfo(entered).blockHeight - 1` (genesis
        // for epoch 0). `concludeEpoch` writes an epoch's `blockHeight` exactly once at the
        // boundary, so the pin itself is re-derivable at ANY tip: a fresh boundary crossing, a
        // crash-restart replay, and a ModeChange re-entry all resolve the same header. The
        // consequence: a re-entry AFTER a mid-epoch governance `burn` (which swap-and-pops the
        // CURRENT epoch's stored committee arrays immediately) re-reads the IDENTICAL
        // epoch-start membership - RewardsCounter rows, quorum thresholds, leader schedule -
        // instead of the post-burn tip set, so entry timing can no longer change the node's
        // view of the epoch. The neighbor-committee hoist below (previous and next, batched in
        // one pinned EVM at the same header) is an entry read too and inherits the same
        // stability.
        //
        // The fees are pinned the same way, and more strongly than a re-derivation could be:
        // the closing block's own system call (`record_next_epoch_base_fees` in tn-reth) writes
        // every eip1559 worker's next-epoch fee into `WorkerConfigs` storage exactly once, as
        // part of the block this entry reads. A value already written into that block's state
        // cannot drift the way a recomputation over the epoch's header contents can, so the
        // entry reads the fee instead of re-deriving it.
        //
        // That value-stability is also the safety argument under concurrent execution -
        // `send_leftover_consensus_output_to_engine` forwards leftover output without waiting,
        // so the engine may still be executing (calling `inc_block`) while this entry runs:
        // `apply`'s resize no-ops and its fee writes rewrite the same values. Keeping the count
        // above every in-flight worker id is a CALLER obligation -
        // `GasAccumulator::set_num_workers` truncates unconditionally, and its own doc
        // states that bound canonically, so keep the two in sync. Value-stability is how
        // this entry meets it, NOT quiescence and NOT any refusal inside `set_num_workers`:
        // the pinned re-read yields the identical count so the resize no-ops, and a shrink
        // below an in-flight worker id would trip `inc_block`'s production panic rather
        // than pass silently. See the `mode_change_reentry_is_idempotent` IT.
        //
        // Seed the accumulator's worker count and per-worker base fees for the entered epoch
        // from the pinned header (the previous epoch's closing block). This is the single seam
        // every entry shape converges on: a live producer that just crossed the boundary
        // (reading back the value `adjust_base_fees` recomputed at close), every
        // close_epoch(None) recovery shape (replay-and-close, crash-after-close,
        // leftover-drain), and a mid-epoch sync or restart all read the same values from the
        // same pinned state. Runs before replay drives `inc_block`, so replay operates on a
        // correctly sized accumulator.
        let entered = committee.epoch();
        if entered == 0 {
            // Epoch 0 has no prior epoch, so there is no closing block to read: fees stay at the
            // MIN defaults (epoch-0 blocks carry MIN by construction, and configured worker
            // fees only activate entering epoch 1 - the first epoch a closing block has priced).
            // Size the accumulator from the genesis `WorkerConfigs` state.
            super::sync_num_workers_from_chain(&reth_env, &gas_accumulator, epoch_info.blockHeight)
                .await?;
        } else {
            // Read failure is a hard error: fees are exact-match consensus values, so producing
            // with an unverifiable fee is a safety failure while halting is only a single-node
            // liveness failure. One state read at the pinned block - O(1) in the epoch's length,
            // so even a mid-epoch (ModeChange) re-entry costs nothing.
            super::read_base_fees_for_entered_epoch(&reth_env, entered, &epoch_start_header)
                .await?
                .apply(&gas_accumulator);
        }
        // Deactivate removed workers before recovery, replay, and peer discovery can await.
        // The submission guard already rejects these ids as soon as the resize above runs.
        engine.deactivate_workers_above(gas_accumulator.num_workers()).await;
        // The task manager that resets every epoch and manages
        // short-running tasks for the lifetime of the epoch.
        let mut epoch_task_manager = TaskManager::new(EPOCH_TASK_MANAGER);
        // Do not wait long for tasks to exit, just drop them and move on to next epoch.
        epoch_task_manager.set_join_wait(200);

        // If a restart was killed at epoch N-1's boundary - the engine executed the closing block
        // (advancing the on-chain epoch to N) but write_epoch_record(N-1) never persisted the
        // record
        // - re-derive record N-1 locally from the executed closing block before opening the pack.
        // Re-derives nothing unless the previous epoch's record is actually missing. With the
        // record present it checks the record against the closing block (`epoch_start_header`)
        // and clears the epoch tables only when they still hold rows of an older epoch (killed
        // between the record write and the tables clear).
        self.recover_previous_epoch_record(committee.epoch(), &epoch_start_header, engine).await?;

        let prior_epoch_record = self.open_epoch_pack(committee.clone()).await?;
        if epoch_mode.replay_consensus() {
            // If we are starting up then make sure that any consensus we previously validated goes
            // to the engine and is executed.  Otherwise we could miss consensus execution.
            gas_accumulator.rewards_counter().set_committee(committee.clone());
            let mut replay = self.replay_missed_consensus(committee.clone(), to_engine).await?;
            if let Some(target_hash) = replay.take_epoch_close_hash() {
                // If things go down at exactly the wrong time we might have to replay the epoch end
                // so account for that.
                self.close_epoch(None, &reth_env, &gas_accumulator, target_hash).await?;
                // write the record before clearing tables: a restart that finds the record
                // missing rebuilds it and then clears the tables (`recover_previous_epoch_record`),
                // which is safe only because every close writes the record first
                self.write_epoch_record(committee.epoch(), engine).await?;
                self.clear_consensus_db_for_next_epoch(committee.epoch())?;
                return Ok(RunEpochMode::NewEpoch);
            }
            // Only wait for consensus that was actually forwarded to the engine.
            // Waiting on DB-latest consensus could hang if it was saved but never sent.
            if let Some(last_hash) = replay.take_last_replayed_hash() {
                info!(target: "epoch-manager", "Waiting for execution of replayed consensus {last_hash}");
                self.consensus_bus.wait_for_consensus_execution(last_hash).await?;
                info!(target: "epoch-manager", "Confirmed execution of replayed consensus {last_hash}");
            }
        }

        let node_ended = self.node_shutdown.subscribe();

        // subscribe to output early to prevent missed messages
        let mut consensus_output = self.consensus_bus.subscribe_consensus_output();

        // Neighbor committees from on-chain state - canonical source of truth - resolve through
        // ONE pinned EVM at the held epoch-start header. The previous epoch's committee array
        // is frozen once this epoch starts (a mid-epoch burn mutates the current and future
        // epochs' arrays, never a past epoch's), and the registry at the pin already serves the
        // next epoch's committee, so a post-burn re-entry derives the same sets (see the
        // ENTRY-READ INVARIANT above).
        //
        // READ-FAILURE POLICY: this is a consensus input, so the failure is classified by
        // committee determinism (`StateReadError`) and BOTH classes halt - there is no fail-open
        // arm here, despite what `StateReadError::ChainGlobal`'s variant doc says about
        // keep-current staying committee-consistent. There is nothing to keep: the node is
        // ENTERING the epoch, so it holds no prior neighbor sets, and entering with an
        // unverifiable neighbor committee mis-scopes peer banning and next-committee
        // pre-resolution for the whole epoch. Halting is a single-node liveness failure.
        //
        // A Provider fault is node-local (peers reading the same block may succeed), so retry
        // briefly before halting; ChainGlobal returns from the first attempt. `epoch_start_header`
        // is threaded through the retry as the pin, so every attempt provably reads the same
        // block. The `try_into` arity checks are `eyre`, not `StateReadError`, so they stay
        // OUTSIDE the retried closure.
        let epochs: Vec<_> =
            if entered == 0 { vec![entered + 1] } else { vec![entered - 1, entered + 1] };
        let sets = retry_provider_faults(
            "neighbor committees at the epoch-start pin",
            &epoch_start_header,
            |pin| engine.validators_for_epochs_at_header(&epochs, pin),
        )
        .await
        .map_err(|e| {
            eyre::eyre!(
                "failed neighbor-committee read at the epoch-start pin - halting rather than \
                 entering epoch {entered} with an unverifiable neighbor committee: {e}"
            )
        })?;
        let (previous_committee_keys, next_committee_keys): (HashSet<BlsPublicKey>, Vec<_>) =
            if entered == 0 {
                // epoch 0 has no previous committee
                let [next] = sets.try_into().map_err(|_| {
                    eyre::eyre!("neighbor-committee batch arity mismatch for epoch 0")
                })?;
                (HashSet::new(), next)
            } else {
                let [previous, next] = sets.try_into().map_err(|_| {
                    eyre::eyre!("neighbor-committee batch arity mismatch for epoch {entered}")
                })?;
                (previous.into_iter().collect(), next)
            };

        let consensus_config = self
            .configure_consensus(
                network_config,
                committee,
                next_committee_keys,
                prior_epoch_record,
                epoch_start,
            )
            .await?;

        // Epoch-entry agreement check (issue #556): the committee's worker count sizes the
        // per-worker `LocalNetwork` seam, while the accumulator was sized from the on-chain
        // `WorkerConfigs` state read above. Both derive from the same source, so a mismatch
        // means the views disagree; refuse to start the epoch rather than run with aliased
        // worker lanes or feed the accumulator ids it would panic on.
        eyre::ensure!(
            consensus_config.committee().number_of_workers() == gas_accumulator.num_workers(),
            "epoch entry: committee carries {} workers but the gas accumulator holds {} slots - \
             the chain-derived worker count and the committee disagree; refusing to start the \
             epoch",
            consensus_config.committee().number_of_workers(),
            gas_accumulator.num_workers(),
        );

        // create primary and worker nodes
        let (primary, worker_nodes) = self
            .create_consensus(
                engine,
                &epoch_task_manager,
                gas_accumulator.clone(),
                consensus_bus.clone(),
                consensus_config.clone(),
                &epoch_start_header,
                previous_committee_keys,
            )
            .await?;
        // consensus config for shutdown subscribers
        let consensus_shutdown = primary.shutdown_signal().await;

        // This needs to be created early so required machinery for other tasks exists when needed.
        let mut workers = futures::stream::iter(&worker_nodes)
            .then(|worker_node| worker_node.new_worker())
            .try_collect::<Vec<_>>()
            .await?;
        let current_epoch = primary.current_committee().await.epoch();
        let (current_consensus_epoch, _, _) = self.consensus_bus.published_consensus_num_hash();
        if current_epoch < current_consensus_epoch {
            // If we are starting an epoch behind consensus then make sure we have requested this
            // pack file. The request will not do anything if we have the pack or it's
            // inprocess already. This should not be needed but should be harmless and
            // adds a small safety net.
            self.consensus_bus
                .request_epoch_pack_file_by_epoch(current_epoch, &self.consensus_chain)
                .await;
        }

        gas_accumulator.rewards_counter().set_committee(primary.current_committee().await);
        // `create_consensus` publishes this epoch's mode, so read it once here: the proposer and
        // the batch builders below must decide from the same value. `Consensus::spawn` (inside
        // `primary.start`) may still demote the node after this read (a restored dag with a gap
        // above the committed round): the proposer and batch builders then start as active while
        // the subscriber starts the inactive path, every task exits on the latched shutdown and
        // the epoch re-runs as a mode change. No node-level test covers that path yet; the e2e
        // slow-execution test (bench F1-3) is meant to cover it.
        let node_mode = self.consensus_bus.current_node_mode();
        let proposer_started = starts_proposer(node_mode);
        // Shared with the consensus task, which saves into it; `finish_epoch` seals it once that
        // task has ended, or `finish_stopped_epoch` when a node stop drops this epoch first.
        self.certificate_pack = proposer_started.then(|| {
            Arc::new(CertificatePack::open(self.tn_datadir.epochs_db_path(), current_epoch))
        });
        if proposer_started {
            // start primary
            primary
                .start(
                    &epoch_task_manager,
                    self.consensus_chain.clone(),
                    self.certificate_pack.clone(),
                )
                .await?;
        }
        // Spawn the subscriber.
        // This is mode sensitive and will start the correct tasks for current mode.
        spawn_subscriber(
            consensus_config.clone(),
            consensus_config.shutdown().subscribe(),
            consensus_bus.clone(),
            &epoch_task_manager,
            primary.network_handle().await,
            self.consensus_chain.clone(),
            self.epoch_boundary,
        );
        if let Some(committed_at) = closing_committed_at {
            let lag = committed_at.elapsed();
            self.metrics.entry_lag_seconds.set(lag.as_secs_f64());
            info!(
                target: "epoch-manager",
                entry_lag_ms = lag.as_millis(),
                ?node_mode,
                "epoch consensus started after the close"
            );
        }

        // Snapshot the previous cache before any new builder can write this epoch's batches.
        // Recovery removes only completed snapshot entries, retaining unfinished work on shutdown.
        // The epoch's network loops are running and spawning a task per message: keep taking
        // them in while the recovery awaits, so the spawn queue does not overflow (#1806).
        epoch_task_manager
            .take_in_tasks_while(self.orphan_batches(
                engine.clone(),
                workers.clone(),
                current_epoch,
            ))
            .await?;

        let batch_builder_task_spawner = epoch_task_manager.get_spawner();
        for worker in &mut workers {
            epoch_task_manager.update_tasks();
            let worker_id = worker.id();
            let base_fee = gas_accumulator.base_fee(worker_id).base_fee();
            if produces_batches(worker.seals_via_quorum(), proposer_started) {
                worker
                    .spawn_batch_builder(&worker_task_manager_name(worker_id), &epoch_task_manager);
                engine
                    .start_batch_builder(
                        worker_id,
                        worker.batches_tx(),
                        &batch_builder_task_spawner,
                        base_fee,
                        current_epoch,
                    )
                    .await?;
            } else {
                let pending =
                    engine.get_worker_transaction_pool(&worker_id).await?.pool_size().pending;
                // the batch builder owns these gauges and is not running, so set them once here
                // rather than leave the previous builder's last readings in place
                tn_batch_builder::record_pending_pool_transactions(worker_id, pending);
                tn_batch_builder::record_base_fee(worker_id, base_fee);
                info!(
                    target: "epoch-manager",
                    worker_id,
                    pending,
                    ?node_mode,
                    "batch builder not started: node is in committee but not an active CVV; \
                     accepted transactions stay pooled until a later epoch entry starts a \
                     builder: rejoin as CvvActive, or the next epoch as a non-member that forwards"
                );
            }
        }

        // Warn ahead of the boundary when governance has raised the worker count past this
        // node's config (#1400). It only logs and sets a gauge, and it ends with the epoch.
        spawn_worker_count_preflight(
            &epoch_task_manager.get_spawner(),
            reth_env.clone(),
            WorkerCountPreflight::new(
                self.builder.tn_config.node_info.p2p_info.num_workers(),
                self.key_config.clone(),
                self.metrics.worker_count_shortfall.clone(),
            ),
            current_epoch,
        );

        // update tasks
        epoch_task_manager.update_tasks();

        info!(target: "epoch-manager", tasks=?epoch_task_manager, "EPOCH TASKS\n");

        // await the epoch boundary or the epoch task manager exiting
        // this can also happen due to committee nodes re-syncing and errors
        let consensus_shutdown_clone = consensus_shutdown.clone();

        // e2e fault injection, always false without `tn-types/test-utils`: fail the peer-record
        // store, which no epoch task writes every round, so only the `store_failed` arm below stops
        // the node before the boundary
        if tn_types::test_hooks::fail_store_at_epoch::<KadRecords, _>(
            &self.consensus_db,
            current_epoch,
        ) {
            warn!(
                target: "epoch-manager",
                epoch = current_epoch,
                "test hook: failed the peer-record store",
            );
        }

        // Resolves once a consensus DB store latches a failure. Made before the select, which
        // borrows `self` mutably for the boundary arm.
        let store_failed = store_failure(&self.consensus_db);
        // Resolves once a certified record shows this epoch already closed on the network while
        // this node runs it as an active validator. Made before the select for the same reason.
        let closed_by_record = certified_record_closed_epoch(
            self.consensus_bus.clone(),
            self.consensus_chain.clone(),
            current_epoch,
        );

        let mut epoch_boundary_reached = false;
        tokio::select! {
            _ = node_ended => {
                info!(target: "epoch-manager", "node exiting, epoch ending");
            },
            // a store that can no longer make writes durable stops the node now, not at the
            // epoch's end (`ensure_stores_durable`)
            err = store_failed => return Err(err),
            // wait for epoch boundary to transition
            res = self.wait_for_epoch_boundary(to_engine, &mut consensus_output) => {
                let target_hash = res.inspect_err(|e| {
                    error!(target: "epoch-manager", ?e, "failed to reach epoch boundary");
                })?;
                // The closing epoch's network loops keep spawning a task per message until the
                // abort below, and under load the close waits seconds for the closing output's
                // execution. Keep tracking those tasks meanwhile, so the abort reaches them: past
                // the spawn queue's 1,000 slots an untracked task outlives the epoch.
                epoch_task_manager
                    .track_tasks_while(async {
                        self.close_epoch(
                            Some(consensus_shutdown.clone()),
                            &reth_env,
                            &gas_accumulator,
                            target_hash,
                        )
                        .await?;

                        // Deactivate removed workers before writing records or exporting execution
                        // state. Admission is already closed by the accumulator resize inside
                        // close_epoch.
                        engine.deactivate_workers_above(gas_accumulator.num_workers()).await;

                        // e2e fault injection, always false without `tn-types/test-utils`: the
                        // closing block is executed and canonical, the record and the tables clear
                        // are not done
                        if tn_types::test_hooks::exit_before_epoch_record(current_epoch) {
                            warn!(
                                target: "epoch-manager",
                                epoch = current_epoch,
                                "test hook: exiting before the epoch record is written",
                            );
                            // stop where a SIGTERM inside this window stops: `run` sees the
                            // shutdown and drops this future while it is parked, then runs the
                            // graceful exit path
                            self.node_shutdown.notify();
                            std::future::pending::<()>().await;
                        }

                        // Write the epoch record to DB and save in manager for next epoch.
                        self.write_epoch_record(current_epoch, engine).await?;

                        // e2e fault injection, always false without `tn-types/test-utils`: the
                        // record is durable, the state export and the epoch tables clear that
                        // follow it are not done
                        if tn_types::test_hooks::exit_after_epoch_record(current_epoch) {
                            warn!(
                                target: "epoch-manager",
                                epoch = current_epoch,
                                "test hook: exiting after the epoch record is written",
                            );
                            // same stop as the before-record hook: `run` sees the shutdown and
                            // drops this future while it is parked
                            self.node_shutdown.notify();
                            std::future::pending::<()>().await;
                        }

                        // Export the epoch's final execution state (no-op unless
                        // --enable-state-export).
                        self.export_epoch_state(&primary, &reth_env).await
                    })
                    .await?;

                info!(target: "epoch-manager", "epoch boundary success - clearing consensus db tables for next epoch");
                epoch_boundary_reached = true;
            },

            // Leave an epoch the network already closed: no committee member votes in it any
            // more, so neither its boundary nor a peer's certificate would end it. The mode is
            // left alone: the next start of this epoch decides it from the record (catch-up).
            record = closed_by_record => {
                warn!(
                    target: "epoch-manager",
                    running_epoch = current_epoch,
                    record_epoch = record.epoch,
                    "a certified epoch record shows the running epoch already closed on the \
                     network; leaving it to catch up",
                );
            },

            // return any errors
            res = epoch_task_manager.until_task_ends(consensus_shutdown_clone) => {
                epoch_tasks_ended(res, &self.node_shutdown)?;
            },
        }

        // If the select exitted because of a join() then do not join() again- we are already
        // shutting down.
        consensus_shutdown.notify();
        // Give the epoch's tasks a short window to exit on their own first, so their graceful
        // exits run (the subscriber saves the outputs it already holds; `finish_epoch` seals the
        // certificate pack once they are gone). Then abort whatever is still running, including
        // tasks spawned during this wait.
        epoch_task_manager.wait_for_exit(EPOCH_TASK_EXIT_GRACE).await;
        // Abort the rest, and in a further pass what a task spawns while the abort lands. The
        // manager logs a task still running when the budget is spent, and the epoch goes on to
        // finish: stopping the node for it would turn one slow task into a validator restart.
        if !epoch_task_manager.abort_and_join_tasks(EPOCH_TASK_ABORT_BUDGET).await {
            warn!(
                target: "epoch-manager",
                epoch = current_epoch,
                "the epoch's tasks did not all end within the abort budget; finishing the epoch",
            );
        }
        let certificate_pack = self.certificate_pack.take();
        self.finish_epoch(
            engine,
            &reth_env,
            &gas_accumulator,
            to_engine,
            &mut consensus_output,
            certificate_pack,
            current_epoch,
            epoch_boundary_reached,
        )
        .await
    }

    /// Make the running epoch's writes durable once the epoch loop has ended with the node, as
    /// [`Self::finish_epoch`] does at an epoch's end, and return a failure.
    ///
    /// A node shutdown ends the epoch loop by dropping it wherever it waits (`EpochManager::run`),
    /// so the running epoch never reaches `finish_epoch` and its certificate pack is still in
    /// `certificate_pack`. Dropping the epoch's task manager has told the epoch's tasks to end.
    /// Once the consensus task has released the pack (waiting up to [`EPOCH_TASK_EXIT_GRACE`]),
    /// it is sealed as `finish_epoch` seals it ([`seal_certificate_pack`]), so a failed save or
    /// final flush stops the node with an error instead of only being logged by the pack's drop.
    /// Then the consensus pack is persisted and, on a clean stop, the stores are checked
    /// (`ensure_stores_durable`), the barriers `finish_epoch` runs too.
    ///
    /// The loop's other ends come here as well: an epoch that ended through `finish_epoch` left no
    /// pack, and an epoch that failed before it left its pack to be sealed here. When the loop
    /// itself failed (`loop_failed`), its error is the node's exit error, and this returns `Ok`:
    /// the failure that ended the loop is often the one a barrier here would meet again (a
    /// certificate pack whose save failed returns that latched error from its seal too; a store
    /// that failed mid-epoch is reported by `run_epoch`'s store-failure arm). So the pack is still
    /// sealed and the consensus pack still persisted, each failure logged, and the store check is
    /// skipped.
    pub(super) async fn finish_stopped_epoch(&mut self, loop_failed: bool) -> eyre::Result<()> {
        let sealed = match self.certificate_pack.take() {
            Some(pack) => {
                // a pack still shared after the wait is flushed, and its last handle seals it on
                // drop
                let _ = tokio::time::timeout(EPOCH_TASK_EXIT_GRACE, async {
                    while Arc::strong_count(&pack) > 1 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await;
                seal_certificate_pack(pack).await
            }
            None => Ok(()),
        };
        if loop_failed {
            if let Err(e) = sealed {
                error!(target: "epoch-manager", "the failed epoch's certificate pack did not seal: {e:#}");
            }
            if let Err(e) = self.consensus_chain.persist_current().await {
                error!(target: "epoch-manager", "the failed epoch's consensus pack did not persist: {e}");
            }
            return Ok(());
        }
        sealed?;
        self.consensus_chain
            .persist_current()
            .await
            .wrap_err("the consensus pack can no longer make writes durable; stopping the node")?;
        ensure_stores_durable(&self.consensus_db).await
    }

    /// Finish an epoch whose tasks have ended and been joined, and return how it ended.
    ///
    /// 1. The epoch's packs must have made their writes durable: the certificate pack is sealed
    ///    (`seal_certificate_pack`; the consensus task that saved into it is gone) and the
    ///    consensus pack persisted. A failed save or sync latches in either, so this catches a
    ///    failure that only a task masked by the epoch's shutdown saw. It runs before the leftover
    ///    drain: a save advances `latest_consensus_number` before its persist, and the drain
    ///    forwards every output up to that number, read back from the pack (reads ignore a failed
    ///    sync), so without it an output whose persist failed could be executed. Then that number
    ///    is raised to the pack's tip (`raise_latest_to_pack`): a save the abort cut off after it
    ///    handed its append to the blocking pool can still land in the pack, before or after this
    ///    persist, and the raise persists the pack again before the number names that output. An
    ///    append that lands only after the raise reads the tip stays past the number, and the
    ///    leftover drain does not forward it.
    /// 2. On an exit without the boundary, drain leftover output to the engine; if the drain
    ///    reaches the boundary, close the epoch and write its [`EpochRecord`] here too. A gap in
    ///    the drained numbers is returned and stops the node before the engine gets past it.
    /// 3. Clear the epoch-scoped DB tables when a boundary was crossed.
    /// 4. Check the consensus DB's stores still make writes durable (`ensure_stores_durable`).
    ///
    /// Each failure (this node's own storage failing, or a gap in the drain) is returned and stops
    /// the node.
    #[allow(clippy::too_many_arguments)]
    async fn finish_epoch(
        &mut self,
        engine: &ExecutionNode,
        reth_env: &RethEnv,
        gas_accumulator: &GasAccumulator,
        to_engine: &mpsc::Sender<ConsensusOutput>,
        consensus_output: &mut impl TnReceiver<ConsensusOutput>,
        certificate_pack: Option<Arc<CertificatePack>>,
        epoch: Epoch,
        epoch_boundary_reached: bool,
    ) -> eyre::Result<RunEpochMode> {
        if let Some(pack) = certificate_pack {
            seal_certificate_pack(pack).await?;
        }
        self.consensus_chain
            .persist_current()
            .await
            .wrap_err("the consensus pack can no longer make writes durable; stopping the node")?;
        // a save the abort cut off can still have appended its output, leaving the latest number
        // one behind the pack, and the leftover drain forwards only up to that number
        self.consensus_chain.raise_latest_to_pack().await.wrap_err(
            "the consensus pack's tip could not be read or made durable; stopping the node",
        )?;

        // the epoch tables are cleared when a boundary was crossed, here or by the boundary arm
        let mut clear_tables_for_next_epoch = epoch_boundary_reached;
        let res = if epoch_boundary_reached {
            // The epoch is over now and consensus should be shutdown.
            // Do a sanity clear of the consensus_output channel.
            // Note we probably do not need this anymore but not harmful.
            while let Ok(_output) = consensus_output.try_recv() {}
            RunEpochMode::NewEpoch
        } else if let Some(target_hash) =
            self.send_leftover_consensus_output_to_engine(consensus_output, to_engine).await?
        {
            // If things go down at exactly the wrong time we might have reached the epoch end
            // so account for that.
            self.close_epoch(None, reth_env, gas_accumulator, target_hash).await?;
            // this arm closed the epoch, so it writes the record too — otherwise the epoch has
            // no durable record and the next live close fails as out-of-order
            self.write_epoch_record(epoch, engine).await?;
            clear_tables_for_next_epoch = true;
            RunEpochMode::NewEpoch
        } else {
            RunEpochMode::ModeChange
        };

        // clear tables
        if clear_tables_for_next_epoch {
            self.clear_consensus_db_for_next_epoch(epoch)?;
        }
        // An epoch task that saw a store refuse a write (a failed durability barrier) ends the
        // epoch the way a mode change does. Running another epoch on a store the node can no
        // longer write to would only defer the failure, so the node stops here instead.
        ensure_stores_durable(&self.consensus_db).await?;

        Ok(res)
    }

    /// Open (or reuse, if already open) the epoch pack files for the current epoch.
    ///
    /// Seeds the consensus chain for the new epoch from the previous epoch's [`EpochRecord`] and
    /// returns that record's digest ([`EpochDigest::default`] for epoch 0, which has no prior
    /// record) so the caller can seed the per-epoch
    /// [`ConsensusConfig`](tn_config::ConsensusConfig) with the anchor for the epoch-close
    /// committee-shuffle seed message.
    ///
    /// The previous epoch's record is always present here in a valid node state: every node seals
    /// and durably persists each epoch's record at that epoch's close before advancing
    /// (`write_epoch_record`), an imported node receives a contiguous, certificate-verified record
    /// chain from genesis, and state sync never runs execution past the current epoch
    /// (`handle_sync_output`), so every boundary is crossed through `write_epoch_record`. A missing
    /// record therefore means a corrupted or incomplete datadir and is a hard error, not a
    /// peer-fetch. The record is computed deterministically from the pinned closing block, so it
    /// needs no certificate to be trusted as the seed anchor.
    async fn open_epoch_pack(&mut self, committee: Committee) -> eyre::Result<EpochDigest> {
        let current_epoch = committee.epoch();
        let previous_epoch = current_epoch.saturating_sub(1);

        // Nudge the epoch-record collector to backfill missing epoch *certificates* only.
        // Self-closed records are stored uncertified; their certs arrive later from epoch-vote
        // gossip or peer recovery. This is purely cert availability - it does not gate record
        // presence below. Never decrease it: the gossip handler may already have requested a
        // higher epoch (e.g. 3 while we are opening epoch 3 with previous_epoch=2).
        let requested = *self.consensus_bus.requested_missing_epoch().borrow();
        self.consensus_bus.requested_missing_epoch().send_replace(requested.max(previous_epoch));

        let committee_keys: Vec<BlsPublicKey> = committee.bls_keys().iter().copied().collect();
        let (previous_epoch_rec, prior_epoch_record) = resolve_prior_epoch_record(
            self.consensus_chain.epochs(),
            current_epoch,
            &committee_keys,
        )
        .await?;
        self.consensus_chain.new_epoch(previous_epoch_rec, committee).await?;
        Ok(prior_epoch_record)
    }

    /// Forward one consensus output to the engine and record progress.
    ///
    /// Waits for room in `to_engine`, then hands the output over with [`Self::forward_output`].
    /// Used by the restart replay and the leftover drain, which hold their output before they
    /// call this and are cancelled only with the whole epoch loop, when the node exits (the
    /// restart then replays the output from the consensus DB). The live path, which the epoch's
    /// other exits can cancel, takes room first and the output second
    /// ([`Self::wait_for_epoch_boundary`]).
    pub(super) async fn process_output(
        &mut self,
        to_engine: &mpsc::Sender<ConsensusOutput>,
        output: ConsensusOutput,
    ) -> eyre::Result<()> {
        // taken before the wait so the engine's forward wait includes a full channel
        let forwarded_at = Instant::now();
        let permit = to_engine.reserve().await?;
        self.forward_output(permit, output, forwarded_at);
        Ok(())
    }

    /// Hand `output` to the engine through `permit` and record progress, without waiting.
    ///
    /// If the leader's commit timestamp has reached `self.epoch_boundary`, the output is flagged as
    /// the epoch's close so the engine finalizes the epoch on execution. The output's batches are
    /// evicted from [`NodeBatchesCache`] and [`OurNodeBatchesCache`] (see
    /// [`evict_committed_batches`]), then the output is stamped with `forwarded_at`
    /// (`ConsensusOutput::set_forwarded_at`, observability only: when the forwarder began to wait
    /// for room for it, see [`Self::wait_for_epoch_boundary`] for the live path) and sent.
    /// `last_forwarded_consensus_number` moves with the send: it marks what was accepted into the
    /// engine channel rather than what was merely dequeued, and the restart-replay and
    /// leftover-drain paths rely on that.
    ///
    /// A send through a permit cannot fail: it drops the output if the engine's receiver is gone.
    /// So each caller checks the channel with no await between that check and this call
    /// ([`Self::process_output`] through `reserve`, the live forward through
    /// [`mpsc::Sender::is_closed`] once its output is in hand). As with an awaited `send` between
    /// its check and its write, what remains is a receiver dropped in that instant; the engine is
    /// a critical task, so its exit ends the node's outer select, and the restart replay forwards
    /// again from the executed tip.
    ///
    /// Nothing here awaits: a caller that reserved `permit` before taking `output` off its source
    /// holds the output across no await point, so a cancelled caller never drops one.
    fn forward_output(
        &mut self,
        permit: mpsc::Permit<'_, ConsensusOutput>,
        mut output: ConsensusOutput,
        forwarded_at: Instant,
    ) {
        let last_forwarded_consensus_number = output.number();
        if output.reaches_epoch_boundary(self.epoch_boundary) {
            // update output so engine closes epoch
            output.set_epoch_close();
        }
        evict_committed_batches(&self.consensus_db, output.batch_digests());
        // free the quota of the committed batches and move the age-out horizon (issue #1794)
        self.reported_batches.forget(output.batch_digests(), output.leader_round());
        // node-local, never serialized or hashed
        output.set_forwarded_at(forwarded_at);
        // only forward the output to the engine
        permit.send(output);
        self.last_forwarded_consensus_number = last_forwarded_consensus_number;
    }

    /// Forward live consensus output until the epoch's final commit, then return its hash.
    ///
    /// Each output is handed to `forward_output` for execution. The first output whose commit
    /// timestamp reaches `self.epoch_boundary` is the epoch's last: it is flagged as the close,
    /// stashed in `self.last_consensus_header`, forwarded, and its [`ConsensusHeaderDigest`]
    /// returned so the caller can drive `close_epoch` and track execution to that point. Errors
    /// if the output stream ends before any boundary output arrives, if the engine channel
    /// closes, or on a gap in the output numbers.
    ///
    /// Cancel safe: `run_epoch` races this against the epoch's other exits (a mode change, a
    /// certified record that closes the epoch, the node's shutdown), and one of them can win
    /// while the engine is behind and its channel full. So the loop takes room in the channel
    /// first and the output second. Its only awaits are the wait for room and the wait for an
    /// output, both cancel safe, and an output taken off the queue is handed over before the next
    /// await. Dropped at either await, the loop holds no output, and the leftover drain
    /// (`send_leftover_consensus_output_to_engine`) forwards the next one in order.
    ///
    /// Taking the output after the room also moves the eviction of its batches from the batch
    /// caches and the release of its batch-report quota ([`Self::forward_output`]) behind the wait
    /// for room. Under backpressure one more output (the next to be taken) keeps its batches
    /// cached and its quota counted until the engine frees a slot. That is harmless: the outputs
    /// queued behind the full engine already keep their batches cached and their quota counted,
    /// and this adds one; and an exit before the boundary leaves the output queued for the
    /// leftover drain, whose forward evicts and releases it the same way.
    async fn wait_for_epoch_boundary(
        &mut self,
        to_engine: &mpsc::Sender<ConsensusOutput>,
        consensus_output: &mut impl TnReceiver<ConsensusOutput>,
    ) -> eyre::Result<ConsensusHeaderDigest> {
        loop {
            let waiting_since = Instant::now();
            let permit = to_engine.reserve().await?;
            // take a queued output with one poll of `recv`, not `try_recv`: `try_recv` parks the
            // thread while a concurrent send has claimed a slot but not written it (the
            // subscriber sends from another worker), where the poll returns not-ready and the
            // await below takes the output once the send lands
            //
            // the forward-wait stamp: an output the poll takes is stamped `waiting_since`, exact
            // for one queued before the wait for room began (the usual case under backpressure)
            // and an upper bound for one that arrived during it; an output the await takes (it
            // arrived after the room, its send was mid-write, or the runtime's task budget
            // deferred the poll) is stamped on arrival
            let queued = consensus_output.recv().now_or_never().flatten();
            let (mut output, forwarded_at) = match queued {
                Some(output) => (output, waiting_since),
                None => match consensus_output.recv().await {
                    Some(output) => (output, Instant::now()),
                    None => break,
                },
            };
            // the room was reserved before the wait for this output, and a send through it cannot
            // fail: it drops the output if the engine's receiver went away meanwhile. Fail with
            // the error `reserve` gives on a closed channel instead, so an output the engine never
            // receives is neither counted as forwarded nor stashed as the boundary (it is in the
            // consensus pack, and the restart replay forwards it).
            if to_engine.is_closed() {
                return Err(mpsc::error::SendError(()).into());
            }
            // The engine executes exactly the sequence forwarded here, so enforce continuity
            // against the last number that actually reached it. A stale output (already
            // forwarded, e.g. replayed from the DB) would double-execute; a gap would silently
            // diverge execution from consensus. The `consensus_output` queue never drops an
            // output, so a gap means an output was saved to the consensus DB but never sent;
            // erroring here lets the restart path replay it from the DB.
            match check_output_continuity(self.last_forwarded_consensus_number, output.number()) {
                OutputContinuity::Stale => {
                    warn!(
                        target: "epoch-manager",
                        number=output.number(),
                        last_forwarded=self.last_forwarded_consensus_number,
                        digest=?output.consensus_header_hash(),
                        path="live",
                        "skipping already-forwarded consensus output",
                    );
                    continue;
                }
                OutputContinuity::Gap => {
                    return Err(eyre::eyre!(
                        "consensus output gap: expected {} but received {} - restarting to \
                        replay missed consensus from the DB",
                        self.last_forwarded_consensus_number + 1,
                        output.number(),
                    ));
                }
                OutputContinuity::Next => {}
            }
            // observe epoch boundary to initiate epoch transition
            if output.reaches_epoch_boundary(self.epoch_boundary) {
                // how far behind this node reaches the close: the outputs it still has to
                // execute, the closing one included, and the time since the closing commit
                let executed =
                    self.consensus_bus.recent_blocks().borrow().latest_consensus_block_num_hash();
                let backlog_outputs = output.number().saturating_sub(executed.number);
                let detect_lag = output.committed_at_ms().elapsed();
                self.metrics.close_backlog_outputs.set(backlog_outputs as f64);
                self.metrics.close_detect_lag_seconds.set(detect_lag.as_secs_f64());
                self.closing_committed_at = Some(output.committed_at_ms());
                info!(
                    target: "epoch-manager",
                    epoch=?output.leader().epoch(),
                    commit=?output.committed_at(),
                    epoch_boundary=?self.epoch_boundary,
                    backlog_outputs,
                    detect_lag_ms = detect_lag.as_millis(),
                    "epoch boundary detected",
                );
                // update output so engine closes epoch
                output.set_epoch_close();

                // obtain hash to monitor execution progress
                let target_hash = output.consensus_header_hash();

                self.last_consensus_header = Some(output.clone().into());
                // forward the output to the engine
                self.forward_output(permit, output, forwarded_at);
                return Ok(target_hash);
            } else {
                // only forward the output to the engine
                self.forward_output(permit, output, forwarded_at);
            }
        }
        Err(eyre::eyre!("invalid wait for epoch end"))
    }

    /// Finalize an epoch once its boundary output has been identified.
    ///
    /// Begins shutting consensus down (when a [`ShutdownNotifier`] is supplied) so it winds down in
    /// parallel while the engine finishes executing up to `target_hash`, then blocks until that
    /// execution is confirmed. On the live boundary path it then recomputes each worker's
    /// next-epoch base fee ([`adjust_base_fees`]); the restart replay-and-close and leftover-drain
    /// paths (which pass `None`) skip that forward computation. Neither shape can strand the next
    /// epoch on stale fees: the closing block itself recorded every worker's next-epoch fee
    /// on-chain, and the next `run_epoch` entry reads it back
    /// (`read_base_fees_for_entered_epoch`), hard-erroring (halting the node) when that state
    /// cannot be read, rather than running on fees the chain does not support. The live path's
    /// close-time computation is therefore redundant for seeding the next epoch, and is kept
    /// deliberately for two reasons: it carries the close-time identity check that proves the fees
    /// were priced off a genuine closing block, and it leaves the accumulator holding correct fees
    /// for the window between the close and the next entry. Finally it clears the
    /// [`GasAccumulator`] so the next epoch starts from zero.
    async fn close_epoch(
        &self,
        shutdown_consensus: Option<ShutdownNotifier>,
        reth_env: &RethEnv,
        gas_accumulator: &GasAccumulator,
        target_hash: ConsensusHeaderDigest,
    ) -> eyre::Result<()> {
        // Only the live producer (Some(shutdown)) holds a complete accumulator for the epoch it
        // just closed and computes the next fee forward here. The None paths (replay-and-close,
        // leftover-drain) skip it: the next run_epoch entry reads the identical fees the closing
        // block recorded on-chain (read_base_fees_for_entered_epoch) and halts if it cannot.
        // FOLLOW-UP: once the on-chain record has soaked in production, this close-time
        // computation can be removed entirely; whoever does that must also decide where the
        // close-time identity check it carries (proof the fees were priced off a genuine
        // closing block) lives afterwards.
        let mut live_boundary = false;
        let drain_started = Instant::now();
        // begin consensus shutdown while engine executes
        if let Some(s) = shutdown_consensus {
            s.notify();
            live_boundary = true;
        }
        self.consensus_bus.wait_for_consensus_execution(target_hash).await?;
        // adjust basefees after final execution
        if live_boundary {
            let drain = drain_started.elapsed();
            self.metrics.close_drain_seconds.set(drain.as_secs_f64());
            info!(
                target: "epoch-manager",
                drain_ms = drain.as_millis(),
                "closing output executed",
            );
            adjust_base_fees(reth_env, gas_accumulator).await?;
        }
        gas_accumulator.clear(); // Clear the accumlated values for next epoch.
        Ok(())
    }
}

/// Recompute each worker's next-epoch base fee from the gas it accumulated this epoch and the
/// worker's fee strategy read from the `WorkerConfigs` contract.
///
/// Reads one [`WorkerFeeConfig`](tn_types::gas_accumulator::WorkerFeeConfig) per worker at the
/// canonical tip — which inside [`Self::close_epoch`] (after `wait_for_consensus_execution`) is
/// exactly the epoch's closing block — then applies the strategy via [`next_base_fee_for_config`]
/// and writes the result back to each worker's base-fee container. This is the deterministic seam
/// every committee member runs identically at the boundary.
///
/// The read's config count is the on-chain `numWorkers()` at the closing block, i.e. the worker
/// count for the NEXT epoch (a mid-epoch `setNumWorkers` only takes effect at the boundary by
/// design). The accumulator is resized to it before the per-worker loop so workers governance
/// just added get their configured fee (e.g. `Static`) computed here rather than defaulting to
/// MIN; epoch-entry sync then confirms the same count from the same block.
///
/// Fails on an identity violation (below) or when a node-local provider fault persists
/// through [`CLOSE_READ_ATTEMPTS`] tries of either chain read (such a fault is NOT
/// committee-deterministic, so producing on possibly-stale fees is a safety risk while halting is
/// only a single-node liveness failure). A CHAIN-GLOBAL read failure instead keeps the current
/// per-worker base fees and worker count unchanged rather than aborting the epoch close (see the
/// FAIL-OPEN note in the body).
///
/// Inert on existing chains: the genesis fee strategy is `Eip1559 { target_gas: u64::MAX }`, which
/// floors every worker at `MIN_PROTOCOL_BASE_FEE`. Fees only move once governance sets a real
/// per-worker target.
///
/// The identity check lives here and the per-worker fold in
/// [`apply_close_time_fee_updates`]; the closing block itself records the same values on-chain
/// (`record_next_epoch_base_fees` in `tn-reth`), computed from the same accumulator and the same
/// pinned block, so all three seams agree bit-for-bit.
async fn adjust_base_fees(
    reth_env: &RethEnv,
    gas_accumulator: &GasAccumulator,
) -> eyre::Result<()> {
    // One-header discipline: pin the canonical tip ONCE. Inside `Self::close_epoch` (after
    // `wait_for_consensus_execution`) this IS the epoch's closing block; the identity check
    // and the WorkerConfigs read below both resolve against this single header.
    let tip = reth_env.canonical_tip();

    // CLOSE-TIME IDENTITY: `concludeEpoch` stamps the newly-entered epoch's `blockHeight` as
    // `closing block + 1` (ConsensusRegistry), so this read (canonical tip = closing block) prices
    // fees for the epoch whose `blockHeight` is exactly `tip + 1`. That identity is otherwise
    // implicit - it silently depends on the contract's `+1` convention and on no block executing
    // between the close and this read. Assert it against the newly-recorded epoch info at the SAME
    // pinned tip before touching fees, so a future multi-block-boundary or contract change trips
    // loudly here instead of pricing fees off a non-closing block.
    //
    // READ-FAILURE POLICY: both this identity read and the config read below are consensus
    // inputs, so their failures are classified by committee determinism (`StateReadError`):
    // - ChainGlobal (contract absent, revert, decode, arity) is a deterministic product of the
    //   pinned chain state — every committee member hitting it lands on the same kept-current
    //   fees/count, so keep-current fail-open is committee-consistent.
    // - Provider (node-local storage/provider fault) is NOT committee-deterministic: peers may read
    //   successfully and advance their fees while this node would keep stale ones, and the
    //   exact-equality basefee validation would then reject every peer batch (and peers reject
    //   ours) for the entire epoch. Retry briefly, then HALT — never silently keep-current.
    // Only a proven identity VIOLATION or an exhausted provider fault halts.
    let (entered_epoch, epoch_info) = match retry_provider_faults(
        "close-time epoch info (identity check)",
        &tip,
        |pin| ready(reth_env.get_current_epoch_info_at_header(pin)),
    )
    .await
    {
        Ok(read) => read,
        Err(e @ StateReadError::Provider(_)) => {
            return Err(eyre::eyre!(
                "node-local provider fault reading epoch info at closing tip {} ({:?}) after \
                     {CLOSE_READ_ATTEMPTS} attempts - refusing to price base fees this node \
                     cannot verify: {e}",
                tip.number,
                tip.hash(),
            ));
        }
        Err(e @ StateReadError::ChainGlobal(_)) => {
            warn!(
                target: "epoch-manager",
                ?e,
                tip_number = tip.number,
                "chain-global failure reading epoch info at canonical tip for the close-time base-fee identity check - keeping current per-worker base fees and worker count (committee-deterministic)"
            );
            return Ok(());
        }
    };

    let block_height = epoch_info.blockHeight;
    let identity_holds = tip.number + 1 == block_height;
    EpochMetrics::record_close_identity_check(identity_holds);
    if !identity_holds {
        error!(
            target: "epoch-manager",
            tip_number = tip.number,
            entered_epoch,
            block_height,
            "close-time base-fee identity: canonical tip + 1 != entered-epoch blockHeight"
        );
        return Err(eyre::eyre!(
            "close-time base-fee identity violated: canonical tip {} + 1 != entered-epoch \
             {entered_epoch} blockHeight {block_height} at tip {:?} - refusing to price base fees \
             off a non-closing block",
            tip.number,
            tip.hash(),
        ));
    }

    apply_close_time_fee_updates(reth_env, gas_accumulator, &tip).await
}

/// The post-identity-check half of [`adjust_base_fees`]: read the worker fee configs at the
/// closing block `tip` and fold each worker's next-epoch base fee into `gas_accumulator`.
///
/// Split out so the read-failure policy can be exercised at any pinned header without driving a
/// real epoch-closing block. The closing block itself now records the same fees on-chain (see
/// `record_next_epoch_base_fees` in `tn-reth`), which is fatal when the `WorkerConfigs` contract
/// is unreadable — so a test that strips the contract from genesis can no longer produce a
/// closing block to call the outer function against.
///
/// See [`adjust_base_fees`] for the identity check this assumes has already passed, and the
/// read-failure classification both halves share.
async fn apply_close_time_fee_updates(
    reth_env: &RethEnv,
    gas_accumulator: &GasAccumulator,
    tip: &SealedHeader,
) -> eyre::Result<()> {
    // FAIL-OPEN (CHAIN-GLOBAL FAILURES ONLY): a chain-global config-read failure must not abort
    // the epoch close. Keep the current per-worker base fees and worker count untouched -- both
    // are already consensus-consistent (seeded from the same chain at epoch entry, then held
    // deterministic within the epoch), and a chain-global failure is a deterministic product of
    // the pinned block, so EVERY committee member hits it and lands on the same state. The count
    // self-heals at the next epoch entry, which reads count and fees from the new closing block
    // (`read_base_fees_for_entered_epoch`) and halts if that state is unreadable.
    // A node-local provider fault is NOT committee-deterministic (peers may read fine
    // and move to the new fees), so it must never fail open: retry, then halt. Pinned to the SAME
    // `tip` the identity check validated (one-header discipline).
    match retry_provider_faults("close-time worker fee configs", tip, |pin| {
        ready(reth_env.get_worker_fee_configs_at_block(pin.hash()))
    })
    .await
    {
        Ok((_num_workers, entries)) => {
            gas_accumulator.set_num_workers(entries.len());
            for (worker_id, row) in entries.into_iter().enumerate() {
                let worker_id = worker_id as u16;
                let (_blocks, gas_used, _gas_limit) = gas_accumulator.get_values(worker_id);
                let base_fee = gas_accumulator.base_fee(worker_id);
                let next_base_fee =
                    next_base_fee_for_config(row.config, base_fee.base_fee(), gas_used);
                base_fee.set_base_fee(next_base_fee);
            }
        }
        Err(e @ StateReadError::Provider(_)) => {
            return Err(eyre::eyre!(
                "node-local provider fault reading worker fee configs at closing tip {} ({:?}) \
                 after {CLOSE_READ_ATTEMPTS} attempts - refusing to price base fees this node \
                 cannot verify: {e}",
                tip.number,
                tip.hash(),
            ));
        }
        Err(e @ StateReadError::ChainGlobal(_)) => {
            warn!(
                target: "epoch-manager",
                ?e,
                "chain-global failure reading worker fee configs at epoch close - keeping current per-worker base fees and worker count (committee-deterministic)"
            );
        }
    }
    Ok(())
}

/// Total attempts (first try + retries) for each classified pinned chain read at an epoch seam —
/// the close-time reads in [`adjust_base_fees`], the epoch-record committee reads, and the
/// epoch-entry reads — before a node-local provider fault escalates to the caller (a halt at every
/// current site).
const CLOSE_READ_ATTEMPTS: u32 = 3;

/// Pause between read retries in [`retry_provider_faults`].
const CLOSE_READ_RETRY_BACKOFF: Duration = Duration::from_millis(100);

/// Run `read` up to [`CLOSE_READ_ATTEMPTS`] times, sleeping [`CLOSE_READ_RETRY_BACKOFF`] between
/// tries, retrying ONLY on [`StateReadError::Provider`].
///
/// Provider faults are node-local (a transient I/O error may clear on a re-read: every pinned
/// read constructs a fresh state provider per attempt), so a bounded retry preserves liveness
/// before the caller escalates to a halt. Chain-global failures are deterministic products of the
/// pinned block — re-reading cannot change them — so they return immediately for the caller's
/// fail-open-or-halt arm. Success passes straight through.
///
/// `read` returns a future so the async epoch-record and epoch-entry committee reads share this
/// policy with the synchronous close-time reads (which adapt with [`std::future::ready`]). Each
/// attempt calls `read` afresh, so every retry re-runs the whole read — against the SAME `pin`.
/// That is why the pin is a PARAMETER rather than something the closure captures: the compiler
/// forces every caller to resolve it before the first attempt, and hands it to `read` by
/// reference, so a closure that re-resolved a pin of its own would visibly be ignoring the one it
/// was given. Re-sampling per attempt is what the retry cannot tolerate — successive attempts
/// would resolve different blocks. `P` is generic so each site threads whatever it pins (a
/// [`SealedHeader`], a `BlockNumHash`, …).
///
/// Every retry is counted through [`EpochMetrics::record_provider_fault_retry`], labelled by
/// `what`. Once a provider fault at an epoch seam is survivable it becomes invisible until it is
/// not, and a `warn!` alone will not surface a node quietly retrying at every boundary.
pub(super) async fn retry_provider_faults<'pin, P, T, Fut>(
    what: &'static str,
    pin: &'pin P,
    mut read: impl FnMut(&'pin P) -> Fut,
) -> Result<T, StateReadError>
where
    P: ?Sized,
    Fut: Future<Output = Result<T, StateReadError>>,
{
    let mut attempt = 1u32;
    loop {
        match read(pin).await {
            Err(StateReadError::Provider(detail)) if attempt < CLOSE_READ_ATTEMPTS => {
                warn!(
                    target: "epoch-manager",
                    attempt,
                    max_attempts = CLOSE_READ_ATTEMPTS,
                    what,
                    detail,
                    "node-local provider fault on pinned chain read - retrying"
                );
                EpochMetrics::record_provider_fault_retry(what);
                attempt += 1;
                tokio::time::sleep(CLOSE_READ_RETRY_BACKOFF).await;
            }
            other => return other,
        }
    }
}

/// How the next consensus output's number relates to the last one forwarded to the engine.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(super) enum OutputContinuity {
    /// Already forwarded (`number <= last_forwarded`): skip as a duplicate.
    Stale,
    /// The expected next output (`last_forwarded + 1`): forward it.
    Next,
    /// At least one output was missed (`number > last_forwarded + 1`): forwarding would leave
    /// a silent execution gap.
    Gap,
}

/// Classify `number` against the last consensus number actually forwarded to the engine.
///
/// Used on the paths that take outputs off the consensus-output queue: the live forward
/// ([`EpochManager::wait_for_epoch_boundary`]) and the queue phase of the leftover drain, which
/// takes what the live forward would have taken next. The restart replay legitimately
/// re-forwards numbers at or below `last_forwarded` (primed from the pack's latest) and must not
/// be checked; the drain's pack phase loads from `last_forwarded + 1` on, in order.
pub(super) fn check_output_continuity(last_forwarded: u64, number: u64) -> OutputContinuity {
    if number <= last_forwarded {
        OutputContinuity::Stale
    } else if number == last_forwarded + 1 {
        OutputContinuity::Next
    } else {
        OutputContinuity::Gap
    }
}

/// Decide whether this epoch entry starts the primary's proposer.
///
/// Only a [`NodeMode::CvvActive`] node proposes. [`produces_batches`] takes this decision rather
/// than the mode, so the batch builder gate cannot drift from the proposer start.
fn starts_proposer(mode: NodeMode) -> bool {
    mode.is_active_cvv()
}

/// Decide whether a worker gets a batch builder for this epoch entry.
///
/// `in_committee` is [`Worker::seals_via_quorum`](tn_worker::Worker::seals_via_quorum): the
/// worker seals by committee quorum and must report each sealed batch to this node's proposer.
/// `proposer_started` is [`starts_proposer`] for this entry's mode. Without a proposer, which is
/// every mode but [`NodeMode::CvvActive`], a member would seal batches that can never be
/// reported, and peers would validate and store each retry. A member vetoed to
/// [`NodeMode::Observer`] by a newer epoch record falls in this case too. Workers outside the
/// committee forward the transactions they accept to committee validators, so they always get a
/// builder, including a non-member whose [`NodeMode::CvvInactive`] carried over.
fn produces_batches(in_committee: bool, proposer_started: bool) -> bool {
    !in_committee || proposer_started
}

/// Resolve the record that seeds the new epoch's chain and the digest that anchors its epoch-close
/// seed message, from the prior epoch's [`EpochRecord`].
///
/// Extracted from [`EpochManager::open_epoch_pack`] so the resolution is unit-testable against a
/// bare [`EpochRecordDb`]. Epoch 0 has no prior record: it seeds from a genesis filler carrying the
/// current committee (identical to the `save_dummy_epoch0` record) and anchors on
/// [`EpochDigest::default`]. For epoch >= 1 the prior record must already be present (self-sealed
/// at its close, imported, or re-derived on restart); its absence - or only the uncertified dummy
/// epoch-0 record standing in for a real epoch-0 record - is a corrupted or incomplete datadir and
/// a hard error. The anchor is the record's own digest: the record is deterministic, so no
/// certificate is needed to trust it (a divergent record implies a fork a certificate could not
/// repair).
async fn resolve_prior_epoch_record(
    epochs: &EpochRecordDb,
    current_epoch: Epoch,
    committee_keys: &[BlsPublicKey],
) -> eyre::Result<(EpochRecord, EpochDigest)> {
    if current_epoch == 0 {
        let filler = EpochRecord {
            epoch: 0,
            committee: committee_keys.to_vec(),
            next_committee: committee_keys.to_vec(),
            ..Default::default()
        };
        return Ok((filler, EpochDigest::default()));
    }
    let previous_epoch = current_epoch - 1;
    // The dummy epoch-0 record exists only to bootstrap lookups; it is not a real sealed record, so
    // opening epoch 1 with only the dummy (never the real epoch-0 record) is a corrupt datadir.
    if previous_epoch == 0 && epochs.contains_dummy_epoch0().await {
        return Err(eyre::eyre!(
            "previous epoch record for epoch {previous_epoch} is missing while opening epoch \
             {current_epoch}: corrupted or incomplete datadir (do NOT delete chain-data - \
             investigate) - we only have the dummy epoch 0 record not the real one"
        ));
    }
    // Invariant: every node seals and durably persists epoch N-1's record at that epoch's close
    // before advancing (`write_epoch_record`); an imported node receives a contiguous,
    // certificate-verified record chain from genesis; and a restart killed at the boundary
    // re-derives it (`recover_previous_epoch_record`). State sync never runs execution past the
    // current epoch, so every boundary is crossed through `write_epoch_record`. A missing record
    // here is therefore a corrupted or incomplete datadir, not a recoverable sync gap - fail
    // loudly.
    let rec = epochs.record_by_epoch(previous_epoch).await.ok_or_else(|| {
        eyre::eyre!(
            "previous epoch record for epoch {previous_epoch} is missing while opening epoch \
             {current_epoch}: corrupted or incomplete datadir (do NOT delete chain-data - \
             investigate)"
        )
    })?;
    let digest = rec.digest();
    Ok((rec, digest))
}

/// Check that every store of the consensus DB can still make writes durable, by a `persist` of one
/// table in each (the epoch's working state, peer records, the batch cache). A store that failed a
/// write or a sync refuses every later one until restart, and a node that can no longer write to
/// its stores must stop: the error names the store.
async fn ensure_stores_durable<DB: TNDatabase>(db: &DB) -> eyre::Result<()> {
    db.persist::<Votes>().await.wrap_err(
        "the epoch store (votes, certificates, proposals) can no longer make writes durable; \
         stopping the node (a restart reopens it)",
    )?;
    db.persist::<KadRecords>().await.wrap_err(
        "the peer-record store can no longer make writes durable; stopping the node (a restart \
         reopens it)",
    )?;
    db.persist::<NodeBatchesCache>().await.wrap_err(
        "the batch-cache store can no longer make writes durable; stopping the node (a restart \
         reopens it)",
    )?;
    Ok(())
}

/// What `run_epoch` does when the epoch's task manager ends before the boundary
/// (`until_task_ends`): `Ok` ends the epoch the way a mode change does, `Err` stops the node.
///
/// A critical task that ends before the epoch is told to is a failure even when it returns Ok (an
/// epoch-ending notify makes its exit an `Ok(())`), unless the node itself is going down. A
/// critical task's error, such as a store that refused a write or the consensus task's failed
/// certificate pack, stops the node.
fn epoch_tasks_ended(
    res: Result<(), TaskJoinError>,
    node_shutdown: &ShutdownNotifier,
) -> eyre::Result<()> {
    match res {
        Ok(()) => {
            info!(target: "epoch-manager", "epoch task manager exited - likely syncing with committee")
        }
        Err(TaskJoinError::CriticalExitOk(task)) if node_shutdown.is_notified() => {
            info!(target: "epoch-manager", ?task, "epoch task exited while the node shuts down");
        }
        Err(e) => {
            error!(target: "epoch-manager", ?e, "failed to reach epoch boundary");
            return Err(e.into());
        }
    }
    Ok(())
}

/// Resolve, with the error that stops the node, once any store behind `db` latches a failure (see
/// [`TNDatabase::failed`], which names the store); never resolve otherwise. `'static`, so it
/// holds no borrow of `db`.
///
/// A latch is this node's own storage failing (a failed write or sync, a stopped writer, or damage
/// a read found on disk): a peer's bad record is refused before it is written and latches nothing.
/// A committee member that floods distinct valid batches into [`NodeBatchesCache`] through the
/// worker report path or the gossip prefetch is bounded before the write
/// (`MAX_UNCOMMITTED_REPORTED_BATCHES_PER_REPORTER` uncommitted stored batches per committee key
/// for the whole node, issue #1794). The vote path, which stores the batches of an uncertified
/// header, is not bounded yet (follow-up issue). Without this, a
/// latched peer-record or batch-cache store would go unnoticed until the epoch ends (an observer's
/// following stalls meanwhile).
fn store_failure<DB: TNDatabase>(
    db: &DB,
) -> impl Future<Output = eyre::Report> + Send + 'static + use<DB> {
    // boxed: the trait's future names `db`'s lifetime in its type, although it outlives it
    let failed: std::pin::Pin<Box<dyn Future<Output = String> + Send>> = Box::pin(db.failed());
    async move {
        eyre::eyre!(failed.await)
            .wrap_err("a consensus store can no longer make writes durable; stopping the node")
    }
}

/// Whether `record`, a certified epoch record, shows that the epoch a node runs already closed on
/// the network without it.
///
/// A record closes its epoch, so a certified record for an epoch after `running_epoch` proves the
/// network finished `running_epoch` and at least the next one. The running epoch's own record is
/// not enough: it reaches the slowest validator routinely while that validator still closes the
/// epoch itself, because the record collector asks for the running epoch's record every few
/// seconds. A validator exactly one epoch behind is demoted by the certificate branch of the
/// primary network handler's behind-consensus check once the next epoch's certificates pass the
/// rebuild window (78 rounds at a `gc_depth` of 50), or sooner by a consensus result that skips
/// ahead. Only an
/// active validator acts on it: an inactive one is already catching up and an observer follows
/// the network anyway.
fn certified_record_closes_running_epoch(
    mode: NodeMode,
    running_epoch: Epoch,
    record: &EpochRecord,
) -> bool {
    matches!(mode, NodeMode::CvvActive) && record.epoch > running_epoch
}

/// Resolve with the certified epoch record showing that `running_epoch` already closed on the
/// network while this node runs it as an active validator; never resolve otherwise.
///
/// Without this an active validator that started an epoch the network had already finished (a
/// restart whose startup record sync came back short, issue #1792) stays in it: its peers refuse
/// its votes and the certificate path cannot place their later epochs' certificates.
///
/// The record collector is a node-lifetime task, so its wake-up
/// ([`ConsensusBusApp::certified_record_epoch`]) reaches whichever epoch is running, including one
/// that started after the record was stored: the record of the epoch this node just closed
/// normally arrives after it moved on, and the running epoch's own record while this node still
/// closes it. Each wake-up therefore re-reads the epoch store and applies
/// [`certified_record_closes_running_epoch`] to this epoch, and a wake-up without a qualifying
/// record is ignored. The first check runs at once, which covers a record stored between the mode
/// decision and this subscription. `'static`, so it holds no borrow of the manager.
async fn certified_record_closed_epoch(
    consensus_bus: ConsensusBusApp,
    consensus_chain: ConsensusChain,
    running_epoch: Epoch,
) -> EpochRecord {
    let mut stored = consensus_bus.certified_record_epoch().subscribe();
    stored.mark_changed();
    // the bus owns the sender and outlives this future, so the watch never closes
    while stored.changed().await.is_ok() {
        let Some(record) =
            super::newest_certified_record(consensus_chain.epochs(), running_epoch).await
        else {
            continue;
        };
        if certified_record_closes_running_epoch(
            consensus_bus.current_node_mode(),
            running_epoch,
            &record,
        ) {
            return record;
        }
    }
    std::future::pending().await
}

/// Seal this epoch's certificate pack once the consensus task that saved into it has ended.
///
/// The pack reports a certificate save that failed in the background, and a failed final flush,
/// only here ([`CertificatePack::shutdown`]). Either is this node's own storage failing, never a
/// peer's input: certificates are verified before consensus archives them, and nothing a peer
/// sends can make the pack fail (short of filling the shared disk, the batch flood described at
/// [`store_failure`]). So the error stops the node.
async fn seal_certificate_pack(pack: Arc<CertificatePack>) -> eyre::Result<()> {
    match Arc::try_unwrap(pack) {
        Ok(pack) => pack.shutdown().await,
        // a task that outlived the epoch's abort still holds it and seals it on drop: flush it,
        // and report any failed save, now
        Err(shared) => shared.persist().await,
    }
    .wrap_err(
        "this epoch's certificate pack failed to save or flush certificates; stopping the node",
    )
}

/// Remove a committed output's batches from [`NodeBatchesCache`] and [`OurNodeBatchesCache`].
///
/// Every caller of `process_output` hands it an output that is already saved and persisted to the
/// current epoch's pack. The three `consensus_output` senders await `save_consensus` first, and
/// startup replay and epoch-close phase 2 read the output back from the pack. Every reader of
/// [`NodeBatchesCache`] that can meet a committed digest falls back to that pack, so the cache
/// copies are redundant. Keeping them until the epoch-close clear would hold a whole epoch of
/// batches in the cache: that overflowed the previous backend's fixed-size map under sustained
/// load (issue #1443), and it would grow the cache's log for nothing.
///
/// Our own batches have reached execution, so they no longer need rebroadcasting either.
///
/// Nothing here waits on disk. In [`DatabaseType`](tn_storage::DatabaseType) (a tndb
/// `SplitDatabase`) both tables live in the cache environment, one shared log: the transaction's
/// removes are appended to it as one batch at commit, and its commit thread makes them durable in
/// the background (group commit; nothing here waits for it). Sharing one txn makes one batch per
/// output where bare removes would each be their own. A failure here is only logged. A batch left
/// in [`NodeBatchesCache`] holds space until the epoch-close clear; one left in
/// [`OurNodeBatchesCache`] survives that clear and reaches `orphan_batches` as if it had never
/// been committed.
fn evict_committed_batches<DB: TNDatabase>(db: &DB, digests: &VecDeque<BlockHash>) {
    if digests.is_empty() {
        return;
    }
    let evicted = db.write_txn().and_then(|mut txn| {
        for digest in digests {
            txn.remove::<NodeBatchesCache>(digest)?;
            txn.remove::<OurNodeBatchesCache>(digest)?;
        }
        txn.commit()
    });
    if let Err(e) = evicted {
        warn!(target: "epoch-manager", count = digests.len(), "failed to evict committed batches from the batch caches: {e:?}");
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::manager::{
        read_base_fees_for_entered_epoch, sync_num_workers_from_chain, EpochBaseFees,
    };
    use rand::{rngs::StdRng, SeedableRng as _};
    use std::{
        cell::{Cell, RefCell},
        sync::Arc,
        time::Instant,
    };
    use tempfile::TempDir;
    use tn_config::WORKER_CONFIGS_ADDRESS;
    use tn_reth::{
        payload::TNPayload,
        system_calls::{WorkerConfigs, CONSENSUS_REGISTRY_ADDRESS},
        test_utils::{
            consensus_output_for_tests, execute_payload_and_update_canonical_chain,
            governance_owner_factory, read_worker_config_entries_at,
            test_genesis_with_consensus_registry, test_genesis_with_consensus_registry_and_workers,
            TransactionFactory,
        },
        RethChainSpec,
    };
    use tn_types::{
        gas_accumulator::WorkerFeeConfig, Address, AuthorityIdentifier, Batch, Certificate,
        CertifiedBatch, CommittedSubDag, ConsensusHeader, EpochSeedChainValue, ExecHeader,
        GenesisAccount, HeaderBuilder, ReputationScores, SolCall as _, WorkerId, B256,
        MIN_PROTOCOL_BASE_FEE, U256,
    };
    use tokio::{sync::oneshot, task::JoinError};

    /// A node that can no longer write to one of its consensus stores stops rather than run
    /// another epoch on it: the probe passes on healthy stores and fails, naming the store, once
    /// any one of them has latched a failed write.
    #[tokio::test]
    async fn stores_that_cannot_write_stop_the_node() {
        let healthy = TempDir::new().unwrap();
        ensure_stores_durable(&tn_storage::open_db(healthy.path())).await.expect("healthy stores");

        let epoch = TempDir::new().unwrap();
        let db = tn_storage::open_db(epoch.path());
        db.fail_durability_for_test::<Votes>();
        let err = ensure_stores_durable(&db).await.expect_err("a failed epoch store");
        assert!(format!("{err:#}").contains("the epoch store"), "{err:#}");

        let kad = TempDir::new().unwrap();
        let db = tn_storage::open_db(kad.path());
        db.fail_durability_for_test::<KadRecords>();
        let err = ensure_stores_durable(&db).await.expect_err("a failed peer-record store");
        assert!(format!("{err:#}").contains("the peer-record store"), "{err:#}");

        let cache = TempDir::new().unwrap();
        let db = tn_storage::open_db(cache.path());
        db.fail_durability_for_test::<NodeBatchesCache>();
        let err = ensure_stores_durable(&db).await.expect_err("a failed batch-cache store");
        assert!(format!("{err:#}").contains("the batch-cache store"), "{err:#}");
    }

    /// An [`EpochManager`] on a fresh datadir with an engine over its reth database, for the
    /// `finish_epoch` tests, and its genesis committee. Nothing is started (no engine task, network
    /// or epoch); the returned task manager holds the reth environment's tasks.
    async fn manager_with_engine(
        temp: &TempDir,
    ) -> eyre::Result<(
        EpochManager<std::path::PathBuf, tn_storage::DatabaseType>,
        ExecutionNode,
        RethEnv,
        TaskManager,
        Committee,
    )> {
        manager_with_engine_and_floor(temp, None).await
    }

    /// [`manager_with_engine`] on a datadir that holds `floor` as its restored-state floor marker,
    /// as a snapshot restore leaves it, when `floor` is given.
    pub(in crate::manager::node) async fn manager_with_engine_and_floor(
        temp: &TempDir,
        floor: Option<u64>,
    ) -> eyre::Result<(
        EpochManager<std::path::PathBuf, tn_storage::DatabaseType>,
        ExecutionNode,
        RethEnv,
        TaskManager,
        Committee,
    )> {
        manager_with_engine_on(temp, floor, tn_config::Config::default_for_test()).await
    }

    /// [`manager_with_engine_and_floor`] on `config`'s chain.
    async fn manager_with_engine_on(
        temp: &TempDir,
        floor: Option<u64>,
        config: tn_config::Config,
    ) -> eyre::Result<(
        EpochManager<std::path::PathBuf, tn_storage::DatabaseType>,
        ExecutionNode,
        RethEnv,
        TaskManager,
        Committee,
    )> {
        use crate::{engine::TnBuilder, manager::node::tests::reth_config_and_db};
        use tn_config::KeyConfig;
        use tn_storage::mem_db::MemDatabase;
        use tn_test_utils::CommitteeFixture;
        use tn_types::BlsKeypair;

        let datadir = temp.path().to_path_buf();
        let committee = CommitteeFixture::builder(MemDatabase::default).build().committee();
        let (node_config, reth_db) = reth_config_and_db(&config, &committee, &datadir)?;
        if let Some(floor) = floor {
            std::fs::write(RethEnv::restored_state_floor_marker(&datadir), format!("{floor}\n"))?;
        }
        let tasks = TaskManager::default();
        let reth_env =
            RethEnv::new(&node_config, &tasks, reth_db.clone(), None, GasAccumulator::new(1))?;
        eyre::ensure!(reth_env.restored_state_floor() == floor, "the env reads the floor marker");
        let builder = TnBuilder::new(node_config, config, reth_db);
        let engine = ExecutionNode::new(&builder, reth_env.clone())?;
        let keys =
            KeyConfig::new_with_testing_key(BlsKeypair::generate(&mut StdRng::seed_from_u64(7)));
        std::fs::create_dir_all(datadir.join("db"))?;
        let db = tn_storage::open_db(datadir.join("db"));
        let manager = EpochManager::new(builder, datadir, db, keys, "test").await?;
        Ok((manager, engine, reth_env, tasks, committee))
    }

    /// An output at number 1, led by a member of `committee`, carrying one batch.
    fn member_output(committee: &Committee) -> ConsensusOutput {
        let author = committee.authorities().first().expect("a committee member").id();
        committed_output_by(
            author,
            &[Batch { transactions: vec![vec![7; 32]], ..Default::default() }],
        )
    }

    /// `finish_epoch` for an epoch that ended without reaching its boundary and without a
    /// certificate pack, with `to_engine` as the engine's channel.
    async fn finish_mode_change(
        manager: &mut EpochManager<std::path::PathBuf, tn_storage::DatabaseType>,
        engine: &ExecutionNode,
        reth_env: &RethEnv,
        to_engine: &mpsc::Sender<ConsensusOutput>,
        certificate_pack: Option<Arc<CertificatePack>>,
    ) -> eyre::Result<RunEpochMode> {
        // a boundary no test output reaches, so the drain never closes the epoch
        manager.epoch_boundary = u64::MAX;
        let (_output_tx, mut consensus_output) = mpsc::channel::<ConsensusOutput>(1);
        manager
            .finish_epoch(
                engine,
                reth_env,
                &GasAccumulator::new(1),
                to_engine,
                &mut consensus_output,
                certificate_pack,
                0,
                false,
            )
            .await
    }

    /// The harness for the `finish_epoch` stop tests: on healthy stores an epoch that ended
    /// without its boundary drains the saved output the engine has not seen and is a mode change.
    #[tokio::test]
    async fn finish_epoch_drains_leftover_output_on_healthy_stores() -> eyre::Result<()> {
        let temp = TempDir::with_prefix("finish_epoch_healthy")?;
        let (mut manager, engine, reth_env, _tasks, committee) = manager_with_engine(&temp).await?;
        let output = member_output(&committee);
        manager.consensus_chain.save_consensus_output(output.clone()).await?;

        let (to_engine, mut engine_rx) = mpsc::channel(8);
        let mode = finish_mode_change(&mut manager, &engine, &reth_env, &to_engine, None).await?;
        assert!(matches!(mode, RunEpochMode::ModeChange), "{mode:?}");
        assert_eq!(engine_rx.try_recv()?.number(), output.number(), "the drain forwards it");
        Ok(())
    }

    /// A save advances `latest_consensus_number` before its persist, and the leftover drain
    /// forwards every output up to it, reading each back from the pack (reads ignore a failed
    /// sync). So the epoch end persists the pack first: a pack whose persist fails, with latest
    /// ahead of the last forwarded output, stops the node and the engine receives nothing.
    #[tokio::test]
    async fn finish_epoch_stops_before_the_drain_when_the_pack_cannot_persist() -> eyre::Result<()>
    {
        let temp = TempDir::with_prefix("finish_epoch_poisoned_pack")?;
        let (mut manager, engine, reth_env, _tasks, committee) = manager_with_engine(&temp).await?;
        let output = member_output(&committee);
        manager.consensus_chain.save_consensus_output(output).await?;
        manager.consensus_chain.poison_current_pack_for_test();
        assert!(
            manager.consensus_chain.latest_consensus_number()
                > manager.last_forwarded_consensus_number,
            "the saved output is ahead of the last forwarded one"
        );

        let (to_engine, mut engine_rx) = mpsc::channel(8);
        let Err(err) = finish_mode_change(&mut manager, &engine, &reth_env, &to_engine, None).await
        else {
            panic!("a pack that cannot persist must stop the node");
        };
        assert!(format!("{err:#}").contains("the consensus pack"), "{err:#}");
        assert!(engine_rx.try_recv().is_err(), "nothing reaches the engine");
        Ok(())
    }

    /// Save `output` to `chain` and abort the save once it has handed its pack append to the
    /// blocking pool, as the epoch's teardown aborts the subscriber in the middle of a save, then
    /// let the append run to its end. Returns the aborted save's join error.
    ///
    /// The save runs on a current-thread runtime of its own whose one blocking thread is held, so
    /// the append waits in the pool's queue until the abort is over. The append still runs: a task
    /// on the blocking pool is not cancelled with the task that awaits it.
    async fn save_cut_off_after_its_append(
        chain: ConsensusChain,
        output: ConsensusOutput,
    ) -> eyre::Result<JoinError> {
        let (cut_tx, cut_rx) = oneshot::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .max_blocking_threads(1)
                .build()
                .expect("a runtime for the save");
            let cut = runtime.block_on(async move {
                let (held_tx, held_rx) = oneshot::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
                let holder = tokio::task::spawn_blocking(move || {
                    let _ = held_tx.send(());
                    let _ = release_rx.recv();
                });
                held_rx.await.expect("the blocking thread is held");
                let (polled_tx, polled_rx) = oneshot::channel();
                let save = tokio::spawn(async move {
                    let _ = polled_tx.send(());
                    chain.save_consensus_output(output).await
                });
                // on a current-thread runtime this resumes only after the save's first poll, which
                // runs until the save waits for its queued append: nothing in it awaits before that
                polled_rx.await.expect("the save started");
                save.abort();
                let cut = save.await.expect_err("the save was aborted before its append returned");
                release_tx.send(()).expect("the holder waits for its release");
                holder.await.expect("the holder ends");
                // one blocking thread runs its queue in order, so this no-op ends after the append
                tokio::task::spawn_blocking(|| ()).await.expect("the append ran");
                cut
            });
            let _ = cut_tx.send(cut);
        });
        Ok(tokio::time::timeout(Duration::from_secs(30), cut_rx).await??)
    }

    /// The epoch's teardown aborts the subscriber, and the abort can land in a save that already
    /// handed its pack append to the blocking pool. The append still runs, so the output is in the
    /// pack while the latest consensus number stays one behind it. `finish_epoch` raises that
    /// number to the pack's tip before its leftover drain, so the drain forwards the output to the
    /// engine and the epoch ends as a mode change with nothing left behind.
    #[tokio::test]
    async fn finish_epoch_forwards_an_output_whose_save_was_cut_off_after_its_append(
    ) -> eyre::Result<()> {
        let temp = TempDir::with_prefix("finish_epoch_cut_save")?;
        let (mut manager, engine, reth_env, _tasks, committee) = manager_with_engine(&temp).await?;
        let outputs: Vec<_> = (1..=4).map(|number| member_output_at(&committee, number)).collect();
        let (to_engine, mut engine_rx) = mpsc::channel(8);
        for output in &outputs[..3] {
            manager.consensus_chain.save_consensus_output(output.clone()).await?;
            manager.process_output(&to_engine, output.clone()).await?;
        }
        let forwarded: Vec<_> = std::iter::from_fn(|| engine_rx.try_recv().ok())
            .map(|output| output.number())
            .collect();
        assert_eq!(forwarded, [1, 2, 3], "outputs 1 to 3 are saved and forwarded");

        let cut =
            save_cut_off_after_its_append(manager.consensus_chain.clone(), outputs[3].clone())
                .await?;
        assert!(cut.is_cancelled(), "the save of output 4 was aborted: {cut}");
        assert_eq!(
            manager.consensus_chain.latest_consensus_number(),
            3,
            "the aborted save did not raise the latest number"
        );
        let pack_latest = manager.consensus_chain.latest_consensus_header_from_pack(0).await?;
        assert_eq!(pack_latest.map(|header| header.number), Some(4), "output 4 is in the pack");

        let mode = tokio::time::timeout(
            Duration::from_secs(30),
            finish_mode_change(&mut manager, &engine, &reth_env, &to_engine, None),
        )
        .await??;
        assert!(matches!(mode, RunEpochMode::ModeChange), "{mode:?}");
        let received: Vec<_> = std::iter::from_fn(|| engine_rx.try_recv().ok())
            .map(|output| (output.number(), output.consensus_header_hash()))
            .collect();
        assert_eq!(
            received,
            [(4, outputs[3].consensus_header_hash())],
            "the leftover drain forwards output 4, and only it"
        );
        assert_eq!(manager.consensus_chain.latest_consensus_number(), 4);
        let pack_latest = manager.consensus_chain.latest_consensus_header_from_pack(0).await?;
        assert_eq!(pack_latest.map(|header| header.number), Some(4));
        assert_eq!(manager.last_forwarded_consensus_number, 4);
        Ok(())
    }

    /// `finish_epoch` persists the pack before it raises the latest number: with a cut-off save on
    /// a pack that can no longer persist, that first persist stops the node and the number stays
    /// behind the pack. The raise is not reached, so this pins only the order of the two calls;
    /// `finish_epoch_stops_when_the_raise_cannot_persist_the_pack` covers a failure in the raise.
    #[tokio::test]
    async fn finish_epoch_raises_the_latest_number_only_after_the_pack_persists() -> eyre::Result<()>
    {
        let temp = TempDir::with_prefix("finish_epoch_cut_save_poisoned")?;
        let (mut manager, engine, reth_env, _tasks, committee) = manager_with_engine(&temp).await?;
        let outputs: Vec<_> = (1..=4).map(|number| member_output_at(&committee, number)).collect();
        for output in &outputs[..3] {
            manager.consensus_chain.save_consensus_output(output.clone()).await?;
        }
        let cut =
            save_cut_off_after_its_append(manager.consensus_chain.clone(), outputs[3].clone())
                .await?;
        assert!(cut.is_cancelled(), "the save of output 4 was aborted: {cut}");
        assert_eq!(manager.consensus_chain.latest_consensus_number(), 3);
        manager.consensus_chain.poison_current_pack_for_test();

        let (to_engine, mut engine_rx) = mpsc::channel(8);
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            finish_mode_change(&mut manager, &engine, &reth_env, &to_engine, None),
        )
        .await?;
        let Err(err) = result else { panic!("a pack that cannot persist must stop the node") };
        assert!(format!("{err:#}").contains("can no longer make writes durable"), "{err:#}");
        assert_eq!(
            manager.consensus_chain.latest_consensus_number(),
            3,
            "the number is not raised over a failed persist"
        );
        assert!(engine_rx.try_recv().is_err(), "nothing reaches the engine");
        Ok(())
    }

    /// A failure in the raise itself stops the node: the pack persists once and then can no longer,
    /// so the persist the raise makes before it moves the latest number fails. The number stays
    /// behind the pack and nothing reaches the engine.
    ///
    /// `finish_epoch` runs on a runtime with one blocking thread, which runs its queue in order.
    /// The thread is held until `finish_epoch` has queued its first persist and the test has queued
    /// the poison behind it, so the poison lands after that persist and before the raise's.
    #[test]
    fn finish_epoch_stops_when_the_raise_cannot_persist_the_pack() -> eyre::Result<()> {
        let temp = TempDir::with_prefix("finish_epoch_raise_poisoned")?;
        let setup = tokio::runtime::Runtime::new()?;
        let (mut manager, engine, reth_env, _tasks, _committee) = setup.block_on(async {
            let (manager, engine, reth_env, tasks, committee) = manager_with_engine(&temp).await?;
            for number in 1..=3 {
                let output = member_output_at(&committee, number);
                manager.consensus_chain.save_consensus_output(output).await?;
            }
            let cut = save_cut_off_after_its_append(
                manager.consensus_chain.clone(),
                member_output_at(&committee, 4),
            )
            .await?;
            assert!(cut.is_cancelled(), "the save of output 4 was aborted: {cut}");
            assert_eq!(manager.consensus_chain.latest_consensus_number(), 3);
            eyre::Ok((manager, engine, reth_env, tasks, committee))
        })?;

        let (to_engine, mut engine_rx) = mpsc::channel(8);
        let chain = manager.consensus_chain.clone();
        let one_blocking_thread = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?;
        let result = one_blocking_thread.block_on(async {
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let holder = tokio::task::spawn_blocking(move || {
                let _ = release_rx.recv();
            });
            let mut finish = std::pin::pin!(finish_mode_change(
                &mut manager,
                &engine,
                &reth_env,
                &to_engine,
                None
            ));
            assert!(futures::poll!(finish.as_mut()).is_pending(), "the first persist is queued");
            let poison = tokio::task::spawn_blocking(move || chain.poison_current_pack_for_test());
            release_tx.send(())?;
            let result = tokio::time::timeout(Duration::from_secs(30), finish).await?;
            holder.await?;
            poison.await?;
            eyre::Ok(result)
        })?;
        let Err(err) = result else { panic!("a raise that cannot persist must stop the node") };
        assert!(format!("{err:#}").contains("tip could not be read or made durable"), "{err:#}");
        assert_eq!(
            manager.consensus_chain.latest_consensus_number(),
            3,
            "the number is not raised over a failed persist"
        );
        assert!(engine_rx.try_recv().is_err(), "nothing reaches the engine");
        Ok(())
    }

    /// An epoch that ends while a store can no longer write stops the node: `finish_epoch` returns
    /// the store's error, not a mode change that would re-enter the epoch on that store.
    #[tokio::test]
    async fn finish_epoch_stops_when_a_store_cannot_write() -> eyre::Result<()> {
        let temp = TempDir::with_prefix("finish_epoch_failed_store")?;
        let (mut manager, engine, reth_env, _tasks, _) = manager_with_engine(&temp).await?;
        manager.consensus_db.fail_durability_for_test::<KadRecords>();

        let (to_engine, _engine_rx) = mpsc::channel(8);
        let Err(err) = finish_mode_change(&mut manager, &engine, &reth_env, &to_engine, None).await
        else {
            panic!("a store that cannot write must stop the node");
        };
        assert!(format!("{err:#}").contains("the peer-record store"), "{err:#}");
        Ok(())
    }

    /// The epoch end seals the certificate pack once the consensus task has ended; a pack that
    /// failed (here its open) stops the node instead of being dropped with a log line.
    #[tokio::test]
    async fn finish_epoch_stops_on_a_failed_certificate_pack() -> eyre::Result<()> {
        let temp = TempDir::with_prefix("finish_epoch_failed_cert_pack")?;
        let (mut manager, engine, reth_env, _tasks, _) = manager_with_engine(&temp).await?;
        let blocked = TempDir::with_prefix("blocked_cert_pack")?;
        std::fs::write(blocked.path().join("epoch-0"), b"not a directory")?;
        let pack = Arc::new(CertificatePack::open(blocked.path(), 0));

        let (to_engine, _engine_rx) = mpsc::channel(8);
        let Err(err) =
            finish_mode_change(&mut manager, &engine, &reth_env, &to_engine, Some(pack)).await
        else {
            panic!("a failed certificate pack must stop the node");
        };
        assert!(format!("{err:#}").contains("certificate pack"), "{err:#}");

        let healthy = TempDir::with_prefix("healthy_cert_pack")?;
        let pack = Arc::new(CertificatePack::open(healthy.path(), 0));
        let mode =
            finish_mode_change(&mut manager, &engine, &reth_env, &to_engine, Some(pack)).await?;
        assert!(matches!(mode, RunEpochMode::ModeChange), "a healthy pack seals: {mode:?}");
        Ok(())
    }

    /// A node stop drops the running epoch before `finish_epoch`, with its certificate pack still
    /// held by the epoch's consensus task as that task winds down. `finish_stopped_epoch` waits
    /// for the task to release the pack and seals it itself, holding its last handle: the pack's
    /// drop fallback never runs, and the saved certificate is in the pack on disk.
    #[tokio::test]
    async fn node_stop_seals_the_running_epochs_certificate_pack() -> eyre::Result<()> {
        let temp = TempDir::with_prefix("node_stop_seals_cert_pack")?;
        let (mut manager, _engine, _reth_env, _tasks, _) = manager_with_engine(&temp).await?;
        let packs = TempDir::with_prefix("node_stop_cert_pack")?;
        let pack = Arc::new(CertificatePack::open(packs.path(), 0));
        let certificate = Certificate::default();
        let digest = tn_types::Hash::digest(&certificate);
        pack.save(certificate).await?;
        let last_handle = Arc::downgrade(&pack);
        manager.certificate_pack = Some(pack.clone());
        // the consensus task, still ending when the epoch loop is gone
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(pack);
        });

        manager.finish_stopped_epoch(false).await?;
        assert!(last_handle.upgrade().is_none(), "the stop sealed the pack's last handle");
        assert!(manager.certificate_pack.is_none(), "the slot is empty");
        let reopened = CertificatePack::open(packs.path(), 0);
        assert!(reopened.contains(digest).await, "the saved certificate is in the pack");
        reopened.shutdown().await?;
        Ok(())
    }

    /// A node stop reports the running epoch's storage failures as `finish_epoch` does, instead
    /// of leaving them to a drop that can only log: a certificate pack that failed (here its
    /// open), and a store that can no longer make writes durable.
    #[tokio::test]
    async fn node_stop_reports_a_failed_epoch_store() -> eyre::Result<()> {
        let temp = TempDir::with_prefix("node_stop_failed_stores")?;
        let (mut manager, _engine, _reth_env, _tasks, _) = manager_with_engine(&temp).await?;
        manager.finish_stopped_epoch(false).await.expect("a stop on healthy stores without a pack");

        let blocked = TempDir::with_prefix("node_stop_blocked_cert_pack")?;
        std::fs::write(blocked.path().join("epoch-0"), b"not a directory")?;
        manager.certificate_pack = Some(Arc::new(CertificatePack::open(blocked.path(), 0)));
        let err = manager.finish_stopped_epoch(false).await.expect_err("a failed certificate pack");
        assert!(format!("{err:#}").contains("certificate pack"), "{err:#}");

        manager.consensus_db.fail_durability_for_test::<KadRecords>();
        let err = manager.finish_stopped_epoch(false).await.expect_err("a store that cannot write");
        assert!(format!("{err:#}").contains("the peer-record store"), "{err:#}");
        // a loop that already failed (here: the store-failure arm) is the node's exit error; the
        // stop does not report the same store again as an end-of-epoch failure
        manager.finish_stopped_epoch(true).await.expect("the loop's error reports the store");
        // nor a certificate pack that failed with the loop (its latched error is the loop's): the
        // stop still seals it, and leaves the loop's error the node's exit error
        manager.certificate_pack = Some(Arc::new(CertificatePack::open(blocked.path(), 0)));
        manager.finish_stopped_epoch(true).await.expect("the loop's error reports the pack");
        assert!(manager.certificate_pack.is_none(), "the stop took the failed pack to seal it");
        Ok(())
    }

    /// [`manager_with_engine`] on a chain with a consensus registry, which has executed epoch 0's
    /// closing block, so the epoch loop enters epoch 1 pinned to it. Returns the closing block's
    /// header.
    async fn manager_past_the_epoch0_close(
        temp: &TempDir,
    ) -> eyre::Result<(
        EpochManager<std::path::PathBuf, tn_storage::DatabaseType>,
        ExecutionNode,
        TaskManager,
        SealedHeader,
    )> {
        let config = tn_config::Config::default_for_test_with_genesis(
            test_genesis_with_consensus_registry(4),
        );
        let (manager, engine, reth_env, tasks, _committee) =
            manager_with_engine_on(temp, None, config).await?;
        let genesis = reth_env
            .sealed_header_by_number(0)?
            .ok_or_else(|| eyre::eyre!("the genesis header"))?;
        let closing = execute_worker_block(
            &reth_env,
            &GasAccumulator::new(1),
            genesis,
            &consensus_output_for_tests(1, 0, 1, true),
            MIN_PROTOCOL_BASE_FEE,
            0,
            vec![],
        )?;
        eyre::ensure!(reth_env.epoch_state_from_canonical_tip()?.epoch == 1, "epoch 0 closed");
        Ok((manager, engine, tasks, closing))
    }

    /// Store a certified epoch 0 record committing `final_state`. The entry check reads only its
    /// `final_state`, and storage checks only that the certificate names the record's digest.
    async fn store_certified_record0(
        manager: &EpochManager<std::path::PathBuf, tn_storage::DatabaseType>,
        final_state: tn_types::BlockNumHash,
    ) -> eyre::Result<()> {
        let record = EpochRecord { epoch: 0, final_state, ..Default::default() };
        let cert = tn_types::EpochCertificate {
            epoch_hash: record.digest(),
            signature: tn_types::BlsSignature::default(),
            signed_authorities: Default::default(),
        };
        manager.consensus_chain.epochs().save(record, cert).await?;
        Ok(())
    }

    /// Run the epoch loop from a node start, as `EpochManager::run` does. Bounded: an entry that
    /// ran on past the record check would go live, which these tests do not set up.
    async fn run_epochs_from_start(
        manager: &mut EpochManager<std::path::PathBuf, tn_storage::DatabaseType>,
        engine: &ExecutionNode,
    ) -> eyre::Result<()> {
        let (to_engine, _engine_rx) = mpsc::channel(8);
        let epochs =
            manager.run_epochs(engine, NetworkConfig::default(), to_engine, GasAccumulator::new(1));
        tokio::time::timeout(Duration::from_secs(60), epochs)
            .await
            .map_err(|_| eyre::eyre!("the epoch loop did not stop"))?
    }

    /// The epoch loop stops when the record of the epoch it enters from does not match that
    /// epoch's closing block: `run_epoch` hands the entry check the closing block it read from the
    /// registry (`epoch_start_header`), here the block this node executed, and the check's error
    /// ends `run_epochs` (so `EpochManager::run` returns it and the node exits).
    #[tokio::test]
    async fn epoch_loop_stops_when_the_previous_record_does_not_match_its_closing_block(
    ) -> eyre::Result<()> {
        use super::super::close_epoch::FinalStateMismatch;

        let temp = TempDir::with_prefix("epoch_loop_record_mismatch")?;
        let (mut manager, engine, _tasks, closing) = manager_past_the_epoch0_close(&temp).await?;
        let local = closing.num_hash();
        let recorded = tn_types::BlockNumHash::new(local.number, B256::repeat_byte(0x5a));
        assert_ne!(recorded, local, "fixture: the record commits another block");
        store_certified_record0(&manager, recorded).await?;

        let err = run_epochs_from_start(&mut manager, &engine).await.expect_err("the loop stops");
        let mismatch = err
            .downcast_ref::<FinalStateMismatch>()
            .unwrap_or_else(|| panic!("not a final-state mismatch: {err:#}"));
        assert_eq!(*mismatch, FinalStateMismatch { epoch: 0, certified: true, recorded, local });
        Ok(())
    }

    /// The epoch loop stops when the record of the epoch it enters from is stored but does not read
    /// back: the entry check fails closed instead of skipping the compare. The record matches the
    /// closing block, so only the failed read can stop the loop.
    #[tokio::test]
    async fn epoch_loop_stops_when_the_previous_record_cannot_be_read() -> eyre::Result<()> {
        use std::io::{Read as _, Seek as _, SeekFrom, Write as _};

        let temp = TempDir::with_prefix("epoch_loop_record_unreadable")?;
        let (mut manager, engine, _tasks, closing) = manager_past_the_epoch0_close(&temp).await?;
        store_certified_record0(&manager, closing.num_hash()).await?;
        manager.consensus_chain.epochs().persist().await?;

        // Flip the first payload byte of the records log's only record: past the data header,
        // its 4-byte size prefix. That breaks the record's crc32, and the store still counts the
        // epoch as present. Nothing has read the record yet, so the open store reads the flip.
        let records = temp.path().to_path_buf().epochs_db_path().join("epochs.pack");
        let at = (tn_storage::archive::pack::DATA_HEADER_BYTES + 4) as u64;
        let mut file = std::fs::OpenOptions::new().read(true).write(true).open(&records)?;
        let mut byte = [0_u8; 1];
        file.seek(SeekFrom::Start(at))?;
        file.read_exact(&mut byte)?;
        file.seek(SeekFrom::Start(at))?;
        file.write_all(&[!byte[0]])?;
        drop(file);
        assert!(manager.consensus_chain.epochs().contains_epoch(0).await, "still present");

        let err = run_epochs_from_start(&mut manager, &engine).await.expect_err("the loop stops");
        let message = format!("{err:#}");
        assert!(
            message.contains("failed to READ the stored epoch 0 record entering epoch 1"),
            "{message}"
        );
        Ok(())
    }

    /// A certified record ends only an active validator's epoch, and only when it is for a later
    /// epoch: the running epoch's own record reaches the slowest validator while it still closes
    /// the epoch itself, and the previous epoch's arrives after every node moved on.
    #[test]
    fn certified_record_closes_only_an_active_validators_epoch_from_a_later_one() {
        let record = |epoch| EpochRecord { epoch, ..Default::default() };
        [
            (NodeMode::CvvActive, 3, record(4), true),
            (NodeMode::CvvActive, 3, record(7), true),
            (NodeMode::CvvActive, 3, record(3), false),
            (NodeMode::CvvActive, 3, record(2), false),
            (NodeMode::CvvInactive, 3, record(4), false),
            (NodeMode::Observer, 3, record(4), false),
        ]
        .into_iter()
        .for_each(|(mode, running, record, expected)| {
            assert_eq!(
                certified_record_closes_running_epoch(mode, running, &record),
                expected,
                "{mode:?} running {running}, record {}",
                record.epoch,
            );
        });
    }

    /// A wake-up without a record that closes the running epoch (the previous epoch's record,
    /// arriving after this node moved on, and the running epoch's own) leaves the epoch running; a
    /// certified record for a later epoch ends it (issue #1792).
    #[tokio::test]
    async fn certified_record_wait_ignores_a_wake_up_without_a_closing_record() -> eyre::Result<()>
    {
        let fixture = tn_test_utils_committee::CommitteeFixture::builder(
            tn_storage::mem_db::MemDatabase::default,
        )
        .build();
        let committee = fixture.committee();
        let temp = TempDir::with_prefix("certified_record_wait")?;
        let chain = ConsensusChain::new_for_test(temp.path().to_owned(), committee.clone()).await?;
        let keys: Vec<BlsPublicKey> = committee.bls_keys().iter().copied().collect();
        let mut records = Vec::new();
        let mut parent_hash = EpochDigest::default();
        for epoch in 0..4 {
            let mut record = EpochRecord {
                epoch,
                committee: keys.clone(),
                next_committee: keys.clone(),
                parent_hash,
                ..Default::default()
            };
            record.final_consensus.number = u64::from(epoch + 1) * 10;
            parent_hash = record.digest();
            records.push(record);
        }
        let certified = |record: &EpochRecord| tn_types::EpochCertificate {
            epoch_hash: record.digest(),
            signature: tn_types::BlsSignature::default(),
            signed_authorities: Default::default(),
        };
        for record in &records[..3] {
            chain.epochs().save(record.clone(), certified(record)).await?;
        }
        let bus = ConsensusBusApp::new();
        bus.node_mode().send_replace(NodeMode::CvvActive);

        let wait = certified_record_closed_epoch(bus.clone(), chain.clone(), 2);
        tokio::pin!(wait);
        assert!(bus.set_certified_record_epoch_if_newer(1));
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut wait).await.is_err(),
            "the previous epoch's record must not end the running epoch",
        );

        // the running epoch's own record, stored while this node still closes the epoch itself
        assert!(bus.set_certified_record_epoch_if_newer(2));
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut wait).await.is_err(),
            "the running epoch's own record must not end it",
        );

        chain.epochs().save(records[3].clone(), certified(&records[3])).await?;
        assert!(bus.set_certified_record_epoch_if_newer(3));
        let record = tokio::time::timeout(Duration::from_secs(5), wait).await?;
        assert_eq!(record.epoch, 3);
        Ok(())
    }

    /// The epoch's task manager ending before the boundary: a critical task's error stops the
    /// node, and so does a critical task that returned Ok before the epoch told it to, unless the
    /// node itself is shutting down.
    #[test]
    fn epoch_tasks_ended_stops_the_node_unless_it_is_shutting_down() {
        let node_shutdown = ShutdownNotifier::new();
        epoch_tasks_ended(Ok(()), &node_shutdown).expect("a resync ends the epoch");
        let early = || Err(TaskJoinError::CriticalExitOk("consensus task".to_string()));
        assert!(epoch_tasks_ended(early(), &node_shutdown).is_err(), "an early Ok exit stops it");
        let failed = || {
            Err(TaskJoinError::CriticalExitError(
                "consensus task".to_string(),
                tn_types::TaskError::from_message("certificate pack failed"),
            ))
        };
        assert!(epoch_tasks_ended(failed(), &node_shutdown).is_err(), "a task error stops it");

        node_shutdown.notify();
        epoch_tasks_ended(early(), &node_shutdown).expect("an Ok exit while the node shuts down");
        assert!(
            epoch_tasks_ended(failed(), &node_shutdown).is_err(),
            "a task error still stops it"
        );
    }

    /// The mid-epoch store check: pending while every store is healthy, then, once one latches a
    /// failure, an error that names it within a bound (`run_epoch` returns it at once).
    #[tokio::test]
    async fn store_failure_resolves_once_a_store_latches() {
        let temp = TempDir::new().unwrap();
        let db = tn_storage::open_db(temp.path());
        let mut failed = std::pin::pin!(store_failure(&db));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), failed.as_mut()).await.is_err(),
            "healthy stores never resolve it"
        );
        db.fail_durability_for_test::<KadRecords>();
        let err = tokio::time::timeout(Duration::from_secs(5), failed)
            .await
            .expect("a latched store resolves it");
        let message = format!("{err:#}");
        assert!(message.contains("stopping the node"), "{message}");
        assert!(message.contains("kad environment"), "names the store: {message}");
    }

    /// Issue #1443: once an output is saved to the pack, eviction removes its batches from both
    /// batch caches while the pack keeps serving them.
    #[tokio::test]
    async fn evict_committed_batches_keeps_them_in_pack() {
        use tn_storage::consensus::ConsensusChain;

        let temp = TempDir::with_prefix("evict_committed").expect("temp dir");
        for dir in ["db", "chain"] {
            std::fs::create_dir_all(temp.path().join(dir)).expect("create test dir");
        }
        let db = tn_storage::open_db(temp.path().join("db"));
        let consensus_chain = ConsensusChain::new(temp.path().join("chain"), Committee::default())
            .expect("consensus chain");
        let batches: Vec<Batch> = (0..3_u8)
            .map(|i| Batch { transactions: vec![vec![i; 32]], ..Default::default() })
            .collect();
        for batch in &batches {
            db.insert::<NodeBatchesCache>(&batch.digest(), batch).expect("cache batch");
            db.insert::<OurNodeBatchesCache>(&batch.digest(), batch).expect("cache own batch");
        }
        let output = committed_output(&batches);
        consensus_chain.save_consensus_output(output.clone()).await.expect("save output");
        consensus_chain.persist_current().await.expect("persist pack");

        evict_committed_batches(&db, output.batch_digests());
        // removes have no tombstone, so wait for them to reach disk before reading
        db.sync_persist();

        for batch in &batches {
            let digest = batch.digest();
            assert_eq!(db.get::<NodeBatchesCache>(&digest).expect("read"), None);
            assert_eq!(db.get::<OurNodeBatchesCache>(&digest).expect("read"), None);
        }
        let served = consensus_chain.get_batches(0, output.batch_digests().iter()).await;
        assert_eq!(served, batches, "the pack must keep serving evicted batches");
    }

    /// Issue #1443: `process_output` evicts the output's batches from both batch caches and
    /// forwards the output to the engine.
    #[tokio::test]
    async fn process_output_evicts_committed_batches() -> eyre::Result<()> {
        use crate::{engine::TnBuilder, manager::node::tests::reth_config_and_db};
        use tn_config::{Config, KeyConfig};
        use tn_storage::mem_db::MemDatabase;
        use tn_test_utils::CommitteeFixture;
        use tn_types::BlsKeypair;

        let temp = TempDir::with_prefix("process_output_evicts")?;
        let datadir = temp.path().to_path_buf();
        let committee = CommitteeFixture::builder(MemDatabase::default).build().committee();
        let config = Config::default_for_test();
        let (node_config, reth_db) = reth_config_and_db(&config, &committee, &datadir)?;
        let keys =
            KeyConfig::new_with_testing_key(BlsKeypair::generate(&mut StdRng::seed_from_u64(1443)));
        std::fs::create_dir_all(datadir.join("db"))?;
        let db = tn_storage::open_db(datadir.join("db"));
        let builder = TnBuilder::new(node_config, config, reth_db);
        let mut manager = EpochManager::new(builder, datadir, db.clone(), keys, "test").await?;

        let batch = Batch { transactions: vec![vec![7; 32]], ..Default::default() };
        let digest = batch.digest();
        db.insert::<NodeBatchesCache>(&digest, &batch)?;
        db.insert::<OurNodeBatchesCache>(&digest, &batch)?;
        let output = committed_output(&[batch]);

        let (to_engine, mut engine_rx) = mpsc::channel(1);
        manager.process_output(&to_engine, output.clone()).await?;

        let forwarded = engine_rx.try_recv()?;
        assert_eq!(forwarded.number(), output.number(), "the engine must receive the output");
        assert_eq!(forwarded.batch_digests(), output.batch_digests());
        // removes have no tombstone, so wait for them to reach disk before reading
        db.sync_persist();
        assert_eq!(db.get::<NodeBatchesCache>(&digest)?, None);
        assert_eq!(db.get::<OurNodeBatchesCache>(&digest)?, None);
        Ok(())
    }

    /// A committed output at number 1 whose only certificate declares and carries `batches`.
    fn committed_output(batches: &[Batch]) -> ConsensusOutput {
        committed_output_by(Certificate::default().header().author().clone(), batches)
    }

    /// [`committed_output`] led by `author`: a pack whose committee holds `author` reads it back.
    fn committed_output_by(author: AuthorityIdentifier, batches: &[Batch]) -> ConsensusOutput {
        let mut leader = Certificate::default();
        let mut header = HeaderBuilder::from_header(leader.header()).author(author);
        for batch in batches {
            header = header.with_payload_batch(batch, 0);
        }
        leader.update_header_for_test(header.build());
        let sub_dag = CommittedSubDag::new(
            vec![leader.clone()],
            leader,
            1,
            ReputationScores::default(),
            None,
            EpochSeedChainValue::genesis_placeholder(),
        );
        ConsensusOutput::new(
            sub_dag,
            ConsensusHeader::default().digest(),
            1,
            false,
            batches.iter().map(|b| b.digest()).collect(),
            vec![CertifiedBatch { address: Address::ZERO, batches: batches.to_vec() }],
        )
    }

    /// Deterministic BLS public keys for anchor-resolution tests.
    fn resolve_test_keys(n: u8) -> Vec<BlsPublicKey> {
        (0..n)
            .map(|i| *tn_types::BlsKeypair::generate(&mut StdRng::from_seed([i + 1; 32])).public())
            .collect()
    }

    /// Epoch 0 resolves to a genesis filler carrying the committee, anchored on the default digest.
    #[tokio::test]
    async fn resolve_prior_epoch_zero_uses_filler() {
        let temp = TempDir::with_prefix("resolve_epoch0").expect("temp dir");
        let epochs = EpochRecordDb::open(temp.path()).expect("open epochs db");
        let committee = resolve_test_keys(4);
        let (rec, anchor) =
            resolve_prior_epoch_record(&epochs, 0, &committee).await.expect("epoch 0 filler");
        assert_eq!(rec.epoch, 0);
        assert_eq!(rec.committee, committee);
        assert_eq!(rec.next_committee, committee);
        assert_eq!(anchor, EpochDigest::default(), "epoch 0 anchors on the default digest");
    }

    /// A self-sealed prior record stored WITHOUT a certificate still releases the seed anchor (the
    /// post-fork uncertified-anchor open), and the anchor equals the record's own digest.
    #[tokio::test]
    async fn resolve_prior_epoch_uncertified_record_is_the_anchor() {
        let temp = TempDir::with_prefix("resolve_uncertified").expect("temp dir");
        let epochs = EpochRecordDb::open(temp.path()).expect("open epochs db");
        let committee = resolve_test_keys(4);
        // Records are appended contiguously from epoch 0; save 0 then 1, both uncertified.
        let rec0 = EpochRecord {
            epoch: 0,
            committee: committee.clone(),
            next_committee: committee.clone(),
            ..Default::default()
        };
        let rec1 = EpochRecord {
            epoch: 1,
            committee: committee.clone(),
            next_committee: committee.clone(),
            parent_hash: rec0.digest(),
            ..Default::default()
        };
        epochs.save_record(rec0).await.expect("save uncertified record 0");
        epochs.save_record(rec1.clone()).await.expect("save uncertified record 1");

        let (rec, anchor) = resolve_prior_epoch_record(&epochs, 2, &committee)
            .await
            .expect("resolve the uncertified epoch 1 record");
        assert_eq!(rec.digest(), rec1.digest());
        assert_eq!(anchor, rec1.digest(), "the anchor is the uncertified record's digest");
    }

    /// Opening epoch 3 with no record for epoch 2 is a corrupt/incomplete datadir: hard error.
    #[tokio::test]
    async fn resolve_prior_epoch_missing_record_hard_errors() {
        let temp = TempDir::with_prefix("resolve_missing").expect("temp dir");
        let epochs = EpochRecordDb::open(temp.path()).expect("open epochs db");
        let err = resolve_prior_epoch_record(&epochs, 3, &resolve_test_keys(4))
            .await
            .expect_err("a missing prior record must hard-error");
        assert!(
            err.to_string().contains("corrupted or incomplete datadir"),
            "unexpected error: {err}"
        );
    }

    /// Opening epoch 1 when only the dummy epoch-0 record exists (never the real one) is a corrupt
    /// datadir: the dummy is a bootstrap placeholder, not a sealed record.
    #[tokio::test]
    async fn resolve_prior_epoch_rejects_dummy_epoch0_as_real() {
        let temp = TempDir::with_prefix("resolve_dummy0").expect("temp dir");
        let epochs = EpochRecordDb::open(temp.path()).expect("open epochs db");
        let committee = resolve_test_keys(4);
        let dummy = EpochRecord {
            epoch: 0,
            committee: committee.clone(),
            next_committee: committee.clone(),
            ..Default::default()
        };
        epochs.save_dummy_epoch0(dummy).await.expect("seed dummy epoch 0");
        let err = resolve_prior_epoch_record(&epochs, 1, &committee)
            .await
            .expect_err("a dummy-only epoch 0 must hard-error");
        assert!(
            err.to_string().contains("dummy epoch 0 record not the real one"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn retry_provider_faults_halts_after_exhausting_attempts() {
        // Retry-then-halt: a persistent node-local provider fault is retried exactly
        // CLOSE_READ_ATTEMPTS times total, then surfaces as the Provider error for the caller
        // to escalate into a halt.
        let calls = Cell::new(0u32);
        let res: Result<(), StateReadError> = retry_provider_faults("test read", &(), |_| {
            calls.set(calls.get() + 1);
            ready(Err(StateReadError::Provider("mdbx i/o fault".into())))
        })
        .await;

        assert!(matches!(res, Err(StateReadError::Provider(_))), "exhaustion keeps the class");
        assert_eq!(calls.get(), CLOSE_READ_ATTEMPTS, "reads exactly CLOSE_READ_ATTEMPTS times");
    }

    #[tokio::test(start_paused = true)]
    async fn retry_provider_faults_recovers_from_transient_fault() {
        // A transient provider fault (fails once, then reads fine) must NOT halt the node: the
        // retry absorbs it and the successful value passes through.
        let calls = Cell::new(0u32);
        let res = retry_provider_faults("test read", &(), |_| {
            calls.set(calls.get() + 1);
            ready(if calls.get() == 1 {
                Err(StateReadError::Provider("transient i/o fault".into()))
            } else {
                Ok(7u64)
            })
        })
        .await;

        assert_eq!(res.expect("transient fault recovers"), 7);
        assert_eq!(calls.get(), 2, "one retry after the transient fault");
    }

    #[tokio::test(start_paused = true)]
    async fn retry_provider_faults_does_not_retry_chain_global() {
        // Chain-global failures are deterministic products of the pinned block - re-reading
        // cannot change them, so they return immediately for the caller's fail-open arm.
        let calls = Cell::new(0u32);
        let res: Result<(), StateReadError> = retry_provider_faults("test read", &(), |_| {
            calls.set(calls.get() + 1);
            ready(Err(StateReadError::ChainGlobal("contract absent".into())))
        })
        .await;

        assert!(matches!(res, Err(StateReadError::ChainGlobal(_))));
        assert_eq!(calls.get(), 1, "chain-global failures are never retried");
    }

    /// The retry policy under a REAL provider fault, driven through a production call site: the
    /// entry read's pin guard (`read_base_fees_for_entered_epoch`'s first retried read) against a
    /// header whose hash this node's DB cannot resolve. `RethEnv`'s pinned state-provider
    /// construction classifies an unresolvable pin as [`StateReadError::Provider`], so the retry
    /// absorbs two faults and the third surfaces under the call site's `wrap_err_with` context.
    ///
    /// The retry evidence here is real elapsed time — 2 x [`CLOSE_READ_RETRY_BACKOFF`] — so this
    /// test deliberately runs on a real clock. `#[tokio::test(start_paused = true)]` is not usable:
    /// a paused clock auto-advances past both backoffs (erasing the evidence), and its auto-advance
    /// only fires when the runtime has nothing else to poll, which a live `RethEnv` does not
    /// guarantee.
    ///
    /// The entry read's OTHER retried site ("epoch-entry base fees") is deliberately not covered
    /// by a fault test: it pins the very header the guard above already resolved, so a pin that
    /// faults there faults the guard first — there is no way to fail the second read without
    /// failing the first, and manufacturing one would mean adding a seam that production does not
    /// have.
    #[tokio::test]
    async fn entry_read_retries_a_real_provider_fault_then_halts() -> eyre::Result<()> {
        let genesis = test_genesis_with_consensus_registry(4);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let tmp_dir = TempDir::with_prefix("entry_read_provider_fault")?;
        let task_manager = TaskManager::new("entry read provider fault");
        let reth_env = RethEnv::new_for_temp_chain(chain, tmp_dir.path(), &task_manager, None)?;

        // a phantom pin: nothing in this node's DB resolves its hash, so state construction fails
        let phantom = SealedHeader::new(ExecHeader::default(), B256::random());
        let started = Instant::now();
        let err = read_base_fees_for_entered_epoch(&reth_env, 1, &phantom)
            .await
            .expect_err("an unresolvable pin must fail the entry read");
        let elapsed = started.elapsed();

        let msg = err.to_string();
        assert!(
            msg.contains(
                "failed to read the registry epoch record at epoch 1's pinned closing \
                 block 0"
            ),
            "the fault must surface under the call site's context: {msg}"
        );
        assert!(
            msg.contains(&format!("{:?}", phantom.hash())),
            "the context must name the pin's hash: {msg}"
        );
        assert!(
            elapsed >= CLOSE_READ_RETRY_BACKOFF * (CLOSE_READ_ATTEMPTS - 1),
            "an exhausted read must have slept through every backoff, took {elapsed:?}"
        );

        Ok(())
    }

    /// Pin stability across attempts: every attempt receives the IDENTICAL pin — the same object,
    /// not merely an equal value. This is the property the `pin` parameter exists to protect (a
    /// per-attempt re-resolve is exactly what would let successive attempts read different
    /// blocks), so it is asserted on pointer identity, which an `==` on a re-resolved-but-equal
    /// header would not catch.
    #[tokio::test(start_paused = true)]
    async fn retry_provider_faults_hands_every_attempt_the_same_pin() {
        let pin = SealedHeader::new(
            ExecHeader { number: 7, ..Default::default() },
            B256::repeat_byte(0x5a),
        );
        let seen: RefCell<Vec<(*const SealedHeader, B256)>> = RefCell::new(Vec::new());

        let res: Result<(), StateReadError> =
            retry_provider_faults("test read", &pin, |p: &SealedHeader| {
                seen.borrow_mut().push((std::ptr::from_ref(p), p.hash()));
                ready(Err(StateReadError::Provider("mdbx i/o fault".into())))
            })
            .await;

        assert!(matches!(res, Err(StateReadError::Provider(_))));
        let seen = seen.into_inner();
        assert_eq!(seen.len(), CLOSE_READ_ATTEMPTS as usize, "one pin per attempt");
        assert!(
            seen.iter().all(|&(ptr, hash)| ptr == std::ptr::from_ref(&pin) && hash == pin.hash()),
            "every attempt must receive the caller's pin object: {seen:?}"
        );
    }

    /// Metric plumbing THROUGH the retry helper: [`EpochMetrics::record_provider_fault_retry`]
    /// fires once per absorbed fault, labelled with the caller's `what`.
    ///
    /// An exhausted read emits `CLOSE_READ_ATTEMPTS - 1` retries, not `CLOSE_READ_ATTEMPTS`: the
    /// constant counts TOTAL attempts (first try + retries) and the final failure is escalated to
    /// the caller rather than retried.
    ///
    /// The recorder installs a thread-local, so the retry runs on a current-thread runtime driven
    /// from inside `metrics::with_local_recorder` — an async test would poll the future on a thread
    /// the guard never covered.
    #[test]
    fn retry_provider_faults_counts_each_retry_with_the_read_label() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("current-thread runtime");

        metrics::with_local_recorder(&recorder, || {
            let res: Result<(), StateReadError> =
                rt.block_on(retry_provider_faults("epoch-entry pin guard", &(), |_| {
                    ready(Err(StateReadError::Provider("mdbx i/o fault".into())))
                }));
            assert!(matches!(res, Err(StateReadError::Provider(_))));
        });

        let snapshot = snapshotter.snapshot().into_vec();
        let (key, _, _, value) = snapshot
            .iter()
            .find(|(key, ..)| key.key().name() == "tn_epoch.provider_fault_retries_total")
            .expect("the retry counter must be registered");
        assert!(
            matches!(value, DebugValue::Counter(n) if *n == (CLOSE_READ_ATTEMPTS - 1) as u64),
            "an exhausted read emits CLOSE_READ_ATTEMPTS - 1 retries, got {value:?}"
        );
        assert!(
            key.key().labels().any(|l| l.key() == "read" && l.value() == "epoch-entry pin guard"),
            "the counter must carry the caller's read label"
        );
    }

    /// A worker-count SHRINK through [`EpochBaseFees::apply`] — the direction no production call
    /// site currently takes, and the one the accumulator handles least gently.
    ///
    /// Every live boundary reaches `apply` with the count already truncated by
    /// `apply_close_time_fee_updates`, so the resize no-ops there; a shrink only lands here on the
    /// `close_epoch(None, ..)` recovery closes and the close-time chain-global fail-open (see
    /// `apply`'s doc). The struct's fields are `pub`, so the shape is asserted directly instead of
    /// behind a governance `setNumWorkers` that does not exist in the tree yet.
    ///
    /// Pins both halves of the contract: the truncation itself, and the residual the doc names —
    /// the removed slot is GONE, so a leftover batch attributed to it panics in
    /// [`GasAccumulator::inc_block`] rather than silently diverging the epoch's gas totals (the
    /// same tripwire `inc_block_after_shrink_panics` pins in `tn-types`).
    #[test]
    fn entry_apply_truncates_the_accumulator_on_a_worker_shrink() {
        let acc = GasAccumulator::new(2);
        acc.base_fee(0).set_base_fee(4_242);
        acc.base_fee(1).set_base_fee(9_099);
        // gas on the SURVIVING worker: `apply` resizes the slot vector, so this is the half of the
        // truncation that has to be preserved rather than dropped. Incrementing the removed worker
        // instead would assert nothing — its slot is gone, and worker 0's counters would read
        // `(0, 0, 0)` whatever `apply` did.
        acc.inc_block(0, 1_000_000, 30_000_000);

        // the entered epoch's closing block reports ONE worker: governance removed worker 1
        EpochBaseFees { num_workers: 1, fees: vec![7_777] }.apply(&acc);

        assert_eq!(acc.num_workers(), 1, "the accumulator truncates to the on-chain count");
        assert_eq!(acc.base_fee(0).base_fee(), 7_777, "the surviving worker takes the read fee");
        assert_eq!(
            acc.get_values(0),
            (1, 1_000_000, 30_000_000),
            "the surviving worker's gas counters are untouched by apply"
        );
    }

    /// The residual `apply`'s doc accepts: after the shrink above, a block attributed to the
    /// removed worker halts the node instead of landing in a slot that no longer exists.
    #[test]
    #[should_panic(expected = "worker id 1 out of range")]
    fn entry_apply_shrink_leaves_a_removed_worker_id_fatal() {
        let acc = GasAccumulator::new(2);
        EpochBaseFees { num_workers: 1, fees: vec![MIN_PROTOCOL_BASE_FEE] }.apply(&acc);
        acc.inc_block(1, 10, 20);
    }

    /// Keep-current arm of the close-time fail-open: a CHAIN-GLOBAL config-read failure
    /// (WorkerConfigs contract absent, the alloc-stripped-genesis trick) returns `Ok` and keeps
    /// the per-worker base fees, the worker count, and the accumulated gas untouched.
    ///
    /// Calls the inner [`apply_close_time_fee_updates`] at a genesis tip rather than the outer
    /// [`adjust_base_fees`] behind a real closing block: the closing block now records the same
    /// fees on-chain and is FATAL when `WorkerConfigs` is unreadable, so this fixture (which
    /// exists precisely to make that contract unreadable) can no longer produce one. Pinning the
    /// inner function keeps the coverage that matters — the fail-open arm still preserves fees
    /// and count — and it is also the shape a node whose tip predates this feature hits, where
    /// the closing block carries no recorded fees at all.
    #[tokio::test]
    async fn close_time_fee_updates_keep_fees_and_count_on_read_failure() -> eyre::Result<()> {
        // registry genesis WITHOUT the WorkerConfigs account: the config read is guaranteed to
        // fail chain-globally (call to codeless address succeeds with empty data -> decode fails)
        let mut genesis = test_genesis_with_consensus_registry(4);
        genesis.alloc.remove(&WORKER_CONFIGS_ADDRESS);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let tmp_dir = TempDir::with_prefix("adjust_fees_fail_open")?;
        let task_manager = TaskManager::new("adjust fees fail open");
        let reth_env =
            RethEnv::new_for_temp_chain(chain.clone(), tmp_dir.path(), &task_manager, None)?;
        let tip = reth_env.canonical_tip();

        // non-default fees, gas, and count on the accumulator
        let acc = GasAccumulator::new(2);
        acc.base_fee(0).set_base_fee(4_242);
        acc.base_fee(1).set_base_fee(9_099);
        acc.inc_block(0, 1_000_000, 30_000_000);
        acc.inc_block(1, 2_000_000, 30_000_000);

        // chain-global failure -> keep-current fail-open: Ok, everything untouched
        apply_close_time_fee_updates(&reth_env, &acc, &tip).await?;

        assert_eq!(acc.num_workers(), 2, "worker count unchanged");
        assert_eq!(acc.base_fee(0).base_fee(), 4_242, "worker 0 fee unchanged");
        assert_eq!(acc.base_fee(1).base_fee(), 9_099, "worker 1 fee unchanged");
        assert_eq!(acc.get_values(0), (1, 1_000_000, 30_000_000), "worker 0 gas unchanged");
        assert_eq!(acc.get_values(1), (1, 2_000_000, 30_000_000), "worker 1 gas unchanged");

        Ok(())
    }

    /// The identity read's fail-open arm follows the same classification: a CHAIN-GLOBAL failure
    /// there (ConsensusRegistry absent too) keeps fees and count and returns `Ok` without ever
    /// reaching the config read.
    #[tokio::test]
    async fn adjust_base_fees_keeps_fees_when_identity_read_fails_chain_global() -> eyre::Result<()>
    {
        // strip BOTH contracts: the identity read itself now fails chain-globally at the
        // genesis tip (no closing block needed - the read never resolves an epoch to check)
        let mut genesis = test_genesis_with_consensus_registry(4);
        genesis.alloc.remove(&WORKER_CONFIGS_ADDRESS);
        genesis.alloc.remove(&CONSENSUS_REGISTRY_ADDRESS);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let tmp_dir = TempDir::with_prefix("adjust_fees_identity_fail_open")?;
        let task_manager = TaskManager::new("adjust fees identity fail open");
        let reth_env = RethEnv::new_for_temp_chain(chain, tmp_dir.path(), &task_manager, None)?;

        let acc = GasAccumulator::new(2);
        acc.base_fee(0).set_base_fee(4_242);
        acc.base_fee(1).set_base_fee(9_099);
        acc.inc_block(0, 1_000_000, 30_000_000);

        adjust_base_fees(&reth_env, &acc).await?;

        assert_eq!(acc.num_workers(), 2, "worker count unchanged");
        assert_eq!(acc.base_fee(0).base_fee(), 4_242, "worker 0 fee unchanged");
        assert_eq!(acc.base_fee(1).base_fee(), 9_099, "worker 1 fee unchanged");
        assert_eq!(acc.get_values(0), (1, 1_000_000, 30_000_000), "worker 0 gas unchanged");

        Ok(())
    }

    /// Identity-violation arm: with the registry present but NO closing block executed, the
    /// canonical tip is genesis and the identity read succeeds with epoch 0's record
    /// (`blockHeight` 0), so `tip + 1 != blockHeight` and the guard halts the close with the
    /// descriptive error instead of pricing base fees off a non-closing block.
    #[tokio::test]
    async fn adjust_base_fees_errors_when_tip_is_not_a_closing_block() -> eyre::Result<()> {
        let genesis = test_genesis_with_consensus_registry(4);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let tmp_dir = TempDir::with_prefix("adjust_fees_identity_violation")?;
        let task_manager = TaskManager::new("adjust fees identity violation");
        let reth_env = RethEnv::new_for_temp_chain(chain, tmp_dir.path(), &task_manager, None)?;

        let acc = GasAccumulator::new(2);
        acc.base_fee(0).set_base_fee(4_242);

        let err = adjust_base_fees(&reth_env, &acc)
            .await
            .expect_err("non-closing tip must violate the close-time identity");
        assert!(
            err.to_string().contains("close-time base-fee identity violated"),
            "unexpected error: {err}"
        );

        // the guard trips before the config read, so fees stay untouched
        assert_eq!(acc.base_fee(0).base_fee(), 4_242, "worker 0 fee unchanged");

        Ok(())
    }

    /// Entry-read guard: `entered == 0` is rejected before any chain read — epoch 0 has no
    /// previous closing block, and its entry is seeded by `sync_num_workers_from_chain` instead.
    #[tokio::test]
    async fn entry_read_rejects_epoch_zero() -> eyre::Result<()> {
        let genesis = test_genesis_with_consensus_registry(4);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let tmp_dir = TempDir::with_prefix("entry_read_epoch_zero")?;
        let task_manager = TaskManager::new("entry read epoch zero");
        let reth_env =
            RethEnv::new_for_temp_chain(chain.clone(), tmp_dir.path(), &task_manager, None)?;

        let err = read_base_fees_for_entered_epoch(&reth_env, 0, &chain.sealed_genesis_header())
            .await
            .expect_err("epoch 0 has no previous closing block to read");
        assert!(
            err.to_string().contains("sync_num_workers_from_chain"),
            "error must point at the epoch-0 seeding path: {err}"
        );

        Ok(())
    }

    /// Entry-read guard: a header that is not the entered epoch's closing-block pin is rejected
    /// by the boundary predicate (the same `get_current_epoch_info_at_header` read the snapshot
    /// restore's entry-readiness precondition runs), naming the pin and what the registry
    /// actually reports.
    ///
    /// Genesis is such a header: the registry at it reports epoch 0 beginning at block 0, so a
    /// caller claiming it closes into epoch 1 trips both halves of the check.
    #[tokio::test]
    async fn entry_read_rejects_non_boundary_header() -> eyre::Result<()> {
        let genesis = test_genesis_with_consensus_registry(4);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let tmp_dir = TempDir::with_prefix("entry_read_non_boundary")?;
        let task_manager = TaskManager::new("entry read non boundary");
        let reth_env =
            RethEnv::new_for_temp_chain(chain.clone(), tmp_dir.path(), &task_manager, None)?;

        let genesis_header = chain.sealed_genesis_header();
        let err = read_base_fees_for_entered_epoch(&reth_env, 1, &genesis_header)
            .await
            .expect_err("a non-boundary header must fail the pin check");
        let msg = err.to_string();
        assert!(msg.contains("closing-block pin"), "error must name the pin: {msg}");
        assert!(msg.contains("reports epoch 0"), "error must name the registry's view: {msg}");
        assert!(msg.contains("expected epoch 1"), "error must name the expected epoch: {msg}");

        Ok(())
    }

    /// The pin guard's SECOND disjunct alone: the registry at the pin reports the RIGHT epoch but
    /// the wrong first block, so `epoch_at_pin == entered` and only
    /// `epoch_info.blockHeight != closing_header.number + 1` rejects the header.
    ///
    /// The sibling test above trips both halves at once (genesis reports epoch 0 for a caller
    /// claiming epoch 1), so deleting the `blockHeight` comparison would leave it green. This one
    /// isolates the comparison, and the reachable shape is `closing + 1` UPWARD, not `closing - 1`:
    /// one block before the boundary the registry still reports `entered - 1`, which is the first
    /// disjunct again. One block after, the registry has already crossed to `entered` and only its
    /// `blockHeight` (still the boundary's `closing + 1`) disagrees.
    ///
    /// The assertions therefore pin the epoch/block PAIR the mismatch produces — reported and
    /// expected epochs equal, reported and expected first blocks one apart — which the three
    /// substrings the sibling asserts cannot discriminate (all four come from one format string).
    /// The genuine pin is exercised in the same fixture so a broken boundary cannot masquerade as
    /// the guard firing.
    #[tokio::test]
    async fn entry_read_rejects_a_post_boundary_pin_on_block_height_alone() -> eyre::Result<()> {
        let genesis = test_genesis_with_consensus_registry(4);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let tmp_dir = TempDir::with_prefix("entry_read_post_boundary_pin")?;
        let task_manager = TaskManager::new("entry read post boundary pin");
        let acc = GasAccumulator::new(1);
        let reth_env = RethEnv::new_for_temp_chain(
            chain.clone(),
            tmp_dir.path(),
            &task_manager,
            Some(acc.clone()),
        )?;

        // block 1 genuinely closes epoch 0: the registry now reports epoch 1 beginning at block 2
        let closing = execute_worker_block(
            &reth_env,
            &acc,
            chain.sealed_genesis_header(),
            &consensus_output_for_tests(1, 0, 1, true),
            MIN_PROTOCOL_BASE_FEE,
            0,
            vec![],
        )?;
        assert_eq!(reth_env.epoch_state_from_canonical_tip()?.epoch, 1, "epoch 0 must have closed");

        // fixture guard: the real pin is accepted, so the boundary below is genuine
        read_base_fees_for_entered_epoch(&reth_env, 1, &closing)
            .await
            .expect("the genuine closing block must pass the pin guard");

        // block 2 is epoch 1's FIRST block: same epoch at the pin, first block now one too low
        let after = execute_worker_block(
            &reth_env,
            &acc,
            closing.clone(),
            &consensus_output_for_tests(1, 1, 2, false),
            MIN_PROTOCOL_BASE_FEE,
            0,
            vec![],
        )?;
        assert_eq!(after.number, closing.number + 1);

        let err = read_base_fees_for_entered_epoch(&reth_env, 1, &after)
            .await
            .expect_err("a pin one block past the boundary must fail the blockHeight comparison");
        let msg = err.to_string();
        assert!(
            msg.contains("reports epoch 1 beginning at block 2"),
            "the registry must report the EXPECTED epoch at the pin (first disjunct silent): {msg}"
        );
        assert!(
            msg.contains("expected epoch 1 beginning at block 3"),
            "only the first-block half may disagree: {msg}"
        );

        Ok(())
    }

    /// The entry read's fee-mapping halt: an `Eip1559` row whose `data` word exceeds `u64::MAX`
    /// aborts the entry instead of truncating an arbitrary word into a consensus-critical base fee.
    ///
    /// The arm is a TRIPWIRE, unreachable on a canonical chain: the pin guard forces a genuine
    /// closing block, and that block's `record_next_epoch_base_fees` runs in `finish` — after user
    /// transactions — rewriting EVERY `Eip1559` row's word with a `u64`, so a poison landed by
    /// governance in the closing block is overwritten before the entry can read it. Reaching the
    /// arm therefore means FORGING a boundary pin, exactly as the snapshot side's
    /// `entry_readiness_rejects_poisoned_eip1559_data_word` does.
    ///
    /// The forge differs from the snapshot side's because the seams differ. That test imports a
    /// pack, so it can hand the restorer a synthetic header carrying the poisoned block's state
    /// ROOT. A live `RethEnv` resolves pinned state by block HASH out of its own DB, so a header
    /// with an invented hash resolves nothing (that is the `Provider` fault the retry test drives).
    /// The forge here instead keeps the poisoned block's real hash — so the DB serves its state —
    /// and rewrites only the header's `number` down to the genuine closing block's, which is what
    /// keeps the registry's `blockHeight == pin + 1` boundary claim intact. Header provenance is
    /// outside this read's trust boundary either way; the WORD check is what catches the shape.
    ///
    /// Asserts all FOUR fields the wrapper carries — worker id, entered epoch, and the PIN's own
    /// block number and hash — the last two being why the forge is visible in the message at all
    /// (the pin reports block 1 while its state comes from block 2).
    #[tokio::test]
    async fn entry_read_halts_on_an_oversized_eip1559_data_word() -> eyre::Result<()> {
        const TARGET_GAS: u64 = 1_000_000;
        // `u64::MAX + 1`: one past what a base fee can be, still far inside a `uint184`. Held as
        // decimal text and parsed at the call site so the row's own `U184` type is inferred — this
        // crate has no direct `alloy` dependency to name it with.
        const POISON: &str = "18446744073709551616";

        let genesis = test_genesis_with_consensus_registry_and_workers(4, vec![(0u8, TARGET_GAS)]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let tmp_dir = TempDir::with_prefix("entry_read_poisoned_word")?;
        let task_manager = TaskManager::new("entry read poisoned word");
        let acc = GasAccumulator::new(1);
        let reth_env = RethEnv::new_for_temp_chain(
            chain.clone(),
            tmp_dir.path(),
            &task_manager,
            Some(acc.clone()),
        )?;

        // block 1 closes epoch 0; the close itself records a sane word for worker 0
        let closing = execute_worker_block(
            &reth_env,
            &acc,
            chain.sealed_genesis_header(),
            &consensus_output_for_tests(1, 0, 1, true),
            MIN_PROTOCOL_BASE_FEE,
            0,
            vec![],
        )?;
        let (_, entries) = read_worker_config_entries_at(&reth_env, closing.hash())?;
        assert!(
            entries[0].data.to::<u64>() >= MIN_PROTOCOL_BASE_FEE,
            "fixture: the close must have recorded a sane word, which is why the poison cannot \
             ride the closing block itself"
        );

        // block 2 (mid-epoch-1): the owner rewrites worker 0's row with an oversized word; no
        // close runs here, so nothing rewrites it back
        let mut governance = governance_owner_factory();
        let poison_tx = governance.create_eip1559_encoded(
            chain.clone(),
            None,
            u128::from(MIN_PROTOCOL_BASE_FEE) * 2,
            Some(WORKER_CONFIGS_ADDRESS),
            U256::ZERO,
            WorkerConfigs::setWorkerConfigCall {
                workerId: 0,
                strategy: 0,
                value: TARGET_GAS,
                data: POISON.parse().expect("u64::MAX + 1 fits a uint184"),
            }
            .abi_encode()
            .into(),
        );
        let poisoned = execute_worker_block(
            &reth_env,
            &acc,
            closing.clone(),
            &consensus_output_for_tests(1, 1, 2, false),
            MIN_PROTOCOL_BASE_FEE,
            0,
            vec![poison_tx],
        )?;
        let (_, entries) = read_worker_config_entries_at(&reth_env, poisoned.hash())?;
        assert_eq!(
            entries[0].data.to_string(),
            POISON,
            "fixture: the owner tx must land the oversized word"
        );
        assert!(
            matches!(entries[0].config, WorkerFeeConfig::Eip1559 { .. }),
            "fixture: the poisoned row must still decode as EIP-1559"
        );

        // forge the boundary pin: the poisoned block's real HASH (so its state resolves) under the
        // genuine closing block's NUMBER (so `blockHeight == pin + 1` still holds)
        let mut forged = poisoned.header().clone();
        forged.number = closing.number;
        let forged = SealedHeader::new(forged, poisoned.hash());

        let err = read_base_fees_for_entered_epoch(&reth_env, 1, &forged)
            .await
            .expect_err("an oversized EIP-1559 word must halt the entry read");
        let msg = err.to_string();
        assert!(msg.contains("worker 0"), "must name the worker: {msg}");
        assert!(msg.contains("epoch 1's entry base fee"), "must name the entered epoch: {msg}");
        assert!(
            msg.contains(&format!("pinned closing block {}", closing.number)),
            "must name the PIN's block number: {msg}"
        );
        assert!(
            msg.contains(&format!("{:?}", poisoned.hash())),
            "must name the pin's block hash: {msg}"
        );
        assert!(msg.contains("exceeds u64::MAX"), "must name the oversized word: {msg}");

        Ok(())
    }

    /// Build one worker block on `parent` carrying `base_fee` and `txs`, execute it (running
    /// the epoch-closing system calls when `output` is flagged), commit it as the canonical +
    /// finalized tip, and mirror the engine's post-execution accounting by folding the executed
    /// header's gas into `acc`.
    ///
    /// The `inc_block` AFTER execution is the production ordering (`tn_engine`'s
    /// payload builder): for an epoch-closing block it means the closing system calls read the
    /// accumulator WITHOUT this block's own gas — the executor folds that gas in itself.
    fn execute_worker_block(
        reth_env: &RethEnv,
        acc: &GasAccumulator,
        parent: SealedHeader,
        output: &ConsensusOutput,
        base_fee: u64,
        worker_id: WorkerId,
        txs: Vec<Vec<u8>>,
    ) -> eyre::Result<SealedHeader> {
        let gas_limit = parent.gas_limit;
        let payload = TNPayload::new(
            parent,
            Address::random(),
            0,
            B256::random(),
            output,
            B256::ZERO,
            base_fee,
            gas_limit,
            B256::random(),
            worker_id,
        );
        let block = execute_payload_and_update_canonical_chain(reth_env, payload, txs)?;
        let header = block.recovered_block.clone_sealed_header();
        acc.inc_block(worker_id, header.gas_used, header.gas_limit);
        Ok(header)
    }

    /// CROSS-LAYER CAPSTONE: the three production computations of a worker's next-epoch base
    /// fee agree bit-identically at every epoch close:
    ///
    ///  (a) the on-chain `WorkerConfigs.data` word the closing block's 4th system call records
    ///      (`record_next_epoch_base_fees` in `tn-reth`), read back at the closing block's
    ///      state through the production decode seam;
    ///  (b) the PRODUCTION ENTRY READ every node runs ([`read_base_fees_for_entered_epoch`]),
    ///      pinned to the same closing block;
    ///  (c) the live producer's close-time accumulator update ([`adjust_base_fees`]);
    ///
    /// each pinned against an independent [`next_base_fee_for_config`] oracle computed from raw
    /// header gas and the epoch's entry fee. This equality is a consensus invariant: the batch
    /// validator snapshots one entry fee per epoch and compares for EXACT equality, so a
    /// one-wei divergence between any two of these seams rejects every peer batch for a whole
    /// epoch. (b) is a read of (a) through the production interpretation seam
    /// (`entry_fee_for_worker`), so the load-bearing equalities are write == oracle and
    /// read == write == close-time adjust — the entry can only install what the close recorded.
    ///
    /// Drives TWO real epoch closes over one chain (worker 0 `Eip1559 { target_gas: 1M }`,
    /// worker 1 `Static` — a mixed strategy set), with genuine per-worker user-tx gas and real
    /// transfers in BOTH closing blocks so the closing block's own-gas fold-in is exercised at
    /// each boundary. Fixture guards pin that the eip1559 fee moves away from MIN, from the
    /// epoch's entry fee, AND from the value computed without the closing block's own gas — a
    /// wrong fee source, a dropped total, or an off-by-one-block gas fold all fail loudly.
    ///
    /// Epoch 0 runs at a preloaded `START_FEE` (accumulator slot and epoch-0 block headers
    /// carry the same value — the input-consistency production guarantees by pricing batches
    /// from the accumulator), standing in for any epoch N with a real fee so the ±12.5% moves
    /// are exercised at full scale rather than clamping at the floor or degenerating to MIN±1.
    /// `START_FEE` is twice [`MIN_PROTOCOL_BASE_FEE`] plus a margin, so both one-eighth falls
    /// stay above the floor in every build. The second boundary is fully organic: epoch 1 runs
    /// at the fee the FIRST close wrote on-chain, so boundary 2 starts from a written fee, not
    /// genesis defaults.
    #[tokio::test]
    async fn close_record_adjust_and_entry_read_agree_across_boundaries() -> eyre::Result<()> {
        const TARGET_GAS: u64 = 1_000_000;
        const START_FEE: u64 = 2 * MIN_PROTOCOL_BASE_FEE + 1_000_000;
        const STATIC_FEE: u64 = 12_345;
        // above every block's base fee here: `START_FEE` and the fees it falls to,
        // `MIN_PROTOCOL_BASE_FEE` and `STATIC_FEE`
        const TX_GAS_PRICE: u128 = 2 * START_FEE as u128;
        let cfg0 = WorkerFeeConfig::Eip1559 { target_gas: TARGET_GAS };

        // fund an EOA so every epoch (and both closing blocks) carries real user-tx gas
        let mut sender = TransactionFactory::new_random_from_seed(&mut StdRng::seed_from_u64(913));
        let genesis = test_genesis_with_consensus_registry_and_workers(
            4,
            vec![(0u8, TARGET_GAS), (1u8, STATIC_FEE)],
        )
        .extend_accounts([(
            sender.address(),
            GenesisAccount::default().with_balance(U256::from(1_000_000_000_000_000_000_u64)),
        )]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let tmp_dir = TempDir::with_prefix("cross_layer_fee_agreement")?;
        let task_manager = TaskManager::new("cross layer fee agreement");
        let recipient = Address::repeat_byte(0xab);
        let mut transfer = |chain: &Arc<RethChainSpec>| {
            sender.create_eip1559_encoded(
                chain.clone(),
                None,
                TX_GAS_PRICE,
                Some(recipient),
                U256::from(1),
                Default::default(),
            )
        };

        // the LIVE accumulator, shared with the block executor (wired into the EVM config so
        // the closing block's record reads exactly this state)
        let acc = GasAccumulator::new(1);
        let reth_env = RethEnv::new_for_temp_chain(
            chain.clone(),
            tmp_dir.path(),
            &task_manager,
            Some(acc.clone()),
        )?;

        // epoch-0 entry: size the accumulator from genesis WorkerConfigs state (the production
        // epoch-0 entry seam), then preload worker 0's stand-in entry fee; worker 1 keeps MIN
        sync_num_workers_from_chain(&reth_env, &acc, 0).await?;
        assert_eq!(acc.num_workers(), 2, "accumulator sized from the on-chain worker count");
        acc.base_fee(0).set_base_fee(START_FEE);

        // ceremony genesis deploys WorkerConfigs with every data word unwritten
        let (_, entries) =
            read_worker_config_entries_at(&reth_env, chain.sealed_genesis_header().hash())?;
        assert!(entries[0].data.is_zero(), "no close has recorded a fee yet");
        assert!(entries[1].data.is_zero(), "no close has recorded a fee yet");

        // ----- epoch 0: worker 0 produces (fee START_FEE), worker 1 produces (fee MIN) -----
        let out1 = consensus_output_for_tests(1, 0, 1, false);
        let h1 = execute_worker_block(
            &reth_env,
            &acc,
            chain.sealed_genesis_header(),
            &out1,
            START_FEE,
            0,
            vec![transfer(&chain), transfer(&chain)],
        )?;
        assert!(h1.gas_used > 0, "worker 0's epoch-0 block must carry real gas");

        let out2 = consensus_output_for_tests(2, 0, 2, false);
        let h2 = execute_worker_block(
            &reth_env,
            &acc,
            h1.clone(),
            &out2,
            MIN_PROTOCOL_BASE_FEE,
            1,
            vec![transfer(&chain)],
        )?;
        assert!(h2.gas_used > 0, "worker 1's epoch-0 block must carry real gas");

        // the closing block: worker 0, epoch-close flagged, with real transfers riding it
        let out3 = consensus_output_for_tests(3, 0, 3, true);
        let h3 = execute_worker_block(
            &reth_env,
            &acc,
            h2.clone(),
            &out3,
            START_FEE,
            0,
            vec![transfer(&chain), transfer(&chain)],
        )?;
        assert!(h3.gas_used > 0, "the closing block must carry its own user-tx gas");
        assert_eq!(reth_env.epoch_state_from_canonical_tip()?.epoch, 1, "epoch 0 closed");

        // independent oracle for boundary 1: the ONE formula over the entry fee and the
        // epoch's total worker-0 gas INCLUDING the closing block's own
        let epoch0_gas_w0 = h1.gas_used + h3.gas_used;
        let oracle_1 = next_base_fee_for_config(cfg0, START_FEE, epoch0_gas_w0);
        // fixture guards: the value discriminates a MIN write, a no-op write, and a total
        // that dropped the closing block's own gas
        assert_ne!(oracle_1, MIN_PROTOCOL_BASE_FEE, "fixture: fee must move off MIN");
        assert_ne!(oracle_1, START_FEE, "fixture: fee must move off the entry fee");
        assert_ne!(
            oracle_1,
            next_base_fee_for_config(cfg0, START_FEE, h1.gas_used),
            "fixture: the closing block's own gas must change the priced fee",
        );

        // live totals at the close (before clear): also the scan-equivalence reference
        let (_, live_gas_w0, _) = acc.get_values(0);
        let (_, live_gas_w1, _) = acc.get_values(1);
        assert_eq!(live_gas_w0, epoch0_gas_w0, "inc_block total = header gas total");
        assert_eq!(live_gas_w1, h2.gas_used);

        // (c) the live producer's close-time update over the shared accumulator
        adjust_base_fees(&reth_env, &acc).await?;
        let close_time_w0 = acc.base_fee(0).base_fee();
        let close_time_w1 = acc.base_fee(1).base_fee();

        // (a) the on-chain record at the closing block's state
        let (num_workers, entries) = read_worker_config_entries_at(&reth_env, h3.hash())?;
        assert_eq!(num_workers, 2);
        assert_eq!(entries[0].config, cfg0, "strategy survives the data write");
        assert_eq!(entries[1].config, WorkerFeeConfig::Static { fee: STATIC_FEE });
        assert!(entries[1].data.is_zero(), "a static worker's data word is never written");
        let recorded_w0 = entries[0].data.to::<u64>();

        // (b) the production entry read every node runs, pinned to the same closing block.
        // (No scan-vs-accumulator gas pin remains: the derivation's whole-epoch header scan is
        // gone, and inc_block ≡ header gas is already pinned directly above.)
        let read_1 = read_base_fees_for_entered_epoch(&reth_env, 1, &h3).await?;
        assert_eq!(read_1.num_workers, 2);

        // THE EQUALITY at boundary 1: (a) == (b) == (c) == oracle, per worker
        assert_eq!(recorded_w0, oracle_1, "(a) on-chain record != oracle");
        assert_eq!(read_1.fees[0], oracle_1, "(b) entry read != oracle");
        assert_eq!(close_time_w0, oracle_1, "(c) close-time accumulator != oracle");
        assert_eq!(read_1.fees[1], STATIC_FEE, "(b) static worker != configured fee");
        assert_eq!(close_time_w1, STATIC_FEE, "(c) static worker != configured fee");

        // enter epoch 1 exactly as production: clear the epoch's gas, then read+apply —
        // which must rewrite the very fees the close-time update left in place
        acc.clear();
        read_1.apply(&acc);
        assert_eq!(acc.base_fee(0).base_fee(), oracle_1, "entry apply rewrites the close value");
        assert_eq!(acc.base_fee(1).base_fee(), STATIC_FEE);

        // ----- epoch 1: runs at the fee the first close WROTE (not genesis defaults) -----
        let fee_epoch1 = acc.base_fee(0).base_fee();
        let out4 = consensus_output_for_tests(1, 1, 4, false);
        let h4 = execute_worker_block(
            &reth_env,
            &acc,
            h3.clone(),
            &out4,
            fee_epoch1,
            0,
            vec![transfer(&chain), transfer(&chain)],
        )?;
        assert!(h4.gas_used > 0);

        let out5 = consensus_output_for_tests(2, 1, 5, false);
        let h5 = execute_worker_block(
            &reth_env,
            &acc,
            h4.clone(),
            &out5,
            STATIC_FEE,
            1,
            vec![transfer(&chain)],
        )?;
        assert!(h5.gas_used > 0);

        // epoch 1's closing block, again carrying real user-tx gas of its own
        let out6 = consensus_output_for_tests(3, 1, 6, true);
        let h6 = execute_worker_block(
            &reth_env,
            &acc,
            h5.clone(),
            &out6,
            fee_epoch1,
            0,
            vec![transfer(&chain), transfer(&chain)],
        )?;
        assert!(h6.gas_used > 0, "the second closing block must carry its own user-tx gas");
        assert_eq!(reth_env.epoch_state_from_canonical_tip()?.epoch, 2, "epoch 1 closed");

        // independent oracle for boundary 2, folded from the WRITTEN boundary-1 fee
        let epoch1_gas_w0 = h4.gas_used + h6.gas_used;
        let oracle_2 = next_base_fee_for_config(cfg0, oracle_1, epoch1_gas_w0);
        assert_ne!(oracle_2, oracle_1, "fixture: the second boundary must move the fee again");
        assert_ne!(oracle_2, MIN_PROTOCOL_BASE_FEE);
        assert_ne!(
            oracle_2,
            next_base_fee_for_config(cfg0, oracle_1, h4.gas_used),
            "fixture: the second closing block's own gas must change the priced fee",
        );

        let (_, live_gas_w0_e1, _) = acc.get_values(0);
        let (_, live_gas_w1_e1, _) = acc.get_values(1);
        assert_eq!(live_gas_w0_e1, epoch1_gas_w0);
        assert_eq!(live_gas_w1_e1, h5.gas_used);

        // (c) at boundary 2
        adjust_base_fees(&reth_env, &acc).await?;

        // (a) at boundary 2
        let (num_workers, entries) = read_worker_config_entries_at(&reth_env, h6.hash())?;
        assert_eq!(num_workers, 2);
        assert!(entries[1].data.is_zero(), "static worker still never written");

        // (b) at boundary 2
        let read_2 = read_base_fees_for_entered_epoch(&reth_env, 2, &h6).await?;
        assert_eq!(read_2.num_workers, 2);

        // THE EQUALITY at boundary 2 — starting from a written fee, not genesis defaults
        assert_eq!(entries[0].data.to::<u64>(), oracle_2, "(a) on-chain record != oracle");
        assert_eq!(read_2.fees[0], oracle_2, "(b) entry read != oracle");
        assert_eq!(acc.base_fee(0).base_fee(), oracle_2, "(c) close-time accumulator != oracle");
        assert_eq!(read_2.fees[1], STATIC_FEE);
        assert_eq!(acc.base_fee(1).base_fee(), STATIC_FEE);

        Ok(())
    }

    /// On the live adiri testnet EVERY epoch close takes the legacy pre-fork path: the deployed
    /// registry still carries the pre-fork code, so `apply_closing_epoch_contract_call` routes to
    /// the two-call legacy sequence, which has no fourth system call and never writes the
    /// per-worker `WorkerConfigs.data` word. The production entry read every node runs at the
    /// next epoch ([`read_base_fees_for_entered_epoch`]) therefore sees a zero word and floors it
    /// to `MIN_PROTOCOL_BASE_FEE` through `entry_fee_for_worker`, whose doc names that floor an
    /// empirical fact about adiri (no governance write has moved a worker's fee off the protocol
    /// minimum), NOT a structural identity.
    ///
    /// Threat: a change to the legacy close that starts recording a fee word, or a governance
    /// write to `WorkerConfigs` landing before the fork, changes every adiri node's entry fee
    /// with no failing test. The `data.is_zero()` assert below is the positive control for the
    /// first half: it fails the moment the legacy close writes the word. The MIN pin is the
    /// decision from issues #1106/#1122: a zero word maps to the protocol minimum on entry, and
    /// this test is the one place the LIVE pre-fork path is held to it.
    ///
    /// Drives ONE legacy close directly off the committed adiri genesis (`tn_types::test_genesis`
    /// embeds `chain-configs/testnet/genesis.yaml`: pre-fork registry plus a `WorkerConfigs`
    /// deployment with exactly one worker, `Eip1559 { target_gas: u64::MAX }`, data word zero)
    /// and pins the entry read to the closing header: the pre-fork `concludeEpoch` bumps
    /// `currentEpoch` 0 -> 1 and stamps `blockHeight = closing.number + 1`, so the pin guard in
    /// [`read_base_fees_for_entered_epoch`] accepts the header and the read must return exactly
    /// `[MIN_PROTOCOL_BASE_FEE]`.
    #[cfg(feature = "adiri")]
    #[tokio::test]
    async fn prefork_legacy_close_enters_the_next_epoch_at_the_min_fee() -> eyre::Result<()> {
        // the committed adiri genesis: pre-fork registry code + pre-fork WorkerConfigs state
        let chain: Arc<RethChainSpec> = Arc::new(tn_types::test_genesis().into());
        let tmp_dir = TempDir::with_prefix("prefork_min_entry_fee")?;
        let task_manager = TaskManager::new("prefork min entry fee");
        let reth_env =
            RethEnv::new_for_temp_chain(chain.clone(), tmp_dir.path(), &task_manager, None)?;

        // ONE legacy epoch close directly off genesis; the registry's pre-fork code hash routes
        // the boundary through apply_closing_epoch_contract_call_legacy
        let output = consensus_output_for_tests(2, 0, 1, true);
        let payload = TNPayload::new_for_test(chain.sealed_genesis_header(), &output);
        let block = execute_payload_and_update_canonical_chain(&reth_env, payload, vec![])?;
        let h = block.recovered_block.clone_sealed_header();

        // positive controls at the closing block: one worker, still EIP-1559, and the data word
        // UNWRITTEN. The zero-assert is the control that fails if the legacy close ever starts
        // writing the fee word.
        let (num_workers, entries) = read_worker_config_entries_at(&reth_env, h.hash())?;
        assert_eq!(num_workers, 1, "the committed adiri genesis deploys a single worker");
        assert_eq!(
            entries[0].config,
            WorkerFeeConfig::Eip1559 { target_gas: u64::MAX },
            "the committed adiri genesis configures worker 0 as EIP-1559"
        );
        assert!(
            entries[0].data.is_zero(),
            "the legacy close must leave the worker data word unwritten"
        );

        // the LIVE entry read, pinned to the closing header: epoch 1 begins at h.number + 1
        let read = read_base_fees_for_entered_epoch(&reth_env, 1, &h).await?;
        assert_eq!(read.num_workers, 1, "entry read must see the single worker");
        assert_eq!(
            read.fees,
            vec![MIN_PROTOCOL_BASE_FEE],
            "a zero word maps to the protocol minimum on entry (#1106/#1122)"
        );

        Ok(())
    }

    #[test]
    fn test_check_output_continuity() {
        // stale: anything at or below the last forwarded number
        assert_eq!(check_output_continuity(5, 0), OutputContinuity::Stale);
        assert_eq!(check_output_continuity(5, 4), OutputContinuity::Stale);
        assert_eq!(check_output_continuity(5, 5), OutputContinuity::Stale);
        // next: exactly one past
        assert_eq!(check_output_continuity(5, 6), OutputContinuity::Next);
        // genesis: nothing forwarded yet, first output is number 1
        assert_eq!(check_output_continuity(0, 1), OutputContinuity::Next);
        // gap: anything further ahead
        assert_eq!(check_output_continuity(5, 7), OutputContinuity::Gap);
        assert_eq!(check_output_continuity(5, u64::MAX), OutputContinuity::Gap);
        // overflow safety at the top of the range
        assert_eq!(check_output_continuity(u64::MAX, u64::MAX), OutputContinuity::Stale);
    }

    /// Only a quorum-sealing worker without a running proposer is denied a batch builder.
    #[test]
    fn test_produces_batches_for_every_membership_and_mode() {
        let cases = [
            // an active member runs its proposer, so its sealed batches can be reported
            (true, NodeMode::CvvActive, true),
            // an inactive member has no proposer to report sealed batches to
            (true, NodeMode::CvvInactive, false),
            // a member vetoed to observer by a newer epoch record has no proposer either
            (true, NodeMode::Observer, false),
            // non-members forward accepted transactions, whatever mode carried over
            (false, NodeMode::CvvActive, true),
            (false, NodeMode::CvvInactive, true),
            (false, NodeMode::Observer, true),
        ];
        for (in_committee, mode, expected) in cases {
            assert_eq!(
                produces_batches(in_committee, starts_proposer(mode)),
                expected,
                "in_committee={in_committee} mode={mode:?}"
            );
        }
    }

    /// The close-time identity check is counted: `mismatch` when the canonical tip is not a
    /// closing block (genesis), `ok` once epoch 0's closing block executed. A chain-global failure
    /// of the epoch-info read behind it compares nothing and counts nothing. What the check does
    /// on a mismatch is unchanged: the close still errors.
    ///
    /// The recorder installs a thread-local, so the closes run on a current-thread runtime driven
    /// from inside `metrics::with_local_recorder`.
    #[test]
    fn the_close_time_identity_check_is_counted() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");
        let closes = async {
            let task_manager = TaskManager::new("close identity counter");
            let chain: Arc<RethChainSpec> =
                Arc::new(test_genesis_with_consensus_registry(4).into());
            let tmp_dir = TempDir::with_prefix("close_identity_counter")?;
            let reth_env = RethEnv::new_for_temp_chain(chain, tmp_dir.path(), &task_manager, None)?;
            let acc = GasAccumulator::new(1);
            let err = adjust_base_fees(&reth_env, &acc)
                .await
                .expect_err("genesis is not a closing block");
            eyre::ensure!(
                err.to_string().contains("close-time base-fee identity violated"),
                "unexpected error: {err}"
            );
            let genesis = reth_env
                .sealed_header_by_number(0)?
                .ok_or_else(|| eyre::eyre!("the genesis header"))?;
            execute_worker_block(
                &reth_env,
                &acc,
                genesis,
                &consensus_output_for_tests(1, 0, 1, true),
                MIN_PROTOCOL_BASE_FEE,
                0,
                vec![],
            )?;
            adjust_base_fees(&reth_env, &acc).await?;

            // both contracts stripped: the identity read fails chain-globally and is not counted
            let mut genesis = test_genesis_with_consensus_registry(4);
            genesis.alloc.remove(&WORKER_CONFIGS_ADDRESS);
            genesis.alloc.remove(&CONSENSUS_REGISTRY_ADDRESS);
            let stripped_dir = TempDir::with_prefix("close_identity_counter_stripped")?;
            let stripped = RethEnv::new_for_temp_chain(
                Arc::new(genesis.into()),
                stripped_dir.path(),
                &task_manager,
                None,
            )?;
            adjust_base_fees(&stripped, &GasAccumulator::new(1)).await?;
            Ok::<_, eyre::Report>(())
        };
        metrics::with_local_recorder(&recorder, || rt.block_on(closes)).expect("the closes");

        let snapshot = snapshotter.snapshot().into_vec();
        let count = |result: &str| {
            snapshot
                .iter()
                .find(|(key, ..)| {
                    key.key().name() == "tn_epoch.epoch_close_identity_check_total"
                        && key.key().labels().any(|l| l.key() == "result" && l.value() == result)
                })
                .and_then(|(_, _, _, value)| match value {
                    DebugValue::Counter(n) => Some(*n),
                    _ => None,
                })
        };
        assert_eq!(count("mismatch"), Some(1));
        assert_eq!(count("ok"), Some(1));
    }

    /// The epoch entry accepts a record built the way the close builds it against the pin the
    /// entry reads from the registry: epoch 0's closing block executed from a closing output with
    /// the output digest as its beacon root (as the engine passes it), and record 0 committing
    /// that block and that output. The pin (`blockHeight - 1`) is that block and carries every
    /// marker the entry compares.
    #[tokio::test]
    async fn epoch_entry_accepts_a_genuine_record_against_the_registry_pin() -> eyre::Result<()> {
        let temp = TempDir::with_prefix("entry_genuine_record")?;
        let config = tn_config::Config::default_for_test_with_genesis(
            test_genesis_with_consensus_registry(4),
        );
        let (mut manager, engine, reth_env, _tasks, _committee) =
            manager_with_engine_on(&temp, None, config).await?;
        let genesis = reth_env
            .sealed_header_by_number(0)?
            .ok_or_else(|| eyre::eyre!("the genesis header"))?;
        let output = consensus_output_for_tests(1, 0, 1, true);
        let gas_limit = genesis.gas_limit;
        let payload = TNPayload::new(
            genesis,
            Address::random(),
            0,
            B256::random(),
            &output,
            output.consensus_header_hash().into(),
            MIN_PROTOCOL_BASE_FEE,
            gas_limit,
            B256::random(),
            0,
        );
        let closing = execute_payload_and_update_canonical_chain(&reth_env, payload, vec![])?
            .recovered_block
            .clone_sealed_header();
        eyre::ensure!(reth_env.epoch_state_from_canonical_tip()?.epoch == 1, "epoch 0 closed");

        let record = EpochRecord {
            epoch: 0,
            final_state: closing.num_hash(),
            final_consensus: output.num_hash(),
            ..Default::default()
        };
        let cert = tn_types::EpochCertificate {
            epoch_hash: record.digest(),
            signature: tn_types::BlsSignature::default(),
            signed_authorities: Default::default(),
        };
        manager.consensus_chain.epochs().save(record, cert).await?;

        let (committee, _epoch_info, _epoch_start, pin) =
            manager.get_committee_with_epoch_start_info(&engine).await?;
        assert_eq!(committee.epoch(), 1);
        assert_eq!(pin.num_hash(), closing.num_hash(), "the pin is epoch 0's closing block");
        manager.recover_previous_epoch_record(1, &pin, &engine).await?;
        Ok(())
    }

    /// Output `number` led by a member of `committee` and carrying one batch of its own, so a
    /// pack over `committee` saves it and reads it back.
    pub(in crate::manager::node) fn member_output_at(
        committee: &Committee,
        number: u64,
    ) -> ConsensusOutput {
        let author = committee.authorities().first().expect("a committee member").id();
        let batch = Batch { transactions: vec![vec![number as u8; 32]], ..Default::default() };
        let mut leader = Certificate::default();
        leader.update_header_for_test(
            HeaderBuilder::from_header(leader.header())
                .author(author)
                .with_payload_batch(&batch, 0)
                .build(),
        );
        let sub_dag = CommittedSubDag::new(
            vec![leader.clone()],
            leader,
            number,
            ReputationScores::default(),
            None,
            EpochSeedChainValue::genesis_placeholder(),
        );
        ConsensusOutput::new(
            sub_dag,
            ConsensusHeader::default().digest(),
            number,
            false,
            [batch.digest()].into(),
            vec![CertifiedBatch { address: Address::ZERO, batches: vec![batch] }],
        )
    }

    /// Run the live forward the way `run_epoch`'s `select!` runs it, let `exit` win while the
    /// forward waits for room in a full engine channel, then run the close's leftover drain, and
    /// return the consensus numbers the engine received, in order, with the last forwarded
    /// number the manager holds afterwards.
    ///
    /// Outputs 1 to 3 are saved to the pack first, as the subscriber saves each output before it
    /// queues it. Output 1 is already in the engine channel, whose capacity is one, so the channel
    /// is full; outputs 2 and 3 wait in the consensus-output queue. `biased` polls the forward
    /// first, so `exit`, ready when first polled, wins exactly while the forward waits: the moment
    /// a demotion, a rejoin, a certified record or the node's shutdown lands on a node whose
    /// engine is behind.
    async fn forward_then_exit_then_drain(
        exit: impl Future<Output = ()>,
    ) -> eyre::Result<(Vec<u64>, u64)> {
        exit_while_the_forward_waits(exit, false).await
    }

    /// [`forward_then_exit_then_drain`], or with `for_output` the other wait of the forward: the
    /// engine channel has room for one more output, the queue is empty, and `exit` wins while
    /// the forward holds its reserved room and waits for an output; outputs 2 and 3 are queued
    /// after the exit, before the drain.
    async fn exit_while_the_forward_waits(
        exit: impl Future<Output = ()>,
        for_output: bool,
    ) -> eyre::Result<(Vec<u64>, u64)> {
        let temp = TempDir::with_prefix("forward_preempted")?;
        let (mut manager, _engine, _reth_env, _tasks, committee) =
            manager_with_engine(&temp).await?;
        // a boundary no test output reaches
        manager.epoch_boundary = u64::MAX;
        let outputs: Vec<_> = (1..=3).map(|number| member_output_at(&committee, number)).collect();
        for output in &outputs {
            manager.consensus_chain.save_consensus_output(output.clone()).await?;
        }
        let (to_engine, mut engine_rx) = mpsc::channel(if for_output { 2 } else { 1 });
        manager.process_output(&to_engine, outputs[0].clone()).await?;
        let (queue_tx, mut queue) = mpsc::channel(8);
        if !for_output {
            for output in &outputs[1..] {
                queue_tx.send(output.clone()).await?;
            }
        }

        tokio::select! {
            biased;
            res = manager.wait_for_epoch_boundary(&to_engine, &mut queue) => {
                eyre::bail!("the forward ended before the exit: {res:?}");
            }
            _ = exit => {}
        }
        if for_output {
            for output in &outputs[1..] {
                queue_tx.send(output.clone()).await?;
            }
        }

        // the engine pulls everything forwarded until the drain is over
        let engine = async move {
            let mut received = Vec::new();
            while let Some(output) = engine_rx.recv().await {
                received.push(output.number());
            }
            received
        };
        let drain = async {
            let boundary =
                manager.send_leftover_consensus_output_to_engine(&mut queue, &to_engine).await;
            drop(to_engine);
            boundary
        };
        let (boundary, received) = tokio::join!(drain, engine);
        // the drain's continuity check does not fire: the forward lost nothing
        assert!(boundary?.is_none(), "no test output reaches the boundary");
        Ok((received, manager.last_forwarded_consensus_number))
    }

    /// A demotion (or a rejoin) notifies the epoch's shutdown, and the epoch's task manager then
    /// ends the epoch Ok. When that lands while the forward waits on a full engine channel, the
    /// output the forward took off the queue still reaches the engine, before the next one.
    #[tokio::test]
    async fn a_mode_change_while_the_engine_is_full_loses_no_output() -> eyre::Result<()> {
        let consensus_shutdown = ShutdownNotifier::new();
        consensus_shutdown.notify();
        let mut epoch_tasks = TaskManager::new(EPOCH_TASK_MANAGER);
        let exit = async move {
            let ended = epoch_tasks.until_task_ends(consensus_shutdown.clone()).await;
            epoch_tasks_ended(ended, &ShutdownNotifier::new()).expect("a mode change, not a stop");
        };
        let (received, last_forwarded) = forward_then_exit_then_drain(exit).await?;
        assert_eq!(received, [1, 2, 3], "the engine executes every output, in order");
        assert_eq!(last_forwarded, 3);
        Ok(())
    }

    /// The node's shutdown landing while the forward waits on a full engine channel: the output
    /// the forward was about to take still reaches the engine, before the next one.
    #[tokio::test]
    async fn the_node_ending_while_the_engine_is_full_loses_no_output() -> eyre::Result<()> {
        let node_shutdown = ShutdownNotifier::new();
        node_shutdown.notify();
        let (received, last_forwarded) =
            forward_then_exit_then_drain(node_shutdown.subscribe()).await?;
        assert_eq!(received, [1, 2, 3], "the engine executes every output, in order");
        assert_eq!(last_forwarded, 3);
        Ok(())
    }

    /// A mode change landing while the forward holds room in the engine channel and waits for
    /// the next output: the room is released, and the outputs queued after it reach the engine
    /// through the drain, in order.
    #[tokio::test]
    async fn a_mode_change_while_the_forward_waits_for_output_loses_no_output() -> eyre::Result<()>
    {
        let consensus_shutdown = ShutdownNotifier::new();
        consensus_shutdown.notify();
        let mut epoch_tasks = TaskManager::new(EPOCH_TASK_MANAGER);
        let exit = async move {
            let ended = epoch_tasks.until_task_ends(consensus_shutdown.clone()).await;
            epoch_tasks_ended(ended, &ShutdownNotifier::new()).expect("a mode change, not a stop");
        };
        let (received, last_forwarded) = exit_while_the_forward_waits(exit, true).await?;
        assert_eq!(received, [1, 2, 3], "the engine executes every output, in order");
        assert_eq!(last_forwarded, 3);
        Ok(())
    }

    /// A certified record of a later epoch, which ends an active validator's epoch, landing while
    /// the forward waits on a full engine channel: the output the forward was about to take still
    /// reaches the engine, before the next one.
    #[tokio::test]
    async fn a_closing_record_while_the_engine_is_full_loses_no_output() -> eyre::Result<()> {
        let committee = tn_test_utils_committee::CommitteeFixture::builder(
            tn_storage::mem_db::MemDatabase::default,
        )
        .build()
        .committee();
        let temp = TempDir::with_prefix("closing_record_exit")?;
        let chain = ConsensusChain::new_for_test(temp.path().to_owned(), committee.clone()).await?;
        let keys: Vec<BlsPublicKey> = committee.bls_keys().iter().copied().collect();
        // records 0 to 3, certified: record 3 shows that running epoch 2 already closed
        let mut parent_hash = EpochDigest::default();
        for epoch in 0..4 {
            let mut record = EpochRecord {
                epoch,
                committee: keys.clone(),
                next_committee: keys.clone(),
                parent_hash,
                ..Default::default()
            };
            record.final_consensus.number = u64::from(epoch + 1) * 10;
            parent_hash = record.digest();
            let certificate = tn_types::EpochCertificate {
                epoch_hash: record.digest(),
                signature: tn_types::BlsSignature::default(),
                signed_authorities: Default::default(),
            };
            chain.epochs().save(record, certificate).await?;
        }
        let bus = ConsensusBusApp::new();
        bus.node_mode().send_replace(NodeMode::CvvActive);
        let exit = async move {
            let record = certified_record_closed_epoch(bus, chain, 2).await;
            assert_eq!(record.epoch, 3, "the record that closes the running epoch");
        };
        let (received, last_forwarded) = forward_then_exit_then_drain(exit).await?;
        assert_eq!(received, [1, 2, 3], "the engine executes every output, in order");
        assert_eq!(last_forwarded, 3);
        Ok(())
    }

    /// The live forward's intake fixture: a manager that already forwarded output 1 into an
    /// engine channel of a chosen capacity, and a boundary every output reaches, so the forward
    /// returns once it hands one output over.
    struct ForwardFixture {
        /// The manager under test.
        manager: EpochManager<std::path::PathBuf, tn_storage::DatabaseType>,
        /// The committee whose member leads every test output.
        committee: Committee,
        /// The engine channel's sender, as `run_epoch` passes it.
        to_engine: mpsc::Sender<ConsensusOutput>,
        /// The engine channel's receiver, holding output 1.
        engine_rx: mpsc::Receiver<ConsensusOutput>,
        /// The engine, reth environment, their tasks and the datadir, kept alive for the test.
        _keep: (ExecutionNode, RethEnv, TaskManager, TempDir),
    }

    impl ForwardFixture {
        /// Forward output 1 into an engine channel of `capacity`.
        async fn new(capacity: usize) -> eyre::Result<Self> {
            let temp = TempDir::with_prefix("forward_intake")?;
            let (mut manager, engine, reth_env, tasks, committee) =
                manager_with_engine(&temp).await?;
            manager.epoch_boundary = 0;
            let (to_engine, engine_rx) = mpsc::channel(capacity);
            manager.process_output(&to_engine, member_output_at(&committee, 1)).await?;
            Ok(Self {
                manager,
                committee,
                to_engine,
                engine_rx,
                _keep: (engine, reth_env, tasks, temp),
            })
        }
    }

    /// An output queued while the forward waits for room is taken by the forward's one poll of
    /// the queue once the room appears, and stamped with the start of the wait for room.
    #[tokio::test]
    async fn the_forward_takes_an_output_queued_during_its_wait_for_room() -> eyre::Result<()> {
        use futures::FutureExt as _;

        // a full engine channel, output 2 queued before the forward starts
        let mut fx = ForwardFixture::new(1).await?;
        let (queue_tx, mut queue) = mpsc::channel(8);
        queue_tx.send(member_output_at(&fx.committee, 2)).await?;
        let room_at;
        let res = {
            let forward = fx.manager.wait_for_epoch_boundary(&fx.to_engine, &mut queue);
            tokio::pin!(forward);
            assert!((&mut forward).now_or_never().is_none(), "the forward waits for room");
            tokio::time::sleep(Duration::from_millis(20)).await;
            room_at = Instant::now();
            assert_eq!(fx.engine_rx.recv().await.map(|output| output.number()), Some(1));
            forward.await
        };
        let forwarded = fx.engine_rx.try_recv()?;
        assert_eq!(res?, forwarded.consensus_header_hash(), "the boundary is output 2");
        assert_eq!(forwarded.number(), 2);
        let stamp = forwarded.forwarded_at().expect("a forwarded output is stamped");
        assert!(stamp < room_at, "stamped when the wait for room began, not when it ended");
        assert_eq!(fx.manager.last_forwarded_consensus_number, 2);
        Ok(())
    }

    /// An output that arrives while the forward holds room and waits for output is taken by the
    /// forward's await, and stamped on arrival.
    #[tokio::test]
    async fn the_forward_stamps_a_late_output_on_arrival() -> eyre::Result<()> {
        use futures::FutureExt as _;

        // room for one more output, an empty queue
        let mut fx = ForwardFixture::new(2).await?;
        let (queue_tx, mut queue) = mpsc::channel(8);
        let sent_at;
        let res = {
            let forward = fx.manager.wait_for_epoch_boundary(&fx.to_engine, &mut queue);
            tokio::pin!(forward);
            assert!((&mut forward).now_or_never().is_none(), "the forward waits for output");
            tokio::time::sleep(Duration::from_millis(20)).await;
            sent_at = Instant::now();
            queue_tx.send(member_output_at(&fx.committee, 2)).await?;
            forward.await
        };
        assert_eq!(fx.engine_rx.try_recv()?.number(), 1);
        let forwarded = fx.engine_rx.try_recv()?;
        assert_eq!(res?, forwarded.consensus_header_hash(), "the boundary is output 2");
        let stamp = forwarded.forwarded_at().expect("a forwarded output is stamped");
        assert!(stamp >= sent_at, "stamped on arrival");
        assert_eq!(fx.manager.last_forwarded_consensus_number, 2);
        Ok(())
    }

    /// Detecting a close records how far behind this node reaches it (#1806): the outputs it
    /// still has to execute, the closing one included, and the time since the closing commit, in
    /// the `tn_epoch` gauges, and keeps the closing commit for the next epoch's entry lag.
    #[tokio::test]
    async fn detecting_a_close_records_the_backlog_and_the_detect_lag() -> eyre::Result<()> {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        // the manager registers its gauges with the recorder active while it is built
        let mut fx = {
            let _local_recorder = metrics::set_default_local_recorder(&recorder);
            ForwardFixture::new(4).await?
        };
        assert_eq!(fx.manager.closing_committed_at, None);
        // output 1 waits in the engine channel and nothing is executed, so output 2, the close,
        // leaves two outputs to execute
        let executed =
            fx.manager.consensus_bus.recent_blocks().borrow().latest_consensus_block_num_hash();
        assert_eq!(executed.number, 0, "the fixture's engine has executed no output");
        let boundary = member_output_at(&fx.committee, 2);
        let committed_at = boundary.committed_at_ms();
        let (queue_tx, mut queue) = mpsc::channel(8);
        queue_tx.send(boundary).await?;
        let before = Instant::now();
        fx.manager.wait_for_epoch_boundary(&fx.to_engine, &mut queue).await?;
        let waited = before.elapsed();
        assert_eq!(fx.manager.closing_committed_at, Some(committed_at), "kept for the entry lag");

        let gauges: std::collections::HashMap<String, f64> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter_map(|(key, _, _, value)| match value {
                DebugValue::Gauge(level) => Some((key.key().name().to_string(), level.0)),
                _ => None,
            })
            .collect();
        assert_eq!(gauges.get("tn_epoch.close_backlog_outputs"), Some(&2.0));
        let detect_lag = gauges["tn_epoch.close_detect_lag_seconds"];
        let expected = committed_at.elapsed().as_secs_f64();
        assert!(
            detect_lag <= expected && expected - detect_lag <= waited.as_secs_f64() + 1.0,
            "the commit's age at detection: {detect_lag} against {expected} now",
        );
        Ok(())
    }

    /// A closed queue still yields what it holds: the forward hands over the queued output, then
    /// finds the queue closed and empty and ends with its error, without a boundary.
    #[tokio::test]
    async fn the_forward_drains_a_closed_queue_then_ends() -> eyre::Result<()> {
        let mut fx = ForwardFixture::new(4).await?;
        // a boundary no test output reaches
        fx.manager.epoch_boundary = u64::MAX;
        let (queue_tx, mut queue) = mpsc::channel(8);
        queue_tx.send(member_output_at(&fx.committee, 2)).await?;
        drop(queue_tx);
        let err = fx
            .manager
            .wait_for_epoch_boundary(&fx.to_engine, &mut queue)
            .await
            .expect_err("the queue closed before a boundary");
        assert!(format!("{err:#}").contains("invalid wait for epoch end"), "{err:#}");
        let mut received = Vec::new();
        while let Ok(output) = fx.engine_rx.try_recv() {
            received.push(output.number());
        }
        assert_eq!(received, [1, 2], "the queued output reaches the engine");
        assert_eq!(fx.manager.last_forwarded_consensus_number, 2);
        Ok(())
    }

    /// The engine's receiver gone while the forward holds room and waits for output: the output
    /// that then arrives (here the boundary) fails the forward with the closed-channel error, is
    /// not counted as forwarded and is not stashed as the boundary.
    #[tokio::test]
    async fn the_forward_fails_on_an_engine_gone_while_it_waits() -> eyre::Result<()> {
        use futures::FutureExt as _;

        // room for one more output, an empty queue
        let mut fx = ForwardFixture::new(2).await?;
        let boundary = member_output_at(&fx.committee, 2);
        let (queue_tx, mut queue) = mpsc::channel(8);
        let res = {
            let forward = fx.manager.wait_for_epoch_boundary(&fx.to_engine, &mut queue);
            tokio::pin!(forward);
            assert!((&mut forward).now_or_never().is_none(), "the forward waits for output");
            drop(fx.engine_rx);
            queue_tx.send(boundary.clone()).await?;
            forward.await
        };
        let err = res.expect_err("the engine is gone");
        assert!(err.downcast_ref::<mpsc::error::SendError<()>>().is_some(), "{err:#}");
        assert_eq!(fx.manager.last_forwarded_consensus_number, 1, "nothing more was forwarded");
        assert_ne!(
            fx.manager.last_consensus_header.as_ref().map(|header| header.digest()),
            Some(boundary.consensus_header_hash()),
            "the boundary the engine never got is not stashed",
        );
        Ok(())
    }
}
