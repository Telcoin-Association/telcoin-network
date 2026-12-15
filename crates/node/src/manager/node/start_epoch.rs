//! Epoch-start setup driven by `run_epoch` in [`super`].
//!
//! Everything here runs once per epoch, before consensus begins voting. The
//! committee and epoch-start info are read pinned to the previous epoch's
//! closing block — the closing block rules the entire epoch, so every entry
//! shape derives the identical committee no matter when it runs — then turned
//! into a [`Committee`] and a per-epoch [`ConsensusConfig`]. The neighbor
//! (previous/next) committee key sets arrive as parameters, resolved by
//! `run_epoch` in one batched read at the same pin; the only chain read issued
//! here is the best-effort epoch + 2 prefetch, which reuses the held pin
//! header. From
//! that the node's mode is identified (CVV, CVV-inactive, or observer) and the
//! [`PrimaryNode`] and [`WorkerNode`] are created together with their per-epoch
//! [`PrimaryNetwork`]/[`WorkerNetwork`] interfaces.
//!
//! Process-lifetime swarm initialization (listeners, bootstrap registration and
//! bootstrap dials) completes in `run` before the epoch loop. Every epoch refreshes
//! committee membership and gossip publishers and dials committee peers. Process-lifetime
//! readiness monitoring tracks connectivity without blocking epoch setup.
//!
//! Before voting starts, any consensus that was committed to the chain but not
//! yet executed is replayed to the engine, with a guard that refuses to cross an
//! epoch boundary.

use super::{read_num_workers_at_epoch_entry, run_epoch::retry_provider_faults};
use crate::{
    engine::{ExecutionNode, WorkerState},
    manager::EpochManager,
    network_dial::{retry_peer_dial, DialOutcome},
    network_readiness::probe,
    primary::PrimaryNode,
    worker::WorkerNode,
    EngineToPrimaryRpc,
};
use eyre::{eyre, OptionExt, WrapErr as _};
use futures::{StreamExt as _, TryStreamExt as _};
use std::{
    collections::{HashMap, HashSet},
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};
use tn_config::{
    Config, ConfigFmt, ConfigTrait as _, ConsensusConfig, KeyConfig, NetworkConfig, PriorEpoch,
    TelcoinDirs,
};
use tn_network_libp2p::{error::NetworkError, types::NetworkHandle, EpochPosition, TNMessage};
use tn_primary::{
    network::{PrimaryNetwork, PrimaryNetworkHandle},
    ConsensusBus, ConsensusBusApp, NodeMode, StateSynchronizer,
};
use tn_reth::{
    system_calls::{
        ConsensusRegistry::{self, EpochInfo},
        EpochState,
    },
    ForwardTargetPolicy, WorkerRpcForwarder,
};
use tn_rpc::RpcNodeInfo;
use tn_types::{
    gas_accumulator::GasAccumulator, Address, AuthorityIdentifier, BatchValidation, BlsPublicKey,
    BlsSigner, Committee, CommitteeBuilder, ConsensusHeaderDigest, ConsensusOutput,
    Database as TNDatabase, Epoch, EpochDigest, Multiaddr, NetworkPublicKey, SealedHeader,
    TaskManager, TaskSpawner, WorkerId, DEFAULT_WORKER_ID,
};
use tn_worker::{WorkerNetwork, WorkerNetworkHandle};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

/// How long the epoch-start publication waits for one swarm's command channel to take its
/// tracked keys before it logs that swarm as missed.
const TRACKED_KEYS_SEND_TIMEOUT: Duration = Duration::from_secs(5);

/// Clears an epoch's observer observations when its monitor is cancelled or exits.
struct SubmitCoverageMonitor {
    /// Forwarder whose admission cache is the authoritative endpoint consumer.
    forwarder: Arc<WorkerRpcForwarder>,
    /// Configured worker swarm whose series this monitor owns.
    worker: WorkerId,
}

impl Drop for SubmitCoverageMonitor {
    fn drop(&mut self) {
        self.forwarder.clear_submit_coverage(self.worker);
    }
}

/// Worker-independent RPC state shared while initializing an epoch's workers.
///
/// Each worker supplies its own network identity before constructing a complete [`RpcNodeInfo`].
#[derive(Clone)]
struct WorkerRpcContext {
    /// Consensus channels used by the worker's RPC adapter.
    consensus_bus: ConsensusBusApp,
    /// Chain id shared by all workers.
    chain_id: u64,
    /// Version of the running software.
    version: &'static str,
    /// Configured name of the node.
    name: String,
    /// BLS public key identifying the node.
    bls_public_key: BlsPublicKey,
    /// Authority identifier derived from the node's BLS key.
    authority_id: AuthorityIdentifier,
    /// Execution address receiving the node's consensus rewards.
    execution_address: Address,
    /// Public key identifying the primary network.
    primary_network_key: NetworkPublicKey,
    /// External address of the primary network.
    primary_external_address: Multiaddr,
}

impl<P, DB> EpochManager<P, DB>
where
    P: TelcoinDirs + Clone + 'static,
    DB: TNDatabase,
{
    /// Re-submit any consensus that reached the consensus chain but was never executed.
    ///
    /// Run once at epoch start to recover the gap between the committed-but-not-executed
    /// tip and the execution tip (e.g. after a crash between commit and execution). The
    /// caller must invoke this only when that gap is genuinely unexecuted: replaying output
    /// the engine already applied causes double execution.
    ///
    /// All missing output must belong to `committee`'s epoch. Encountering a header from a
    /// different leader epoch means execution fell behind across an epoch boundary, which this
    /// recovery path cannot reason about, so it errors rather than replay across the boundary.
    /// If a replayed output is itself the epoch close, the returned [`super::ReplayResult`]
    /// reports its hash, the boundary header is stashed in `last_consensus_header` for the
    /// caller's close-and-write sequence, and replay stops there.
    ///
    /// The current pack is persisted before the first output is sent, so every replayed batch is
    /// durable before execution can store a transaction as its position in it; a failed persist
    /// sends nothing.
    pub(super) async fn replay_missed_consensus(
        &mut self,
        committee: Committee,
        to_engine: &mpsc::Sender<ConsensusOutput>,
    ) -> eyre::Result<ReplayResult> {
        let executed =
            state_sync::last_executed_consensus_block(&self.consensus_bus, &self.consensus_chain)
                .await?
                .unwrap_or_default();
        // Repair a stale slot even if a previous recovery already executed the whole suffix
        // and there is nothing left to replay, including across an epoch boundary.
        self.consensus_chain.recover_latest_consensus_from_execution(&executed).await?;
        // only this epoch's headers, plus the first of another epoch, which is refused below
        let missing = state_sync::get_missing_consensus(
            &self.consensus_bus,
            &self.consensus_chain,
            committee.epoch(),
        )
        .await?;
        // Make the current pack durable before the first replayed output reaches the engine:
        // execution may store a block's transactions as positions in its batch, and a power loss
        // after that block's commit must not leave a row pointing into a batch the pack lost. What
        // the restart recovered was synced when its data log opened unclean (a writable open of an
        // unclean file syncs its existing bytes); this persists anything saved to the pack since.
        if !missing.is_empty() {
            self.consensus_chain.persist_current().await?;
        }
        let mut last_replayed_hash = None;
        let mut epoch_close_hash = None;
        let mut parent = executed;
        for consensus_header in missing.into_iter() {
            if consensus_header.sub_dag.leader_epoch() != committee.epoch() {
                error!(target: "epoch-manager", "Crossed epoch boundary with missing execution! expected epoch {} got {}",
                    committee.epoch(), consensus_header.sub_dag.leader_epoch());
                return Err(eyre::eyre!(
                    "Crossed epoch boundary with missing execution! expected epoch {} got {}",
                    committee.epoch(),
                    consensus_header.sub_dag.leader_epoch()
                ));
            }
            // with nothing executed the parent is the default header, whose digest is build-flavor
            // dependent and is not the anchor adiri's block 1 was built on. block 1 anchors on its
            // own parent instead, as state-sync catch-up and the epoch-0 pack importer do; its
            // digest commits to that parent, and the check is strict from block 2 on.
            let anchors_on_itself = parent.number == 0 && consensus_header.number == 1;
            eyre::ensure!(
                consensus_header.number == parent.number + 1
                    && (anchors_on_itself || consensus_header.parent_hash == parent.digest()),
                "restart replay is not contiguous: expected consensus {} following {}, got {}",
                parent.number + 1,
                parent.number,
                consensus_header.number,
            );
            let consensus_output =
                self.consensus_chain.get_consensus_output_current(consensus_header.number).await?;
            let is_epoch_close = consensus_output.reaches_epoch_boundary(self.epoch_boundary);
            let output_hash = consensus_output.consensus_header_hash();
            // Imported packs already contain these outputs but their saved marker can lag.
            // The normal save path validates the stored epoch/digest before advancing it.
            // Outputs saved before shutdown still need execution, without a non-monotonic save.
            if consensus_header.number > self.consensus_chain.latest_consensus_number() {
                self.consensus_chain.save_consensus_output(consensus_output.clone()).await?;
            }
            if let Err(e) = self.process_output(to_engine, consensus_output).await {
                error!(target: "epoch-manager", "error sending consensus output to engine: {}", e);
                return Err(e);
            }
            self.metrics.replayed_outputs_total.increment(1);
            last_replayed_hash = Some(output_hash);
            parent = consensus_header.clone();
            if is_epoch_close {
                // stash the boundary header (digest-identical to `output_hash`) for the caller's
                // close-and-write sequence
                self.last_consensus_header = Some(consensus_header);
                epoch_close_hash = Some(output_hash);
                break;
            }
        }
        if last_replayed_hash.is_some() {
            self.consensus_chain.persist_current().await?;
        }
        Ok(ReplayResult { epoch_close_hash, last_replayed_hash })
    }

    /// Derive the current [`Committee`] from state pinned to the previous epoch's closing block.
    ///
    /// The single atomic `epoch_state_at_epoch_start` read yields the committee, the `EpochInfo`,
    /// the epoch-start timestamp, and the pin header (the previous epoch's closing block; genesis
    /// for epoch 0), returned together so the caller (`run_epoch`) can compute the epoch boundary,
    /// batch the neighbor-committee reads at the same pin, thread the committee and the
    /// epoch-start timestamp (the previous epoch's closing timestamp) into
    /// [`configure_consensus`], and thread the pin into [`create_consensus`] for the remaining
    /// pinned read — all without a second system call. The pin is what makes every
    /// entry shape — fresh boundary crossing, crash-restart replay, or ModeChange re-entry, before
    /// or after a mid-epoch governance `burn` — derive the IDENTICAL committee; the
    /// `EpochInfo`/epoch-start scalars are unchanged by the pin, since `concludeEpoch` writes them
    /// exactly once at the boundary.
    /// On-chain BLS key bytes are decoded here and a decode failure aborts committee construction.
    ///
    /// READ-FAILURE POLICY: the read is a consensus input, so its failure is classified by
    /// committee determinism ([`StateReadError`](tn_reth::error::StateReadError)) and BOTH classes
    /// halt. There is deliberately no fail-open arm, despite what
    /// [`ChainGlobal`](tn_reth::error::StateReadError::ChainGlobal)'s variant doc says about
    /// keep-current staying committee-consistent: the node is ENTERING the epoch, so it holds no
    /// prior committee to keep, and entering on an unverifiable one is a consensus-safety failure
    /// while halting is a single-node liveness failure. A
    /// [`Provider`](tn_reth::error::StateReadError::Provider) fault is node-local (peers reading
    /// the same block may succeed), so it is retried briefly first.
    pub(super) async fn get_committee_with_epoch_start_info(
        &self,
        engine: &ExecutionNode,
    ) -> eyre::Result<(Committee, EpochInfo, u64, SealedHeader)> {
        // Sample the bootstrap tip ONCE and thread it through the retry below as its pin. This is
        // what makes the retry safe: the pin the read resolves is a function of the tip
        // (`concludeEpoch` rewrites both the epoch number and its `blockHeight` at EVERY boundary,
        // not once ever), so re-sampling per attempt could resolve a different header on a later
        // attempt.
        let tip = engine.get_reth_env().await.canonical_tip();
        let (
            EpochState { epoch, epoch_info, validators, bls_pubkeys, epoch_start },
            epoch_start_header,
        ) = retry_provider_faults("epoch-entry state read", &tip, |pin| {
            engine.epoch_state_at_epoch_start_from_tip(pin)
        })
        .await
        .map_err(|e| {
            eyre!(
                "failed epoch-entry state read - halting rather than entering an epoch with an \
                 unverifiable committee: {e}"
            )
        })?;
        let validators = validators
            .iter()
            .zip(bls_pubkeys.iter())
            .map(|(v, bls)| {
                let decoded_bls = BlsPublicKey::from_literal_bytes(bls.as_ref());
                decoded_bls.map(|decoded| (decoded, v))
            })
            .collect::<Result<HashMap<_, _>, _>>()
            .map_err(|err| eyre!("failed to create bls key from on-chain bytes: {err:?}"))?;

        let reth_env = engine.get_reth_env().await;
        Ok((
            self.create_committee_from_state(&reth_env, epoch, epoch_info.blockHeight, validators)
                .await?,
            epoch_info,
            epoch_start,
            epoch_start_header,
        ))
    }

    /// Build the epoch's [`PrimaryNode`], all its [`WorkerNode`] instances, and their networks.
    ///
    /// These components are short-lived: they exist only for the current epoch and are torn
    /// down at its close. The node mode is (re)identified first, and the previous epoch's
    /// committee keys — resolved by `run_epoch`'s batched read pinned to `epoch_start_header` —
    /// are threaded in so peers from the outgoing committee are not banned during the handover.
    /// A committee member running with `--forward-txs` gets a one-time warning here.
    ///
    /// After all nodes are up, the next two committees' validator keys are prefetched through
    /// the primary and worker network handles so their network info is already resolved when
    /// those epochs arrive — a best-effort warm-up whose failure is intentionally ignored. The
    /// epoch + 2 committee and the eligible validator pool are then published to every swarm as
    /// tracked keys ([`Self::publish_tracked_keys`]).
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn create_consensus(
        &mut self,
        engine: &ExecutionNode,
        epoch_task_manager: &TaskManager,
        gas_accumulator: GasAccumulator,
        consensus_bus: ConsensusBus,
        consensus_config: ConsensusConfig<DB>,
        epoch_start_header: &SealedHeader,
        previous_committee_keys: HashSet<BlsPublicKey>,
    ) -> eyre::Result<(PrimaryNode<DB>, Vec<WorkerNode<DB>>)> {
        // create config for consensus
        let mode = self.identify_node_mode(&consensus_config, &consensus_bus).await?;
        if mode.is_cvv() {
            engine.get_reth_env().await.warn_if_forwarding_on_committee_member();
        }

        let primary = self
            .create_primary_node_components(
                &consensus_config,
                epoch_task_manager.get_spawner(),
                consensus_bus,
                previous_committee_keys.clone(),
            )
            .await?;

        let public_key = self.key_config.public_key();
        let rpc_context = WorkerRpcContext {
            consensus_bus: self.consensus_bus.clone(),
            chain_id: engine.get_reth_env().await.chainspec().chain_id(),
            name: self.builder.tn_config.node_info.name.clone(),
            bls_public_key: public_key,
            authority_id: public_key.into(),
            execution_address: self.builder.tn_config.node_info.execution_address,
            primary_network_key: self.key_config.primary_network_public_key(),
            primary_external_address: self
                .builder
                .tn_config
                .node_info
                .primary_network_address()
                .clone(),
            version: self.version_str,
        };
        let workers = self
            .spawn_worker_node_components(
                &consensus_config,
                engine,
                epoch_task_manager.get_spawner(),
                rpc_context,
                gas_accumulator,
                previous_committee_keys,
            )
            .await?;

        let primary_handle = primary.network_handle().await;
        let committee = consensus_config.committee();
        let mut prefetches = committee.bls_keys().clone();
        // At the previous epoch's closing header the registry already serves the two future
        // epochs' committees (genesis seeds epochs 0-2; the `concludeEpoch` that seats epoch N
        // writes epoch N+2's committee inside that same closing block), and pinning keeps a
        // post-burn re-entry prefetching the same sets an on-time entry prefetched. The
        // prefetch is a best-effort network warm-up: the next committee's keys are reused from
        // the config (already read at the pin — no second chain read to fail), and a failed
        // epoch + 2 read is logged and skipped rather than aborting epoch start.
        //
        // Deliberately NOT wrapped in `retry_provider_faults`, unlike the hard entry reads: a
        // provider fault here costs a network warm-up, not correctness, and paying up to
        // CLOSE_READ_ATTEMPTS x CLOSE_READ_RETRY_BACKOFF on the epoch-entry critical path to
        // salvage one is a bad trade. Both failure classes skip.
        prefetches.extend(consensus_config.next_committee_keys().iter());
        let scheduled: HashSet<BlsPublicKey> = match engine
            .validators_for_epoch_at_header(committee.epoch() + 2, epoch_start_header)
            .await
        {
            Ok(keys) => keys.into_iter().collect(),
            Err(e) => {
                warn!(target: "epoch-manager", ?e, "skipping epoch + 2 committee prefetch");
                HashSet::new()
            }
        };
        prefetches.extend(scheduled.iter().copied());
        // Attempt to pre-load the next couple of committee's network info.
        let _ = primary_handle
            .inner_handle()
            .find_authorities(prefetches.iter().copied().collect())
            .await;
        // Every swarm resolves future committees using its own worker lane.
        futures::stream::iter(&workers)
            .for_each(|worker| {
                let prefetches = &prefetches;
                async move {
                    let worker_handle = worker.network_handle().await;
                    let _ = worker_handle
                        .inner_handle()
                        .find_authorities(prefetches.iter().copied().collect())
                        .await;
                }
            })
            .await;
        self.publish_tracked_keys(
            engine,
            epoch_task_manager.get_spawner(),
            epoch_start_header,
            primary_handle,
            committee.epoch(),
            scheduled,
        )
        .await;
        Ok((primary, workers))
    }

    /// Assemble the per-epoch [`ConsensusConfig`] from state pinned to the previous epoch's
    /// closing block.
    ///
    /// `committee` and `next_committee_keys` are threaded in from `run_epoch`'s pinned entry
    /// reads ([`Self::get_committee_with_epoch_start_info`] and the batched neighbor-committee
    /// hoist) — this method issues no chain read of its own, so the config cannot derive from a
    /// different pin than the rest of the entry path. Folding in the next committee's keys —
    /// read at the same pin — lets the network pre-resolve the successor committee. Produces a
    /// config scoped to this epoch only.
    ///
    /// `prior_epoch_record` is the digest of the previous epoch's `EpochRecord` resolved by
    /// `open_epoch_pack` (default digest for epoch 0). It anchors the canonical epoch-close
    /// seed message this epoch's proposers sign and voters verify, so it MUST be the real
    /// chain-derived digest - never a silent default. For seed-signature-active epochs
    /// the EpochRecord is deterministic and can be derived after executing the epoch boundary.
    ///
    /// `epoch_start` is the timestamp of the pinned header, the previous epoch's closing block
    /// (genesis for epoch 0), from the same entry read as `committee`. It becomes the config's
    /// [`ConsensusConfig::prior_epoch_close`] for every epoch after 0.
    ///
    /// The vote-window check ([`ConsensusConfig::validate_epoch_timing`]) runs here, after
    /// [`ConsensusConfig::new_for_epoch`] has built the config and enforced the operational
    /// floors, and only for an epoch this node can still vote in. Every epoch the node enters
    /// passes through this method, including the historical epochs that a catching-up node (a
    /// fresh joiner, an observer following from genesis, a validator restoring an old snapshot)
    /// only replays. Before the sub-second fork the voter rounds the drift tolerance up to whole
    /// seconds, so the window is wider for pre-fork epochs. A config tuned for the post-fork
    /// window would otherwise stop the node at the first pre-fork epoch it replays, although the
    /// network has already closed that epoch and the node can never vote in it.
    ///
    /// An epoch counts as closed only when its record is stored with a certificate that verifies
    /// against it (`certified_record_by_epoch`). Startup syncs records toward the network tip and
    /// stores each one with its certificate, and the epoch record collector keeps extending that
    /// certified prefix for the life of the process, so a catching-up node normally holds the
    /// record of a closed epoch before it enters it; an epoch whose certified record it does not
    /// hold yet keeps the check. A plain record lookup is not enough: a fresh genesis start seeds
    /// an uncertified dummy record for epoch 0, and that dummy must not let the node skip the
    /// check for the epoch it is about to vote in. A failed read of any kind leaves the check in
    /// force.
    pub(super) async fn configure_consensus(
        &self,
        network_config: &NetworkConfig,
        committee: Committee,
        next_committee_keys: Vec<BlsPublicKey>,
        prior_epoch_record: EpochDigest,
        epoch_start: tn_types::TimestampSec,
    ) -> eyre::Result<ConsensusConfig<DB>> {
        let validators = committee.bls_keys();
        debug!(target: "epoch-manager", ?validators, "creating committee for validators");

        let epoch = committee.epoch();
        // epoch 0's pin is genesis, not a closed epoch, so there is no seam to floor
        let prior_epoch_close = (epoch > 0).then_some(epoch_start);

        // create config for consensus
        let consensus_config = ConsensusConfig::new_for_epoch(
            self.builder.tn_config.clone(),
            self.consensus_db.clone(),
            self.key_config.clone(),
            committee,
            network_config.clone(),
            next_committee_keys,
            PriorEpoch { record: prior_epoch_record, close: prior_epoch_close },
        )?;

        match self.epoch_position(epoch).await {
            EpochPosition::Historical => info!(
                target: "epoch-manager",
                epoch,
                "epoch already closed by its committee; replaying it without the vote-window check"
            ),
            EpochPosition::Live => consensus_config.validate_epoch_timing()?,
        }

        Ok(consensus_config)
    }

    /// Whether `epoch` is a historical replay or the live epoch, from the node's own records.
    ///
    /// A certificate that verifies exists only after the epoch closed, so `Historical` is
    /// trustworthy. `Live` only means "not known to be closed": a node whose startup record sync
    /// failed enters a replayed epoch as `Live`, and the next epoch entry re-reads the record the
    /// collector stores in the meantime.
    async fn epoch_position(&self, epoch: tn_types::Epoch) -> EpochPosition {
        // a missing record, a missing certificate and a storage error all mean "not known to be
        // closed", so only a verified certificate marks the epoch as historical
        self.consensus_chain
            .epochs()
            .certified_record_by_epoch(epoch)
            .await
            .map_or(EpochPosition::Live, |_| EpochPosition::Historical)
    }

    /// Resolve the [`Committee`] for `epoch`, the first step of configuring consensus.
    ///
    /// Epoch 0 has no on-chain history, so the genesis committee is loaded from the
    /// committee file on disk. Every later epoch is built with a [`CommitteeBuilder`] from the
    /// on-chain validator set for that epoch. Bootstrap dial hints stay in the manager's
    /// process-lifetime configuration instead of being copied into later committees.
    ///
    /// In both cases the committee's worker count comes from the on-chain `WorkerConfigs` state
    /// at the previous epoch's closing block (`epoch_first_block - 1`; genesis state for epoch
    /// 0), the same read that sizes the [`GasAccumulator`], so the count that validates header
    /// payloads is the count execution runs with. A failed read halts epoch entry, and so does a
    /// count the epoch's committee layout cannot hold (see [`check_committee_worker_count`]).
    async fn create_committee_from_state(
        &self,
        reth_env: &tn_reth::RethEnv,
        epoch: Epoch,
        epoch_first_block: u64,
        validators: HashMap<BlsPublicKey, &ConsensusRegistry::ValidatorInfo>,
    ) -> eyre::Result<Committee> {
        info!(target: "epoch-manager", "creating committee from state");

        let num_workers = read_num_workers_at_epoch_entry(reth_env, epoch_first_block)
            .await
            .and_then(|count| {
                NonZeroUsize::new(count)
                    .ok_or_else(|| eyre!("on-chain WorkerConfigs reports zero workers"))
            })
            .wrap_err("failed to read the committee worker count from chain")?;
        check_committee_worker_count(
            epoch,
            num_workers,
            self.builder.tn_config.node_info.p2p_info.num_workers(),
            &self.key_config,
        )?;

        // the network must be live
        let committee = if epoch == 0 {
            // read from fs for genesis, then stamp the on-chain count
            Config::load_from_path_or_default::<Committee>(
                self.tn_datadir.committee_path(),
                ConfigFmt::YAML,
            )?
            .with_num_workers(num_workers)
        } else {
            let mut committee_builder = CommitteeBuilder::new(epoch).with_num_workers(num_workers);
            validators.into_iter().for_each(|(key, validator)| {
                committee_builder.add_authority(key, validator.validatorAddress);
            });
            committee_builder.build()
        };

        Ok(committee)
    }

    /// Construct the epoch's [`PrimaryNode`] and bring up its [`PrimaryNetwork`].
    ///
    /// Builds the [`StateSynchronizer`] for the epoch and clones the long-lived primary
    /// [`PrimaryNetworkHandle`] held on the [`EpochManager`] (its absence is a hard error,
    /// since the swarm is created earlier in the process). [`spawn_primary_network_for_epoch`]
    /// wires the per-epoch network onto that handle using `epoch_task_spawner`, so its tasks
    /// abort when the epoch ends, before the node itself is assembled.
    async fn create_primary_node_components(
        &mut self,
        consensus_config: &ConsensusConfig<DB>,
        epoch_task_spawner: TaskSpawner,
        consensus_bus: ConsensusBus,
        previous_committee_keys: HashSet<BlsPublicKey>,
    ) -> eyre::Result<PrimaryNode<DB>> {
        let state_sync = StateSynchronizer::new(
            consensus_config.clone(),
            consensus_bus.clone(),
            epoch_task_spawner.clone(),
        );
        let network_handle = self
            .primary_network_handle
            .as_ref()
            .ok_or_eyre("primary network handle missing from epoch manager")?
            .clone();

        // create the epoch-specific `PrimaryNetwork`
        self.spawn_primary_network_for_epoch(
            consensus_config,
            state_sync.clone(),
            epoch_task_spawner.clone(),
            &network_handle,
            consensus_bus.clone(),
            previous_committee_keys,
        )
        .await?;

        // spawn primary - create node and spawn network
        PrimaryNode::new(consensus_config.clone(), consensus_bus, network_handle, state_sync)
    }

    /// Build the process-lifetime TN RPC handler before any epoch needs to start.
    ///
    /// Worker 0 uses this information during startup synchronization. Additional workers construct
    /// their own worker-specific information when their RPC servers are initialized at epoch entry.
    pub(super) async fn engine_to_primary_rpc(
        &self,
        engine: &ExecutionNode,
    ) -> eyre::Result<EngineToPrimaryRpc> {
        let public_key = self.key_config.public_key();
        let node_info = RpcNodeInfo {
            chain_id: engine.get_reth_env().await.chainspec().chain_id(),
            name: self.builder.tn_config.node_info.name.clone(),
            bls_public_key: public_key,
            authority_id: public_key.into(),
            execution_address: self.builder.tn_config.node_info.execution_address,
            primary_network_key: self.key_config.primary_network_public_key(),
            worker_network_key: self.key_config.worker_network_public_key(DEFAULT_WORKER_ID),
            primary_external_address: self
                .builder
                .tn_config
                .node_info
                .primary_network_address()
                .clone(),
            worker_external_address: self
                .builder
                .tn_config
                .node_info
                .worker_network_address(DEFAULT_WORKER_ID)
                .ok_or_eyre("no worker network address in node info")?
                .clone(),
            version: self.version_str,
        };
        Ok(EngineToPrimaryRpc::new(
            self.consensus_bus.clone(),
            self.consensus_chain.clone(),
            node_info,
            self.admission_snapshots.clone(),
        ))
    }

    /// Construct every worker in the committee's on-chain worker range.
    ///
    /// Refresh each active handle and initialize pools and RPC servers in id order to preserve the
    /// engine's contiguous worker indexing, then bring up the epoch networks concurrently.
    /// Extra configured swarms keep listening, so they get this epoch's admission window and its
    /// renewal, but no worker node and no batch-topic subscription, until a future epoch
    /// activates their ids.
    /// Workers removed from the committee close transaction admission before the new epoch's
    /// workers start.
    #[allow(clippy::too_many_arguments)]
    async fn spawn_worker_node_components(
        &mut self,
        consensus_config: &ConsensusConfig<DB>,
        engine: &ExecutionNode,
        epoch_task_spawner: TaskSpawner,
        rpc_context: WorkerRpcContext,
        gas_accumulator: GasAccumulator,
        previous_committee_keys: HashSet<BlsPublicKey>,
    ) -> eyre::Result<Vec<WorkerNode<DB>>> {
        engine
            .start_worker_readiness_epoch(
                consensus_config.committee().number_of_workers(),
                consensus_config.shutdown().subscribe(),
            )
            .await;
        // the current committee's BLS keys, so each worker handle keeps the batch-sync
        // stall mark inside the committee tier of its peer order (#1773)
        let committee_keys: HashSet<BlsPublicKey> = consensus_config
            .committee()
            .authorities()
            .into_iter()
            .map(|a| *a.protocol_key())
            .collect();
        self.worker_network_handles
            .iter_mut()
            .take(consensus_config.committee().number_of_workers())
            .for_each(|handle| {
                handle.update_task_spawner(epoch_task_spawner.clone());
                handle.update_epoch(consensus_config.committee().epoch(), committee_keys.clone());
            });

        engine.deactivate_workers_above(consensus_config.committee().number_of_workers()).await;
        self.publish_inactive_worker_windows(
            consensus_config,
            &epoch_task_spawner,
            previous_committee_keys.clone(),
        )
        .await?;

        // Follow mode changes while workers initialize.
        let engine_for_sync_status = engine.clone();
        let mut rx_node_mode = self.consensus_bus.node_mode().subscribe();
        epoch_task_spawner.spawn_task("Worker RPC Sync Status", async move {
            loop {
                let syncing = node_mode_is_syncing(*rx_node_mode.borrow_and_update());
                engine_for_sync_status.set_workers_syncing(syncing).await;
                if rx_node_mode.changed().await.is_err() {
                    break Ok(());
                }
            }
        });

        futures::stream::iter(consensus_config.committee().worker_ids().map(Ok))
            .try_for_each(|worker_id| {
                self.initialize_worker_node(
                    worker_id,
                    engine,
                    rpc_context.clone(),
                    &gas_accumulator,
                )
            })
            .await?;

        futures::future::try_join_all(consensus_config.committee().worker_ids().map(|worker_id| {
            self.spawn_worker_node(
                worker_id,
                consensus_config,
                engine,
                &gas_accumulator,
                previous_committee_keys.clone(),
            )
        }))
        .await
    }

    /// Publish this epoch's admission window to every configured worker swarm outside the
    /// on-chain worker range.
    ///
    /// These swarms keep their process-lifetime listeners. Without a versioned window their
    /// admission falls back to Missing (startup) or Stale (after a shrink), and both map to Open
    /// under Closed. Each gets the same window as the active workers and its renewal on this
    /// epoch's spawner. No worker node, gossip subscription or dial starts for these ids.
    ///
    /// Each also drops its batch topic (#1459). A swarm subscribed while its id was active would
    /// otherwise keep that epoch's publisher allowlist and relay batches from validators who have
    /// since left the committee, with no worker node to deliver them to. A dropped topic is
    /// logged at debug; dropping a topic the swarm never joined does nothing and logs nothing.
    async fn publish_inactive_worker_windows(
        &self,
        consensus_config: &ConsensusConfig<DB>,
        epoch_task_spawner: &TaskSpawner,
        previous_committee_keys: HashSet<BlsPublicKey>,
    ) -> eyre::Result<()> {
        let committee_keys: HashSet<BlsPublicKey> = consensus_config
            .committee()
            .authorities()
            .into_iter()
            .map(|a| *a.protocol_key())
            .collect();
        let next_committee_keys: HashSet<BlsPublicKey> =
            consensus_config.next_committee_keys().iter().copied().collect();
        futures::future::try_join_all(
            self.worker_network_handles
                .iter()
                .skip(consensus_config.committee().number_of_workers())
                .map(|handle| {
                    let window = Self::init_network_for_epoch(
                        handle.inner_handle(),
                        u64::from(consensus_config.committee().epoch()),
                        previous_committee_keys.clone(),
                        committee_keys.clone(),
                        next_committee_keys.clone(),
                        epoch_task_spawner,
                        consensus_config.network_config().admission().refresh_interval(),
                    );
                    let worker_id = handle.worker_id();
                    let batch_topic = tn_config::LibP2pConfig::worker_batch_topic(
                        consensus_config.chain_id(),
                        worker_id,
                    );
                    async move {
                        window.await?;
                        if handle.inner_handle().unsubscribe(batch_topic).await? {
                            debug!(
                                target: "epoch-manager",
                                worker_id,
                                "dropped the batch topic of a worker outside the committee's worker range"
                            );
                        }
                        Ok::<_, eyre::Report>(())
                    }
                }),
        )
        .await
        .map(drop)
    }

    /// Publish this epoch's scheduled and eligible validator keys to every swarm for tracking.
    ///
    /// `scheduled` is the epoch + 2 committee that [`Self::create_consensus`] read at
    /// `epoch_start_header` for its prefetch, empty when that read failed. The eligible pool
    /// (pending activation, active and pending exit validators) is read at the same pin on a task
    /// of this epoch's spawner, off the entry path. Both sets go to the primary swarm and to every
    /// configured worker swarm, including the swarms outside the on-chain worker range, because
    /// each swarm resolves and exports its own tracked records. Tracked keys are never admitted,
    /// so nothing here feeds the admission predicate. The peer managers re-resolve the keys on
    /// their heartbeat, so the publication runs once per epoch entry.
    ///
    /// A historical epoch publishes nothing, so a catching-up node does not read the pool once
    /// per replayed epoch. Like the prefetch, the pool read is not retried: a failure logs a
    /// warning and publishes nothing, which leaves each swarm's tracked keys at its last
    /// publication.
    ///
    /// The swarms are sent to concurrently, each bounded by [`TRACKED_KEYS_SEND_TIMEOUT`], so a
    /// swarm whose command channel stays full misses this publication with a warning and never
    /// holds it back from the others.
    async fn publish_tracked_keys(
        &self,
        engine: &ExecutionNode,
        epoch_task_spawner: TaskSpawner,
        epoch_start_header: &SealedHeader,
        primary_handle: PrimaryNetworkHandle,
        epoch: Epoch,
        scheduled: HashSet<BlsPublicKey>,
    ) {
        if matches!(self.epoch_position(epoch).await, EpochPosition::Historical) {
            debug!(target: "epoch-manager", epoch, "historical epoch, skipping tracked key publication");
            return;
        }
        let engine = engine.clone();
        let epoch_start_header = epoch_start_header.clone();
        let worker_handles = self.worker_network_handles.clone();
        let epoch = u64::from(epoch);
        epoch_task_spawner.spawn_task("Publish tracked validator keys", async move {
            let eligible: HashSet<BlsPublicKey> =
                match engine.committee_eligible_keys_at_header(&epoch_start_header).await {
                    Ok(keys) => keys.into_iter().collect(),
                    Err(error) => {
                        warn!(target: "epoch-manager", ?error, epoch, "eligible pool read failed, skipping tracked key publication");
                        return Ok(());
                    }
                };
            let primary = send_tracked_keys(
                primary_handle.inner_handle(),
                epoch,
                scheduled.clone(),
                eligible.clone(),
            );
            let workers = futures::future::join_all(worker_handles.iter().map(|worker_handle| {
                send_tracked_keys(
                    worker_handle.inner_handle(),
                    epoch,
                    scheduled.clone(),
                    eligible.clone(),
                )
            }));
            let (primary, workers) = tokio::join!(primary, workers);
            if let Err(error) = primary {
                warn!(target: "epoch-manager", ?error, epoch, "failed to publish tracked keys to the primary swarm");
            }
            for (worker_id, result) in workers.into_iter().enumerate() {
                if let Err(error) = result {
                    warn!(target: "epoch-manager", ?error, epoch, worker_id, "failed to publish tracked keys to a worker swarm");
                }
            }
            Ok(())
        });
    }

    /// Initialize one worker's persistent components in ascending worker-id order.
    ///
    /// Test initialization per id so activating a new worker after startup creates its pool
    /// and RPC server without reopening the existing workers' listeners.
    async fn initialize_worker_node(
        &self,
        worker_id: WorkerId,
        engine: &ExecutionNode,
        rpc_context: WorkerRpcContext,
        gas_accumulator: &GasAccumulator,
    ) -> eyre::Result<()> {
        // The worker's shared base-fee container and a u64 snapshot of its current value. The
        // pool receives the live container so its pending fee tracks the accumulator across
        // epoch boundaries (issue #1262). The snapshot serves the every-epoch setter below
        // (base fee is constant within an epoch).
        let base_fee_container = gas_accumulator.base_fee(worker_id);
        let base_fee = base_fee_container.base_fee();
        // The worker's per-query base-fee handle: the RPC server keeps it and resolves
        // `eth_feeHistory`'s next-block entry through the accumulator on every quote, so
        // the quote survives worker-count changes (#1282).
        let worker_base_fee = gas_accumulator.worker_base_fee(worker_id);

        {
            let network_handle = self
                .worker_network_handles
                .get(usize::from(worker_id))
                .ok_or_else(|| eyre!("no network handle for worker {worker_id}"))?;

            // Worker 0 is initialized in EpochManager::run before startup sync. Other workers
            // are initialized on the first epoch entry where their id is active. Retained pools
            // are reused when governance reactivates their worker ids.
            match engine.worker_state(worker_id).await {
                WorkerState::Uninitialized => {
                    let node_info = RpcNodeInfo {
                        chain_id: rpc_context.chain_id,
                        name: rpc_context.name,
                        bls_public_key: rpc_context.bls_public_key,
                        authority_id: rpc_context.authority_id,
                        execution_address: rpc_context.execution_address,
                        primary_network_key: rpc_context.primary_network_key,
                        worker_network_key: self.key_config.worker_network_public_key(worker_id),
                        primary_external_address: rpc_context.primary_external_address,
                        worker_external_address: self
                            .builder
                            .tn_config
                            .node_info
                            .worker_network_address(worker_id)
                            .ok_or_else(|| eyre!("no network address for worker {worker_id}"))?
                            .clone(),
                        version: rpc_context.version,
                    };
                    let engine_to_primary = EngineToPrimaryRpc::new(
                        rpc_context.consensus_bus,
                        self.consensus_chain.clone(),
                        node_info,
                        self.admission_snapshots.clone(),
                    );
                    engine
                        .initialize_worker_components(
                            worker_id,
                            engine_to_primary,
                            base_fee_container,
                            worker_base_fee,
                        )
                        .await?;
                    // The worker's one peer-count task lives as long as its swarm, on the node's
                    // spawner, so later epoch entries start nothing (#1438).
                    engine.spawn_worker_peer_count(network_handle.clone()).await?;
                }
                WorkerState::Stopped | WorkerState::Running => {
                    // Restore this epoch's fee before a removed worker starts accepting again.
                    engine.restart_worker_rpc(worker_id, base_fee).await?;
                }
            }
        }

        // Ensure the worker's transaction pool charges the accumulator's base fee for this epoch.
        // On the init path above the pool was created with this value; this call additionally
        // covers the respawn path, where initialization is skipped.
        engine.set_worker_base_fee(worker_id, base_fee).await?;

        // A newly created RPC shim may not have existed when the mode watcher last ran.
        engine
            .set_workers_syncing(node_mode_is_syncing(self.consensus_bus.current_node_mode()))
            .await;

        Ok(())
    }

    /// Attach one initialized worker's epoch network and node, independently of other workers.
    async fn spawn_worker_node(
        &self,
        worker_id: WorkerId,
        consensus_config: &ConsensusConfig<DB>,
        engine: &ExecutionNode,
        gas_accumulator: &GasAccumulator,
        previous_committee_keys: HashSet<BlsPublicKey>,
    ) -> eyre::Result<WorkerNode<DB>> {
        let base_fee = gas_accumulator.base_fee(worker_id).base_fee();
        let network_handle = self
            .worker_network_handles
            .get(usize::from(worker_id))
            .ok_or_else(|| eyre!("no network handle for worker {worker_id}"))?
            .clone();
        let epoch_task_spawner = network_handle.get_task_spawner().clone();

        let validator = engine
            .new_batch_validator(&worker_id, base_fee, consensus_config.committee().epoch())
            .await;
        self.spawn_worker_network_for_epoch(
            consensus_config,
            &worker_id,
            validator.clone(),
            epoch_task_spawner,
            &network_handle,
            previous_committee_keys,
        )
        .await?;

        // Observer transaction forwarding: a non-committee worker forwards each transaction it
        // accepts to the JSON-RPC endpoint of the validator that owns it, discovered over
        // kademlia (issue #804). The endpoint is chosen by a committee member, so the policy
        // decides which advertised hosts this node is willing to dial (issue #1092); it refuses
        // non-public hosts unless the operator opted in for a single-host deployment. The
        // worker's own pool rides along so a forward that gets no verdict returns its
        // transactions there instead of losing them (issue #1145).
        let forwarder = Arc::new(WorkerRpcForwarder::new(
            network_handle.get_task_spawner().clone(),
            ForwardTargetPolicy::from_allow_private(
                consensus_config.parameters().allow_private_forward_targets,
            ),
            Some(engine.get_worker_transaction_pool(&worker_id).await?),
        ));

        forwarder.clear_submit_coverage(worker_id);
        let in_committee =
            consensus_config.authority_id().is_some_and(|id| consensus_config.in_committee(&id));
        if !in_committee {
            let coverage =
                SubmitCoverageMonitor { forwarder: forwarder.clone(), worker: worker_id };
            let handle = network_handle.inner_handle().clone();
            network_handle.get_task_spawner().spawn_task("Observer submit coverage", async move {
                let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                futures::stream::unfold(
                    (interval, coverage, handle),
                    |(mut interval, coverage, handle)| async move {
                        interval.tick().await;
                        // Bound a stalled command channel and a lost reply. Missing observations
                        // must not leave the last successful snapshot looking ready indefinitely.
                        let observation = tokio::time::timeout(
                            std::time::Duration::from_secs(5),
                            handle.get_committee_rpc_snapshot(),
                        )
                        .await;
                        observation.ok().and_then(Result::ok).map_or_else(
                            || coverage.forwarder.clear_submit_coverage(coverage.worker),
                            |snapshot| {
                                coverage.forwarder.observe_submit_coverage(
                                    coverage.worker,
                                    snapshot.members(),
                                    snapshot.rpcs(),
                                    snapshot.advertisements(),
                                )
                            },
                        );
                        Some(((), (interval, coverage, handle)))
                    },
                )
                .for_each(|()| std::future::ready(()))
                .await;
                Ok(())
            });
        }

        let worker = WorkerNode::new(
            worker_id,
            consensus_config.clone(),
            network_handle.clone(),
            validator,
            forwarder,
            self.consensus_chain.clone(),
        );

        Ok(worker)
    }

    /// Stand up the [`PrimaryNetwork`] interface for this epoch over the shared swarm.
    ///
    /// This operates on the per-epoch interface, not the swarm itself. Every epoch refreshes
    /// the previous/current/next committee membership (via [`init_network_for_epoch`]) and the
    /// gossip publisher sets so the network bans and routes against the current committee. The
    /// `primary_topic` (certificates) is restricted to the current committee, while the
    /// `consensus_output_topic` and `epoch_vote_topic` are restricted to the previous/current/next
    /// committee window (issue #912): both carry epoch-boundary traffic from validators rotating
    /// out or in, so their publisher set must span the same window the peer manager exempts from
    /// penalties. The listener is already bound during process startup.
    ///
    /// Peers are dialed when this node is a CVV (it must reach the other CVVs) or when it has no
    /// connected peers; a non-committee node that already has peers does not pester the
    /// committee. The method then spawns the network on the
    /// epoch-scoped spawner.
    #[allow(clippy::too_many_arguments)]
    async fn spawn_primary_network_for_epoch(
        &mut self,
        consensus_config: &ConsensusConfig<DB>,
        state_sync: StateSynchronizer<DB>,
        epoch_task_spawner: TaskSpawner,
        network_handle: &PrimaryNetworkHandle,
        consensus_bus: ConsensusBus,
        previous_committee_keys: HashSet<BlsPublicKey>,
    ) -> eyre::Result<()> {
        // get event streams for the primary network handler
        let rx_event_stream =
            self.consensus_bus.subscribe_primary_network_events(consensus_config.epoch());

        // set committee for network to prevent banning
        debug!(target: "epoch-manager", auth=?consensus_config.authority_id(), "spawning primary network for epoch");
        let committee_keys: HashSet<BlsPublicKey> = consensus_config
            .committee()
            .authorities()
            .into_iter()
            .map(|a| *a.protocol_key())
            .collect();

        let next_committee_keys: HashSet<BlsPublicKey> =
            consensus_config.next_committee_keys().iter().copied().collect();
        // Publishers authorized for the epoch-boundary topics (`epoch_vote_topic`,
        // `consensus_output_topic`): the previous/current/next committee window. This gossip is
        // exactly the traffic that crosses an epoch boundary. Epoch-close votes and an epoch's
        // final consensus output are authored by the OUTGOING committee and gossipped into the
        // next epoch, so a current-committee-only allowlist would reject those in-flight boundary
        // messages during rotation (and stop re-propagating them), stalling certification of the
        // just-closed epoch; a validator rotating in may likewise start publishing early. This is
        // the same window the peer manager already derives validator penalty-exemption from via
        // `update_committees` (the previous/current/next slots, issue #715), so the
        // propagation-authorization window and the penalty-exemption window agree rather than
        // dropping gossip from a peer the scoring layer already trusts. Never-committee peers are
        // still excluded. Built here, before the committee sets are moved into
        // `init_network_for_epoch`. See issues #898 and #912.
        let boundary_publishers: HashSet<BlsPublicKey> = previous_committee_keys
            .iter()
            .chain(committee_keys.iter())
            .chain(next_committee_keys.iter())
            .copied()
            .collect();
        Self::init_network_for_epoch(
            network_handle.inner_handle(),
            u64::from(consensus_config.committee().epoch()),
            previous_committee_keys,
            committee_keys.clone(),
            next_committee_keys,
            &epoch_task_spawner,
            consensus_config.network_config().admission().refresh_interval(),
        )
        .await?;

        // The allowlists set below belong to the epoch the node enters. The position tells the
        // reject path whether a resolved author outside them may be charged: only at the live
        // tip. A replaying node drops such gossip without a penalty, because the author is most
        // likely a live committee member of a later epoch.
        let position = self.epoch_position(consensus_config.committee().epoch()).await;
        network_handle.inner_handle().set_epoch_position(position).await?;

        // Update the authorized publishers for gossip every epoch. `primary_topic`,
        // `epoch_vote_topic` and `consensus_output_topic` are all committee-only publish topics:
        // restricting the publisher set makes the network layer (`verify_gossip`) drop messages
        // from non-committee sources before re-propagation, and re-subscribing here every epoch
        // refreshes the allowlist across committee rotation (the swarm overwrites the previous
        // set). `primary_topic` uses the current committee; the two boundary topics use the wider
        // previous/current/next window (see `boundary_publishers` above) so late gossip from a
        // rotated-out validator and early gossip from a rotating-in one are still relayed. See
        // issues #898 and #912.
        network_handle
            .inner_handle()
            .subscribe_with_publishers(
                tn_config::LibP2pConfig::primary_topic(consensus_config.chain_id()),
                committee_keys,
            )
            .await?;
        network_handle
            .inner_handle()
            .subscribe_with_publishers(
                tn_config::LibP2pConfig::epoch_vote_topic(consensus_config.chain_id()),
                boundary_publishers.clone(),
            )
            .await?;
        network_handle
            .inner_handle()
            .subscribe_with_publishers(
                tn_config::LibP2pConfig::consensus_output_topic(consensus_config.chain_id()),
                boundary_publishers,
            )
            .await?;

        if self.consensus_bus.is_cvv()
            || !probe(network_handle.inner_handle().established_peer_count()).await.is_reachable()
        {
            // always dial peers for the new epoch
            // do this if a CVV (may need to connect to the other CVVs) or if we don't have any
            // peers if we are not a committee member and have peers then do not pester
            // the committee
            for (_authority_id, bls_pubkey) in consensus_config
                .committee()
                .others_primaries_by_id(consensus_config.authority_id().as_ref())
            {
                self.dial_peer_bls(
                    network_handle.inner_handle().clone(),
                    bls_pubkey,
                    epoch_task_spawner.clone(),
                );
            }
        }

        // re-probe each peer's epoch-pack sync capability this epoch: committees
        // rotate and binaries are upgraded at the boundary, so a peer that could
        // only speak legacy last epoch may now serve the sync protocol (739, step 6)
        network_handle.clear_sync_capability();

        // spawn primary network over the node's sync ledgers, so the public hold budgets and
        // the per-key serve cap survive the epoch change
        PrimaryNetwork::new(
            rx_event_stream,
            network_handle.clone(),
            self.primary_sync_ledgers.clone(),
            consensus_config.clone(),
            consensus_bus.app().clone(),
            state_sync,
            epoch_task_spawner.clone(), // tasks should abort with epoch
            self.consensus_chain.clone(),
        )
        .spawn(&epoch_task_spawner);

        Ok(())
    }

    /// Spawn a long-running task that dials a peer by [`BlsPublicKey`], retrying with backoff.
    ///
    /// Dialing self and hubs maintained by their swarm is skipped. Startup callers use the
    /// node-lifetime spawner, so their retries survive epoch turnover; per-epoch callers use
    /// the epoch spawner and are cancelled at its boundary. Backoff doubles up to 120s. Only a
    /// successful dial or an already-connected peer ends retries immediately; an in-flight dial
    /// may still fail and must keep being retried. Dial outcome waits and established-peer
    /// probes each have a one-second bound, including channel admission. A timed-out outcome
    /// wait does not cancel the swarm's transport dial. The task only gives up once it has
    /// retried enough and another peer is established. It will not abandon dialing while
    /// isolated, and task-manager shutdown cancels retries.
    pub(super) fn dial_peer_bls<Req: TNMessage, Res: TNMessage>(
        &self,
        handle: NetworkHandle<Req, Res>,
        bls_pubkey: BlsPublicKey,
        task_spawner: TaskSpawner,
    ) {
        if bls_pubkey == self.key_config.public_key()
            || self.trusted_peer_keys.contains(&bls_pubkey)
        {
            // Don't try to dial ourselves.
            return;
        }
        // The caller selects node-lifetime or epoch-lifetime reconnect work.
        let task_name = format!("DialPeer {bls_pubkey}");
        task_spawner.spawn_task(task_name, async move {
            debug!(target: "epoch-manager", ?bls_pubkey, "dialing peer");
            retry_peer_dial(
                bls_pubkey,
                || {
                    let handle = handle.clone();
                    async move {
                        handle.dial_by_bls(bls_pubkey).await.map_or_else(
                            |error| {
                                if matches!(error, NetworkError::AlreadyConnected(_)) {
                                    DialOutcome::Connected
                                } else if matches!(error, NetworkError::AlreadyDialing(_)) {
                                    DialOutcome::Pending
                                } else {
                                    warn!(target: "epoch-manager", %error, "failed to dial {bls_pubkey}");
                                    DialOutcome::Failed
                                }
                            },
                            |()| DialOutcome::Connected,
                        )
                    }
                },
                || handle.established_peer_count(),
            )
            .await;
            Ok(())
        });
    }

    /// Stand up the [`WorkerNetwork`] interface for this epoch over the shared swarm.
    ///
    /// The worker analogue of [`spawn_primary_network_for_epoch`]: every epoch refreshes
    /// committee membership (via [`init_network_for_epoch`]) and the gossip subscriptions, while
    /// the listener is already bound during process startup. Like the primary, the worker dials
    /// this epoch's committee peers when the node is in the committee or its worker swarm has no
    /// peer, before spawning the network on the epoch-scoped spawner. Reachability is observed
    /// independently.
    ///
    /// The batch topic is subscribed only by committee validators, restricted to committee
    /// publishers, so they can prefetch batch bodies into `NodeBatchesCache` ahead of the vote
    /// path. Observers skip it and unsubscribe: they receive batch bodies inside the verified
    /// consensus output and epoch packs they already download (`crates/state-sync`), so the
    /// digest gossip would only fetch the same bytes a second time (issue #960). Non-CVVs push
    /// the transactions they accept to the committee over RPC rather than gossiping them
    /// (issue #804).
    #[allow(clippy::too_many_arguments)]
    async fn spawn_worker_network_for_epoch(
        &self,
        consensus_config: &ConsensusConfig<DB>,
        worker_id: &u16,
        validator: Arc<dyn BatchValidation>,
        epoch_task_spawner: TaskSpawner,
        network_handle: &WorkerNetworkHandle,
        previous_committee_keys: HashSet<BlsPublicKey>,
    ) -> eyre::Result<()> {
        // get event streams for the worker network handler
        let rx_event_stream = self
            .worker_event_streams
            .get(usize::from(*worker_id))
            .ok_or_else(|| eyre!("no event stream for worker {worker_id}"))?
            .subscribe();
        debug!(target: "epoch-manager", "spawning worker network for epoch");

        let committee_keys: HashSet<BlsPublicKey> = consensus_config
            .committee()
            .authorities()
            .into_iter()
            .map(|a| *a.protocol_key())
            .collect();

        let next_committee_keys: HashSet<BlsPublicKey> =
            consensus_config.next_committee_keys().iter().copied().collect();
        Self::init_network_for_epoch(
            network_handle.inner_handle(),
            u64::from(consensus_config.committee().epoch()),
            previous_committee_keys,
            committee_keys.clone(),
            next_committee_keys,
            &epoch_task_spawner,
            consensus_config.network_config().admission().refresh_interval(),
        )
        .await?;

        // the batch topic allowlist below belongs to the entered epoch: only a node at the live
        // tip may charge a resolved author outside it (see the primary network for the reason)
        let position = self.epoch_position(consensus_config.committee().epoch()).await;
        network_handle.inner_handle().set_epoch_position(position).await?;

        let worker_address = consensus_config.worker_address(*worker_id);
        debug!(target: "epoch-manager", ?worker_address, "spawning worker network for epoch");

        // Dial the committee's workers on the primary's rule: a committee member always does (the
        // peer manager drops a dial to a peer already connected), a node outside the committee
        // only while its worker swarm has no peer. Otherwise every synced observer and public
        // node would dial every validator at each epoch start, and validators that admit only
        // their committee drop all of those dials (#1910). Any established connection counts, an
        // inbound one included, as on the primary. That is intended: a public node with a peer
        // reaches the committee's workers only through the peers it was configured with, since
        // discovery leaves out the members it was not given, and its batch fetches go to the
        // peers it is connected to.
        if self.consensus_bus.is_cvv()
            || !probe(network_handle.inner_handle().established_peer_count()).await.is_reachable()
        {
            for (_, peer) in consensus_config.committee().others_primaries_by_id(
                consensus_config.authority().as_ref().map(|a| a.id()).as_ref(),
            ) {
                self.dial_peer_bls(
                    network_handle.inner_handle().clone(),
                    peer,
                    epoch_task_spawner.clone(),
                );
            }
        }

        // Decide the batch-digest gossip subscription for this epoch (issue #960). Committee
        // validators subscribe to warm the vote path's batch cache; observers unsubscribe,
        // because state-sync already delivers batch bodies with the consensus output they
        // follow, so the prefetch would refetch bytes they are downloading anyway.
        //
        // The decision is two-sided rather than a bare skip because the worker swarm is
        // process-lifetime: a validator that subscribed in one epoch stays subscribed into every
        // later epoch unless the subscription is explicitly dropped. Skipping alone would also
        // skip the only refresh of this topic's authorized-publisher allowlist, freezing it on
        // the committee that was current when the node last subscribed.
        let batch_topic =
            tn_config::LibP2pConfig::worker_batch_topic(consensus_config.chain_id(), *worker_id);
        let mode = self.consensus_bus.current_node_mode();
        if should_subscribe_batch_topic(mode) {
            debug!(target: "epoch-manager", ?mode, "subscribing to worker batch topic");
            network_handle
                .inner_handle()
                .subscribe_with_publishers(batch_topic, committee_keys.into_iter().collect())
                .await?;
        } else {
            debug!(target: "epoch-manager", ?mode, "skipping worker batch topic - follows consensus output");
            network_handle.inner_handle().unsubscribe(batch_topic).await?;
        }

        // one ledger for all workers of the node; a new epoch empties it (issue #1794)
        self.reported_batches.enter_epoch(consensus_config.committee().epoch());

        // spawn worker network
        WorkerNetwork::new(
            rx_event_stream,
            network_handle.clone(),
            consensus_config.clone(),
            *worker_id,
            validator,
            self.consensus_chain.clone(),
            self.reported_batches.clone(),
        )
        .spawn(&epoch_task_spawner);

        Ok(())
    }

    /// Decide this epoch's [`NodeMode`] and publish it to [`ConsensusBus::node_mode`].
    ///
    /// An existing `CvvInactive` state is sticky: a node syncing to rejoin
    /// the committee stays inactive until that resolves elsewhere, and entering a new epoch this
    /// way starts the epoch's rejoin count again (see `RejoinState`). Otherwise the node is an
    /// `Observer` if it is not in this committee or a newer epoch record excludes it from the
    /// committee. A locally eligible node starts as `CvvInactive` when a newer epoch record, or a
    /// certified record for this epoch, proves it must catch up, and otherwise starts as
    /// `CvvActive`. `CvvActive` is optimistic: the node assumes it is caught up and is demoted to
    /// inactive later if that turns out to be false.
    /// The chosen mode is written to the [`ConsensusBus`] before returning. Entering an epoch also
    /// starts its record of this node's signatures (`SigningActivity`), which a mode change inside
    /// the epoch keeps.
    async fn identify_node_mode(
        &self,
        consensus_config: &ConsensusConfig<DB>,
        consensus_bus: &ConsensusBus,
    ) -> eyre::Result<NodeMode> {
        // `tn_signingStatus` reports only this epoch's signatures; re-entering the same epoch on a
        // mode change keeps them
        let epoch = consensus_config.committee().epoch();
        self.consensus_bus.signing_activity().send_if_modified(|state| state.enter_epoch(epoch));
        if self.consensus_bus.is_cvv_inactive() {
            // If we have an inactive mode then it was set so keep it for now.
            // entering a new epoch inactive starts its rejoin count again; a restart inside the
            // epoch (a demotion) keeps it, so the per-epoch cap on failed promotions holds
            self.consensus_bus.rejoin_state().send_if_modified(|state| state.enter_epoch(epoch));
            return Ok(NodeMode::CvvInactive);
        }
        debug!(target: "epoch-manager", authority_id=?consensus_config.authority_id(), "identifying node mode..." );
        let in_committee = consensus_config
            .authority_id()
            .map(|id| consensus_config.in_committee(&id))
            .unwrap_or(false);
        // A failed storage lookup inside prime_consensus aborts epoch startup loudly rather
        // than priming the rounds from a silently-defaulted consensus header.
        state_sync::prime_consensus(
            consensus_bus.app(),
            consensus_config,
            self.consensus_chain.clone(),
        )
        .await
        .wrap_err(
            "failed to READ the consensus store while priming consensus state: this is a \
             storage error, not a missing record - do NOT delete the chain-data directories",
        )?;
        let initial_mode = if !in_committee {
            NodeMode::Observer
        } else {
            // Assume we are caught up, will be demoted to inactive if this is not true...
            NodeMode::CvvActive
        };
        // Apply the same record-tip veto as startup so stale execution state cannot restore a
        // validator that has rotated out. A record older than this committee cannot veto admission.
        let epochs = self.consensus_chain.epochs();
        let local_epoch = consensus_config.committee().epoch();
        let record = epochs.latest_record().await;
        let certified =
            super::newest_certified_record(epochs, local_epoch).await.map(|record| record.epoch);
        let mode = super::node_mode_from_epoch_record(
            initial_mode,
            local_epoch,
            &self.key_config.primary_public_key(),
            record.as_ref(),
            certified,
        );

        debug!(target: "epoch-manager", ?mode, "node mode identified");
        // update consensus bus
        self.consensus_bus.node_mode().send_modify(|v| *v = mode);

        Ok(mode)
    }

    /// Point a network handle at a new epoch's committee membership.
    ///
    /// Every epoch publishes its immutable authoritative committee window and renews its
    /// admission lease on the epoch-scoped spawner. Shutdown cancels renewal; delayed commands
    /// from an older epoch cannot overwrite a newer window. Every swarm uses the same contract.
    ///
    /// Process startup has already registered bootstrap peers, so `known_peers` is populated
    /// before the peer manager resolves these committee slots.
    async fn init_network_for_epoch<Req: TNMessage, Res: TNMessage>(
        handle: &NetworkHandle<Req, Res>,
        epoch: u64,
        previous_committee_keys: HashSet<BlsPublicKey>,
        committee_keys: HashSet<BlsPublicKey>,
        next_committee_keys: HashSet<BlsPublicKey>,
        epoch_task_spawner: &TaskSpawner,
        refresh_interval: Duration,
    ) -> eyre::Result<()> {
        handle
            .update_committees_at(
                epoch,
                previous_committee_keys.clone(),
                committee_keys.clone(),
                next_committee_keys.clone(),
            )
            .await?;
        let handle = handle.clone();
        epoch_task_spawner.spawn_task("Renew admission committee snapshot", async move {
            let interval = tokio::time::interval(refresh_interval);
            futures::stream::unfold(interval, |mut interval| async move {
                interval.tick().await;
                Some(((), interval))
            }).for_each(move |()| {
                let handle = handle.clone();
                let previous = previous_committee_keys.clone();
                let current = committee_keys.clone();
                let next = next_committee_keys.clone();
                async move {
                    let _ = handle.renew_committees_at(epoch, previous, current, next).await
                        .inspect_err(|error| warn!(target: "epoch-manager", ?error, epoch, "admission snapshot renewal failed"));
                }
            }).await;
            Ok(())
        });
        Ok(())
    }

    /// Resolve a swarm listener [`Multiaddr`] from an env var, falling back to a default.
    ///
    /// Lets cloud deployments override the primary/worker listen address (e.g. to bind a
    /// container's external address) without changing config. When the env var is set, the
    /// parsed address has the node's [`NetworkPublicKey`] appended as a `/p2p/` component to
    /// match the format produced by keytool generation; an unparseable value or one carrying a
    /// conflicting `/p2p/` key is an error. When unset, `fallback` is returned as-is.
    pub(super) fn parse_listener_address_for_swarm(
        env_var: &str,
        network_pubkey: NetworkPublicKey,
        fallback: Multiaddr,
    ) -> eyre::Result<Multiaddr> {
        std::env::var(env_var)
            .map(|addr| {
                addr.parse()
                    .map_err(|e| {
                        eyre::eyre!(
                            "Failed to parse listener multiaddr from env {env_var} ({addr})\n{e}"
                        )
                    })
                    // add Protocol::P2p to multiaddr to maintain consistency with
                    // bin/telcoin-network/src/keytool/generate.rs
                    .and_then(|multi: Multiaddr| {
                        multi.with_p2p(network_pubkey.into()).map_err(|_| {
                            eyre::eyre!(
                                "{env_var} multiaddr contains a different P2P protocol {:?}",
                                std::env::var(env_var)
                            )
                        })
                    })
            })
            .unwrap_or(Ok(fallback))
    }
}

/// Outcome of replaying consensus output that was validated but not yet executed before a restart.
///
/// Replay happens before consensus is reconfigured, so both hashes describe progress made purely by
/// re-forwarding persisted output to the engine. The two fields are independent: replay can cross
/// the epoch boundary (`epoch_close_hash` set) without ever needing the caller to wait on a
/// mid-epoch `last_replayed_hash`, and vice versa.
pub(super) struct ReplayResult {
    /// Set when replay reached the epoch boundary: the consensus header hash the caller must close
    /// the epoch with before starting the next one. Drives the replay-and-close early return.
    epoch_close_hash: Option<ConsensusHeaderDigest>,
    /// Hash of the last output actually forwarded to the engine during replay, or `None` if
    /// nothing was replayed. The caller waits on this (never on DB-latest, which may have been
    /// persisted but never sent) to confirm execution caught up before live consensus resumes.
    last_replayed_hash: Option<ConsensusHeaderDigest>,
}

impl ReplayResult {
    /// Take `Self::epoch_close_hash` if it exists.
    pub(super) fn take_epoch_close_hash(&mut self) -> Option<ConsensusHeaderDigest> {
        self.epoch_close_hash.take()
    }

    /// Take `Self::last_replayed_hash` if it exists.
    pub(super) fn take_last_replayed_hash(&mut self) -> Option<ConsensusHeaderDigest> {
        self.last_replayed_hash.take()
    }
}

/// Whether this [`NodeMode`] means the node is catching up on consensus output rather than
/// serving a current view (issue #1231).
///
/// `CvvInactive` is the demoted catch-up mode: the node is streaming missed consensus output
/// to rejoin the committee, so its RPC `latest` view is stale. `CvvActive` is optimistic-current
/// by definition (the node is demoted when that turns out false), and `Observer` follows
/// consensus output continuously with no behind/caught-up signal today; both answer
/// not-syncing. Written as an exhaustive match so a new [`NodeMode`] variant fails to compile
/// until this decision is made for it.
fn node_mode_is_syncing(mode: NodeMode) -> bool {
    match mode {
        NodeMode::CvvInactive => true,
        NodeMode::CvvActive | NodeMode::Observer => false,
    }
}

/// Whether a node in this [`NodeMode`] should subscribe to the worker batch-digest gossip topic.
///
/// Only nodes that consume individual current-epoch batches benefit: a committee validator
/// prefetches the body into `NodeBatchesCache` so the vote path finds it locally instead of
/// fetching it on demand. That includes `CvvInactive` — a validator catching up to rejoin warms
/// the cache it will vote against, and a mode-change re-entry does not clear that cache, so the
/// warm-up survives its promotion. An `Observer` never votes and receives batch bodies inside the
/// verified consensus output and epoch packs it already downloads (`crates/state-sync`), so for it
/// the prefetch is pure duplicate bandwidth.
///
/// Equivalent to [`ConsensusBus::is_cvv`], written as an exhaustive match so a new [`NodeMode`]
/// variant fails to compile until this decision is made for it.
fn should_subscribe_batch_topic(mode: NodeMode) -> bool {
    match mode {
        NodeMode::CvvActive | NodeMode::CvvInactive => true,
        NodeMode::Observer => false,
    }
}

/// Whether `epoch` may be entered with an on-chain worker count of `num_workers`.
///
/// Governance may activate any prefix of the locally configured swarms. A shortfall fails
/// before consensus starts, using the same fork and capacity checks as process startup, and its
/// error names the missing worker ids with the keys their entries need. Operators can provision
/// surplus swarms before an increase without activating them early.
fn check_committee_worker_count(
    epoch: Epoch,
    num_workers: NonZeroUsize,
    configured_workers: usize,
    key_config: &KeyConfig,
) -> eyre::Result<()> {
    super::check_configured_worker_count(epoch, num_workers.get(), configured_workers, key_config)
}

/// Queue one swarm's tracked keys, waiting at most [`TRACKED_KEYS_SEND_TIMEOUT`] for room in its
/// command channel.
///
/// A send that times out is dropped before it is queued, so a stuck swarm gets nothing late.
async fn send_tracked_keys<Req: TNMessage, Res: TNMessage>(
    handle: &NetworkHandle<Req, Res>,
    epoch: u64,
    scheduled: HashSet<BlsPublicKey>,
    eligible: HashSet<BlsPublicKey>,
) -> eyre::Result<()> {
    tokio::time::timeout(
        TRACKED_KEYS_SEND_TIMEOUT,
        handle.update_tracked_keys(epoch, scheduled, eligible),
    )
    .await
    .map_err(|_| eyre!("command channel full for {TRACKED_KEYS_SEND_TIMEOUT:?}"))??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        check_committee_worker_count, node_mode_is_syncing, should_subscribe_batch_topic, NodeMode,
    };
    #[cfg(not(feature = "adiri"))]
    use crate::manager::node::tests::reth_config_and_db_with_rpc_port;
    use crate::manager::node::tests::{reth_config_and_db, worker_key_config};
    use std::num::NonZeroUsize;

    /// Observer epoch entry joins worker peer waits concurrently and reuses worker pools across
    /// two-to-one-to-two transitions. Removed workers close transaction admission and keep their
    /// RPC listeners, so reactivation does not rebind, even with a partially received request.
    /// Removed workers hand their transactions to worker 0 and reactivate over empty pools.
    #[cfg(not(feature = "adiri"))]
    #[tokio::test]
    async fn epoch_starts_all_workers_and_reuses_components() -> eyre::Result<()> {
        assert_epoch_workers_are_reused(NodeMode::Observer).await
    }

    /// Active CVVs retain worker components and their live fees across epoch entry.
    #[cfg(not(feature = "adiri"))]
    #[tokio::test]
    async fn active_cvv_epoch_starts_all_workers_and_reuses_components() -> eyre::Result<()> {
        assert_epoch_workers_are_reused(NodeMode::CvvActive).await
    }

    /// Inactive CVVs keep their sticky syncing mode while workers shrink and regrow.
    #[cfg(not(feature = "adiri"))]
    #[tokio::test]
    async fn inactive_cvv_epoch_starts_all_workers_and_reuses_components() -> eyre::Result<()> {
        assert_epoch_workers_are_reused(NodeMode::CvvInactive).await
    }

    /// Exercise startup, reuse, shrink, and regrow through the production worker seam.
    #[cfg(not(feature = "adiri"))]
    async fn assert_epoch_workers_are_reused(mode: NodeMode) -> eyre::Result<()> {
        use super::*;
        use crate::engine::TnBuilder;
        use jsonrpsee::core::client::ClientT as _;
        use rand::{rngs::StdRng, SeedableRng as _};
        use std::time::Duration;
        use tn_config::KeyConfig;
        use tn_network_libp2p::{types::NetworkCommand, CommitteeUpdate};
        use tn_reth::{recover_raw_transaction, test_utils::TransactionFactory, RethEnv};
        use tn_storage::mem_db::MemDatabase;
        use tn_test_utils::{wait_until, CommitteeFixture};
        use tn_types::{
            Address, BlsKeypair, Bytes, Committee, P2pNode, MIN_PROTOCOL_BASE_FEE, U256,
        };
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        /// The workers' base fees count up from twice [`MIN_PROTOCOL_BASE_FEE`], the pool's
        /// minimum fee cap, so a transaction priced at that minimum is admitted yet parked below
        /// every worker's fee, and `eth_gasPrice` reports a fee its floor does not lift.
        const FEE: u64 = 2 * MIN_PROTOCOL_BASE_FEE;

        /// The topic operation observed on one worker's network command channel.
        #[derive(Debug, PartialEq)]
        enum BatchTopicChange {
            /// Subscribe with the committee's authorized publishers.
            Subscribe(WorkerId, String, Option<HashSet<BlsPublicKey>>),
            /// Remove a subscription when this node follows consensus as an observer.
            Unsubscribe(WorkerId, String),
        }

        /// How many of `tasks` dial a committee member.
        fn dial_task_count(tasks: &TaskManager) -> usize {
            tasks.to_string().lines().filter(|line| line.contains("DialPeer")).count()
        }

        /// The tasks of `tasks` that keep a worker's `net_peerCount` current, sorted.
        fn peer_count_tasks(tasks: &TaskManager) -> Vec<String> {
            let mut names = tasks
                .to_string()
                .lines()
                .filter(|line| line.contains("Network Peers"))
                .map(str::to_owned)
                .collect::<Vec<_>>();
            names.sort_unstable();
            names
        }

        let temp = tempfile::TempDir::new()?;
        let count = NonZeroUsize::new(2).ok_or_else(|| eyre!("two workers"))?;
        let fixture =
            CommitteeFixture::builder(MemDatabase::default).number_of_workers(count).build();
        let committee = fixture.committee();
        let keys = if mode.is_observer() {
            KeyConfig::new_with_testing_key(BlsKeypair::generate(&mut StdRng::seed_from_u64(557)))
        } else {
            fixture
                .authorities()
                .next()
                .ok_or_else(|| eyre!("committee member"))?
                .consensus_config()
                .key_config()
                .clone()
        };
        let mut config = Config::default_for_test();
        config.update_protocol_key(keys.primary_public_key())?;
        config.node_info.p2p_info.workers = (0..2)
            .map(|worker_id| {
                Ok(P2pNode {
                    network_address: format!("/ip4/127.0.0.1/udp/{}/quic-v1", 19000 + worker_id)
                        .parse()?,
                    network_key: keys.worker_network_public_key(worker_id),
                    rpc: None,
                })
            })
            .collect::<eyre::Result<Vec<_>>>()?;
        let datadir = temp.path().to_path_buf();
        let (base_port_reservation, worker_port_reservation) = reserve_worker_rpc_ports()?;
        let base_port = base_port_reservation.local_addr()?.port();
        let (node_config, reth_db) =
            reth_config_and_db_with_rpc_port(&config, &committee, &datadir, Some(base_port))?;
        drop(base_port_reservation);
        drop(worker_port_reservation);
        let chain = Arc::new(config.chain_spec());
        // the node's task manager: the reth env, and so the engine, spawn on it
        let mut network_tasks = TaskManager::default();
        let accumulator = GasAccumulator::new(2);
        let reth_env =
            RethEnv::new(&node_config, &network_tasks, reth_db.clone(), None, accumulator.clone())?;
        let tip_header =
            reth_env.sealed_header_by_number(0)?.ok_or_else(|| eyre!("genesis header"))?;
        let builder = TnBuilder::new(node_config, config.clone(), reth_db);
        let engine = ExecutionNode::new(&builder, reth_env)?;
        let db = MemDatabase::default();
        let epoch_config = |epoch, workers| {
            let committee = Committee::new_for_test(
                committee
                    .authorities()
                    .into_iter()
                    .map(|authority| (*authority.protocol_key(), authority))
                    .collect(),
                epoch,
                committee.bootstrap_servers(),
            )
            .with_num_workers(workers);
            ConsensusConfig::new_with_committee_for_test(
                config.clone(),
                db.clone(),
                keys.clone(),
                committee,
                NetworkConfig::default(),
            )
        };
        let consensus_config = epoch_config(0, count)?;
        let repeat_config = epoch_config(1, count)?;
        let shrink_config = epoch_config(2, NonZeroUsize::MIN)?;
        let regrow_config = epoch_config(3, count)?;
        let mut manager = EpochManager::new(builder, datadir.clone(), db, keys, "test").await?;

        accumulator.base_fee(DEFAULT_WORKER_ID).set_base_fee(FEE);
        // The startup listener needs no worker network or epoch tasks. It must report syncing
        // even though the node-mode watch has not yet identified this node's role.
        engine
            .initialize_worker_components(
                DEFAULT_WORKER_ID,
                manager.engine_to_primary_rpc(&engine).await?,
                accumulator.base_fee(DEFAULT_WORKER_ID),
                accumulator.worker_base_fee(DEFAULT_WORKER_ID),
            )
            .await?;
        let rpc_zero = engine.worker_http_local_address(&DEFAULT_WORKER_ID).await?;
        let startup_client = engine
            .worker_http_client(&DEFAULT_WORKER_ID)
            .await?
            .ok_or_else(|| eyre!("startup RPC"))?;
        let syncing: serde_json::Value =
            startup_client.request("eth_syncing", jsonrpsee::rpc_params![]).await?;
        assert!(syncing.is_object(), "startup RPC must report sync progress: {syncing}");
        assert_eq!(
            engine
                .get_worker_transaction_pool(&DEFAULT_WORKER_ID)
                .await?
                .block_info()
                .pending_basefee,
            FEE
        );

        // Identify the role before worker startup, as create_consensus does in production.
        let consensus_bus = ConsensusBus::new_with_app(manager.consensus_bus.clone());
        let (window_sender, mut window_changes) = mpsc::unbounded_channel();
        if mode.is_cvv_inactive() {
            manager.consensus_bus.node_mode().send_replace(NodeMode::CvvInactive);
        }
        // a signature left from another epoch, which entering this one must clear in every mode
        let epoch = consensus_config.committee().epoch();
        manager.consensus_bus.record_vote_signed(epoch + 1, 9);
        let identified = manager.identify_node_mode(&consensus_config, &consensus_bus).await?;
        let signing = *manager.consensus_bus.signing_activity().borrow();
        assert_eq!(
            (signing.epoch(), signing.header_round(), signing.vote_round(), signing.signed_at()),
            (epoch, None, None, None),
            "entering the epoch starts its signing record empty"
        );
        assert!(
            match mode {
                NodeMode::Observer => identified.is_observer(),
                NodeMode::CvvActive => identified.is_active_cvv(),
                NodeMode::CvvInactive => identified.is_cvv_inactive(),
            },
            "expected {mode:?}, identified {identified:?}",
        );
        // Neither worker can finish its first probe until both networks have entered their wait.
        let first_probes = Arc::new(tokio::sync::Barrier::new(2));
        let (topic_sender, mut topic_receiver) = mpsc::unbounded_channel();
        manager.worker_network_handles = (0..2)
            .map(|worker_id| {
                let (sender, receiver) = mpsc::channel(128);
                let topic_sender = topic_sender.clone();
                let window_sender = window_sender.clone();
                let first_probes = first_probes.clone();
                network_tasks.spawn_task("test worker commands", async move {
                    let probed = std::sync::atomic::AtomicBool::new(false);
                    tokio_stream::wrappers::ReceiverStream::new(receiver)
                        .for_each(|command| {
                            let topic_sender = topic_sender.clone();
                            let window_sender = window_sender.clone();
                            let first_probes = &first_probes;
                            let probed = &probed;
                            async move {
                                if let NetworkCommand::EstablishedPeerCount { reply } = command {
                                    if !probed.swap(true, std::sync::atomic::Ordering::Relaxed) {
                                        first_probes.wait().await;
                                    }
                                    let _ = reply.send(1);
                                } else if let NetworkCommand::Subscribe {
                                    topic,
                                    publishers,
                                    reply,
                                } = command
                                {
                                    let _ = topic_sender.send(BatchTopicChange::Subscribe(
                                        worker_id, topic, publishers,
                                    ));
                                    let _ = reply.send(Ok(true));
                                } else if let NetworkCommand::Unsubscribe { topic, reply } = command
                                {
                                    let _ = topic_sender
                                        .send(BatchTopicChange::Unsubscribe(worker_id, topic));
                                    let _ = reply.send(false);
                                } else if let NetworkCommand::UpdateAdmissionCommittees {
                                    update,
                                    epoch,
                                    ..
                                } = command
                                {
                                    let _ = window_sender.send((worker_id, update, epoch));
                                } else if let NetworkCommand::ConnectedPeerIds { reply } = command {
                                    let _ = reply.send(vec![tn_network_libp2p::PeerId::random()]);
                                }
                            }
                        })
                        .await;
                    Ok(())
                });
                WorkerNetworkHandle::new(
                    NetworkHandle::new(sender),
                    network_tasks.get_spawner(),
                    worker_id,
                    0,
                    consensus_config.chain_id(),
                )
            })
            .collect();
        // Startup runs this as soon as the node networks exist: worker 0's RPC reports the
        // swarm's peers before any epoch entry (#1438).
        manager.spawn_worker_zero_peer_count(&engine).await?;
        wait_until(Duration::from_secs(5), "startup net_peerCount reports a peer", || async {
            let peers: String =
                startup_client.request("net_peerCount", jsonrpsee::rpc_params![]).await?;
            Ok(peers == "0x1")
        })
        .await?;
        let publishers = committee
            .authorities()
            .into_iter()
            .map(|authority| *authority.protocol_key())
            .collect::<HashSet<_>>();
        let chain_id = consensus_config.chain_id();
        // the active workers subscribe as validators and unsubscribe as observers; every
        // configured worker above them drops its topic in either mode (#1459)
        let configured_workers = WorkerId::try_from(count.get())?;
        let mut assert_topics = |active_workers: WorkerId| -> eyre::Result<()> {
            let expected = (0..configured_workers)
                .map(|worker_id| {
                    let topic = format!("tn-worker-{chain_id}-{worker_id}");
                    if mode.is_observer() || worker_id >= active_workers {
                        BatchTopicChange::Unsubscribe(worker_id, topic)
                    } else {
                        BatchTopicChange::Subscribe(worker_id, topic, Some(publishers.clone()))
                    }
                })
                .collect::<Vec<_>>();
            let actual = (0..configured_workers)
                .map(|_| topic_receiver.try_recv().map_err(Into::into))
                .collect::<eyre::Result<Vec<_>>>()?;
            assert!(
                expected.iter().all(|change| actual.contains(change)),
                "batch topics: {actual:?}"
            );
            assert!(topic_receiver.try_recv().is_err(), "unexpected batch-topic operation");
            Ok(())
        };
        let key = manager.key_config.public_key();
        let rpc_context = WorkerRpcContext {
            consensus_bus: manager.consensus_bus.clone(),
            chain_id: consensus_config.chain_id(),
            name: "multi-worker test".to_owned(),
            bls_public_key: key,
            authority_id: key.into(),
            execution_address: manager.builder.tn_config.node_info.execution_address,
            primary_network_key: manager.key_config.primary_network_public_key(),
            primary_external_address: manager
                .builder
                .tn_config
                .node_info
                .primary_network_address()
                .clone(),
            version: "test",
        };
        accumulator.base_fee(0).set_base_fee(FEE + 1);
        accumulator.base_fee(1).set_base_fee(FEE + 2);
        assert_eq!(engine.worker_state(1).await, WorkerState::Uninitialized);
        let mut epoch_tasks = TaskManager::default();
        let workers = manager
            .spawn_worker_node_components(
                &consensus_config,
                &engine,
                epoch_tasks.get_spawner(),
                rpc_context.clone(),
                accumulator.clone(),
                HashSet::new(),
            )
            .await?;
        let ids =
            futures::stream::iter(&workers).then(|worker| worker.id()).collect::<Vec<_>>().await;
        assert_eq!(ids, vec![0, 1]);
        assert_topics(2)?;
        assert_eq!(
            engine.worker_readiness(tn_types::NodeMode::CvvActive).await,
            vec![
                crate::health::WorkerReadiness::new(0, true),
                crate::health::WorkerReadiness::new(1, true),
            ]
        );
        assert_eq!(engine.worker_state(1).await, WorkerState::Running);
        assert_eq!(engine.worker_http_local_address(&DEFAULT_WORKER_ID).await?, rpc_zero);
        let syncing: serde_json::Value =
            startup_client.request("eth_syncing", jsonrpsee::rpc_params![]).await?;
        assert_eq!(syncing.is_object(), mode.is_cvv_inactive());
        if !mode.is_cvv_inactive() {
            assert_eq!(syncing, serde_json::Value::Bool(false));
        }
        assert_eq!(
            engine
                .get_worker_transaction_pool(&DEFAULT_WORKER_ID)
                .await?
                .block_info()
                .pending_basefee,
            FEE + 1
        );
        let rpc_one = engine.worker_http_local_address(&1).await?;
        let worker_one_address = rpc_one.ok_or_else(|| eyre!("worker one address"))?;
        let retained_pool = engine.get_worker_transaction_pool(&1).await?;
        let mut factory = TransactionFactory::new();
        let pending = recover_raw_transaction(&factory.create_eip1559_encoded(
            chain.clone(),
            None,
            u128::from(FEE) * 2,
            Some(Address::ZERO),
            U256::ZERO,
            Bytes::new(),
        ))?;
        let pending_hash = *pending.hash();
        retained_pool.add_recovered_transaction_external(pending).await?;
        let parked = recover_raw_transaction(&factory.create_eip1559_encoded(
            chain.clone(),
            None,
            u128::from(MIN_PROTOCOL_BASE_FEE),
            Some(Address::ZERO),
            U256::ZERO,
            Bytes::new(),
        ))?;
        let parked_hash = *parked.hash();
        retained_pool.add_recovered_transaction_external(parked).await?;
        assert_eq!(retained_pool.pool_size().pending, 1);
        assert_eq!(retained_pool.pool_size().basefee, 1);
        let client = engine.worker_http_client(&1).await?.ok_or_else(|| eyre!("worker one RPC"))?;
        let info: serde_json::Value = client.request("tn_info", jsonrpsee::rpc_params![]).await?;
        assert_eq!(
            info.get("worker_network_key"),
            Some(&serde_json::to_value(manager.key_config.worker_network_public_key(1))?),
        );
        assert_eq!(
            info.get("worker_external_address"),
            Some(&serde_json::to_value(consensus_config.worker_address(1))?),
        );
        assert_eq!(
            engine.get_worker_transaction_pool(&1).await?.block_info().pending_basefee,
            FEE + 2
        );

        drop(workers);
        epoch_tasks.update_tasks();
        assert_eq!(peer_count_tasks(&epoch_tasks), Vec::<String>::new());
        // a committee member dials the other members from each worker; a node outside the
        // committee whose worker swarms have a peer dials no one (#1910)
        let others = committee.size() - 1;
        assert_eq!(
            dial_task_count(&epoch_tasks),
            if mode.is_cvv() { 2 * others } else { 0 },
            "{mode:?}: worker dials at epoch entry",
        );
        epoch_tasks.abort_all_tasks();
        epoch_tasks.wait_for_task_shutdown().await;
        drop(epoch_tasks);

        accumulator.base_fee(1).set_base_fee(FEE + 3);
        let mut repeat_tasks = TaskManager::default();
        let repeated = manager
            .spawn_worker_node_components(
                &repeat_config,
                &engine,
                repeat_tasks.get_spawner(),
                rpc_context.clone(),
                accumulator.clone(),
                HashSet::new(),
            )
            .await?;
        assert_eq!(repeated.len(), 2);
        assert_topics(2)?;
        assert_eq!(engine.worker_http_local_address(&0).await?, rpc_zero);
        assert_eq!(engine.worker_http_local_address(&1).await?, rpc_one);
        assert_eq!(retained_pool.block_info().pending_basefee, FEE + 3);
        drop(repeated);
        repeat_tasks.update_tasks();
        assert_eq!(peer_count_tasks(&repeat_tasks), Vec::<String>::new());
        repeat_tasks.abort_all_tasks();
        repeat_tasks.wait_for_task_shutdown().await;
        drop(repeat_tasks);

        // Receiving 100 Continue proves that HTTP/1 has parsed the headers and is waiting
        // for the body. Keep that connection busy until after the worker is reactivated.
        let request_body = r#"{"jsonrpc":"2.0","id":1,"method":"eth_gasPrice","params":[]}"#;
        let mut held_connection = tokio::net::TcpStream::connect(worker_one_address).await?;
        held_connection
            .write_all(
                format!(
                    "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n",
                    request_body.len()
                )
                .as_bytes(),
            )
            .await?;
        let mut interim = [0_u8; b"HTTP/1.1 100 Continue\r\n\r\n".len()];
        tokio::time::timeout(Duration::from_secs(5), held_connection.read_exact(&mut interim))
            .await??;
        assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");

        accumulator.set_num_workers(1);
        let mut shrink_tasks = TaskManager::default();
        let shrunk = manager
            .spawn_worker_node_components(
                &shrink_config,
                &engine,
                shrink_tasks.get_spawner(),
                rpc_context.clone(),
                accumulator.clone(),
                HashSet::new(),
            )
            .await?;
        let ids =
            futures::stream::iter(&shrunk).then(|worker| worker.id()).collect::<Vec<_>>().await;
        assert_eq!(ids, vec![0]);
        assert_topics(1)?;
        // The retired worker keeps its listener, so it gets the same epoch-start window as
        // worker 0. The reply to this command proves the mock handled the earlier window command.
        manager
            .worker_network_handles
            .get(1)
            .ok_or_else(|| eyre!("retired worker handle"))?
            .inner_handle()
            .connected_peer_count()
            .await?;
        let mut windows = std::iter::from_fn(|| window_changes.try_recv().ok())
            .filter(|(_, update, epoch)| *update == CommitteeUpdate::EpochStart && *epoch == 2)
            .map(|(worker_id, ..)| worker_id)
            .collect::<Vec<_>>();
        windows.sort_unstable();
        assert_eq!(windows, vec![0, 1]);
        assert_eq!(engine.worker_http_local_address(&0).await?, rpc_zero);
        assert_eq!(
            engine.worker_readiness(tn_types::NodeMode::CvvActive).await,
            vec![
                crate::health::WorkerReadiness::new(0, true),
                crate::health::WorkerReadiness::new(1, false),
            ]
        );
        assert_eq!(engine.worker_state(1).await, WorkerState::Stopped);
        assert!(!engine.is_worker_running(1).await);
        assert!(engine.worker_http_client(&1).await.is_err());
        assert!(engine.is_worker_running(0).await);
        assert_eq!(retained_pool.block_info().pending_basefee, MIN_PROTOCOL_BASE_FEE);
        // The relay drains the retired pool off the engine lock, so epoch entry did not wait.
        let active_pool = engine.get_worker_transaction_pool(&DEFAULT_WORKER_ID).await?;
        wait_until(Duration::from_secs(5), "retired pool handed to worker 0", || async {
            Ok(active_pool.get(&pending_hash).is_some()
                && active_pool.get(&parked_hash).is_some()
                && retained_pool.get(&pending_hash).is_none()
                && retained_pool.get(&parked_hash).is_none())
        })
        .await?;
        assert_eq!(active_pool.pool_size().basefee, 1);

        // Model a submission that passed the admission gate before it closed.
        let late = recover_raw_transaction(&factory.create_eip1559_encoded(
            chain.clone(),
            None,
            u128::from(FEE) * 2,
            Some(Address::ZERO),
            U256::ZERO,
            Bytes::new(),
        ))?;
        let late_hash = *late.hash();
        retained_pool.add_recovered_transaction_external(late).await?;
        wait_until(Duration::from_secs(5), "late retired admission handed to worker 0", || async {
            Ok(active_pool.get(&late_hash).is_some() && retained_pool.get(&late_hash).is_none())
        })
        .await?;
        let inactive = client
            .request::<serde_json::Value, _>("eth_sendRawTransaction", jsonrpsee::rpc_params!["0x"])
            .await
            .err()
            .ok_or_else(|| eyre!("removed worker accepted an RPC submission"))?;
        assert!(inactive.to_string().contains("worker is inactive"), "{inactive}");

        // Repeated deactivation and mode updates must not make the removed worker ready.
        engine.deactivate_workers_above(1).await;
        engine.set_workers_syncing(false).await;
        assert!(!engine.is_worker_running(1).await);
        assert_eq!(
            manager
                .worker_network_handles
                .iter()
                .map(WorkerNetworkHandle::epoch)
                .collect::<Vec<_>>(),
            vec![2, 1]
        );
        drop(shrunk);
        shrink_tasks.update_tasks();
        assert_eq!(peer_count_tasks(&shrink_tasks), Vec::<String>::new());
        shrink_tasks.abort_all_tasks();
        shrink_tasks.wait_for_task_shutdown().await;
        drop(shrink_tasks);

        accumulator.set_num_workers(2);
        let mut next_tasks = TaskManager::default();
        accumulator.base_fee(1).set_base_fee(FEE + 4);
        let restarted = manager
            .spawn_worker_node_components(
                &regrow_config,
                &engine,
                next_tasks.get_spawner(),
                rpc_context.clone(),
                accumulator.clone(),
                HashSet::new(),
            )
            .await?;
        assert_eq!(restarted.len(), 2);
        let ids =
            futures::stream::iter(&restarted).then(|worker| worker.id()).collect::<Vec<_>>().await;
        assert_eq!(ids, vec![0, 1]);
        assert_topics(2)?;
        assert_eq!(
            engine.worker_readiness(tn_types::NodeMode::CvvActive).await,
            vec![
                crate::health::WorkerReadiness::new(0, true),
                crate::health::WorkerReadiness::new(1, true),
            ]
        );
        assert!(engine.is_worker_running(1).await);
        assert_eq!(engine.worker_http_local_address(&1).await?, rpc_one);
        assert_eq!(engine.worker_http_local_address(&0).await?, rpc_zero);
        assert_eq!(engine.worker_state(1).await, WorkerState::Running);
        assert_eq!(retained_pool.block_info().pending_basefee, FEE + 4);
        assert!(retained_pool.pending_transactions().is_empty());
        assert!(retained_pool.queued_transactions().is_empty());
        let fresh = recover_raw_transaction(&factory.create_eip1559_encoded(
            chain,
            None,
            u128::from(FEE) * 2,
            Some(Address::ZERO),
            U256::ZERO,
            Bytes::new(),
        ))?;
        let fresh_hash = *fresh.hash();
        retained_pool.add_recovered_transaction_external(fresh).await?;
        assert!(retained_pool.get(&fresh_hash).is_some());
        assert!(active_pool.get(&fresh_hash).is_none());
        assert_eq!(
            manager
                .worker_network_handles
                .iter()
                .map(WorkerNetworkHandle::epoch)
                .collect::<Vec<_>>(),
            vec![3, 3]
        );
        manager
            .worker_network_handles
            .get(1)
            .ok_or_else(|| eyre!("regrown worker handle"))?
            .get_task_spawner()
            .spawn_task("regrown worker 1 task", futures::future::pending());
        next_tasks.update_tasks();
        assert!(
            next_tasks.to_string().contains("regrown worker 1 task"),
            "worker 1 must register tasks with the regrown epoch"
        );
        // Four epoch entries started no peer-count task: each worker has the one it got at
        // startup (worker 0) or at its first init (worker 1), on the node's task manager.
        assert_eq!(peer_count_tasks(&next_tasks), Vec::<String>::new());
        network_tasks.update_tasks();
        assert_eq!(
            peer_count_tasks(&network_tasks),
            vec![
                "Task: Worker 0 Network Peers (not critical)",
                "Task: Worker 1 Network Peers (not critical)",
            ],
        );
        assert_eq!(
            engine.get_worker_transaction_pool(&1).await?.block_info().pending_basefee,
            FEE + 4
        );
        let reactivated =
            engine.worker_http_client(&1).await?.ok_or_else(|| eyre!("reactivated worker RPC"))?;
        let syncing: serde_json::Value =
            reactivated.request("eth_syncing", jsonrpsee::rpc_params![]).await?;
        assert_eq!(syncing.is_object(), mode.is_cvv_inactive());
        if !mode.is_cvv_inactive() {
            assert_eq!(syncing, serde_json::Value::Bool(false));
        }
        let history: serde_json::Value = reactivated
            .request("eth_feeHistory", jsonrpsee::rpc_params!["0x1", "latest", Vec::<f64>::new()])
            .await?;
        assert_eq!(
            history
                .get("baseFeePerGas")
                .and_then(serde_json::Value::as_array)
                .and_then(|fees| fees.last()),
            Some(&serde_json::Value::String(format!("0x{:x}", FEE + 4)))
        );
        held_connection.write_all(request_body.as_bytes()).await?;
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), held_connection.read_to_end(&mut response))
            .await??;
        assert!(String::from_utf8(response)?.contains(&format!("0x{:x}", FEE + 4)));
        // Simulate adjust_base_fees at close without the next entry's set_worker_base_fee.
        accumulator.base_fee(1).set_base_fee(FEE + 5);
        retained_pool.update_canonical_state(&tip_header, Some(u128::MAX), vec![], vec![]).await?;
        assert_eq!(retained_pool.block_info().pending_basefee, FEE + 5);
        regrow_config.shutdown().notify();
        assert_eq!(
            engine.worker_readiness(tn_types::NodeMode::CvvActive).await,
            vec![
                crate::health::WorkerReadiness::new(0, false),
                crate::health::WorkerReadiness::new(1, false),
            ]
        );
        assert!(engine.worker_http_local_address(&1).await?.is_some());
        drop(restarted);
        next_tasks.abort_all_tasks();
        next_tasks.wait_for_task_shutdown().await;

        // A certified record for the local epoch proves the network closed that epoch without
        // this node, so identification demotes an active validator to catch up (issue #1792).
        if mode.is_active_cvv() {
            let members: Vec<BlsPublicKey> = committee.bls_keys().iter().copied().collect();
            let record = tn_types::EpochRecord {
                epoch: consensus_config.committee().epoch(),
                committee: members.clone(),
                next_committee: members,
                ..Default::default()
            };
            let certificate = tn_types::EpochCertificate {
                epoch_hash: record.digest(),
                signature: tn_types::BlsSignature::default(),
                signed_authorities: Default::default(),
            };
            manager.consensus_chain.epochs().save(record, certificate).await?;
            manager.consensus_bus.record_vote_signed(epoch, 9);
            let identified = manager.identify_node_mode(&consensus_config, &consensus_bus).await?;
            assert!(
                identified.is_cvv_inactive(),
                "a certified record for the local epoch must demote the validator: {identified:?}",
            );
            assert_eq!(
                manager.consensus_bus.signing_activity().borrow().vote_round(),
                Some(9),
                "re-entering the same epoch on a mode change keeps its signing record"
            );
        }
        Ok(())
    }

    /// Reserve both fixed worker HTTP ports without assuming either port is free.
    /// Retry only address collisions when reserving worker 1's derived port.
    #[cfg(not(feature = "adiri"))]
    fn reserve_worker_rpc_ports() -> std::io::Result<(std::net::TcpListener, std::net::TcpListener)>
    {
        let base = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        let worker_port = base.local_addr()?.port().checked_sub(200).ok_or_else(|| {
            std::io::Error::other("ephemeral HTTP port is below the worker port offset")
        })?;
        std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, worker_port))
            .map(|worker| (base, worker))
            .or_else(|error| {
                if error.kind() == std::io::ErrorKind::AddrInUse {
                    reserve_worker_rpc_ports()
                } else {
                    Err(error)
                }
            })
    }

    /// Every epoch after 0 floors its first commit on the timestamp of the previous epoch's
    /// closing block, and `configure_consensus` is where that timestamp enters the consensus
    /// config. Epoch 0's entry read is pinned to genesis, which closes no epoch, so its config
    /// carries no close even though the pinned header has a timestamp.
    #[tokio::test]
    async fn configure_consensus_carries_prior_epoch_close_after_epoch_zero() -> eyre::Result<()> {
        use super::*;
        use crate::engine::TnBuilder;
        use rand::{rngs::StdRng, SeedableRng as _};
        use tn_config::KeyConfig;
        use tn_storage::mem_db::MemDatabase;
        use tn_test_utils::CommitteeFixture;
        use tn_types::{BlsKeypair, TimestampSec};

        // both epochs get the same pinned-header timestamp, so only the committee's epoch decides
        // whether it becomes the close
        const EPOCH_START: TimestampSec = 1_700_000_000;

        let temp = tempfile::TempDir::new()?;
        let datadir = temp.path().to_path_buf();
        let config = Config::default_for_test();
        let genesis = CommitteeFixture::builder(MemDatabase::default).build().committee();
        let (node_config, reth_db) = reth_config_and_db(&config, &genesis, &datadir)?;
        let keys =
            KeyConfig::new_with_testing_key(BlsKeypair::generate(&mut StdRng::seed_from_u64(308)));
        let manager = EpochManager::new(
            TnBuilder::new(node_config, config, reth_db),
            datadir,
            MemDatabase::default(),
            keys,
            "test",
        )
        .await?;
        let network_config = NetworkConfig::default();

        let epoch_zero = manager
            .configure_consensus(
                &network_config,
                genesis,
                vec![],
                EpochDigest::default(),
                EPOCH_START,
            )
            .await?;
        assert_eq!(
            epoch_zero.prior_epoch_close(),
            None,
            "epoch 0 follows genesis rather than a closed epoch, so there is no close to floor on"
        );

        let committee =
            CommitteeFixture::builder(MemDatabase::default).epoch(1).build().committee();
        let epoch_one = manager
            .configure_consensus(
                &network_config,
                committee,
                vec![],
                EpochDigest::default(),
                EPOCH_START,
            )
            .await?;
        assert_eq!(
            epoch_one.prior_epoch_close(),
            Some(EPOCH_START),
            "epoch 1 must floor its first commit on the timestamp of epoch 0's closing block"
        );
        Ok(())
    }

    /// The vote window bounds this node's own votes, so entering an epoch enforces it only while
    /// the epoch may still be open. A record stored with a verified certificate is the
    /// committee's own statement that the epoch closed, and a node entering such an epoch only
    /// replays it. Anything less, including the uncertified dummy record a fresh genesis start
    /// seeds for epoch 0, keeps the check strict. The parameters miss the window in both fork
    /// regimes, so the outcome does not depend on the build's fork schedule.
    #[tokio::test]
    async fn configure_consensus_enforces_the_vote_window_only_while_the_epoch_is_open(
    ) -> eyre::Result<()> {
        use super::*;
        use crate::engine::TnBuilder;
        use rand::{rngs::StdRng, SeedableRng as _};
        use std::time::Duration;
        use tn_config::KeyConfig;
        use tn_storage::mem_db::MemDatabase;
        use tn_test_utils::CommitteeFixture;
        use tn_types::{
            BlsAggregateSignature, BlsKeypair, EpochCertificate, EpochRecord, TimestampSec,
        };

        /// A record for `epoch` whose committee is `fixture`'s, with a certificate every member
        /// signed, aggregated the way the epoch vote collector does.
        fn certified_record(
            fixture: &CommitteeFixture<MemDatabase>,
            epoch: Epoch,
            parent_hash: EpochDigest,
        ) -> (EpochRecord, EpochCertificate) {
            let keys: Vec<BlsPublicKey> =
                fixture.authorities().map(|authority| authority.primary_public_key()).collect();
            let record = EpochRecord {
                epoch,
                committee: keys.clone(),
                next_committee: keys,
                parent_hash,
                ..Default::default()
            };
            let signatures: Vec<_> = fixture
                .authorities()
                .map(|authority| record.sign_vote(authority.consensus_config().key_config()))
                .map(|vote| vote.signature)
                .collect();
            let signature = BlsAggregateSignature::aggregate(&signatures, true)
                .expect("committee votes aggregate")
                .to_signature();
            let signed_authorities = (0..signatures.len() as u32).collect();
            let cert =
                EpochCertificate { epoch_hash: record.digest(), signature, signed_authorities };
            (record, cert)
        }

        const EPOCH_START: TimestampSec = 1_700_000_000;

        let temp = tempfile::TempDir::new()?;
        let datadir = temp.path().to_path_buf();
        let mut config = Config::default_for_test();
        // 2 s misses the vote window with sub-second timestamps (2.25 s) and without them (3 s),
        // and still passes the operational floors
        config.parameters.max_header_delay = Duration::from_secs(2);
        config.parameters.vote_timeout = Duration::from_secs(2);
        let genesis_fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let genesis = genesis_fixture.committee();
        let (node_config, reth_db) = reth_config_and_db(&config, &genesis, &datadir)?;
        let keys =
            KeyConfig::new_with_testing_key(BlsKeypair::generate(&mut StdRng::seed_from_u64(29)));
        let manager = EpochManager::new(
            TnBuilder::new(node_config, config, reth_db),
            datadir,
            MemDatabase::default(),
            keys,
            "test",
        )
        .await?;
        let network_config = NetworkConfig::default();
        let epoch_one_fixture = CommitteeFixture::builder(MemDatabase::default).epoch(1).build();
        let epochs = manager.consensus_chain.epochs();

        // `err()` keeps a failure message free of the whole config's debug dump
        let Some(err) = manager
            .configure_consensus(
                &network_config,
                epoch_one_fixture.committee(),
                vec![],
                EpochDigest::default(),
                EPOCH_START,
            )
            .await
            .err()
        else {
            panic!("an epoch with no stored record may still be open, so its vote window holds");
        };
        assert!(
            err.to_string().contains("vote_timeout"),
            "entering an open epoch must fail with the config's own vote_timeout error: {err}"
        );

        // the in-memory anchor a fresh genesis start seeds before it syncs any record
        let genesis_keys: Vec<BlsPublicKey> = genesis.bls_keys().iter().copied().collect();
        epochs
            .save_dummy_epoch0(EpochRecord {
                epoch: 0,
                committee: genesis_keys.clone(),
                next_committee: genesis_keys,
                ..Default::default()
            })
            .await?;
        let Some(err) = manager
            .configure_consensus(
                &network_config,
                genesis,
                vec![],
                EpochDigest::default(),
                EPOCH_START,
            )
            .await
            .err()
        else {
            panic!(
                "the uncertified epoch-0 dummy does not show that epoch 0 closed, so a fresh \
                 genesis start must still enforce the vote window"
            );
        };
        assert!(
            err.to_string().contains("vote_timeout"),
            "entering epoch 0 over the dummy record must fail with the vote_timeout error: {err}"
        );

        let (record_zero, cert_zero) =
            certified_record(&genesis_fixture, 0, EpochDigest::default());
        let (record_one, cert_one) = certified_record(&epoch_one_fixture, 1, record_zero.digest());
        epochs.save(record_zero, cert_zero).await?;
        epochs.save(record_one, cert_one).await?;
        assert!(
            epochs.certified_record_by_epoch(1).await.is_ok(),
            "epoch 1's stored record must verify against its certificate"
        );
        assert_eq!(
            manager.epoch_position(1).await,
            EpochPosition::Historical,
            "a certified record marks the epoch as a historical replay"
        );
        assert_eq!(
            manager.epoch_position(2).await,
            EpochPosition::Live,
            "an epoch without a certified record stays live"
        );
        manager
            .configure_consensus(
                &network_config,
                epoch_one_fixture.committee(),
                vec![],
                EpochDigest::default(),
                EPOCH_START,
            )
            .await
            .expect(
                "an epoch its committee certified as closed is only replayed, so entering it must \
                 not apply the vote window",
            );
        Ok(())
    }

    /// Peer-count commands exclude pending dials and keep a zero-peer snapshot not-ready.
    #[tokio::test(start_paused = true)]
    async fn network_readiness_waits_for_established_peer() -> eyre::Result<()> {
        use super::NetworkHandle;
        use crate::network_readiness::{probe, SwarmReadiness};
        use tn_network_libp2p::{types::NetworkCommand, PeerExchangeMap};

        let (sender, mut commands) = tokio::sync::mpsc::channel(2);
        let handle = NetworkHandle::<PeerExchangeMap, PeerExchangeMap>::new(sender);
        let readiness = probe(handle.established_peer_count());
        tokio::pin!(readiness);
        assert!(futures::poll!(&mut readiness).is_pending());
        let initial_probe = commands.try_recv()?;
        assert!(matches!(&initial_probe, NetworkCommand::EstablishedPeerCount { .. }));
        if let NetworkCommand::EstablishedPeerCount { reply } = initial_probe {
            reply.send(0).map_err(|count| eyre::eyre!("initial count {count} was dropped"))?;
        }
        assert_eq!(readiness.await, SwarmReadiness::Disconnected);
        let readiness = probe(handle.established_peer_count());
        tokio::pin!(readiness);
        assert!(futures::poll!(&mut readiness).is_pending());
        if let NetworkCommand::EstablishedPeerCount { reply } = commands.try_recv()? {
            reply.send(1).map_err(|count| eyre::eyre!("established count {count} was dropped"))?;
            assert!(readiness.await.is_reachable());
            Ok(())
        } else {
            Err(eyre::eyre!("readiness probe must exclude pending dials"))
        }
    }

    /// A stalled peer-count acknowledgement and a full command queue both fail closed.
    #[tokio::test(start_paused = true)]
    async fn network_readiness_timeout_is_not_ready() -> eyre::Result<()> {
        use super::NetworkHandle;
        use crate::network_readiness::{probe, SwarmReadiness};
        use tn_network_libp2p::PeerExchangeMap;

        let (sender, commands) = tokio::sync::mpsc::channel(1);
        let handle = NetworkHandle::<PeerExchangeMap, PeerExchangeMap>::new(sender);
        let acknowledgement = probe(handle.established_peer_count());
        tokio::pin!(acknowledgement);
        assert!(futures::poll!(&mut acknowledgement).is_pending());
        assert_eq!(commands.len(), 1);
        assert_eq!(probe(handle.established_peer_count()).await, SwarmReadiness::TimedOut);
        assert_eq!(acknowledgement.await, SwarmReadiness::TimedOut);
        Ok(())
    }

    /// A tracked-key send to a swarm whose command channel stays full gives up after the send
    /// timeout and queues nothing late.
    #[tokio::test(start_paused = true)]
    async fn tracked_key_send_to_a_full_swarm_times_out() -> eyre::Result<()> {
        use super::{send_tracked_keys, NetworkHandle, TRACKED_KEYS_SEND_TIMEOUT};
        use std::collections::HashSet;
        use tn_network_libp2p::{types::NetworkCommand, PeerExchangeMap};

        let (sender, mut commands) = tokio::sync::mpsc::channel(1);
        let handle = NetworkHandle::<PeerExchangeMap, PeerExchangeMap>::new(sender);
        send_tracked_keys(&handle, 1, HashSet::new(), HashSet::new()).await?;
        let started = tokio::time::Instant::now();
        let timed_out = send_tracked_keys(&handle, 2, HashSet::new(), HashSet::new()).await;
        assert!(timed_out.is_err(), "a full channel fails the send");
        assert_eq!(started.elapsed(), TRACKED_KEYS_SEND_TIMEOUT);
        assert!(matches!(commands.try_recv()?, NetworkCommand::UpdateTrackedKeys { epoch: 1, .. }));
        assert!(commands.try_recv().is_err(), "the timed-out send queued nothing");
        Ok(())
    }

    /// An active committee validator prefetches batches for the vote path.
    #[test]
    fn active_cvv_subscribes_to_batch_topic() {
        assert!(should_subscribe_batch_topic(NodeMode::CvvActive));
    }

    /// A validator catching up to rejoin warms the cache it is about to vote against; the cache
    /// survives the mode-change re-entry that promotes it.
    #[test]
    fn inactive_cvv_subscribes_to_batch_topic() {
        assert!(should_subscribe_batch_topic(NodeMode::CvvInactive));
    }

    /// An observer follows consensus output and would only refetch bytes it already downloads.
    #[test]
    fn observer_does_not_subscribe_to_batch_topic() {
        assert!(!should_subscribe_batch_topic(NodeMode::Observer));
    }

    /// Only the demoted catch-up mode reports syncing over `eth_syncing` (issue #1231).
    #[test]
    fn only_inactive_cvv_reports_syncing() {
        assert!(node_mode_is_syncing(NodeMode::CvvInactive));
        assert!(!node_mode_is_syncing(NodeMode::CvvActive));
        assert!(!node_mode_is_syncing(NodeMode::Observer));
    }

    /// One worker is representable in both committee layouts, so entry never blocks on it.
    #[test]
    fn single_worker_epoch_entry_is_always_allowed() -> eyre::Result<()> {
        [0, 1, 407, u32::MAX].into_iter().try_for_each(|epoch| {
            check_committee_worker_count(epoch, NonZeroUsize::MIN, 1, &worker_key_config())
        })
    }

    /// Pre-fork the legacy committee layout cannot carry a worker count, so entry halts rather than
    /// deferring the failure to the first pack write.
    ///
    /// The adiri fork epoch is 570 (floored at 407), so epoch 0 is pre-fork in this lane even if
    /// the constant is retargeted.
    /// `TN_MULTI_WORKERS_FORK_EPOCH` is deliberately not used to stage that: the override's
    /// `OnceLock` is process-wide and the whole test binary shares one process.
    #[cfg(feature = "adiri")]
    #[test]
    fn pre_fork_epoch_entry_rejects_multiple_workers() -> eyre::Result<()> {
        let count = NonZeroUsize::new(2).ok_or_else(|| eyre::eyre!("nonzero worker count"))?;
        [(count, 2), (count, 1), (NonZeroUsize::MIN, 2)].into_iter().try_for_each(
            |(on_chain, configured)| -> eyre::Result<()> {
                let keys = worker_key_config();
                let err = check_committee_worker_count(0, on_chain, configured, &keys)
                    .err()
                    .ok_or_else(|| eyre::eyre!("expected pre-fork multi-worker rejection"))?;
                let startup_err = super::super::check_configured_worker_count(
                    0,
                    on_chain.get(),
                    configured,
                    &keys,
                )
                .err()
                .ok_or_else(|| eyre::eyre!("expected pre-fork startup rejection"))?;
                assert!(err.to_string().contains("multi-workers fork is not active"), "{err}");
                assert_eq!(err.to_string(), startup_err.to_string());
                Ok(())
            },
        )
    }

    /// Default builds have the multi-worker layout active from genesis, so a count above one is
    /// representable and entry proceeds when enough swarms are configured.
    #[cfg(not(feature = "adiri"))]
    #[test]
    fn post_fork_epoch_entry_allows_multiple_workers() -> eyre::Result<()> {
        let count = NonZeroUsize::new(2).ok_or_else(|| eyre::eyre!("nonzero worker count"))?;
        check_committee_worker_count(0, count, 2, &worker_key_config())
    }

    /// A governance decrease to one worker leaves surplus swarms without blocking epoch entry.
    #[test]
    fn single_worker_epoch_entry_allows_extra_configured_workers() -> eyre::Result<()> {
        check_committee_worker_count(u32::MAX, NonZeroUsize::MIN, 3, &worker_key_config())
    }

    /// Post-fork governance can activate any configured prefix without restarting the process.
    #[test]
    fn epoch_entry_allows_changed_worker_count() -> eyre::Result<()> {
        let count = NonZeroUsize::new(2).ok_or_else(|| eyre::eyre!("nonzero worker count"))?;
        let keys = worker_key_config();
        [2, 3].into_iter().try_for_each(|configured| {
            check_committee_worker_count(u32::MAX, count, configured, &keys)
        })
    }

    /// A chain count above local capacity must fail before starting partial consensus machinery.
    #[test]
    fn epoch_entry_rejects_worker_capacity_shortfall() -> eyre::Result<()> {
        let count = NonZeroUsize::new(2).ok_or_else(|| eyre::eyre!("nonzero worker count"))?;
        let keys = worker_key_config();
        let error = check_committee_worker_count(u32::MAX, count, 1, &keys)
            .err()
            .ok_or_else(|| eyre::eyre!("two active workers require two configured swarms"))?;
        let entry = format!("worker 1 `network_key: {}`", keys.worker_network_public_key(1));
        assert!(error.to_string().contains(&entry), "{error}");
        Ok(())
    }

    /// Epoch entry never permits an empty local worker configuration.
    #[test]
    fn epoch_entry_rejects_missing_worker_zero() {
        assert!(
            check_committee_worker_count(0, NonZeroUsize::MIN, 0, &worker_key_config()).is_err()
        );
    }
}
