//! Faithful re-execution of a sealed epoch-closing block, for tooling outside the node.
//!
//! The closing block's system calls build no receipts, so their calldata and logs are not in any
//! RPC response. [`RethEnv::replay_epoch_close`] re-executes the block over its parent's state with
//! the close's inputs rebuilt from the block itself, checks the result against the header's state
//! root, and returns each system call it made. The node never calls it.

use crate::{
    error::{StateReadError, TnRethError, TnRethResult},
    evm::EpochCloseReplay,
    system_calls::SystemCallTrace,
    RethEnv,
};
use reth_evm::{block::BlockExecutor as _, ConfigureEvm as _};
use reth_primitives_traits::proofs::calculate_withdrawals_root;
use reth_provider::{HashedPostStateProvider as _, ProviderError, StateRootProvider as _};
use reth_revm::db::states::bundle_state::BundleRetention;
use std::{collections::BTreeMap, sync::Arc};
use tn_types::{
    gas_accumulator::GasAccumulator, Address, BlockHashOrNumber, ExecHeader, Withdrawals, B256,
};
use tracing::info_span;

impl RethEnv {
    /// Re-execute the sealed epoch-closing block `closing` over its parent's state and return the
    /// system calls it made, in execution order.
    ///
    /// For tooling outside the node, such as indexers and block explorers: a system call builds
    /// no receipt, so this is the only way to see the close's calldata and logs after the fact.
    /// The node never calls this method, and nothing in it affects consensus.
    ///
    /// # Read-only
    ///
    /// The block runs over a throwaway state built from the parent's state, and nothing is
    /// committed. The canonical chain, the execution cache, the node's metrics and the live
    /// `GasAccumulator` are not touched: the execution context gets a detached accumulator, and
    /// it runs as a replay, which publishes no epoch-close gas gauges and no registry event logs.
    /// The executor's other log lines still fire (the `adiri` fork lines, the `error!` line of a
    /// failed system call, reth's warning about a state root far from the tip), inside an
    /// `epoch-close-replay` span that names the block, which tells them apart from the node's own
    /// execution.
    ///
    /// # Inputs
    ///
    /// Canonical execution takes two close inputs from the live accumulator, which holds the
    /// current epoch's values, not this block's. The replay rebuilds both from the block:
    ///
    /// - The leader counts passed to `applyIncentives` come from `body.withdrawals`, which the
    ///   block assembler writes from the same counter (`amount` = count, ascending address).
    /// - The next-epoch base fee words passed to `setWorkerConfigsData` come from the block's own
    ///   post-state: that write is the block's last, so each worker's stored word is the word the
    ///   block wrote. This input comes from the block being checked, which is sound only because of
    ///   the state-root check below: a replay that writes different state fails.
    ///
    /// # Errors
    ///
    /// Fails closed: traces come back only when the replayed post-state root matches the
    /// header's. The variant says whether the failure is this node's or the block's.
    ///
    /// [`TnRethError::Provider`] means this node could not read what the replay needs: a
    /// provider or database fault reading the block, its parent, the parent's state, the
    /// `WorkerConfigs` rows at the closing block, or the historical state root. It says nothing
    /// about the block, and a later call, or the same call on another node, may succeed. Two
    /// cases need more than a retry: [`database_failed`](crate::error::database_failed) reports a
    /// database that has failed for good until the node restarts, and a parent below a restored
    /// datadir's state floor is refused with a
    /// [`RestoredStateFloorError`](crate::error::RestoredStateFloorError) (reachable through
    /// `ProviderError::downcast_other_ref`), which no call on this datadir gets past.
    ///
    /// Every other variant is a refusal that repeats on each call for the same hash with this
    /// build:
    ///
    /// - [`TnRethError::EpochCloseBlockNotFound`] and [`TnRethError::EpochCloseParentNotFound`]:
    ///   this node has no block with that hash, or no header for its parent, until it imports one.
    /// - [`TnRethError::NotEpochClosingBlock`]: the block's `extra_data` is not 32 bytes.
    /// - [`TnRethError::InvalidEpochCloseWithdrawals`]: the withdrawals are missing, do not match
    ///   the header's `withdrawals_root`, are not in strictly ascending address order, or carry an
    ///   `amount` above `u32::MAX`.
    /// - [`TnRethError::BlockExecution`]: the block failed to re-execute, for example a system call
    ///   reverted or halted, or the close records base fees but the `WorkerConfigs` read at the
    ///   closing block reverted or has no row for a worker the close updates.
    /// - [`TnRethError::EpochCloseStateRootMismatch`]: the replayed post-state root differs from
    ///   the header's `state_root`.
    ///
    /// One exception: a database fault met while the block executes also surfaces as
    /// [`TnRethError::BlockExecution`], because the executor does not keep it apart from a failed
    /// call. On a node whose database is failing, that variant can be node-local too.
    ///
    /// # Trace scope
    ///
    /// Only system calls that succeed through the executor's shared system-call path are traced,
    /// with the labels `apply_incentives`, `apply_slashes`, `conclude_epoch`, `record_base_fees`
    /// and `registry_migration` (the `adiri` registry fork block only). Not traced: the fork code
    /// swaps and the Safe etch (they write state directly), the EIP-4788 and EIP-2935 pre-block
    /// calls, and the read-only calls the close makes. There is no `record_base_fees` trace when
    /// no worker uses EIP-1559 fees, since the close then skips that call. A pre-fork `adiri`
    /// close yields only `apply_incentives` and `conclude_epoch`; on the `adiri` registry fork
    /// block, `registry_migration` comes before the boundary calls.
    ///
    /// # Build features
    ///
    /// The replay runs the node's own executor, so it takes whatever branch this build takes. It
    /// must be built with the same `adiri` feature (which implies `faucet`) as the chain's
    /// producers, and without a `TN_GOVERNANCE_SAFE_FORK_EPOCH` override (read by `test-utils`
    /// builds). A mismatch that changes execution surfaces as an error (a revert or a state-root
    /// mismatch), not as a different trace.
    ///
    /// # Cost
    ///
    /// It re-executes the whole block, then computes the post-state root over the parent's
    /// historical state. That computation loads every account and storage revert from the parent
    /// up to the tip into memory, so its time and memory grow with the block's distance from the
    /// tip; reth logs a warning about it past 32 blocks. One read transaction on the parent's
    /// state stays open from before execution through the root. It blocks the calling thread, so
    /// async callers should run it on a blocking task (`tokio::task::spawn_blocking`). The
    /// traces for a given hash never change under the same build, so callers should cache them
    /// rather than replay a block again.
    pub fn replay_epoch_close(&self, closing: B256) -> TnRethResult<Vec<SystemCallTrace>> {
        // the executor's log lines read like canonical execution; the span marks them as a replay's
        let span = info_span!(target: "telcoin", "epoch-close-replay", block = %closing);
        let _guard = span.enter();

        let block = self
            .sealed_block_with_senders(BlockHashOrNumber::Hash(closing))?
            .ok_or(TnRethError::EpochCloseBlockNotFound(closing))?;
        let header = block.header();

        // `context_for_block` reads empty `extra_data` as a normal block, so check the marker
        // here rather than replaying a block that closes nothing
        if header.extra_data.len() != 32 {
            return Err(TnRethError::NotEpochClosingBlock {
                block: closing,
                extra_data_len: header.extra_data.len(),
            });
        }

        let rewards = rewards_from_withdrawals(header, block.body().withdrawals.as_ref()).map_err(
            |reason| TnRethError::InvalidEpochCloseWithdrawals { block: closing, reason },
        )?;

        let parent = self.sealed_header_by_hash(header.parent_hash)?.ok_or(
            TnRethError::EpochCloseParentNotFound { block: closing, parent: header.parent_hash },
        )?;

        // opened before the fee read, so a parent below the restored-state floor is always
        // refused here with the typed `RestoredStateFloorError`, even when the closing block is
        // below the floor too
        let mut db = self.read_only_state_db(&parent)?;

        // a chain-global read failure is kept for the executor: a pre-fork adiri close never
        // records base fees, so it errors only if the replay reaches that step
        let next_epoch_fee_words = match self.get_worker_fee_configs_at_block(closing) {
            Ok((_, entries)) => Ok(entries.into_iter().map(|entry| entry.data).collect()),
            Err(StateReadError::ChainGlobal(reason)) => Err(reason),
            Err(e @ StateReadError::Provider(_)) => {
                return Err(TnRethError::Provider(ProviderError::other(e)))
            }
        };

        let traces = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let evm_config = self.evm_config();
        let mut ctx = evm_config.context_for_block(block.sealed_block())?;
        ctx.gas_accumulator = GasAccumulator::default();
        ctx.epoch_close_replay =
            Some(EpochCloseReplay { rewards, next_epoch_fee_words, traces: Arc::clone(&traces) });

        let evm = evm_config.evm_for_block(&mut db, header)?;
        evm_config.create_executor(evm, ctx).execute_block(block.transactions_recovered())?;

        // the same retention reth's block builder uses before computing the root
        db.merge_transitions(BundleRetention::Reverts);
        let parent_state = &db.database.0;
        let got = parent_state.state_root(parent_state.hashed_post_state(&db.bundle_state))?;
        if got != header.state_root {
            return Err(TnRethError::EpochCloseStateRootMismatch {
                block: closing,
                expected: header.state_root,
                got,
            });
        }

        let recorded = std::mem::take(&mut *traces.lock());
        Ok(recorded)
    }
}

/// Rebuild the leader counts an epoch-closing block passed to `applyIncentives` from its
/// withdrawals.
///
/// The assembler writes one withdrawal per counter entry, in ascending address order, with
/// `amount` set to the count. This accepts exactly that shape: the withdrawals must be present
/// and match the header's `withdrawals_root`, the addresses must be strictly ascending (and so
/// unique), and each `amount` must fit in a `u32`. A zero amount is accepted: canonical execution
/// passes such an entry to `applyIncentives` too.
fn rewards_from_withdrawals(
    header: &ExecHeader,
    withdrawals: Option<&Withdrawals>,
) -> Result<BTreeMap<Address, u32>, String> {
    let withdrawals = withdrawals.ok_or_else(|| "the block body has no withdrawals".to_string())?;

    let root = calculate_withdrawals_root(withdrawals.as_ref());
    if header.withdrawals_root != Some(root) {
        return Err(format!(
            "withdrawals root {root} does not match the header's withdrawals_root {:?}",
            header.withdrawals_root
        ));
    }

    let mut rewards = BTreeMap::new();
    let mut previous: Option<Address> = None;
    for withdrawal in withdrawals.iter() {
        if previous.is_some_and(|previous| previous >= withdrawal.address) {
            return Err(format!(
                "address {} is not above the previous withdrawal's address",
                withdrawal.address
            ));
        }
        previous = Some(withdrawal.address);

        let count = u32::try_from(withdrawal.amount).map_err(|_| {
            format!("amount {} for {} is above u32::MAX", withdrawal.amount, withdrawal.address)
        })?;
        rewards.insert(withdrawal.address, count);
    }

    Ok(rewards)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        payload::TNPayload,
        system_calls::{
            ConsensusRegistry, RegistryEvents, WorkerConfigs, CONSENSUS_REGISTRY_ADDRESS,
        },
        test_utils::{
            consensus_output_for_tests, create_committee_from_state,
            execute_payload_and_update_canonical_chain, read_worker_config_entries_at,
            test_genesis_with_consensus_registry, test_genesis_with_consensus_registry_and_workers,
        },
        ExecutedBlock, NewCanonicalChain, OutputTrieOverlay, RethChainSpec,
    };
    use alloy::{
        rpc::types::Withdrawal,
        sol_types::{SolCall as _, SolEventInterface as _},
    };
    use tempfile::TempDir;
    use tn_config::WORKER_CONFIGS_ADDRESS;
    use tn_types::{
        gas_accumulator::RewardsCounter, Committee, Genesis, RecoveredBlock, SealedHeader,
        TaskManager, MIN_PROTOCOL_BASE_FEE, U256,
    };

    /// The system calls of a post-fork close with an EIP-1559 worker, in execution order.
    const POST_FORK_CLOSE: [&str; 4] =
        ["apply_incentives", "apply_slashes", "conclude_epoch", "record_base_fees"];

    /// A temp chain and the handles that must outlive its env.
    struct TestChain {
        env: RethEnv,
        spec: Arc<RethChainSpec>,
        _tmp: TempDir,
        _task_manager: TaskManager,
    }

    impl TestChain {
        fn new(genesis: Genesis, accumulator: Option<GasAccumulator>) -> eyre::Result<Self> {
            let spec: Arc<RethChainSpec> = Arc::new(genesis.into());
            let tmp = TempDir::new()?;
            let task_manager = TaskManager::new("replay epoch close");
            let env =
                RethEnv::new_for_temp_chain(spec.clone(), tmp.path(), &task_manager, accumulator)?;
            Ok(Self { env, spec, _tmp: tmp, _task_manager: task_manager })
        }

        /// Execute an empty block over `parent` and commit it as the canonical tip.
        fn execute(
            &self,
            parent: SealedHeader,
            epoch: u32,
            subdag_index: u64,
            close_epoch: bool,
        ) -> eyre::Result<ExecutedBlock> {
            let output = consensus_output_for_tests(2, epoch, subdag_index, close_epoch);
            let payload = TNPayload::new_for_test(parent, &output);
            execute_payload_and_update_canonical_chain(&self.env, payload, vec![])
        }
    }

    /// Build the block `payload` describes, apply `tamper` to its header, re-seal it, and commit
    /// it with the honest execution output and trie data, through the same steps as
    /// `execute_payload_and_update_canonical_chain`.
    ///
    /// The persist path stores the header as given and the trie as executed, so the database ends
    /// up holding a block whose header disagrees with what executing it produces. Returns the
    /// honest block and the committed one.
    fn commit_tampered(
        env: &RethEnv,
        payload: TNPayload,
        tamper: impl FnOnce(&mut ExecHeader),
    ) -> eyre::Result<(ExecutedBlock, ExecutedBlock)> {
        let honest = env.build_block_from_batch_payload(
            payload,
            &Vec::new(),
            &mut OutputTrieOverlay::new(),
        )?;
        let mut block = honest.recovered_block.clone_block();
        tamper(&mut block.header);
        let senders = honest.recovered_block.senders().to_vec();
        let tampered = ExecutedBlock {
            recovered_block: Arc::new(RecoveredBlock::new_unhashed(block, senders)),
            ..honest.clone()
        };

        let header = tampered.recovered_block.clone_sealed_header();
        let in_memory = env.blockchain_provider().canonical_in_memory_state();
        in_memory.update_chain(NewCanonicalChain::Commit { new: vec![tampered.clone()] });
        in_memory.set_canonical_head(header.clone());
        env.finish_executing_output(vec![tampered.clone()], None)?;
        env.finalize_block(header)?;
        Ok((honest, tampered))
    }

    /// Block 1 closed epoch 0 with two leaders' counts (3 and 5) in the live rewards counter.
    struct ClosedWithLeaders {
        chain: TestChain,
        accumulator: GasAccumulator,
        counter: RewardsCounter,
        committee: Committee,
        /// The counts the close was executed with, read before execution.
        seeded: BTreeMap<Address, u32>,
        closing: ExecutedBlock,
    }

    /// Seed the rewards counter as `run_epoch` does at epoch entry (the genesis committee, then
    /// leader tallies) and close epoch 0 through the production path.
    async fn close_epoch_with_leaders() -> eyre::Result<ClosedWithLeaders> {
        let counter = RewardsCounter::default();
        let accumulator = GasAccumulator::new_with_rewards(1, counter.clone());
        let chain =
            TestChain::new(test_genesis_with_consensus_registry(5), Some(accumulator.clone()))?;

        let committee =
            create_committee_from_state(chain.env.epoch_state_from_canonical_tip()?).await?;
        counter.set_committee(committee.clone());
        let authorities = committee.authorities();
        for _ in 0..3 {
            counter.inc_leader_count(&authorities[0].id());
        }
        for _ in 0..5 {
            counter.inc_leader_count(&authorities[1].id());
        }
        let seeded = counter.get_address_counts();
        assert_eq!(seeded.len(), 2, "two leaders seeded");

        let closing = chain.execute(chain.spec.sealed_genesis_header(), 0, 1, true)?;
        Ok(ClosedWithLeaders { chain, accumulator, counter, committee, seeded, closing })
    }

    fn labels(traces: &[SystemCallTrace]) -> Vec<&'static str> {
        traces.iter().map(|trace| trace.label).collect()
    }

    /// Every `NewEpoch` a trace's logs carry, with the address that emitted it.
    fn new_epochs(
        trace: &SystemCallTrace,
    ) -> Vec<(Address, crate::system_calls::registry_abi::ConsensusRegistry::NewEpoch)> {
        trace
            .logs
            .iter()
            .filter_map(|log| RegistryEvents::decode_log(log).ok())
            .filter_map(|decoded| match decoded.data {
                RegistryEvents::NewEpoch(new_epoch) => Some((decoded.address, new_epoch)),
                _ => None,
            })
            .collect()
    }

    /// A replayed close returns the four post-fork system calls in execution order, each to the
    /// contract and function the close calls, and the `conclude_epoch` trace carries the one
    /// `NewEpoch` the close emitted, announcing epoch 1 as the chain now records it.
    #[tokio::test]
    async fn test_replay_epoch_close_returns_traces_in_execution_order() -> eyre::Result<()> {
        let chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let closing = chain.execute(chain.spec.sealed_genesis_header(), 0, 1, true)?;
        let closing_hash = closing.recovered_block.hash();

        let traces = chain.env.replay_epoch_close(closing_hash)?;
        assert_eq!(labels(&traces), POST_FORK_CLOSE, "canonical order: {traces:#?}");

        let expected = [
            (CONSENSUS_REGISTRY_ADDRESS, ConsensusRegistry::applyIncentivesCall::SELECTOR),
            (CONSENSUS_REGISTRY_ADDRESS, ConsensusRegistry::applySlashesCall::SELECTOR),
            (CONSENSUS_REGISTRY_ADDRESS, ConsensusRegistry::concludeEpochCall::SELECTOR),
            (WORKER_CONFIGS_ADDRESS, WorkerConfigs::setWorkerConfigsDataCall::SELECTOR),
        ];
        for (trace, (target, selector)) in traces.iter().zip(expected) {
            assert_eq!(trace.target, target, "{} targets the wrong contract", trace.label);
            assert_eq!(
                trace.calldata.get(..4),
                Some(selector.as_slice()),
                "{} calls the wrong function",
                trace.label
            );
            assert!(trace.gas_used > 0, "{} must report the gas it used", trace.label);
        }

        // closing epoch 0 announces epoch 1, starting at the block after the close
        let announced = new_epochs(&traces[2]);
        assert_eq!(announced.len(), 1, "conclude_epoch emits one NewEpoch: {:#?}", traces[2].logs);
        let (emitter, new_epoch) = &announced[0];
        assert_eq!(*emitter, CONSENSUS_REGISTRY_ADDRESS);
        assert_eq!(new_epoch.epoch.epochId, 1);
        assert_eq!(new_epoch.epoch.blockHeight, closing.recovered_block.number + 1);

        // the announcement is what the chain records for the epoch it entered
        let entered = chain.env.epoch_state_from_canonical_tip()?;
        assert_eq!(entered.epoch, 1);
        assert_eq!(new_epoch.epoch.committee, entered.epoch_info.committee);
        assert_eq!(new_epoch.epoch.epochIssuance, entered.epoch_info.epochIssuance);
        assert_eq!(new_epoch.epoch.blockHeight, entered.epoch_info.blockHeight);
        assert_eq!(new_epoch.epoch.epochDuration, entered.epoch_info.epochDuration);
        assert_eq!(new_epoch.epoch.stakeVersion, entered.epoch_info.stakeVersion);

        for trace in traces.iter().filter(|trace| trace.label != "conclude_epoch") {
            assert!(new_epochs(trace).is_empty(), "{} must not announce an epoch", trace.label);
        }

        // the base-fee write names worker 0 and the word the closing block stored for it
        let record = WorkerConfigs::setWorkerConfigsDataCall::abi_decode(&traces[3].calldata)?;
        let (_, entries) = read_worker_config_entries_at(&chain.env, closing_hash)?;
        assert_eq!(record.workerIds, vec![0u16]);
        assert_eq!(record.datas, vec![entries[0].data]);

        Ok(())
    }

    /// A block that closes no epoch is refused before anything executes.
    #[tokio::test]
    async fn test_replay_epoch_close_rejects_non_closing_block() -> eyre::Result<()> {
        let chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let block = chain.execute(chain.spec.sealed_genesis_header(), 0, 1, false)?;
        let hash = block.recovered_block.hash();

        let err = chain.env.replay_epoch_close(hash).expect_err("a non-closing block must fail");
        assert!(
            matches!(
                err,
                TnRethError::NotEpochClosingBlock { block, extra_data_len: 0 } if block == hash
            ),
            "unexpected error: {err:?}"
        );

        Ok(())
    }

    /// A closing block whose header commits to a state root its execution does not produce fails
    /// as a root mismatch, and the replay reports the root the block's execution actually wrote.
    ///
    /// The block is committed with a re-sealed header (wrong `state_root`) over its honest
    /// execution output, so the replay reads it from the database like any other block and
    /// reaches the real check after executing it.
    #[tokio::test]
    async fn test_replay_epoch_close_fails_closed_on_state_root_mismatch() -> eyre::Result<()> {
        let chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let output = consensus_output_for_tests(2, 0, 1, true);
        let payload = TNPayload::new_for_test(chain.spec.sealed_genesis_header(), &output);

        let wrong_root = B256::repeat_byte(0xee);
        let (honest, tampered) =
            commit_tampered(&chain.env, payload, |header| header.state_root = wrong_root)?;
        let honest_root = honest.recovered_block.state_root;
        let hash = tampered.recovered_block.hash();
        assert_ne!(honest_root, wrong_root);
        assert_ne!(hash, honest.recovered_block.hash(), "the tampered block is re-sealed");
        assert_eq!(tampered.recovered_block.extra_data.len(), 32, "still a closing block");
        assert_eq!(chain.env.canonical_tip().hash(), hash, "the tampered block is committed");

        match chain.env.replay_epoch_close(hash) {
            Err(TnRethError::EpochCloseStateRootMismatch { block, expected, got }) => {
                assert_eq!(block, hash);
                assert_eq!(expected, wrong_root, "expected is the header's root");
                assert_eq!(got, honest_root, "got is the root the block's execution produced");
            }
            other => panic!("expected a state root mismatch, got {other:?}"),
        }

        Ok(())
    }

    /// A closing block whose withdrawals do not match its header's `withdrawals_root` is refused
    /// with the withdrawals error, before it executes.
    #[tokio::test]
    async fn test_replay_epoch_close_rejects_withdrawals_not_in_header() -> eyre::Result<()> {
        let chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let output = consensus_output_for_tests(2, 0, 1, true);
        let payload = TNPayload::new_for_test(chain.spec.sealed_genesis_header(), &output);

        let (_, tampered) = commit_tampered(&chain.env, payload, |header| {
            header.withdrawals_root = Some(B256::repeat_byte(0xee))
        })?;
        let hash = tampered.recovered_block.hash();

        let err = chain.env.replay_epoch_close(hash).expect_err("mismatched withdrawals must fail");
        assert!(
            matches!(err, TnRethError::InvalidEpochCloseWithdrawals { block, .. } if block == hash),
            "unexpected error: {err:?}"
        );

        Ok(())
    }

    /// A hash this node does not have is reported as not found.
    #[tokio::test]
    async fn test_replay_epoch_close_unknown_block() -> eyre::Result<()> {
        let chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let unknown = B256::repeat_byte(0x42);

        let err = chain.env.replay_epoch_close(unknown).expect_err("an unknown block must fail");
        assert!(
            matches!(err, TnRethError::EpochCloseBlockNotFound(hash) if hash == unknown),
            "unexpected error: {err:?}"
        );

        Ok(())
    }

    /// The `applyIncentives` calldata the replay sends is exactly the leader counts the canonical
    /// close was executed with, which the block records in its withdrawals.
    #[tokio::test]
    async fn test_replay_epoch_close_incentives_match_withdrawals() -> eyre::Result<()> {
        let closed = close_epoch_with_leaders().await?;
        let withdrawals = closed
            .closing
            .recovered_block
            .body()
            .withdrawals
            .clone()
            .expect("a closing block carries withdrawals");
        let recorded: BTreeMap<Address, u64> =
            withdrawals.iter().map(|w| (w.address, w.amount)).collect();
        let seeded: BTreeMap<Address, u64> =
            closed.seeded.iter().map(|(address, count)| (*address, u64::from(*count))).collect();
        assert_eq!(recorded, seeded, "the withdrawals record the seeded counts");

        let traces = closed.chain.env.replay_epoch_close(closed.closing.recovered_block.hash())?;
        let incentives = traces
            .iter()
            .find(|trace| trace.label == "apply_incentives")
            .expect("the close applies incentives");
        let call = ConsensusRegistry::applyIncentivesCall::abi_decode(&incentives.calldata)?;
        let sent: Vec<(Address, U256)> = call
            .rewardInfos
            .iter()
            .map(|info| (info.validatorAddress, info.consensusHeaderCount))
            .collect();
        let expected: Vec<(Address, U256)> =
            withdrawals.iter().map(|w| (w.address, U256::from(w.amount))).collect();
        assert_eq!(sent, expected, "one RewardInfo per withdrawal, in withdrawal order");

        Ok(())
    }

    /// The replay depends only on the block: moving the live accumulator's leader counts and gas
    /// data away from the values the close used, and then executing a later block, leaves the
    /// traces unchanged.
    #[tokio::test]
    async fn test_replay_epoch_close_ignores_live_accumulator_and_later_blocks() -> eyre::Result<()>
    {
        let closed = close_epoch_with_leaders().await?;
        let env = &closed.chain.env;
        let closing_hash = closed.closing.recovered_block.hash();

        let first = env.replay_epoch_close(closing_hash)?;
        assert_eq!(labels(&first), POST_FORK_CLOSE);

        // every member leads once more, and worker 0's epoch gas and fee move
        for authority in closed.committee.authorities() {
            closed.counter.inc_leader_count(&authority.id());
        }
        assert_ne!(closed.counter.get_address_counts(), closed.seeded, "live counts moved");
        closed.accumulator.base_fee(0).set_base_fee(3 * MIN_PROTOCOL_BASE_FEE + 12_345);
        closed.accumulator.inc_block(0, 25_000_000, 30_000_000);
        assert_eq!(
            env.replay_epoch_close(closing_hash)?,
            first,
            "the live accumulator must not reach the replay"
        );

        // a later block moves the tip, so the replay's root now unwinds a changeset above it
        let later = closed.chain.execute(
            closed.closing.recovered_block.clone_sealed_header(),
            1,
            2,
            false,
        )?;
        assert_eq!(env.canonical_tip().hash(), later.recovered_block.hash());
        assert_eq!(
            env.replay_epoch_close(closing_hash)?,
            first,
            "a later block must not change the replay"
        );

        Ok(())
    }

    /// With every worker on a static fee the close makes no base-fee write, so there is no
    /// `record_base_fees` trace.
    #[tokio::test]
    async fn test_replay_epoch_close_all_static_workers_has_no_base_fee_trace() -> eyre::Result<()>
    {
        let genesis =
            test_genesis_with_consensus_registry_and_workers(5, vec![(1u8, 500), (1u8, 900)]);
        let chain = TestChain::new(genesis, Some(GasAccumulator::new(2)))?;
        let closing = chain.execute(chain.spec.sealed_genesis_header(), 0, 1, true)?;

        let traces = chain.env.replay_epoch_close(closing.recovered_block.hash())?;
        assert_eq!(labels(&traces), ["apply_incentives", "apply_slashes", "conclude_epoch"]);
        assert!(
            traces.iter().all(|trace| trace.target != WORKER_CONFIGS_ADDRESS),
            "no call reaches WorkerConfigs: {traces:#?}"
        );

        Ok(())
    }

    fn withdrawal(address_byte: u8, amount: u64) -> Withdrawal {
        Withdrawal {
            index: 0,
            validator_index: 0,
            address: Address::repeat_byte(address_byte),
            amount,
        }
    }

    /// A header whose `withdrawals_root` commits to `withdrawals`.
    fn header_for(withdrawals: &Withdrawals) -> ExecHeader {
        ExecHeader {
            withdrawals_root: Some(calculate_withdrawals_root(withdrawals.as_ref())),
            ..Default::default()
        }
    }

    /// The assembler's shape is accepted: ascending addresses, any `u32` amount including zero
    /// and `u32::MAX`, and an empty list.
    #[test]
    fn test_rewards_from_withdrawals_accepts_assembler_shape() {
        let withdrawals = Withdrawals::new(vec![
            withdrawal(0x11, 0),
            withdrawal(0x22, 3),
            withdrawal(0x33, u64::from(u32::MAX)),
        ]);
        assert_eq!(
            rewards_from_withdrawals(&header_for(&withdrawals), Some(&withdrawals)),
            Ok(BTreeMap::from([
                (Address::repeat_byte(0x11), 0),
                (Address::repeat_byte(0x22), 3),
                (Address::repeat_byte(0x33), u32::MAX),
            ]))
        );

        let empty = Withdrawals::default();
        assert_eq!(
            rewards_from_withdrawals(&header_for(&empty), Some(&empty)),
            Ok(BTreeMap::new())
        );
    }

    #[test]
    fn test_rewards_from_withdrawals_rejects_missing_withdrawals() {
        let header = header_for(&Withdrawals::default());
        let err = rewards_from_withdrawals(&header, None).expect_err("missing must fail");
        assert!(err.contains("no withdrawals"), "{err}");
    }

    /// The withdrawals must be the ones the header commits to, and a header that commits to none
    /// does not match any.
    #[test]
    fn test_rewards_from_withdrawals_rejects_root_mismatch() {
        let withdrawals = Withdrawals::new(vec![withdrawal(0x11, 1)]);

        let other_root = ExecHeader { withdrawals_root: Some(B256::ZERO), ..Default::default() };
        let err = rewards_from_withdrawals(&other_root, Some(&withdrawals))
            .expect_err("a different root must fail");
        assert!(err.contains("withdrawals root"), "{err}");

        let no_root = ExecHeader { withdrawals_root: None, ..Default::default() };
        let err = rewards_from_withdrawals(&no_root, Some(&withdrawals))
            .expect_err("a header without a root must fail");
        assert!(err.contains("withdrawals root"), "{err}");
    }

    /// Descending and repeated addresses both fail, even with a matching root.
    #[test]
    fn test_rewards_from_withdrawals_rejects_unordered_addresses() {
        for (case, list) in [
            ("descending", vec![withdrawal(0x22, 1), withdrawal(0x11, 1)]),
            ("repeated", vec![withdrawal(0x11, 1), withdrawal(0x11, 2)]),
        ] {
            let withdrawals = Withdrawals::new(list);
            let err = rewards_from_withdrawals(&header_for(&withdrawals), Some(&withdrawals))
                .expect_err(case);
            assert!(err.contains("not above the previous"), "{case}: {err}");
        }
    }

    #[test]
    fn test_rewards_from_withdrawals_rejects_amount_above_u32() {
        let withdrawals =
            Withdrawals::new(vec![withdrawal(0x11, 1), withdrawal(0x22, u64::from(u32::MAX) + 1)]);
        let err = rewards_from_withdrawals(&header_for(&withdrawals), Some(&withdrawals))
            .expect_err("an amount above u32::MAX must fail");
        assert!(err.contains("above u32::MAX"), "{err}");
    }
}
