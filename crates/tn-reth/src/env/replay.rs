//! Faithful re-execution of a sealed epoch-closing block, for tooling outside the node.
//!
//! The closing block's system calls build no receipts, so their calldata and logs are not in any
//! RPC response. [`RethEnv::replay_epoch_close`] re-executes the block over its parent's state with
//! the close's inputs rebuilt from the block itself, checks the result against the header's state
//! root, and returns each system call it made. The node never calls it.

use crate::{
    error::{StateReadError, TnRethError, TnRethResult},
    evm::{receipts_root_and_logs_bloom, EpochCloseReplay},
    system_calls::SystemCallTrace,
    RethEnv,
};
use reth_evm::{
    block::{BlockExecutionResult, BlockExecutor as _},
    ConfigureEvm as _,
};
use reth_primitives_traits::proofs::calculate_withdrawals_root;
use reth_provider::{HashedPostStateProvider as _, ProviderError, StateRootProvider as _};
use reth_revm::db::states::bundle_state::BundleRetention;
use std::{collections::BTreeMap, sync::Arc};
use tn_types::{
    gas_accumulator::GasAccumulator, Address, BlockHashOrNumber, ExecHeader, Receipt, Withdrawals,
    B256,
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
    /// committed. The canonical chain, the execution cache and the live `GasAccumulator` are not
    /// touched: the execution context gets a detached accumulator, and it runs as a replay, which
    /// publishes no epoch-close gas gauges and no registry event logs. Reading the block is an
    /// ordinary history read: on a datadir that stores transactions by batch position it records
    /// the transaction-body read metrics and may fill the decoded-batch cache, as an RPC block
    /// read does. The executor's other log lines still fire (the `adiri` fork lines, the `error!`
    /// line of a failed system call, reth's warning about a state root far from the tip),
    /// inside an `epoch-close-replay` span that names the block, which tells them apart from
    /// the node's own execution.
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
    /// header's. The replay's gas total, receipts root and logs bloom are compared with the
    /// header's too; that covers the block's transactions but not its system calls, which build no
    /// receipt and whose gas is not in the block's total. The variant says whether the failure is
    /// this node's or the block's.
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
    /// - [`TnRethError::EpochCloseHeaderMismatch`]: the replay's gas total, receipts root or logs
    ///   bloom differs from the header's `gas_used`, `receipts_root` or `logs_bloom`.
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
    /// block, `registry_migration` comes before the boundary calls. A close that applied a
    /// non-empty slash list cannot be replayed until the list is recoverable from the block: the
    /// replay applies an empty list, so such a close fails the replay's state check.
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
    /// async callers should run it on a blocking task (`tokio::task::spawn_blocking`). One replay
    /// runs at a time across every clone of the env: a second caller waits on its own (blocking)
    /// thread until the first returns, and the queue of waiting callers is not bounded. The
    /// traces for a given hash never change under the same build, so callers should cache them
    /// rather than replay a block again.
    pub fn replay_epoch_close(&self, closing: B256) -> TnRethResult<Vec<SystemCallTrace>> {
        // taken before anything is read, so a caller that waits holds no read transaction
        let _one_replay_at_a_time = self.inner.epoch_close_replay_gate.lock();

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
        let executed =
            evm_config.create_executor(evm, ctx).execute_block(block.transactions_recovered())?;

        // these checks are cheap next to the state root, so a block that fails one is refused
        // before that cost
        if let Some(reason) = header_mismatch(header, &executed) {
            return Err(TnRethError::EpochCloseHeaderMismatch { block: closing, reason });
        }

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

/// The first of the header's `gas_used`, `receipts_root` and `logs_bloom` that a replay's
/// execution result does not reproduce, as a reason that names the value and gives the header's
/// and the replay's, or `None` when all three match.
///
/// The root and the bloom come from the function the block assembler fills the header with.
fn header_mismatch(
    header: &ExecHeader,
    executed: &BlockExecutionResult<Receipt>,
) -> Option<String> {
    if executed.gas_used != header.gas_used {
        return Some(format!("gas used: header {}, replay {}", header.gas_used, executed.gas_used));
    }

    let (receipts_root, logs_bloom) = receipts_root_and_logs_bloom(&executed.receipts);
    if receipts_root != header.receipts_root {
        return Some(format!(
            "receipts root: header {}, replay {receipts_root}",
            header.receipts_root
        ));
    }
    if logs_bloom != header.logs_bloom {
        return Some(format!("logs bloom: header {}, replay {logs_bloom}", header.logs_bloom));
    }

    None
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
        error::RestoredStateFloorError,
        payload::TNPayload,
        system_calls::{
            ConsensusRegistry, RegistryEvents, WorkerConfigs, CONSENSUS_REGISTRY_ADDRESS,
        },
        test_utils::{
            consensus_output_for_tests, create_committee_from_state,
            execute_payload_and_update_canonical_chain, governance_burn_tx,
            governance_owner_factory, read_worker_config_entries_at,
            test_genesis_with_consensus_registry, test_genesis_with_consensus_registry_and_workers,
        },
        ExecutedBlock, NewCanonicalChain, OutputTrieOverlay, RethChainSpec,
    };
    use alloy::{
        primitives::{aliases::U184, Bloom},
        rpc::types::Withdrawal,
        sol_types::{SolCall as _, SolEventInterface as _},
    };
    use tempfile::TempDir;
    use tn_config::WORKER_CONFIGS_ADDRESS;
    use tn_types::{
        gas_accumulator::{next_base_fee_for_config, RewardsCounter, WorkerFeeConfig},
        Block, Committee, Genesis, RecoveredBlock, SealedHeader, TaskManager, WorkerId,
        EMPTY_RECEIPTS, MIN_PROTOCOL_BASE_FEE, U256,
    };

    /// The system calls of a post-fork close with an EIP-1559 worker, in execution order.
    const POST_FORK_CLOSE: [&str; 4] =
        ["apply_incentives", "apply_slashes", "conclude_epoch", "record_base_fees"];

    /// Worker 0's gas target in `test_genesis_with_consensus_registry`.
    const GENESIS_TARGET_GAS: u64 = 30_000_000;

    /// Worker 0's live base fee in the closes that run with a live fee: 80 gwei, above a fresh
    /// accumulator's `MIN_PROTOCOL_BASE_FEE` in both builds.
    const LIVE_BASE_FEE: u64 = 80_000_000_000;

    /// Worker 0's live epoch gas in those closes: 1.5 times its gas target.
    const LIVE_GAS_USED: u64 = 45_000_000;

    /// The next-epoch fee the EIP-1559 rule gives for those inputs. The worker used 15M gas over
    /// its 30M target, which raises the fee by 15M / 30M / 8 = 1/16: 80 gwei + 5 gwei.
    const LIVE_NEXT_BASE_FEE: u64 = 85_000_000_000;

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

        /// Close the env and open a new one over the same datadir, as a node restart does. The
        /// new env reads the datadir's markers again and gets a fresh accumulator.
        fn reopen(self) -> eyre::Result<Self> {
            let Self { env, spec, _tmp: tmp, _task_manager: task_manager } = self;
            drop(env);
            drop(task_manager);
            let task_manager = TaskManager::new("replay epoch close reopened");
            let env = RethEnv::new_for_temp_chain(spec.clone(), tmp.path(), &task_manager, None)?;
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
        commit_tampered_block(env, payload, |block| tamper(&mut block.header))
    }

    /// [`commit_tampered`] with `tamper` applied to the whole block, body included.
    fn commit_tampered_block(
        env: &RethEnv,
        payload: TNPayload,
        tamper: impl FnOnce(&mut Block),
    ) -> eyre::Result<(ExecutedBlock, ExecutedBlock)> {
        let honest = env.build_block_from_batch_payload(
            payload,
            &Vec::new(),
            &mut OutputTrieOverlay::new(),
        )?;
        let mut block = honest.recovered_block.clone_block();
        tamper(&mut block);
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

    /// Block 1 closed epoch 0 with two leaders' counts (3 and 5) in the live rewards counter, and
    /// worker 0 at `LIVE_BASE_FEE` with `LIVE_GAS_USED` in the live accumulator.
    struct ClosedWithLeaders {
        chain: TestChain,
        accumulator: GasAccumulator,
        counter: RewardsCounter,
        committee: Committee,
        /// The counts the close was executed with, read before execution.
        seeded: BTreeMap<Address, u32>,
        closing: ExecutedBlock,
    }

    /// Fill the live accumulator as an epoch in progress holds it, then close epoch 0 through the
    /// production path. The rewards counter is seeded as `run_epoch` seeds it at epoch entry (the
    /// genesis committee, then leader tallies), and worker 0 holds `LIVE_BASE_FEE` and
    /// `LIVE_GAS_USED`, so the close records a fee a fresh accumulator would not produce.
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
        set_live_fee(&accumulator, 0, LIVE_BASE_FEE, LIVE_GAS_USED);

        let closing = chain.execute(chain.spec.sealed_genesis_header(), 0, 1, true)?;
        Ok(ClosedWithLeaders { chain, accumulator, counter, committee, seeded, closing })
    }

    /// Put `worker` at `base_fee` with `gas_used` gas this epoch in the live accumulator: the two
    /// values canonical execution reads to price the worker's next-epoch fee. The gas limit is
    /// not read.
    fn set_live_fee(accumulator: &GasAccumulator, worker: WorkerId, base_fee: u64, gas_used: u64) {
        accumulator.base_fee(worker).set_base_fee(base_fee);
        accumulator.inc_block(worker, gas_used, gas_used);
    }

    /// Close epoch 0 over a genesis with `workers` (`(strategy, value)` rows, as
    /// `test_genesis_with_consensus_registry_and_workers` takes them) while the live accumulator
    /// holds each `(worker, base_fee, gas_used)` in `live`, and a fresh slot's values for every
    /// other worker.
    fn close_epoch_with_live_fees(
        workers: Vec<(u8, u64)>,
        live: &[(WorkerId, u64, u64)],
    ) -> eyre::Result<(TestChain, ExecutedBlock)> {
        let accumulator = GasAccumulator::new(workers.len());
        let chain = TestChain::new(
            test_genesis_with_consensus_registry_and_workers(5, workers),
            Some(accumulator.clone()),
        )?;
        for &(worker, base_fee, gas_used) in live {
            set_live_fee(&accumulator, worker, base_fee, gas_used);
        }
        let closing = chain.execute(chain.spec.sealed_genesis_header(), 0, 1, true)?;
        Ok((chain, closing))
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

        // the base-fee write names worker 0 and the stored word; this close's live and fresh
        // prices coincide, so this does not pin the fee seam
        // (`test_replay_epoch_close_sends_the_fee_word_the_block_stored` does)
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

    /// Commit a closing block whose header has `tamper` applied to one value execution fills,
    /// and check the replay refuses it as a header mismatch whose reason names `field` and gives
    /// the tampered header's `value` and the honest one, which is what the replay computes. The
    /// state root is left as executed, so only the tampered value can fail the replay.
    fn assert_header_mismatch(
        field: &str,
        value: fn(&ExecHeader) -> String,
        tamper: impl FnOnce(&mut ExecHeader),
    ) -> eyre::Result<()> {
        let chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let output = consensus_output_for_tests(2, 0, 1, true);
        let payload = TNPayload::new_for_test(chain.spec.sealed_genesis_header(), &output);

        let (honest, tampered) = commit_tampered(&chain.env, payload, tamper)?;
        let (honest_value, tampered_value) =
            (value(honest.recovered_block.header()), value(tampered.recovered_block.header()));
        assert_ne!(honest_value, tampered_value, "the {field} is tampered");
        assert_eq!(tampered.recovered_block.state_root, honest.recovered_block.state_root);
        let hash = tampered.recovered_block.hash();

        match chain.env.replay_epoch_close(hash) {
            Err(TnRethError::EpochCloseHeaderMismatch { block, reason }) => {
                assert_eq!(block, hash);
                assert_eq!(
                    reason,
                    format!("{field}: header {tampered_value}, replay {honest_value}")
                );
            }
            other => panic!("expected a {field} mismatch, got {other:?}"),
        }

        Ok(())
    }

    /// A header whose `gas_used` is not the replay's gas total is refused.
    #[tokio::test]
    async fn test_replay_epoch_close_fails_closed_on_gas_used_mismatch() -> eyre::Result<()> {
        assert_header_mismatch(
            "gas used",
            |header| header.gas_used.to_string(),
            |header| header.gas_used = 21_000,
        )
    }

    /// A header whose `receipts_root` is not the root of the replay's receipts is refused.
    #[tokio::test]
    async fn test_replay_epoch_close_fails_closed_on_receipts_root_mismatch() -> eyre::Result<()> {
        assert_header_mismatch(
            "receipts root",
            |header| header.receipts_root.to_string(),
            |header| header.receipts_root = B256::repeat_byte(0xee),
        )
    }

    /// A header whose `logs_bloom` is not the bloom of the replay's logs is refused.
    #[tokio::test]
    async fn test_replay_epoch_close_fails_closed_on_logs_bloom_mismatch() -> eyre::Result<()> {
        assert_header_mismatch(
            "logs bloom",
            |header| header.logs_bloom.to_string(),
            |header| header.logs_bloom = Bloom::repeat_byte(0xee),
        )
    }

    /// A closing block that carries a user transaction replays to its header. The transaction
    /// is a governance burn because it logs, so the header commits to a non-zero gas total, a
    /// receipt and a non-empty bloom, and the replay must reproduce all three.
    #[tokio::test]
    async fn test_replay_epoch_close_with_a_transaction_matches_its_header() -> eyre::Result<()> {
        let chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let validator = chain.env.epoch_state_from_canonical_tip()?.epoch_info.committee[0];
        let burn =
            governance_burn_tx(&mut governance_owner_factory(), chain.spec.clone(), validator);
        let output = consensus_output_for_tests(2, 0, 1, true);
        let payload = TNPayload::new_for_test(chain.spec.sealed_genesis_header(), &output);
        let closing = execute_payload_and_update_canonical_chain(&chain.env, payload, vec![burn])?;

        let header = closing.recovered_block.header();
        assert_eq!(closing.execution_output.result.receipts.len(), 1, "the burn is in the block");
        assert!(header.gas_used > 0);
        assert_ne!(header.receipts_root, EMPTY_RECEIPTS);
        assert_ne!(header.logs_bloom, Bloom::ZERO, "the burn logs");

        let traces = chain.env.replay_epoch_close(closing.recovered_block.hash())?;
        assert_eq!(labels(&traces), POST_FORK_CLOSE, "{traces:#?}");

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

    /// The replay depends only on the block. The close ran with live leader counts, fee and gas
    /// that differ from a fresh accumulator's, so a replay that priced the fee from its detached
    /// accumulator instead of the block would write another word and fail its root check. Moving
    /// the live counts, fee and gas afterwards, and then executing a later block, leaves the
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

    /// Inside a replay the next-epoch fee word is the one the closing block stored, never one an
    /// accumulator computes. The close ran with worker 0's live fee and gas away from a fresh
    /// accumulator's (the protocol minimum and no gas), so the word it recorded is not the word a
    /// fresh accumulator gives, and the replay must send the recorded one.
    #[tokio::test]
    async fn test_replay_epoch_close_sends_the_fee_word_the_block_stored() -> eyre::Result<()> {
        let config = WorkerFeeConfig::Eip1559 { target_gas: GENESIS_TARGET_GAS };
        assert_eq!(
            next_base_fee_for_config(config, LIVE_BASE_FEE, LIVE_GAS_USED),
            LIVE_NEXT_BASE_FEE,
            "the constant is the fee rule's value for the live inputs"
        );
        assert_ne!(
            next_base_fee_for_config(config, MIN_PROTOCOL_BASE_FEE, 0),
            LIVE_NEXT_BASE_FEE,
            "a fresh accumulator must price a different word"
        );

        let (chain, closing) = close_epoch_with_live_fees(
            vec![(0, GENESIS_TARGET_GAS)],
            &[(0, LIVE_BASE_FEE, LIVE_GAS_USED)],
        )?;
        let closing_hash = closing.recovered_block.hash();
        let (_, stored) = read_worker_config_entries_at(&chain.env, closing_hash)?;
        assert_eq!(
            stored[0].data,
            U184::from(LIVE_NEXT_BASE_FEE),
            "canonical execution stored the fee rule's word"
        );

        let traces = chain.env.replay_epoch_close(closing_hash)?;
        assert_eq!(labels(&traces), POST_FORK_CLOSE, "{traces:#?}");
        let record = WorkerConfigs::setWorkerConfigsDataCall::abi_decode(&traces[3].calldata)?;
        assert_eq!(record.workerIds, vec![0u16]);
        assert_eq!(
            record.datas,
            vec![U184::from(LIVE_NEXT_BASE_FEE)],
            "the replay sends the word the closing block stored"
        );

        Ok(())
    }

    /// Replay inputs on a context that executes the block being produced are inert: the close
    /// takes the live leader counts and fee, reaches the state root it reaches without them, and
    /// records no trace. The inputs hold a count and a fee word the live accumulator does not, so
    /// a close that took them would write different state.
    #[tokio::test]
    async fn test_epoch_close_replay_inputs_are_inert_outside_a_replay() -> eyre::Result<()> {
        let accumulator = GasAccumulator::new(1);
        let chain =
            TestChain::new(test_genesis_with_consensus_registry(5), Some(accumulator.clone()))?;
        set_live_fee(&accumulator, 0, LIVE_BASE_FEE, LIVE_GAS_USED);
        let genesis = chain.spec.sealed_genesis_header();
        let payload =
            TNPayload::new_for_test(genesis.clone(), &consensus_output_for_tests(2, 0, 1, true));
        let canonical = chain.env.build_block_from_batch_payload(
            payload.clone(),
            &Vec::new(),
            &mut OutputTrieOverlay::new(),
        )?;

        let validator = chain.env.epoch_state_from_canonical_tip()?.epoch_info.committee[0];
        let rewards = BTreeMap::from([(validator, 1)]);
        assert_ne!(rewards, accumulator.rewards_counter().get_address_counts());
        let fee_word = U184::from(MIN_PROTOCOL_BASE_FEE);
        assert_ne!(fee_word, U184::from(LIVE_NEXT_BASE_FEE));
        let traces = Arc::new(parking_lot::Mutex::new(Vec::new()));

        let evm_config = chain.env.evm_config();
        let mut ctx = evm_config.context_for_next_block(&genesis, payload.clone())?;
        assert!(!ctx.replay, "the block being produced is not a replay");
        ctx.epoch_close_replay = Some(EpochCloseReplay {
            rewards,
            next_epoch_fee_words: Ok(vec![fee_word]),
            traces: Arc::clone(&traces),
        });
        let mut db = chain.env.read_only_state_db(&genesis)?;
        let evm = evm_config.evm_with_env(&mut db, evm_config.next_evm_env(&genesis, &payload)?);
        evm_config
            .create_executor(evm, ctx)
            .execute_block(canonical.recovered_block.transactions_recovered())?;

        db.merge_transitions(BundleRetention::Reverts);
        let parent_state = &db.database.0;
        let root = parent_state.state_root(parent_state.hashed_post_state(&db.bundle_state))?;
        assert_eq!(root, canonical.recovered_block.state_root, "the close ignored the inputs");
        assert!(traces.lock().is_empty(), "nothing is traced outside a replay");

        Ok(())
    }

    /// A close over a mixed worker set: static workers 0 and 2, and EIP-1559 workers 1 and 3,
    /// each with its own live fee, gas and target. The replay makes one base-fee write, and it
    /// carries exactly the rows canonical execution rewrote, in row order, each with the word the
    /// fee rule gives that row.
    #[tokio::test]
    async fn test_replay_epoch_close_mixed_static_and_eip1559_workers() -> eyre::Result<()> {
        // worker 1: 40 gwei, with gas at twice its 30M target (the most the rule counts), rises
        // by 1/8 to 45 gwei. worker 3: 64 gwei, with 5M gas against its 10M target, falls by
        // 5M / 10M / 8 = 1/16 to 60 gwei.
        const WORKER_1_NEXT: u64 = 45_000_000_000;
        const WORKER_3_NEXT: u64 = 60_000_000_000;
        let workers = vec![(1u8, 500), (0u8, 30_000_000), (1u8, 900), (0u8, 10_000_000)];
        let live = [(1, 40_000_000_000, 60_000_000), (3, 64_000_000_000, 5_000_000)];
        assert_eq!(
            next_base_fee_for_config(
                WorkerFeeConfig::Eip1559 { target_gas: 30_000_000 },
                40_000_000_000,
                60_000_000
            ),
            WORKER_1_NEXT
        );
        assert_eq!(
            next_base_fee_for_config(
                WorkerFeeConfig::Eip1559 { target_gas: 10_000_000 },
                64_000_000_000,
                5_000_000
            ),
            WORKER_3_NEXT
        );

        let (chain, closing) = close_epoch_with_live_fees(workers, &live)?;
        let closing_hash = closing.recovered_block.hash();

        // the rows the close rewrote, against the parent's rows
        let parent_hash = chain.spec.sealed_genesis_header().hash();
        let (_, before) = read_worker_config_entries_at(&chain.env, parent_hash)?;
        let (_, after) = read_worker_config_entries_at(&chain.env, closing_hash)?;
        let rewritten: Vec<(u16, U184)> = before
            .iter()
            .zip(&after)
            .enumerate()
            .filter(|(_, (before, after))| before.data != after.data)
            .map(|(worker_id, (_, after))| (worker_id as u16, after.data))
            .collect();
        assert_eq!(
            rewritten,
            [(1, U184::from(WORKER_1_NEXT)), (3, U184::from(WORKER_3_NEXT))],
            "canonical execution rewrote only the EIP-1559 rows, each to the rule's fee"
        );

        let traces = chain.env.replay_epoch_close(closing_hash)?;
        assert_eq!(labels(&traces), POST_FORK_CLOSE, "{traces:#?}");
        let fee_writes: Vec<&SystemCallTrace> =
            traces.iter().filter(|trace| trace.target == WORKER_CONFIGS_ADDRESS).collect();
        assert_eq!(fee_writes.len(), 1, "one base-fee write: {traces:#?}");
        let record = WorkerConfigs::setWorkerConfigsDataCall::abi_decode(&fee_writes[0].calldata)?;
        let sent: Vec<(u16, U184)> = record.workerIds.into_iter().zip(record.datas).collect();
        assert_eq!(sent, rewritten, "the replay writes exactly the canonical updates, in order");

        Ok(())
    }

    /// A parent whose state this datadir cannot serve is this node's failure, not the block's. On
    /// a datadir restored with its state floor above the parent, the replay is refused with the
    /// provider variant carrying the typed floor error, both with the closing block at the floor
    /// and with the closing block below it too, where the closing block's own state is also
    /// unreadable.
    #[tokio::test]
    async fn test_replay_epoch_close_parent_below_restored_floor_is_a_provider_error(
    ) -> eyre::Result<()> {
        let mut chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let closing = chain.execute(chain.spec.sealed_genesis_header(), 0, 1, true)?;
        let closing_hash = closing.recovered_block.hash();
        let parent = closing.recovered_block.number - 1;

        for floor in [1, 2] {
            chain.env.write_restored_state_floor(floor)?;
            chain = chain.reopen()?;
            assert_eq!(chain.env.restored_state_floor(), Some(floor), "the marker was read");

            match chain.env.replay_epoch_close(closing_hash) {
                Err(TnRethError::Provider(err)) => {
                    let refusal =
                        err.downcast_other_ref::<RestoredStateFloorError>().ok_or_else(|| {
                            eyre::eyre!("floor {floor}: not a floor refusal: {err:?}")
                        })?;
                    assert_eq!(
                        refusal.to_string(),
                        RestoredStateFloorError::new(parent, floor).to_string(),
                        "floor {floor}: refused at the parent"
                    );
                }
                other => panic!("floor {floor}: expected a provider error, got {other:?}"),
            }
        }

        Ok(())
    }

    /// A replay whose system call fails returns the error, so no traces. The closing block is
    /// committed with a withdrawals list, and a header `withdrawals_root` to match, far longer
    /// than any committee. Each entry names another address with one leader count, which costs
    /// the registry at least one cold storage read (2,100 gas, EIP-2929), so the
    /// `applyIncentives` call the replay builds from the list exhausts the system-call gas limit.
    #[tokio::test]
    async fn test_replay_epoch_close_failed_system_call_returns_err() -> eyre::Result<()> {
        let entries = crate::evm::SYSTEM_CALL_GAS_LIMIT / 2_100 + 1;
        let withdrawals = Withdrawals::new(
            (0..entries)
                .map(|i| Withdrawal {
                    index: 0,
                    validator_index: 0,
                    address: Address::left_padding_from(&(0xdead_0000_0000 + i).to_be_bytes()),
                    amount: 1,
                })
                .collect(),
        );
        let chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let output = consensus_output_for_tests(2, 0, 1, true);
        let payload = TNPayload::new_for_test(chain.spec.sealed_genesis_header(), &output);
        let (_, tampered) = commit_tampered_block(&chain.env, payload, move |block| {
            block.header.withdrawals_root = Some(calculate_withdrawals_root(withdrawals.as_ref()));
            block.body.withdrawals = Some(withdrawals);
        })?;

        match chain.env.replay_epoch_close(tampered.recovered_block.hash()) {
            Err(TnRethError::BlockExecution(err)) => {
                let err = err.to_string();
                assert!(
                    err.contains("failed applying incentives: halted: OutOfGas"),
                    "the incentives call ran out of gas: {err}"
                );
            }
            Err(other) => panic!("expected the incentives call to fail, got {other:?}"),
            Ok(traces) => panic!("expected an error, got traces {:?}", labels(&traces)),
        }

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
