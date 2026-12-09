//! Faithful re-execution of a sealed epoch-closing block, for tooling outside the node.
//!
//! The closing block's system calls build no receipts, so their calldata and logs are not in any
//! RPC response. [`RethEnv::replay_epoch_close`] re-executes the block over its parent's state with
//! the close's inputs rebuilt from the block itself, checks the result against the header and
//! against what this node stored for the block, and returns each system call it made. The node
//! never calls it.

use crate::{
    error::{EpochCloseStateDiff, StateReadError, TnRethError, TnRethResult},
    evm::{receipts_root_and_logs_bloom, EpochCloseReplay},
    system_calls::SystemCallTrace,
    RethEnv,
};
use reth_db::models::{AccountBeforeTx, BlockNumberAddress};
use reth_evm::{
    block::{BlockExecutionResult, BlockExecutor as _},
    ConfigureEvm as _,
};
use reth_primitives_traits::{proofs::calculate_withdrawals_root, Account};
use reth_provider::{
    AccountReader as _, BlockNumReader as _, ChangeSetReader as _, ChangesetEntry,
    DatabaseProviderFactory as _, ProviderError, ProviderResult, StateProvider as _,
    StorageChangeSetReader as _,
};
use reth_revm::db::{states::bundle_state::BundleRetention, BundleState};
use std::{collections::BTreeMap, sync::Arc};
use tn_types::{
    gas_accumulator::GasAccumulator, Address, BlockHashOrNumber, BlockNumber, ExecHeader, Receipt,
    Withdrawals, B256, U256,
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
    /// line of a failed system call), inside an `epoch-close-replay` span that names the block,
    /// which tells them apart from the node's own execution.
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
    ///   the stored-state check below: a replay that writes other state than this node stored for
    ///   the block fails.
    ///
    /// # Check
    ///
    /// The replay's gas total, receipts root and logs bloom must equal the header's `gas_used`,
    /// `receipts_root` and `logs_bloom`. That covers the block's transactions but not its system
    /// calls, which build no receipt and whose gas is not in the block's total.
    ///
    /// Then the replay's post-state is checked against what this node stored for the block:
    /// every account and storage slot the replay touched, and every one the block's stored
    /// changes list, must hold after the replay the value this node stored after the block. Any
    /// other key was left at its parent value by both, so the whole post-state matches.
    ///
    /// The check binds the post-state, not the calls that produced it: a system-call argument that
    /// changes no state passes it, and the traces' calldata, logs and gas are compared with
    /// nothing. They are this build's re-execution of the block, and match the producer's when
    /// the producer built its calls the way this build does (see [`SystemCallTrace::calldata`]).
    ///
    /// The check does not read the header's `state_root`. It binds the replay's post-state to
    /// this node's stored execution of the block, not to the header, and damage to this node's
    /// own changeset or history tables can go unnoticed. The gas total, receipts root and logs
    /// bloom are still compared with the header's.
    ///
    /// # Errors
    ///
    /// Fails closed: traces come back only when both checks above pass. The variant says whether
    /// the failure is this node's or the block's.
    ///
    /// [`TnRethError::Provider`] means this node could not read what the replay needs: a
    /// provider or database fault reading the block, its parent, the parent's state, the
    /// `WorkerConfigs` rows at the closing block, or the closing block's stored changes and the
    /// state after it. It says nothing about the block, and the same call on another node may
    /// succeed. On this node, a later call succeeds here:
    ///
    /// - `ProviderError::BlockHashNotFound` naming the closing block: the block is canonical but
    ///   its execution output is not yet committed to the database. Retry once it is.
    ///
    /// Retrying the same node does not help in these:
    ///
    /// - `ProviderError::StateForHashNotFound` naming the closing block: the block is in the
    ///   database but its stored changes are missing.
    /// - A transaction-body pack that is missing or unreadable, until the packs are restored. A
    ///   pack read that timed out waiting for the node's other pack reads is the exception, and
    ///   passes once they finish.
    /// - [`database_failed`](crate::error::database_failed): the database has failed for good until
    ///   the node restarts.
    /// - A parent below a restored datadir's state floor, refused with a
    ///   [`RestoredStateFloorError`](crate::error::RestoredStateFloorError) (reachable through
    ///   `ProviderError::downcast_other_ref`), which no call on this datadir gets past. That is the
    ///   snapshot block itself. The blocks below it have no stored body, so they are
    ///   [`TnRethError::EpochCloseBlockNotFound`], and a restored datadir never imports them.
    ///
    /// Any other provider fault may pass on a later call.
    ///
    /// [`TnRethError::EpochCloseReplayBusy`] means another replay was running on this env when
    /// the call came. It says nothing about the block, and the same call on this node succeeds
    /// once the other replay has returned.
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
    /// - [`TnRethError::EpochCloseStateMismatch`]: an account or storage slot holds after the
    ///   replay a value other than this node stored after the block; the error names the first.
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
    /// The slash list a close applied is not recoverable from the block, so the replay always
    /// applies an empty one. Until it is recoverable, the `apply_slashes` trace of a close that
    /// applied a non-empty list is either refused or wrong. A list that changed state fails the
    /// stored-state check. A list that changed none (entries the registry skips, such as a
    /// retired or never-staked validator, or zero amounts) replays `Ok`, with the empty list's
    /// calldata and without the `ValidatorSlashed` logs the close emitted. No producer builds a
    /// non-empty list today.
    ///
    /// # Build features
    ///
    /// The replay runs the node's own executor, so it takes whatever branch this build takes. It
    /// must be built with the same `adiri` feature (which implies `faucet`) as the chain's
    /// producers, and without a `TN_GOVERNANCE_SAFE_FORK_EPOCH` override (read by `test-utils`
    /// builds). A mismatch that makes a call revert, or changes the block's post-state, gas total,
    /// receipts root or logs bloom, surfaces as an error (a revert, or a header or stored-state
    /// mismatch). One that changes only a system call's calldata, logs or gas comes back as a
    /// different trace, since the check compares none of those.
    ///
    /// # Cost
    ///
    /// It re-executes the whole block, then reads the block's stored changes and one value after
    /// the block for each account and slot the replay touched or the block changed. Those reads
    /// grow with the number of accounts and slots the closing block touched, not with its
    /// distance from the tip. No read transaction outlives one step: the one over the parent's
    /// state closes once the block has executed, before the check opens its own, and the reads of
    /// the block, its parent's header and the fee words take brief ones of their own. It blocks
    /// the calling thread, so async callers should run it on a blocking task
    /// (`tokio::task::spawn_blocking`).
    ///
    /// One replay runs at a time across every clone of the env. An overlapping call is refused
    /// with [`TnRethError::EpochCloseReplayBusy`] rather than queued, because a queued caller
    /// would hold a thread of the blocking pool it shares with the node. A caller whose calls can
    /// overlap should serialize them itself before `spawn_blocking`, with an async mutex or a
    /// one-permit semaphore, where waiting costs no thread. The traces for a given hash never
    /// change under the same build, so callers should cache them rather than replay a block
    /// again.
    pub fn replay_epoch_close(&self, closing: B256) -> TnRethResult<Vec<SystemCallTrace>> {
        // refused rather than queued: a caller waiting here would hold a thread of the blocking
        // pool it shares with the node
        let Some(_one_replay_at_a_time) = self.inner.epoch_close_replay_gate.try_lock() else {
            return Err(TnRethError::EpochCloseReplayBusy(closing));
        };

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

        let parent = self.sealed_header_by_hash(header.parent_hash)?.ok_or(
            TnRethError::EpochCloseParentNotFound { block: closing, parent: header.parent_hash },
        )?;

        // opened before the withdrawals check and the fee read, so a parent below the
        // restored-state floor is always refused here with the typed `RestoredStateFloorError`.
        // The order matters for a restore's snapshot block: it is stored with an empty body, which
        // fails the withdrawals check whenever its header commits to withdrawals, so checking
        // them first would blame the block for this datadir's floor
        let mut db = self.read_only_state_db(&parent)?;

        let rewards = rewards_from_withdrawals(header, block.body().withdrawals.as_ref()).map_err(
            |reason| TnRethError::InvalidEpochCloseWithdrawals { block: closing, reason },
        )?;

        // a chain-global read failure is kept for the executor: a pre-fork adiri close never
        // records base fees, so it errors only if the replay reaches that step
        let next_epoch_fee_words = match self.get_worker_fee_configs_at_block(closing) {
            Ok((_, entries)) => Ok(entries.into_iter().map(|entry| entry.data).collect()),
            Err(e) => Err(kept_fee_read_error(e)?),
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

        // these come with the execution result, so a block that fails one is refused before the
        // stored state is read
        if let Some(reason) = header_mismatch(header, &executed) {
            return Err(TnRethError::EpochCloseHeaderMismatch { block: closing, reason });
        }

        // the check reads only the bundle's post-state, so no reverts are built
        db.merge_transitions(BundleRetention::PlainState);
        let bundle = db.take_bundle();
        // the execution's read transaction closes before the check opens its own
        drop(db);
        self.verify_against_stored_changes(closing, header.number, &bundle)?;

        let recorded = std::mem::take(&mut *traces.lock());
        Ok(recorded)
    }

    /// Check a replay's post-state `bundle` against what this node stored for the closing block
    /// `closing`, number `number`: every account and storage slot the replay touched or the
    /// stored block changed must hold, after the replay, the value this node stored after the
    /// block.
    ///
    /// A key in neither set is one the replay read at its parent value and the stored block did
    /// not change, so it agrees without a read. Each lookup costs the same at any distance from
    /// the tip, and every read shares one read transaction.
    fn verify_against_stored_changes(
        &self,
        closing: B256,
        number: BlockNumber,
        bundle: &BundleState,
    ) -> TnRethResult<()> {
        let provider = self.inner.blockchain_provider.database_provider_ro()?;

        // a block that is canonical but whose output is not yet committed is not in the
        // database, and the same call succeeds once it is
        provider
            .block_number(closing)?
            .filter(|stored| *stored == number)
            .ok_or(ProviderError::BlockHashNotFound(closing))?;

        // the state after the block, through the database provider: it serves the tip from current
        // state and anything older from history, and shares this read transaction with the
        // changeset reads below
        let post = provider.history_by_block_hash(closing)?;
        let accounts = provider.account_block_changeset(number)?;
        let storage = provider.storage_changeset(number)?;

        let (want_accounts, want_slots) = replay_post_values(closing, bundle, accounts, storage)?;
        let diff = first_difference(
            &want_accounts,
            &want_slots,
            |address| post.basic_account(address),
            |address, slot| Ok(post.storage(address, slot)?.unwrap_or_default()),
        )?;

        match diff {
            Some(diff) => {
                Err(TnRethError::EpochCloseStateMismatch { block: closing, diff: Box::new(diff) })
            }
            None => Ok(()),
        }
    }
}

/// Account values after a block, by address; `None` is no account.
type AccountValues = BTreeMap<Address, Option<Account>>;

/// Storage values after a block, by address and slot; zero is an empty slot.
type SlotValues = BTreeMap<(Address, B256), U256>;

/// The account and slot values a replay's post-state `bundle` holds after the closing block
/// `closing`, for every key the replay touched and every key the block's stored changes list
/// (`accounts` and `storage`, each row holding its key's value before the block).
///
/// A key in the bundle takes the bundle's value: its account info, or its slot's present value.
/// A key only in the stored changes is one the replay did not write, so the replay left it at
/// its parent value, which is the row's before-value; a slot of an account whose storage the
/// replay wiped is zero instead.
///
/// Refuses a block with no stored changes at all: every epoch close writes the registry's
/// storage, so its rows are missing (a storage-v2 changeset past its static file's tip reads as
/// empty, not as an error).
fn replay_post_values(
    closing: B256,
    bundle: &BundleState,
    accounts: Vec<AccountBeforeTx>,
    storage: Vec<(BlockNumberAddress, ChangesetEntry)>,
) -> ProviderResult<(AccountValues, SlotValues)> {
    if accounts.is_empty() && storage.is_empty() {
        return Err(ProviderError::StateForHashNotFound(closing));
    }

    let mut want_accounts: AccountValues = bundle
        .state
        .iter()
        .map(|(address, account)| (*address, account.info.as_ref().map(Account::from)))
        .collect();
    for AccountBeforeTx { address, info } in accounts {
        want_accounts.entry(address).or_insert(info);
    }

    let mut want_slots: SlotValues = bundle
        .state
        .iter()
        .flat_map(|(address, account)| {
            account
                .storage
                .iter()
                .map(|(slot, value)| ((*address, B256::from(*slot)), value.present_value))
        })
        .collect();
    for (BlockNumberAddress((_, address)), ChangesetEntry { key, value }) in storage {
        let wiped =
            bundle.state.get(&address).is_some_and(|account| account.status.was_destroyed());
        let value = if wiped { U256::ZERO } else { value };
        want_slots.entry((address, key.as_b256())).or_insert(value);
    }

    Ok((want_accounts, want_slots))
}

/// The first key whose value in `accounts` or `slots` differs from what this node stored after
/// the block, read through `account_at` and `slot_at`, or `None` when every key agrees.
///
/// Accounts are checked before slots, each in key order, so the same mismatch reports the same
/// key on every call. Two accounts agree when both are absent, or both are present with the same
/// nonce, balance and code hash: a stored account may record the empty code hash where the
/// replay's has none, and the two are the same account. An absent account and an empty one
/// differ.
fn first_difference(
    accounts: &AccountValues,
    slots: &SlotValues,
    mut account_at: impl FnMut(&Address) -> ProviderResult<Option<Account>>,
    mut slot_at: impl FnMut(Address, B256) -> ProviderResult<U256>,
) -> ProviderResult<Option<EpochCloseStateDiff>> {
    for (address, replay) in accounts {
        let stored = account_at(address)?;
        let same = match (replay, &stored) {
            (None, None) => true,
            (Some(replay), Some(stored)) => {
                replay.nonce == stored.nonce
                    && replay.balance == stored.balance
                    && replay.get_bytecode_hash() == stored.get_bytecode_hash()
            }
            _ => false,
        };
        if !same {
            return Ok(Some(EpochCloseStateDiff::Account {
                address: *address,
                replay: *replay,
                stored,
            }));
        }
    }

    for (&(address, slot), &replay) in slots {
        let stored = slot_at(address, slot)?;
        if replay != stored {
            return Ok(Some(EpochCloseStateDiff::Storage { address, slot, replay, stored }));
        }
    }

    Ok(None)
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

/// Classify a failed `WorkerConfigs` read at the closing block. A provider fault is this node's and
/// ends the replay as [`TnRethError::Provider`]; a chain-global failure is returned for the
/// executor to keep.
fn kept_fee_read_error(err: StateReadError) -> TnRethResult<String> {
    match err {
        StateReadError::ChainGlobal(reason) => Ok(reason),
        err @ StateReadError::Provider(_) => Err(TnRethError::Provider(ProviderError::other(err))),
    }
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
        consensus::constants::KECCAK_EMPTY,
        eips::merge::EPOCH_SLOTS,
        primitives::{aliases::U184, Bloom},
        rpc::types::Withdrawal,
        sol_types::{SolCall as _, SolEventInterface as _, SolValue as _},
    };
    use reth_primitives_traits::StorageSlotKey;
    use reth_revm::{
        db::{states::StorageSlot, AccountStatus, BundleAccount},
        state::AccountInfo,
    };
    use tempfile::TempDir;
    use tn_config::WORKER_CONFIGS_ADDRESS;
    use tn_types::{
        gas_accumulator::{next_base_fee_for_config, RewardsCounter, WorkerFeeConfig},
        keccak256, Block, Committee, Genesis, RecoveredBlock, SealedHeader, TaskManager, WorkerId,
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

    /// The registry's `StakeManager.balances` mapping slot. The registry inherits ERC-721 storage
    /// (slots 0-5) and its enumerable extension (6-9) first; `StakeManager` then holds
    /// `versions`, `balances` and `delegations` in 10-12, and slot 13 packs the stake version,
    /// `Pausable`, `Ownable` and the registry's epoch fields.
    const BALANCES_SLOT: u64 = 11;

    /// The registry's `undistributedIssuance` slot, the first after that packed slot 13: the
    /// epoch issuance that `applyIncentives` could not split evenly, kept for the next epoch.
    const UNDISTRIBUTED_ISSUANCE_SLOT: u8 = 14;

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
        let (committee, seeded) = seed_leader_counts(&chain, &counter).await?;
        set_live_fee(&accumulator, 0, LIVE_BASE_FEE, LIVE_GAS_USED);

        let closing = chain.execute(chain.spec.sealed_genesis_header(), 0, 1, true)?;
        Ok(ClosedWithLeaders { chain, accumulator, counter, committee, seeded, closing })
    }

    /// Seed `counter` as `run_epoch` seeds it at epoch entry: the committee at the canonical tip,
    /// then 3 leader counts for its first authority and 5 for its second. Returns the committee
    /// and the seeded counts.
    async fn seed_leader_counts(
        chain: &TestChain,
        counter: &RewardsCounter,
    ) -> eyre::Result<(Committee, BTreeMap<Address, u32>)> {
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
        Ok((committee, seeded))
    }

    /// Close epoch 0 with the leader counts [`seed_leader_counts`] seeds, and commit the block
    /// with `tamper` applied to its withdrawals and the header's `withdrawals_root` recomputed to
    /// match. The database holds the close's honest execution while the body carries counts the
    /// close did not apply, so only the replay's stored-state check can refuse the block. Returns
    /// the chain, the honest block and the committed block's hash.
    async fn close_with_tampered_withdrawals(
        tamper: impl FnOnce(&mut Withdrawals),
    ) -> eyre::Result<(TestChain, ExecutedBlock, B256)> {
        let counter = RewardsCounter::default();
        let accumulator = GasAccumulator::new_with_rewards(1, counter.clone());
        let chain = TestChain::new(test_genesis_with_consensus_registry(5), Some(accumulator))?;
        seed_leader_counts(&chain, &counter).await?;

        let output = consensus_output_for_tests(2, 0, 1, true);
        let payload = TNPayload::new_for_test(chain.spec.sealed_genesis_header(), &output);
        let (honest, tampered) = commit_tampered_block(&chain.env, payload, |block| {
            if let Some(withdrawals) = block.body.withdrawals.as_mut() {
                tamper(withdrawals);
                block.header.withdrawals_root =
                    Some(calculate_withdrawals_root(withdrawals.as_ref()));
            }
        })?;
        assert_ne!(
            tampered.recovered_block.body().withdrawals,
            honest.recovered_block.body().withdrawals,
            "the withdrawals are tampered"
        );

        let hash = tampered.recovered_block.hash();
        Ok((chain, honest, hash))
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

    /// A closing block whose header commits to a state root its execution does not produce still
    /// replays, to the honest block's traces: the replay checks its post-state against what this
    /// node stored for the block, not against the header's `state_root`.
    ///
    /// The block is committed with a re-sealed header (wrong `state_root`) over its honest
    /// execution output, so the replay reads it from the database like any other block and
    /// reaches the stored-state check after executing it. The honest block replays on a chain
    /// of its own.
    #[tokio::test]
    async fn test_replay_epoch_close_header_state_root_is_not_checked() -> eyre::Result<()> {
        let genesis = test_genesis_with_consensus_registry(5);
        let chain = TestChain::new(genesis.clone(), None)?;
        let output = consensus_output_for_tests(2, 0, 1, true);
        let payload = TNPayload::new_for_test(chain.spec.sealed_genesis_header(), &output);

        let wrong_root = B256::repeat_byte(0xee);
        let (honest, tampered) =
            commit_tampered(&chain.env, payload.clone(), |header| header.state_root = wrong_root)?;
        let hash = tampered.recovered_block.hash();
        assert_ne!(honest.recovered_block.state_root, wrong_root);
        assert_ne!(hash, honest.recovered_block.hash(), "the tampered block is re-sealed");
        assert_eq!(tampered.recovered_block.extra_data.len(), 32, "still a closing block");
        assert_eq!(chain.env.canonical_tip().hash(), hash, "the tampered block is committed");

        let honest_chain = TestChain::new(genesis, None)?;
        let committed =
            execute_payload_and_update_canonical_chain(&honest_chain.env, payload, vec![])?;
        assert_eq!(committed.recovered_block.hash(), honest.recovered_block.hash());
        let honest_traces =
            honest_chain.env.replay_epoch_close(committed.recovered_block.hash())?;

        let traces = chain.env.replay_epoch_close(hash)?;
        assert_eq!(labels(&traces), POST_FORK_CLOSE, "{traces:#?}");
        assert_eq!(traces, honest_traces, "the header's state root does not reach the replay");

        Ok(())
    }

    /// Commit a closing block whose header has `tamper` applied to one value execution fills,
    /// and check the replay refuses it as a header mismatch whose reason names `field` and gives
    /// the tampered header's `value` and the honest one, which is what the replay computes. The
    /// block's stored execution is the honest one, so only the tampered value can fail the replay.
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
        // every withdrawals check returns this variant, so the reason says which one refused
        assert!(
            matches!(
                &err,
                TnRethError::InvalidEpochCloseWithdrawals { block, reason }
                    if *block == hash && reason.contains("withdrawals root")
            ),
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

    /// A call made while another replay holds the gate is refused at once, naming the block,
    /// and the same call replays once the gate is free.
    #[tokio::test]
    async fn test_replay_epoch_close_refuses_an_overlapping_call() -> eyre::Result<()> {
        let chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let closing = chain.execute(chain.spec.sealed_genesis_header(), 0, 1, true)?;
        let closing_hash = closing.recovered_block.hash();

        let running = chain.env.inner.epoch_close_replay_gate.lock();
        let err = chain.env.replay_epoch_close(closing_hash).expect_err("the gate is held");
        assert!(
            matches!(err, TnRethError::EpochCloseReplayBusy(hash) if hash == closing_hash),
            "unexpected error: {err:?}"
        );

        drop(running);
        let traces = chain.env.replay_epoch_close(closing_hash)?;
        assert_eq!(labels(&traces), POST_FORK_CLOSE, "{traces:#?}");

        Ok(())
    }

    /// A close that is canonical but whose execution output is not yet committed is refused as
    /// this node's to retry, `BlockHashNotFound` naming the block, and the same call succeeds once
    /// the output is committed. The block is made canonical in memory only, as the first steps of
    /// `execute_payload_and_update_canonical_chain` do, and committed afterwards by its last two.
    #[tokio::test]
    async fn test_replay_epoch_close_unpersisted_block_is_a_provider_error() -> eyre::Result<()> {
        let chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let output = consensus_output_for_tests(2, 0, 1, true);
        let payload = TNPayload::new_for_test(chain.spec.sealed_genesis_header(), &output);
        let block = chain.env.build_block_from_batch_payload(
            payload,
            &Vec::new(),
            &mut OutputTrieOverlay::new(),
        )?;
        let header = block.recovered_block.clone_sealed_header();
        let hash = header.hash();

        let in_memory = chain.env.blockchain_provider().canonical_in_memory_state();
        in_memory.update_chain(NewCanonicalChain::Commit { new: vec![block.clone()] });
        in_memory.set_canonical_head(header.clone());
        assert_eq!(chain.env.canonical_tip().hash(), hash, "the close is canonical");
        assert_eq!(chain.env.last_block_number()?, 0, "and not committed");

        match chain.env.replay_epoch_close(hash) {
            Err(TnRethError::Provider(ProviderError::BlockHashNotFound(missing))) => {
                assert_eq!(missing, hash)
            }
            other => panic!("expected the block's hash not found, got {other:?}"),
        }

        chain.env.finish_executing_output(vec![block], None)?;
        chain.env.finalize_block(header)?;
        let traces = chain.env.replay_epoch_close(hash)?;
        assert_eq!(labels(&traces), POST_FORK_CLOSE, "{traces:#?}");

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

    /// A body whose leader counts the close did not apply replays to state other than this node
    /// stored, and is refused. The first leader's count goes from 3 to 4 with the withdrawals root
    /// recomputed, so the header checks pass and the stored-state check refuses the block.
    ///
    /// The first key to differ is the registry's `undistributedIssuance`: weights 3 and 5 split
    /// the epoch issuance exactly, while 4 and 5 leave one wei of dust. The leaders' balances
    /// differ too, but their slots are hashes and sort after slot 14.
    #[tokio::test]
    async fn test_replay_epoch_close_detects_replay_writing_other_state() -> eyre::Result<()> {
        let (chain, _, hash) =
            close_with_tampered_withdrawals(|withdrawals| withdrawals[0].amount = 4).await?;

        match chain.env.replay_epoch_close(hash) {
            Err(TnRethError::EpochCloseStateMismatch { block, diff }) => {
                assert_eq!(block, hash);
                assert_eq!(
                    *diff,
                    EpochCloseStateDiff::Storage {
                        address: CONSENSUS_REGISTRY_ADDRESS,
                        slot: B256::with_last_byte(UNDISTRIBUTED_ISSUANCE_SLOT),
                        replay: U256::from(1),
                        stored: U256::ZERO,
                    }
                );
            }
            other => panic!("expected a state mismatch, got {other:?}"),
        }

        Ok(())
    }

    /// A body that leaves out a leader the close paid is refused: the block changed state the
    /// replay does not write. The first of the two leaders is dropped with the withdrawals root
    /// recomputed, so the replay pays the whole issuance to the second.
    ///
    /// The first key to differ is the dropped leader's `balances` entry, a slot only the block's
    /// stored changes list: the replay leaves it at the leader's stake, and the block added the
    /// leader's 3/8 share of the epoch issuance.
    #[tokio::test]
    async fn test_replay_epoch_close_detects_a_change_the_replay_missed() -> eyre::Result<()> {
        let (chain, honest, hash) = close_with_tampered_withdrawals(|withdrawals| {
            withdrawals.remove(0);
        })
        .await?;
        let dropped = honest
            .recovered_block
            .body()
            .withdrawals
            .as_ref()
            .and_then(|withdrawals| withdrawals.first())
            .map(|withdrawal| withdrawal.address)
            .ok_or_else(|| eyre::eyre!("the honest close pays two leaders"))?;

        // test_genesis_with_consensus_registry: 1,000,000 TEL staked, 25,806 TEL issued per epoch
        let tel = U256::from(10).pow(U256::from(18));
        let stake = U256::from(1_000_000) * tel;
        let share = U256::from(25_806) * tel * U256::from(3) / U256::from(8);
        let slot = keccak256((dropped, U256::from(BALANCES_SLOT)).abi_encode());

        match chain.env.replay_epoch_close(hash) {
            Err(TnRethError::EpochCloseStateMismatch { block, diff }) => {
                assert_eq!(block, hash);
                assert_eq!(
                    *diff,
                    EpochCloseStateDiff::Storage {
                        address: CONSENSUS_REGISTRY_ADDRESS,
                        slot,
                        replay: stake,
                        stored: stake + share,
                    }
                );
            }
            other => panic!("expected a state mismatch, got {other:?}"),
        }

        Ok(())
    }

    /// The replay depends only on the block. The close ran with live leader counts, fee and gas
    /// that differ from a fresh accumulator's, so a replay that priced the fee from its detached
    /// accumulator instead of the block would write another word and fail its state check. Moving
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

        // a later block moves the tip, so the closing block's stored state is read from history
        // rather than as the latest state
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

    /// A close replays to the same traces after a later close has rewritten the registry slots
    /// it wrote, so the stored-state check reads the state after the block, not the latest state.
    /// Block 1 closes epoch 0 and block 2 closes epoch 1; each replays to its own close.
    #[tokio::test]
    async fn test_replay_epoch_close_after_a_later_close() -> eyre::Result<()> {
        let chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let first = chain.execute(chain.spec.sealed_genesis_header(), 0, 1, true)?;
        let first_hash = first.recovered_block.hash();
        let at_tip = chain.env.replay_epoch_close(first_hash)?;

        let second = chain.execute(first.recovered_block.clone_sealed_header(), 1, 2, true)?;
        let second_hash = second.recovered_block.hash();
        assert_eq!(chain.env.canonical_tip().hash(), second_hash, "the second close is the tip");

        let first_traces = chain.env.replay_epoch_close(first_hash)?;
        assert_eq!(first_traces, at_tip, "a later close must not change the replay");
        let second_traces = chain.env.replay_epoch_close(second_hash)?;
        assert_eq!(labels(&second_traces), POST_FORK_CLOSE, "{second_traces:#?}");

        // each close announces the epoch its own block entered, from the block after it
        let announced = |traces: &[SystemCallTrace]| -> Vec<(u32, u64)> {
            new_epochs(&traces[2])
                .into_iter()
                .map(|(_, new_epoch)| (new_epoch.epoch.epochId, new_epoch.epoch.blockHeight))
                .collect()
        };
        assert_eq!(announced(&first_traces), [(1, 2)]);
        assert_eq!(announced(&second_traces), [(2, 3)]);

        Ok(())
    }

    /// A close replays to the same traces with more than `EPOCH_SLOTS` (32) blocks above it, the
    /// distance past which reth's historical state provider warns that a state root built from
    /// its reverts may run out of memory. The check reads the block's own changes and the state
    /// after it, whatever the block's distance from the tip.
    #[tokio::test]
    async fn test_replay_epoch_close_far_behind_tip() -> eyre::Result<()> {
        let chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let closing = chain.execute(chain.spec.sealed_genesis_header(), 0, 1, true)?;
        let closing_hash = closing.recovered_block.hash();
        let at_tip = chain.env.replay_epoch_close(closing_hash)?;

        let mut parent = closing.recovered_block.clone_sealed_header();
        for subdag_index in 2..EPOCH_SLOTS + 3 {
            parent = chain
                .execute(parent, 1, subdag_index, false)?
                .recovered_block
                .clone_sealed_header();
        }
        let distance = chain.env.last_block_number()? - closing.recovered_block.number;
        assert!(distance > EPOCH_SLOTS, "the close is {distance} blocks behind the tip");

        assert_eq!(
            chain.env.replay_epoch_close(closing_hash)?,
            at_tip,
            "distance from the tip must not change the replay"
        );

        Ok(())
    }

    /// A replay leaves the node's live state as it found it. The close ran with live leader
    /// counts and a live fee and gas for worker 0, and a later block sits above it, so the
    /// replayed block is neither the tip nor the finalized block. After the replay the live
    /// accumulator holds the same counts, per-worker gas totals and fees, the canonical tip,
    /// the finalized header and the last committed block are unchanged, and no epoch-close gauge
    /// was recorded. Only those keys are checked: reading the block may record other metrics.
    #[tokio::test]
    async fn test_replay_epoch_close_leaves_live_state_alone() -> eyre::Result<()> {
        let closed = close_epoch_with_leaders().await?;
        let env = &closed.chain.env;
        let closing_hash = closed.closing.recovered_block.hash();
        let later = closed.chain.execute(
            closed.closing.recovered_block.clone_sealed_header(),
            1,
            2,
            false,
        )?;

        let live = &closed.accumulator;
        let workers = || -> Vec<((u64, u64, u64), u64)> {
            (0..live.num_workers() as WorkerId)
                .map(|worker| (live.get_values(worker), live.base_fee(worker).base_fee()))
                .collect()
        };
        let counts = live.rewards_counter().get_address_counts();
        let values = workers();
        let tip = env.canonical_tip();
        let finalized = env.finalized_header()?;
        let last = env.last_block_number()?;
        assert_eq!(counts, closed.seeded, "the live counter holds the seeded counts");
        assert_eq!(
            values,
            [((1, LIVE_GAS_USED, LIVE_GAS_USED), LIVE_BASE_FEE)],
            "worker 0 holds its live gas and fee"
        );
        assert_eq!(tip.hash(), later.recovered_block.hash(), "the later block is the tip");
        assert_eq!(finalized.as_ref().map(SealedHeader::hash), Some(tip.hash()));
        assert_eq!(last, tip.number);

        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        // the replay runs inline on this thread, so the thread-local recorder observes it
        let traces =
            metrics::with_local_recorder(&recorder, || env.replay_epoch_close(closing_hash))?;
        assert_eq!(labels(&traces), POST_FORK_CLOSE, "the replay ran the whole close");

        assert_eq!(live.rewards_counter().get_address_counts(), counts, "leader counts");
        assert_eq!(workers(), values, "per-worker gas totals and fees");
        assert_eq!(env.canonical_tip(), tip, "canonical tip");
        assert_eq!(env.finalized_header()?, finalized, "finalized header");
        assert_eq!(env.last_block_number()?, last, "last committed block");
        let gauges: Vec<String> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(key, ..)| key.key().name().to_string())
            .filter(|name| name.starts_with("tn_reth.epoch_close"))
            .collect();
        assert!(gauges.is_empty(), "a replay records no epoch-close gauge: {gauges:?}");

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
    /// takes the live leader counts and fee, leaves the state it leaves without them, and records
    /// no trace. The inputs hold a count and a fee word the live accumulator does not, so a close
    /// that took them would write different state.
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
        assert_eq!(
            db.bundle_state.state, canonical.execution_output.state.state,
            "the close ignored the inputs"
        );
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

    /// A parent at the restored-state floor replays. The floor is the block whose state a
    /// restored node imported, so the parent's state is there to execute over, and a closing
    /// block above the floor is one the node executed itself, with its changes stored.
    #[tokio::test]
    async fn test_replay_epoch_close_parent_at_restored_floor_replays() -> eyre::Result<()> {
        let mut chain = TestChain::new(test_genesis_with_consensus_registry(5), None)?;
        let parent = chain.execute(chain.spec.sealed_genesis_header(), 0, 1, false)?;
        let closing = chain.execute(parent.recovered_block.clone_sealed_header(), 0, 2, true)?;
        let floor = parent.recovered_block.number;

        chain.env.write_restored_state_floor(floor)?;
        chain = chain.reopen()?;
        assert_eq!(chain.env.restored_state_floor(), Some(floor), "the marker was read");

        let traces = chain.env.replay_epoch_close(closing.recovered_block.hash())?;
        assert_eq!(labels(&traces), POST_FORK_CLOSE, "{traces:#?}");

        Ok(())
    }

    /// A provider fault reading the closing block's `WorkerConfigs` rows is this node's and ends
    /// the replay as a provider error that carries the fault; a chain-global failure is kept for
    /// the executor, which reports it only if the close reaches the base-fee step.
    #[test]
    fn test_kept_fee_read_error_classifies_provider_and_chain_global() {
        match kept_fee_read_error(StateReadError::Provider("disk read failed".to_string())) {
            Err(TnRethError::Provider(err)) => {
                assert!(err.to_string().contains("disk read failed"), "{err}")
            }
            other => panic!("expected a provider error, got {other:?}"),
        }

        match kept_fee_read_error(StateReadError::ChainGlobal("call reverted".to_string())) {
            Ok(reason) => assert_eq!(reason, "call reverted"),
            Err(err) => panic!("a chain-global failure is kept, got {err:?}"),
        }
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

    /// A close made while the registry still carries the pre-fork `adiri` code replays as the
    /// legacy pair, `applyIncentives` then `concludeEpoch`, both to the registry: no
    /// `applySlashes` and no base-fee write.
    ///
    /// The close concludes epoch 3 over the committed `adiri` genesis, as
    /// `test_pre_fork_epoch_close_uses_legacy_registry_read` builds it, and again over that
    /// genesis without the `WorkerConfigs` account. The replay reads the fee words from the
    /// closing block's post-state before it executes and keeps a chain-global failure of that
    /// read for the base-fee write, the only step that consumes the words. Only a pre-fork close
    /// can meet that failure, since every post-fork close reads `WorkerConfigs` itself, and a
    /// pre-fork close never makes the write, so its replay must succeed with the read failing. On
    /// the committed genesis the pre-fork `WorkerConfigs` code answers the read, so only the
    /// second chain reaches the kept error.
    #[cfg(feature = "adiri")]
    #[tokio::test]
    async fn test_replay_epoch_close_adiri_pre_fork_close_is_the_legacy_pair() -> eyre::Result<()> {
        let mut without_worker_configs = tn_types::test_genesis();
        assert!(without_worker_configs.alloc.remove(&WORKER_CONFIGS_ADDRESS).is_some());
        let chains = [
            ("committed genesis", tn_types::test_genesis(), false),
            ("no WorkerConfigs", without_worker_configs, true),
        ];

        for (case, genesis, fee_read_fails) in chains {
            let chain = TestChain::new(genesis, None)?;
            let closing = chain.execute(chain.spec.sealed_genesis_header(), 3, 1, true)?;
            let closing_hash = closing.recovered_block.hash();

            let fee_read = chain.env.get_worker_fee_configs_at_block(closing_hash);
            assert_eq!(
                matches!(fee_read, Err(StateReadError::ChainGlobal(_))),
                fee_read_fails,
                "{case}: fee read at the closing block: {fee_read:?}"
            );

            let traces = match chain.env.replay_epoch_close(closing_hash) {
                Ok(traces) => traces,
                Err(err) => panic!("{case}: the pre-fork close must replay: {err:?}"),
            };
            assert_eq!(
                labels(&traces),
                ["apply_incentives", "conclude_epoch"],
                "{case}: the legacy pair: {traces:#?}"
            );
            assert!(
                traces.iter().all(|trace| trace.target == CONSENSUS_REGISTRY_ADDRESS),
                "{case}: both calls go to the registry: {traces:#?}"
            );
        }

        Ok(())
    }

    /// On the `adiri` registry fork block the replay runs `migrateValidatorSets` first, as the
    /// block did, then the four post-fork close calls on the swapped-in code. The base-fee write
    /// is among them because the committed genesis's worker 0 uses EIP-1559 fees. The two code
    /// swaps write state directly, so they leave no trace.
    #[cfg(feature = "adiri")]
    #[tokio::test]
    async fn test_replay_epoch_close_adiri_fork_block_migrates_first() -> eyre::Result<()> {
        let chain = TestChain::new(tn_types::test_genesis(), None)?;
        let concluding = tn_types::forks::CONSENSUS_REGISTRY_FORK_EPOCH - 1;
        let closing = chain.execute(chain.spec.sealed_genesis_header(), concluding, 1, true)?;

        let traces = chain.env.replay_epoch_close(closing.recovered_block.hash())?;
        assert_eq!(labels(&traces).first(), Some(&"registry_migration"), "{traces:#?}");
        assert_eq!(
            labels(&traces),
            [
                "registry_migration",
                "apply_incentives",
                "apply_slashes",
                "conclude_epoch",
                "record_base_fees"
            ],
            "canonical order on the fork block: {traces:#?}"
        );
        assert_eq!(traces[0].target, CONSENSUS_REGISTRY_ADDRESS);
        assert_eq!(
            traces[0].calldata.as_ref(),
            ConsensusRegistry::migrateValidatorSetsCall::SELECTOR.as_slice(),
            "the migration calls migrateValidatorSets"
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

    /// The closing block the stored-changes unit tests name.
    const CLOSING: B256 = B256::repeat_byte(0xc1);

    /// An account with `nonce` and `balance` and no code.
    fn account(nonce: u64, balance: u64) -> Account {
        Account { nonce, balance: U256::from(balance), bytecode_hash: None }
    }

    /// A bundle account the replay left at `info`, with each `(slot, value)` of `slots` written,
    /// in `status`. Its original info and each slot's previous value differ from the present
    /// ones, so only the present values can pass the tests.
    fn bundle_account(
        info: Option<Account>,
        slots: &[(u64, u64)],
        status: AccountStatus,
    ) -> BundleAccount {
        BundleAccount::new(
            Some(AccountInfo::from_balance(U256::from(0xdead)).with_nonce(99)),
            info.map(AccountInfo::from),
            slots
                .iter()
                .map(|&(slot, value)| {
                    (
                        U256::from(slot),
                        StorageSlot::new_changed(U256::from(0xdead), U256::from(value)),
                    )
                })
                .collect(),
            status,
        )
    }

    fn bundle(accounts: Vec<(Address, BundleAccount)>) -> BundleState {
        BundleState { state: accounts.into_iter().collect(), ..Default::default() }
    }

    fn slot_key(slot: u64) -> B256 {
        B256::from(U256::from(slot))
    }

    /// A stored storage-changeset row: `slot` of `address` held `before` ahead of the block.
    fn slot_row(address: Address, slot: u64, before: u64) -> (BlockNumberAddress, ChangesetEntry) {
        (
            BlockNumberAddress((1, address)),
            ChangesetEntry {
                key: StorageSlotKey::Plain(slot_key(slot)),
                value: U256::from(before),
            },
        )
    }

    /// Expected slot values from `(address, slot, value)` triples.
    fn slots(entries: &[(Address, u64, u64)]) -> SlotValues {
        entries
            .iter()
            .map(|&(address, slot, value)| ((address, slot_key(slot)), U256::from(value)))
            .collect()
    }

    /// Every account and slot in the replay's bundle is expected at its present value.
    #[test]
    fn test_replay_post_values_take_bundle_info_and_slots() -> eyre::Result<()> {
        let (a, b) = (Address::repeat_byte(0x11), Address::repeat_byte(0x22));
        let bundle = bundle(vec![(
            a,
            bundle_account(Some(account(1, 10)), &[(1, 5), (2, 0)], AccountStatus::Changed),
        )]);

        let (accounts, slot_values) =
            replay_post_values(CLOSING, &bundle, vec![], vec![slot_row(b, 7, 3)])?;
        assert_eq!(accounts, BTreeMap::from([(a, Some(account(1, 10)))]));
        assert_eq!(slot_values, slots(&[(a, 1, 5), (a, 2, 0), (b, 7, 3)]));

        Ok(())
    }

    /// A key the replay wrote and the stored block changed is expected at the replay's value, not
    /// at the row's before-value.
    #[test]
    fn test_replay_post_values_bundle_wins_over_a_row() -> eyre::Result<()> {
        let a = Address::repeat_byte(0x11);
        let bundle = bundle(vec![(
            a,
            bundle_account(Some(account(2, 20)), &[(1, 5)], AccountStatus::Changed),
        )]);

        let (accounts, slot_values) = replay_post_values(
            CLOSING,
            &bundle,
            vec![AccountBeforeTx { address: a, info: Some(account(1, 10)) }],
            vec![slot_row(a, 1, 7)],
        )?;
        assert_eq!(accounts, BTreeMap::from([(a, Some(account(2, 20)))]));
        assert_eq!(slot_values, slots(&[(a, 1, 5)]));

        Ok(())
    }

    /// An account the stored block changed and the replay did not touch is expected at its value
    /// before the block, including an account that did not exist.
    #[test]
    fn test_changeset_only_account_expects_its_before_value() -> eyre::Result<()> {
        let (a, b, c) =
            (Address::repeat_byte(0x11), Address::repeat_byte(0x22), Address::repeat_byte(0x33));
        let bundle =
            bundle(vec![(a, bundle_account(Some(account(1, 10)), &[], AccountStatus::Changed))]);

        let (accounts, _) = replay_post_values(
            CLOSING,
            &bundle,
            vec![
                AccountBeforeTx { address: b, info: Some(account(3, 30)) },
                AccountBeforeTx { address: c, info: None },
            ],
            vec![],
        )?;
        assert_eq!(
            accounts,
            BTreeMap::from([(a, Some(account(1, 10))), (b, Some(account(3, 30))), (c, None)])
        );

        Ok(())
    }

    /// A slot the stored block changed and the replay did not write is expected at its value
    /// before the block, whether or not the replay touched the slot's account.
    #[test]
    fn test_changeset_only_slot_expects_its_before_value() -> eyre::Result<()> {
        let (a, b) = (Address::repeat_byte(0x11), Address::repeat_byte(0x22));
        let bundle = bundle(vec![(
            a,
            bundle_account(Some(account(1, 10)), &[(1, 5)], AccountStatus::Changed),
        )]);

        let (_, slot_values) = replay_post_values(
            CLOSING,
            &bundle,
            vec![],
            vec![slot_row(a, 4, 8), slot_row(b, 3, 9)],
        )?;
        assert_eq!(slot_values, slots(&[(a, 1, 5), (a, 4, 8), (b, 3, 9)]));

        Ok(())
    }

    /// Once the replay wiped an account's storage, a slot of it the stored block changed and the
    /// replay did not write again is expected empty, not at its value before the block.
    #[test]
    fn test_wiped_account_unlisted_slot_expects_zero() -> eyre::Result<()> {
        let (a, b) = (Address::repeat_byte(0x11), Address::repeat_byte(0x22));
        for status in [
            AccountStatus::Destroyed,
            AccountStatus::DestroyedChanged,
            AccountStatus::DestroyedAgain,
        ] {
            // `a` was destroyed, and slot 2 written again after it
            let bundle = bundle(vec![(a, bundle_account(Some(account(1, 0)), &[(2, 3)], status))]);

            let (_, slot_values) = replay_post_values(
                CLOSING,
                &bundle,
                vec![],
                vec![slot_row(a, 1, 7), slot_row(a, 2, 4), slot_row(b, 1, 6)],
            )?;
            assert_eq!(slot_values, slots(&[(a, 1, 0), (a, 2, 3), (b, 1, 6)]), "{status:?}");
        }

        Ok(())
    }

    /// A block with neither account nor storage changes stored is refused as missing state; either
    /// changeset alone is enough.
    #[test]
    fn test_no_stored_changes_is_refused() {
        let a = Address::repeat_byte(0x11);
        let bundle = bundle(vec![(
            a,
            bundle_account(Some(account(1, 10)), &[(1, 5)], AccountStatus::Changed),
        )]);

        match replay_post_values(CLOSING, &bundle, vec![], vec![]) {
            Err(ProviderError::StateForHashNotFound(hash)) => assert_eq!(hash, CLOSING),
            other => panic!("expected the block's state to be missing, got {other:?}"),
        }
        let account_row = AccountBeforeTx { address: a, info: None };
        assert!(replay_post_values(CLOSING, &bundle, vec![account_row], vec![]).is_ok());
        assert!(replay_post_values(CLOSING, &bundle, vec![], vec![slot_row(a, 1, 7)]).is_ok());
    }

    /// An account stored with the empty code hash is the same account as one with no code hash,
    /// while another code hash is a difference.
    #[test]
    fn test_first_difference_explicit_empty_code_hash_equals_none() -> eyre::Result<()> {
        let a = Address::repeat_byte(0x11);
        let none = account(1, 10);
        let explicit = Account { bytecode_hash: Some(KECCAK_EMPTY), ..none };
        let code = Account { bytecode_hash: Some(B256::repeat_byte(0xcc)), ..none };

        for (replay, stored) in [(none, explicit), (explicit, none)] {
            let diff = first_difference(
                &BTreeMap::from([(a, Some(replay))]),
                &BTreeMap::new(),
                |_| Ok(Some(stored)),
                |_, _| Ok(U256::ZERO),
            )?;
            assert_eq!(diff, None, "replay {replay:?}, stored {stored:?}");
        }

        let diff = first_difference(
            &BTreeMap::from([(a, Some(none))]),
            &BTreeMap::new(),
            |_| Ok(Some(code)),
            |_, _| Ok(U256::ZERO),
        )?;
        assert_eq!(
            diff,
            Some(EpochCloseStateDiff::Account {
                address: a,
                replay: Some(none),
                stored: Some(code)
            })
        );

        Ok(())
    }

    /// No account and an empty account differ, either way round, and the report names the
    /// address and both sides.
    #[test]
    fn test_first_difference_none_differs_from_empty_account() -> eyre::Result<()> {
        let a = Address::repeat_byte(0x11);
        let empty = Some(Account::default());

        for (replay, stored) in [(None, empty), (empty, None)] {
            let diff = first_difference(
                &BTreeMap::from([(a, replay)]),
                &BTreeMap::new(),
                |_| Ok(stored),
                |_, _| Ok(U256::ZERO),
            )?;
            assert_eq!(diff, Some(EpochCloseStateDiff::Account { address: a, replay, stored }));
        }

        let diff = EpochCloseStateDiff::Account { address: a, replay: None, stored: empty };
        assert_eq!(
            diff.to_string(),
            format!(
                "account {a}: replay none, stored (nonce 0, balance 0, code hash {KECCAK_EMPTY})"
            )
        );

        Ok(())
    }

    /// With several values differing, the report is the first: accounts before slots, accounts
    /// by address, slots by address and then slot.
    #[test]
    fn test_first_difference_reports_the_first_key() -> eyre::Result<()> {
        let (a, b, c) =
            (Address::repeat_byte(0x11), Address::repeat_byte(0x22), Address::repeat_byte(0x33));
        let bundle = bundle(vec![
            (a, bundle_account(Some(account(1, 10)), &[(1, 5), (2, 6)], AccountStatus::Changed)),
            (b, bundle_account(Some(account(2, 20)), &[(1, 7)], AccountStatus::Changed)),
            (c, bundle_account(Some(account(3, 30)), &[], AccountStatus::Changed)),
        ]);
        let (accounts, slot_values) =
            replay_post_values(CLOSING, &bundle, vec![], vec![slot_row(a, 1, 0)])?;

        // what this node stored: accounts `b` and `c` differ, and so do slot 2 of `a` and slot 1
        // of `b`
        let stored_accounts =
            BTreeMap::from([(a, account(1, 10)), (b, account(2, 21)), (c, account(3, 31))]);
        let stored_slots = slots(&[(a, 1, 5), (a, 2, 9), (b, 1, 8)]);
        let slot_at =
            |address, slot| Ok(stored_slots.get(&(address, slot)).copied().unwrap_or_default());

        let diff = first_difference(
            &accounts,
            &slot_values,
            |address| Ok(stored_accounts.get(address).copied()),
            slot_at,
        )?;
        assert_eq!(
            diff,
            Some(EpochCloseStateDiff::Account {
                address: b,
                replay: Some(account(2, 20)),
                stored: Some(account(2, 21)),
            })
        );

        let diff =
            first_difference(&accounts, &slot_values, |address| Ok(accounts[address]), slot_at)?;
        assert_eq!(
            diff,
            Some(EpochCloseStateDiff::Storage {
                address: a,
                slot: slot_key(2),
                replay: U256::from(6),
                stored: U256::from(9),
            })
        );
        assert_eq!(
            diff.map(|diff| diff.to_string()),
            Some(format!("slot {} of {a}: replay 0x6, stored 0x9", slot_key(2)))
        );

        Ok(())
    }
}
