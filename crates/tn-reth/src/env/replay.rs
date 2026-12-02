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
use reth_provider::{HashedPostStateProvider as _, StateRootProvider as _};
use reth_revm::db::states::bundle_state::BundleRetention;
use std::{collections::BTreeMap, sync::Arc};
use tn_types::{
    gas_accumulator::GasAccumulator, Address, BlockHashOrNumber, ExecHeader, Withdrawals, B256,
};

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
    /// The executor's other log lines still fire: the `adiri` fork lines and the `error!` line of a
    /// failed system call.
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
    /// Fails closed. It errors when the block or its parent header is missing; when the block is
    /// not epoch-closing (its `extra_data` is not 32 bytes); when the withdrawals are missing, do
    /// not match the header's `withdrawals_root`, are not in strictly ascending address order, or
    /// carry an `amount` above `u32::MAX`; when the parent is below this datadir's restored-state
    /// floor; when the provider fails to read the `WorkerConfigs` rows at the closing block; when
    /// the close records base fees but that read reverted or has no row for a worker it updates;
    /// when any part of the execution fails; and when the replayed post-state root differs from
    /// the header's `state_root`.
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
    /// It re-executes the whole block, then computes a historical state root that loads every
    /// changeset from the parent to the tip, so the cost grows with the block's distance from the
    /// tip. One read transaction on the parent's state stays open from execution through the
    /// root. It blocks the calling thread: async callers should run it under `spawn_blocking`.
    pub fn replay_epoch_close(&self, closing: B256) -> TnRethResult<Vec<SystemCallTrace>> {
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

        // a chain-global read failure is kept for the executor: a pre-fork adiri close never
        // records base fees, so it errors only if the replay reaches that step
        let next_epoch_fee_words = match self.get_worker_fee_configs_at_block(closing) {
            Ok((_, entries)) => Ok(entries.into_iter().map(|entry| entry.data).collect()),
            Err(StateReadError::ChainGlobal(reason)) => Err(reason),
            Err(e @ StateReadError::Provider(_)) => {
                return Err(TnRethError::EVMCustom(format!("epoch close replay: {e}")))
            }
        };

        let mut db = self.read_only_state_db(&parent)?;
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
