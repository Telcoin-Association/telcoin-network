//! Provide config and implement traits to bridge protocol extensions to Reth.
//!
//! Inspired by: crates/ethereum/evm/src/lib.rs
//!
//! [`TnEvmConfig`] is TN's `ConfigureEvm` implementation. It wires three pieces together: the
//! `TNEvmFactory` (every EVM instance, with TN precompiles installed), the
//! `TNBlockExecutorFactory` (block-level execution, including the epoch-closing system calls),
//! and the `TNBlockAssembler` (header assembly), plus the shared `GasAccumulator` threaded into
//! each block's execution context — per-worker gas totals, current base fees, worker count, and
//! the rewards counter that drives leader-reward attribution.
//!
//! The epoch-close digest flows through here in both directions. Building a new block,
//! `context_for_next_block` copies `TNPayload::close_epoch` into the execution context, and the
//! assembler later records it as the header's `extra_data`. Re-executing a stored block,
//! `context_for_block` recovers the same value by decoding `extra_data` (empty = normal block,
//! 32 bytes = the closing-epoch digest, any other length = malformed-header error).
//!
//! Replay caveat: `gas_accumulator` is NOT header-derived — both context builders clone the
//! config's live shared accumulator, so the ctx carries whatever gas totals, base fees, and
//! leader counts it holds at execution time. Every canonical path is seeded before it executes:
//! `catchup_accumulator` (in `tn-node`) rebuilds the accumulator from chain state at startup, and
//! the epoch manager seeds the rewards counter's committee before replaying an epoch's outputs —
//! so a block built or re-executed through the payload builder always sees correct live values.
//! Ad-hoc re-execution that rebuilds the ctx from a sealed header alone gets no such seeding.
//! Only the epoch close reads the accumulator: it runs `applyIncentives` with the leader counts
//! the counter holds and prices the next-epoch base fees from the accumulator's gas and fee data,
//! so an ad-hoc re-execution of an epoch-closing block (one for which [`epoch_close_seed`] is
//! `Some`) uses the values the node holds at that moment, not the ones the block used, and its
//! result can differ from the block's. The RPC therefore refuses `debug_executionWitness` for
//! such a block (`crate::rpc_witness`). Its block traces replay only the pre-execution system
//! calls and the transactions, which read no accumulator. The leader counts could be rebuilt from
//! `block.body.withdrawals`, but the fee words come from the whole epoch's gas, which the block
//! does not record.
//! `RethEnv::replay_epoch_close` is the faithful path for an epoch-closing block: it swaps in a
//! detached accumulator and sets `TNBlockExecutionCtx::epoch_close_replay`, which takes the leader
//! counts from `body.withdrawals` and the fee words from the block's own post-state, then checks
//! the replay against the header and against what this node stored for the block. The RPC paths
//! do not go through it.
//!
//! Callers that construct a `RethEnv` with a defaulted accumulator (e.g. the snapshot machinery,
//! `new_for_temp_chain`) must never drive block EXECUTION through it. The accumulator now backs
//! an EVM state write — `record_next_epoch_base_fees`' `setWorkerConfigsData` — so re-executing
//! an epoch-closing block there would price every EIP-1559 worker from one empty slot (zero gas,
//! `MIN_PROTOCOL_BASE_FEE`) and produce a divergent state root, not merely degraded reward
//! accounting.
//!
//! Blob gas is not priced on TN. Both block-environment constructors (`evm_env` for every
//! header-derived environment: `eth_call`, tracing, the replay-side registry queries and reth's
//! block re-execution through `executor_for_block`; `next_evm_env` for block building and
//! execution) pin [`TN_BLOB_EXCESS_GAS_AND_PRICE`] instead of deriving the price from the header,
//! so `BLOBBASEFEE` reads the same value in simulation, in re-execution and on chain.

use super::{
    MlDsaActivation, MlDsaActivationError, TNBlockAssembler, TNBlockExecutionCtx,
    TNBlockExecutorFactory, TNEvmFactory,
};
use crate::{error::TnRethError, payload::TNPayload, TNPrimitives};
use alloy::consensus::Sealable;
use reth_chainspec::{ChainSpec, EthChainSpec as _};
use reth_evm::{ConfigureEvm, EvmEnv, EvmEnvFor, ExecutionCtxFor};
use reth_evm_ethereum::RethReceiptBuilder;
use reth_primitives_traits::{BlockTy, HeaderTy};
use reth_revm::{
    context::{BlockEnv, CfgEnv},
    context_interface::block::BlobExcessGasAndPrice,
};
use std::sync::Arc;
use tn_types::{
    gas_accumulator::GasAccumulator, BlockHeader, SealedBlock, SealedHeader, B256, U256,
};

/// The blob gas values every TN block environment carries: no excess blob gas and a blob gas
/// price of `u128::MAX`.
///
/// EIP-4844 transactions never reach a TN block (the batch builder skips them, the batch validator
/// rejects any batch that carries one, and the pool prices them out of the pending set with
/// `pending_block_blob_fee = Some(u128::MAX)`), so blob gas has no market and the price is pinned
/// rather than derived from the header. `evm_env` and `next_evm_env` both use this one value:
/// deriving it in only one place made `BLOBBASEFEE` return `1` in every `evm_env` environment
/// (`eth_call` / `eth_estimateGas` / tracing, and a block re-executed through
/// `executor_for_block`) but `u128::MAX` in block building and execution (#1205). Every TN header
/// carries `excess_blob_gas: Some(0)` (`TNBlockAssembler`), matching `excess_blob_gas` here.
const TN_BLOB_EXCESS_GAS_AND_PRICE: BlobExcessGasAndPrice =
    BlobExcessGasAndPrice { excess_blob_gas: 0, blob_gasprice: u128::MAX };

/// TN-related EVM configuration.
#[derive(Debug, Clone)]
pub struct TnEvmConfig {
    /// Inner [`TNBlockExecutorFactory`].
    pub executor_factory: TNBlockExecutorFactory<RethReceiptBuilder, Arc<ChainSpec>, TNEvmFactory>,
    /// Ethereum block assembler.
    pub block_assembler: TNBlockAssembler<ChainSpec>,
    /// Live shared accumulator for the current epoch: per-worker gas totals, current base fees,
    /// worker count, and the leader counts used to allocate block rewards.
    ///
    /// Cloned into every block's execution context. Execution reads only the rewards counter
    /// today — the gas and fee data is carried so the epoch-closing block executor can reach it.
    pub gas_accumulator: GasAccumulator,
}

impl TnEvmConfig {
    /// Creates a new TN EVM configuration with the given chain spec.
    ///
    /// Reads the activation time of the ML-DSA-65 precompile from the genesis of `chain_spec`. A
    /// malformed value is an error.
    pub fn new(
        chain_spec: Arc<ChainSpec>,
        gas_accumulator: GasAccumulator,
    ) -> Result<Self, MlDsaActivationError> {
        MlDsaActivation::from_chain_spec(&chain_spec).map(|ml_dsa_activation| Self {
            block_assembler: TNBlockAssembler::new(chain_spec.clone()),
            executor_factory: TNBlockExecutorFactory::new(
                RethReceiptBuilder::default(),
                chain_spec,
                TNEvmFactory::new(ml_dsa_activation),
            ),
            gas_accumulator,
        })
    }

    /// Returns the chain spec associated with this configuration.
    pub const fn chain_spec(&self) -> &Arc<ChainSpec> {
        self.executor_factory.spec()
    }
}

// reth-evm
impl ConfigureEvm for TnEvmConfig {
    type Primitives = TNPrimitives;

    type Error = TnRethError;

    type NextBlockEnvCtx = TNPayload;

    type BlockExecutorFactory =
        TNBlockExecutorFactory<RethReceiptBuilder, Arc<ChainSpec>, TNEvmFactory>;

    type BlockAssembler = TNBlockAssembler<ChainSpec>;

    fn block_executor_factory(&self) -> &Self::BlockExecutorFactory {
        &self.executor_factory
    }

    fn block_assembler(&self) -> &Self::BlockAssembler {
        &self.block_assembler
    }

    fn evm_env(&self, header: &HeaderTy<Self::Primitives>) -> Result<EvmEnv, Self::Error> {
        let spec = reth_evm_ethereum::revm_spec(self.chain_spec(), header);

        // configure evm env based on parent block
        let mut cfg_env = CfgEnv::new()
            .with_chain_id(self.chain_spec().chain().id())
            .with_spec_and_mainnet_gas_params(spec);

        let blob_params = self.chain_spec().blob_params_at_timestamp(header.timestamp);
        if let Some(blob_params) = &blob_params {
            cfg_env.set_max_blobs_per_tx(blob_params.max_blob_count);
        }

        // TN does not price blob gas: use the value block execution pins (see
        // `TN_BLOB_EXCESS_GAS_AND_PRICE`) instead of `params.calc_blob_fee(excess_blob_gas)`,
        // which is `1` for every TN header and made `BLOBBASEFEE` disagree between `eth_call` and
        // execution. Keep upstream's `Option` shape: `None` only when the header carries no
        // `excess_blob_gas` or the timestamp has no blob params (pre-Cancun, which TN never is).
        let blob_excess_gas_and_price =
            header.excess_blob_gas.zip(blob_params).map(|_| TN_BLOB_EXCESS_GAS_AND_PRICE);

        let block_env = BlockEnv {
            number: U256::from(header.number()),
            beneficiary: header.beneficiary(),
            timestamp: U256::from(header.timestamp()),
            difficulty: U256::ZERO,
            prevrandao: header.mix_hash(),
            gas_limit: header.gas_limit(),
            basefee: header.base_fee_per_gas().unwrap_or_default(),
            blob_excess_gas_and_price,
        };

        Ok(EvmEnv { cfg_env, block_env })
    }

    fn next_evm_env(
        &self,
        parent: &HeaderTy<Self::Primitives>,
        payload: &Self::NextBlockEnvCtx,
    ) -> Result<EvmEnvFor<Self>, Self::Error> {
        // ensure we're not missing any timestamp based hardforks
        let spec_id = reth_evm_ethereum::revm_spec_by_timestamp_and_block_number(
            self.chain_spec(),
            payload.timestamp,
            parent.number() + 1,
        );

        // configure evm env based on parent block
        let mut cfg = CfgEnv::new()
            .with_chain_id(self.chain_spec().chain().id())
            .with_spec_and_mainnet_gas_params(spec_id);

        let blob_params = self.chain_spec().blob_params_at_timestamp(payload.timestamp);
        if let Some(blob_params) = &blob_params {
            cfg.set_max_blobs_per_tx(blob_params.max_blob_count);
        }

        let block_env = BlockEnv {
            number: U256::from(parent.number + 1),
            beneficiary: payload.beneficiary,
            timestamp: U256::from(payload.timestamp),
            // unread post-merge; the header's difficulty comes from ctx.difficulty in the
            // assembler (batch_index << 16 | worker_id), not from this block-env field
            difficulty: U256::from(payload.batch_index),
            prevrandao: Some(payload.prev_randao()),
            gas_limit: payload.gas_limit,
            basefee: payload.base_fee_per_gas,
            // eip4844 transactions are ignored: pinned, and shared with `evm_env`
            blob_excess_gas_and_price: Some(TN_BLOB_EXCESS_GAS_AND_PRICE),
        };

        let evm_env = EvmEnv::new(cfg, block_env);

        Ok(evm_env)
    }

    fn context_for_block<'a>(
        &self,
        block: &'a SealedBlock<BlockTy<Self::Primitives>>,
    ) -> Result<ExecutionCtxFor<'a, Self>, Self::Error> {
        let close_epoch = epoch_close_seed(block.sealed_header())?;

        Ok(TNBlockExecutionCtx {
            parent_hash: block.header().parent_hash,
            parent_beacon_block_root: block.header().parent_beacon_block_root,
            nonce: block.nonce.into(),
            ommers_hash: block.ommers_hash,
            close_epoch,
            difficulty: block.difficulty,
            gas_accumulator: self.gas_accumulator.clone(),
            replay: true,
            epoch_close_replay: None,
            // the header carries no slash list: a replayed block cannot reproduce a
            // test-injected slash (and does not need to — production lists are always empty)
            #[cfg(test)]
            epoch_boundary_slashes: Vec::new(),
        })
    }

    fn context_for_next_block(
        &self,
        parent: &SealedHeader<HeaderTy<Self::Primitives>>,
        payload: Self::NextBlockEnvCtx,
    ) -> Result<ExecutionCtxFor<'_, Self>, Self::Error> {
        Ok(TNBlockExecutionCtx {
            parent_hash: parent.hash(),
            parent_beacon_block_root: payload.parent_beacon_block_root(),
            nonce: payload.nonce,
            ommers_hash: payload.batch_digest,
            close_epoch: payload.close_epoch,
            difficulty: U256::from(payload.batch_index << 16 | payload.worker_id as usize),
            gas_accumulator: self.gas_accumulator.clone(),
            replay: false,
            epoch_close_replay: None,
            #[cfg(test)]
            epoch_boundary_slashes: payload.epoch_boundary_slashes,
        })
    }
}

/// The epoch-close seed a sealed block carries in its header's `extra_data`, read the way
/// re-execution reads it (`context_for_block`).
///
/// `None` for an ordinary block. `Some` for a block that closes an epoch: its `extra_data` is the
/// 32-byte epoch seed chain value as of the closing commit (see
/// `TNBlockAssembler::assemble_block`), and re-executing it runs the epoch-closing system calls.
/// Any other length is a malformed header and an error, instead of a panic in `from_slice`.
///
/// On `adiri`, some epochs up to `ADIRI_DUP_BATCH_EPOCH` (160) ended on an output whose close
/// flag reached no block (see `tn-engine`'s payload builder). Their last blocks carry no seed and
/// ran no epoch-closing calls, so `None` is still right for re-executing them.
pub(crate) fn epoch_close_seed<H: BlockHeader + Sealable>(
    header: &SealedHeader<H>,
) -> Result<Option<B256>, TnRethError> {
    let extra_data = header.extra_data();
    match extra_data.len() {
        0 => Ok(None),
        32 => Ok(Some(B256::from_slice(extra_data.as_ref()))),
        len => Err(TnRethError::EVMCustom(format!(
            "invalid extra_data length {len} in block {}: expected empty or a 32-byte \
             closing-epoch digest",
            header.hash(),
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reth_evm::{Evm as _, EvmFactory as _};
    use reth_revm::{bytecode::Bytecode, context::TxEnv, db::InMemoryDB, state::AccountInfo};
    use reth_rpc_eth_api::helpers::pending_block::BuildPendingEnv as _;
    use tn_types::{Address, Block, Bytes, ExecHeader, TxKind};

    /// Run `BLOBBASEFEE PUSH0 MSTORE PUSH1 32 PUSH0 RETURN` through the TN EVM under `env`, from
    /// a funded caller sending a plain (non-blob) call, and decode the returned word.
    fn blobbasefee_under(config: &TnEvmConfig, env: EvmEnv) -> U256 {
        let caller = Address::ZERO;
        let contract = Address::with_last_byte(0xaa);
        let mut db = InMemoryDB::default();
        db.insert_account_info(
            caller,
            AccountInfo::from_balance(U256::from(10u64).pow(U256::from(18u64))),
        );
        db.insert_account_info(
            contract,
            AccountInfo::from_bytecode(Bytecode::new_raw(Bytes::from_static(&[
                0x4a, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3,
            ]))),
        );
        // pay exactly the block's base fee so validation passes without touching the env
        let gas_price = u128::from(env.block_env.basefee);
        let mut evm = config.evm_factory().create_evm(db, env);
        let tx = TxEnv {
            caller,
            kind: TxKind::Call(contract),
            gas_limit: 100_000,
            gas_price,
            chain_id: None,
            ..Default::default()
        };
        let result = evm.transact(tx).expect("transact").result;
        assert!(result.is_success(), "BLOBBASEFEE probe did not succeed: {result:?}");
        U256::from_be_slice(&result.into_output().expect("returned word"))
    }

    /// The observable form of the invariant: `BLOBBASEFEE` (what a contract reads under
    /// `eth_call` / `eth_estimateGas` / tracing, which run under `evm_env`) returns the same
    /// pinned price the block executor's environment (`next_evm_env`) exposes on chain.
    #[test]
    fn test_blobbasefee_opcode_reads_pinned_price_under_both_envs() {
        let chain: Arc<ChainSpec> = Arc::new(tn_types::test_genesis().into());
        let config =
            TnEvmConfig::new(chain.clone(), GasAccumulator::default()).expect("evm config");
        let genesis = chain.sealed_genesis_header();
        let read = config.evm_env(&genesis).expect("evm env");
        let executed = config
            .next_evm_env(&genesis, &TNPayload::build_pending_env(&genesis))
            .expect("next evm env");
        let pinned = U256::from(u128::MAX);
        assert_eq!(blobbasefee_under(&config, read), pinned, "evm_env (RPC reads)");
        assert_eq!(blobbasefee_under(&config, executed), pinned, "next_evm_env (execution)");
    }

    /// `evm_env` (RPC reads, tracing, replay-side registry queries) and `next_evm_env` (block
    /// building and execution) must carry the same blob gas values, or `BLOBBASEFEE` returns one
    /// answer in `eth_call` / `eth_estimateGas` and another on chain (#1205).
    #[test]
    fn test_evm_env_blob_gasprice_matches_next_evm_env() {
        let chain: Arc<ChainSpec> = Arc::new(tn_types::test_genesis().into());
        let config =
            TnEvmConfig::new(chain.clone(), GasAccumulator::default()).expect("evm config");
        // every TN header carries `excess_blob_gas: Some(0)` (see `TNBlockAssembler`); the
        // genesis header does too because Cancun is active at genesis
        let genesis = chain.sealed_genesis_header();
        assert_eq!(genesis.excess_blob_gas, Some(0));

        let executed = config
            .next_evm_env(&genesis, &TNPayload::build_pending_env(&genesis))
            .expect("next evm env");
        let read = config.evm_env(&genesis).expect("evm env");

        assert_eq!(
            read.block_env.blob_excess_gas_and_price,
            executed.block_env.blob_excess_gas_and_price,
        );
        // the pinned execution value, not the header-derived `calc_blob_fee(0) = 1`
        assert_eq!(
            read.block_env.blob_excess_gas_and_price,
            Some(BlobExcessGasAndPrice { excess_blob_gas: 0, blob_gasprice: u128::MAX }),
        );
    }

    /// `evm_env` keeps upstream's `Option` shape: a header without `excess_blob_gas` (the
    /// pre-Cancun header shape, which TN never produces) still yields no blob gas values rather
    /// than the pinned ones.
    #[test]
    fn test_evm_env_blob_gasprice_none_without_header_excess_blob_gas() {
        let chain: ChainSpec = tn_types::test_genesis().into();
        let config =
            TnEvmConfig::new(Arc::new(chain), GasAccumulator::default()).expect("evm config");
        let header = ExecHeader { excess_blob_gas: None, ..Default::default() };
        let env = config.evm_env(&header).expect("evm env");
        assert!(env.block_env.blob_excess_gas_and_price.is_none());
    }

    /// Builds the config of a test genesis that holds `value` under `mlDsaPrecompileTime`.
    fn config_with_ml_dsa_time(
        value: serde_json::Value,
    ) -> Result<TnEvmConfig, MlDsaActivationError> {
        let mut genesis = tn_types::test_genesis();
        genesis
            .config
            .extra_fields
            .insert_value("mlDsaPrecompileTime".to_string(), value)
            .expect("json value");
        TnEvmConfig::new(Arc::new(genesis.into()), GasAccumulator::default())
    }

    /// The genesis key reaches the EVMs that the config builds: `0x7e1…d5ab` is a precompile from
    /// the configured timestamp and not one second before it.
    #[test]
    fn test_ml_dsa_genesis_key_reaches_the_evm() {
        let config = config_with_ml_dsa_time(serde_json::json!(1_000)).expect("evm config");
        let registered = |timestamp: u64| {
            let block = BlockEnv { timestamp: U256::from(timestamp), ..Default::default() };
            config
                .evm_factory()
                .create_evm(InMemoryDB::default(), EvmEnv::new(CfgEnv::default(), block))
                .precompiles()
                .addresses()
                .any(|address| *address == crate::evm::ML_DSA_65_PRECOMPILE_ADDRESS)
        };
        assert!(!registered(999), "before the switch time");
        assert!(registered(1_000), "at the switch time");
    }

    /// A malformed genesis key fails the config, so a node with a typo does not start.
    #[test]
    fn test_malformed_ml_dsa_genesis_key_fails_the_config() {
        assert!(config_with_ml_dsa_time(serde_json::json!("1000")).is_err());
    }

    /// Replay-path `extra_data` decode: empty → no epoch close, 32 bytes → the closing-epoch
    /// digest, anything else → an error rather than a `B256::from_slice` panic.
    #[test]
    fn test_context_for_block_extra_data_lengths() {
        let chain: ChainSpec = tn_types::test_genesis().into();
        let config =
            TnEvmConfig::new(Arc::new(chain), GasAccumulator::default()).expect("evm config");
        let block_with_extra = |extra_data: Bytes| {
            SealedBlock::seal_slow(Block {
                header: ExecHeader { extra_data, ..Default::default() },
                body: Default::default(),
            })
        };

        // normal block: empty extra_data
        let block = block_with_extra(Bytes::default());
        let ctx = config.context_for_block(&block).expect("empty extra_data is valid");
        assert!(ctx.close_epoch.is_none());

        // epoch-closing block: 32-byte digest
        let digest = B256::repeat_byte(7);
        let block = block_with_extra(digest.to_vec().into());
        let ctx = config.context_for_block(&block).expect("32-byte extra_data is valid");
        assert_eq!(ctx.close_epoch, Some(digest));
        // a sealed block is only ever re-executed: it publishes no node metrics
        assert!(ctx.replay);

        // malformed header: any other length errors instead of panicking
        let block = block_with_extra(Bytes::from_static(b"bad"));
        assert!(config.context_for_block(&block).is_err());
    }
}
