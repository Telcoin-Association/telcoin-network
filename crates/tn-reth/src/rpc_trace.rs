//! Price the trace namespace's simulated calls at this worker's epoch base fee (issue #1587).
//!
//! `trace_call`, `trace_callMany` and `trace_rawTransaction` run a call or a signed transaction
//! that is not on chain. Reth builds their environment from the selected header, whose base fee
//! can be the preceding epoch's or another worker's, and checks an explicit fee cap against it,
//! so a request `eth_call` accepts could fail here, or the reverse (see `crate::rpc_call` for
//! the same correction on the eth simulations).
//!
//! At `latest` and `pending` these handlers use the worker's epoch base fee. `trace_call` gets it
//! as a base-fee block override, which an explicit override still replaces, as `debug_traceCall`
//! does. `trace_callMany` and `trace_rawTransaction` take no block overrides, so their handlers
//! resolve the environment themselves and hand it to reth's tracing code. Numbered, hashed, safe
//! and finalized blocks keep the header's fee. Every request still holds one of reth's tracing
//! permits until its trace finishes, the same pool the other `trace_*` and `debug_trace*`
//! methods share.

use crate::{
    evm::TnEvmConfig,
    rpc_call::{epoch_base_fee, evm_env_at_epoch, targets_tip},
};
use alloy::{
    eips::BlockId,
    primitives::{map::HashSet, Bytes, U256},
    rpc::types::{
        state::StateOverride,
        trace::{
            parity::{TraceResults, TraceType},
            tracerequest::TraceCallRequest,
        },
        BlockOverrides, TransactionRequest,
    },
};
use async_trait::async_trait;
use jsonrpsee::{core::RpcResult, proc_macros::rpc};
use reth_rpc::TraceApi;
use reth_rpc_eth_api::{
    helpers::{Call, LoadPendingBlock, LoadTransaction, Trace},
    EthApiTypes, RpcNodeCore,
};
use tn_types::gas_accumulator::WorkerBaseFee;

/// The trace methods that simulate a call or a signed transaction on a selected state.
#[rpc(server, namespace = "trace")]
pub(crate) trait EpochTraceSimulation {
    /// Trace a call, preserving explicit state and block overrides.
    #[method(name = "call")]
    async fn trace_call(
        &self,
        call: TransactionRequest,
        trace_types: HashSet<TraceType>,
        block_id: Option<BlockId>,
        state_overrides: Option<StateOverride>,
        block_overrides: Option<Box<BlockOverrides>>,
    ) -> RpcResult<TraceResults>;

    /// Trace dependent calls in sequence on one state.
    #[method(name = "callMany")]
    async fn trace_call_many(
        &self,
        calls: Vec<(TransactionRequest, HashSet<TraceType>)>,
        block_id: Option<BlockId>,
    ) -> RpcResult<Vec<TraceResults>>;

    /// Trace a signed transaction without sending it.
    #[method(name = "rawTransaction")]
    async fn trace_raw_transaction(
        &self,
        data: Bytes,
        trace_types: HashSet<TraceType>,
        block_id: Option<BlockId>,
    ) -> RpcResult<TraceResults>;
}

/// Reth's trace handler paired with this worker's fee resolver.
#[derive(Debug, Clone)]
pub(crate) struct TraceSimulationWithEpochBaseFee<Eth> {
    /// The registry's trace handler, which takes the tracing permits.
    trace_api: TraceApi<Eth>,
    /// Read the current epoch's fee for each request.
    base_fee: WorkerBaseFee,
}

impl<Eth> TraceSimulationWithEpochBaseFee<Eth> {
    /// Wrap the trace handler from the production registry.
    pub(crate) const fn new(trace_api: TraceApi<Eth>, base_fee: WorkerBaseFee) -> Self {
        Self { trace_api, base_fee }
    }
}

#[async_trait]
impl<Eth> EpochTraceSimulationServer for TraceSimulationWithEpochBaseFee<Eth>
where
    Eth: Trace
        + Call
        + LoadPendingBlock
        + LoadTransaction
        + EthApiTypes<NetworkTypes = alloy::network::Ethereum>
        + RpcNodeCore<Evm = TnEvmConfig>
        + 'static,
    jsonrpsee::types::ErrorObject<'static>: From<<Eth as EthApiTypes>::Error>,
{
    /// Fill a missing base-fee override at the tip, then delegate.
    async fn trace_call(
        &self,
        call: TransactionRequest,
        trace_types: HashSet<TraceType>,
        block_id: Option<BlockId>,
        state_overrides: Option<StateOverride>,
        block_overrides: Option<Box<BlockOverrides>>,
    ) -> RpcResult<TraceResults> {
        let block_overrides = if targets_tip(block_id.unwrap_or_default()) {
            let mut overrides = block_overrides.unwrap_or_default();
            overrides.base_fee.get_or_insert_with(|| U256::from(epoch_base_fee(&self.base_fee)));
            Some(overrides)
        } else {
            block_overrides
        };
        let request =
            TraceCallRequest { call, trace_types, block_id, state_overrides, block_overrides };
        Ok(self.trace_api.trace_call(request).await?)
    }

    /// Trace the calls in the environment [`evm_env_at_epoch`] resolves.
    async fn trace_call_many(
        &self,
        calls: Vec<(TransactionRequest, HashSet<TraceType>)>,
        block_id: Option<BlockId>,
    ) -> RpcResult<Vec<TraceResults>> {
        let (evm_env, at) = evm_env_at_epoch(
            self.trace_api.eth_api(),
            block_id.unwrap_or_default(),
            &self.base_fee,
        )
        .await?;
        Ok(self.trace_api.trace_call_many_with_env(calls, evm_env, at).await?)
    }

    /// Trace the transaction in the environment [`evm_env_at_epoch`] resolves.
    ///
    /// The transaction is decoded before the block is resolved, as reth's handler does, so
    /// malformed bytes get the decode error even at a block this node does not have.
    async fn trace_raw_transaction(
        &self,
        data: Bytes,
        trace_types: HashSet<TraceType>,
        block_id: Option<BlockId>,
    ) -> RpcResult<TraceResults> {
        let tx = TraceApi::<Eth>::decode_raw_transaction(&data)?;
        let (evm_env, at) = evm_env_at_epoch(
            self.trace_api.eth_api(),
            block_id.unwrap_or_default(),
            &self.base_fee,
        )
        .await?;
        Ok(self.trace_api.trace_raw_transaction_with_env(tx, trace_types, evm_env, at).await?)
    }
}
