//! Refuse execution witnesses of epoch-closing blocks (issue #1589).
//!
//! `debug_executionWitness` and `debug_executionWitnessByBlockHash` re-execute a block from its
//! parent's state, system calls included. Re-executing an epoch-closing block runs the epoch
//! close with the node's live `GasAccumulator`: `applyIncentives` takes the leader counts the
//! node holds now and `setWorkerConfigsData` prices the next epoch from the gas and fees it holds
//! now, not the values the block was built with (see the replay caveat in `evm/config.rs`). Such
//! a witness can differ from the block's real execution, so these handlers answer an epoch-closing
//! block with [`EPOCH_CLOSE_WITNESS_CODE`] and a message that says why, and pass every other block
//! to reth's handler unchanged.
//!
//! A block closes an epoch when re-executing it runs the close, which is what
//! [`epoch_close_seed`] reads from the header, the same check `context_for_block` makes. The
//! handler looks the block up once and hands that block to reth's witness code, so a tag such as
//! `latest` cannot move to a closing block between the check and the re-execution.

use crate::evm::epoch_close_seed;
use alloy::{
    consensus::BlockHeader as _,
    eips::{BlockId, BlockNumberOrTag},
    primitives::B256,
    rpc::types::debug::ExecutionWitness,
};
use async_trait::async_trait;
use jsonrpsee::{core::RpcResult, proc_macros::rpc, types::ErrorObjectOwned};
use reth_primitives_traits::RecoveredBlock;
use reth_rpc::DebugApi;
use reth_rpc_eth_api::{helpers::TraceExt, EthApiTypes, RpcNodeCore};
use reth_rpc_eth_types::EthApiError;
use std::sync::Arc;

/// JSON-RPC error code of a witness request for an epoch-closing block.
pub(crate) const EPOCH_CLOSE_WITNESS_CODE: i32 = -32000;

/// The execution-witness methods, answered for every block but an epoch-closing one.
#[rpc(server, namespace = "debug")]
pub(crate) trait GuardedExecutionWitness {
    /// The execution witness of a block selected by number or tag.
    #[method(name = "executionWitness")]
    async fn debug_execution_witness(&self, block: BlockNumberOrTag)
        -> RpcResult<ExecutionWitness>;

    /// The execution witness of a block selected by hash.
    #[method(name = "executionWitnessByBlockHash")]
    async fn debug_execution_witness_by_block_hash(
        &self,
        hash: B256,
    ) -> RpcResult<ExecutionWitness>;
}

/// Reth's debug handler, which builds the witness and takes the tracing permit.
#[derive(Debug, Clone)]
pub(crate) struct ExecutionWitnessGuard<Eth: RpcNodeCore> {
    /// The registry's debug handler.
    debug_api: DebugApi<Eth>,
}

impl<Eth: RpcNodeCore> ExecutionWitnessGuard<Eth> {
    /// Wrap the debug handler from the production registry.
    pub(crate) const fn new(debug_api: DebugApi<Eth>) -> Self {
        Self { debug_api }
    }
}

impl<Eth> ExecutionWitnessGuard<Eth>
where
    Eth: TraceExt + 'static,
    jsonrpsee::types::ErrorObject<'static>: From<<Eth as EthApiTypes>::Error>,
{
    /// Look up `block`, refuse it if it closes an epoch, and otherwise build its witness.
    ///
    /// A missing block answers reth's `HeaderNotFound` error, as reth's handler does.
    async fn witness(&self, block: BlockId) -> RpcResult<ExecutionWitness> {
        let recovered = self
            .debug_api
            .eth_api()
            .recovered_block(block)
            .await?
            .ok_or(EthApiError::HeaderNotFound(block))?;
        refuse_epoch_close(&recovered)?;
        Ok(self.debug_api.debug_execution_witness_for_block(recovered).await?)
    }
}

#[async_trait]
impl<Eth> GuardedExecutionWitnessServer for ExecutionWitnessGuard<Eth>
where
    Eth: TraceExt + 'static,
    jsonrpsee::types::ErrorObject<'static>: From<<Eth as EthApiTypes>::Error>,
{
    async fn debug_execution_witness(
        &self,
        block: BlockNumberOrTag,
    ) -> RpcResult<ExecutionWitness> {
        self.witness(block.into()).await
    }

    async fn debug_execution_witness_by_block_hash(
        &self,
        hash: B256,
    ) -> RpcResult<ExecutionWitness> {
        self.witness(hash.into()).await
    }
}

/// Fail with [`EPOCH_CLOSE_WITNESS_CODE`] if re-executing `block` runs an epoch close.
///
/// A header whose `extra_data` is neither empty nor a seed passes here: reth's re-execution
/// rejects it with the same error `context_for_block` gives.
fn refuse_epoch_close<B: reth_primitives_traits::Block>(
    block: &Arc<RecoveredBlock<B>>,
) -> RpcResult<()> {
    if matches!(epoch_close_seed(block.sealed_header()), Ok(Some(_))) {
        return Err(ErrorObjectOwned::owned(
            EPOCH_CLOSE_WITNESS_CODE,
            format!(
                "no execution witness for block {} ({}): it closes an epoch, and the node cannot \
                 re-execute an epoch close with the leader counts and gas totals the block used",
                block.header().number(),
                block.hash(),
            ),
            None::<()>,
        ));
    }
    Ok(())
}
