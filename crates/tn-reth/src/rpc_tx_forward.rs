//! Forward raw transaction submissions to operator-configured validator RPC endpoints.
//!
//! A public RPC node (an observer) started with `--forward-txs` relays `eth_sendRawTransaction`
//! and `eth_sendRawTransactionSync` to a private, ordered list of validator RPC targets instead
//! of inserting the transaction into its own pool. Every other method is still served locally.
//! `target` parses the flag value into that list and `client` holds the per-target JSON-RPC
//! clients with their failover rules.
//!
//! [`EthSubmitForwarded`] replaces the two submission methods the same way the `--rpc.txfeecap`
//! guard (`crate::rpc_fee_cap`) does on a non-forwarding node, and takes that guard's place:
//!
//! - `eth_sendRawTransaction`: run the local precheck, then forward the client's bytes. The local
//!   pool is never touched except by the opt-in mirror below, whose private copy the observer's
//!   batch builder skips, so the transaction is never sent a second time over the node-record path
//!   (`crate::forward`).
//! - `eth_sendRawTransactionSync`: run the precheck, subscribe to this node's canonical stream,
//!   forward a plain `eth_sendRawTransaction`, then wait for the receipt locally, as reth's default
//!   implementation does. The validator only ever receives `eth_sendRawTransaction`, so a public
//!   client cannot hold a validator connection open for the confirmation wait.
//!
//! The client sees what it would see talking to the validator directly: the validator's hash,
//! or its JSON-RPC error object with code, message and data unchanged. The node's own answers
//! are the precheck's errors and, when no target answers, one fixed `-32603`
//! "transaction submission unavailable" error.
//!
//! The precheck is the `--rpc.txfeecap` guard. With `--sanitize-txs` it also decodes the
//! transaction, recovers its signer and checks the TN type allowlist and the chain id, so junk
//! never reaches a target. For a transaction with a single defect, each refusal is the error
//! object reth's own submission path returns for the same bytes ([`SanitizeRules`]).
//!
//! A forwarded transaction is not in this node's pool, so `eth_getTransactionByHash` and the
//! `pending` nonce on this node reflect it only once it is executed, unless
//! `--forward-txs-mirror` is set. Then, after a target accepts the transaction, [`ForwardMirror`]
//! inserts it into this worker's pool as a private transaction, in a spawned task so the
//! client's answer does not wait for it. A transaction a target refused never reaches the pool.
//! An accepted transaction replaces an older copy at the same sender and nonce.
//! The batch builder of a forwarding node never packs a private transaction, so the copy is
//! never sent a second time, and the pool expires it after `--txpool.lifetime` if it never
//! executes (`crate::txn_pool`).

use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::mpsc;

use async_trait::async_trait;
use futures::StreamExt as _;
use jsonrpsee::{core::RpcResult, proc_macros::rpc};
use reth_chain_state::CanonStateSubscriptions as _;
use reth_primitives_traits::SignedTransaction;
use reth_rpc_eth_api::{
    helpers::{EthTransactions, LoadReceipt},
    EthApiTypes,
};
use reth_rpc_eth_types::{
    block::convert_transaction_receipt, EthApiError, RpcInvalidTransactionError,
};
use tn_types::{
    batch_allowlisted_tx_type, Bytes, Decodable2718 as _, PooledTransaction, TaskSpawner,
    TransactionTrait as _, B256,
};

use crate::{
    metrics::{RpcTxForwardMetrics, RpcTxForwardOutcome},
    rpc_fee_cap::TxFeeCapWei,
    WorkerTxPool,
};

mod client;
mod target;

pub(crate) use client::TxForwarder;
pub(crate) use target::parse_forward_targets;
pub use target::{ForwardTarget, ForwardTargets, TxForwardConfig};

/// The two `eth` submission methods a forwarding node overrides.
///
/// Method names match reth's `EthApiServer` exactly so the built server swaps the handlers in
/// place with `TransportRpcModules::add_or_replace_if_module_configured`.
#[rpc(server, namespace = "eth")]
pub(crate) trait ForwardedEthSubmit {
    /// `eth_sendRawTransaction`: check locally, then forward to the configured targets.
    #[method(name = "sendRawTransaction")]
    async fn send_raw_transaction(&self, bytes: Bytes) -> RpcResult<B256>;

    /// `eth_sendRawTransactionSync`: check locally, forward a plain `eth_sendRawTransaction`,
    /// then wait for the receipt on this node's canonical chain.
    #[method(name = "sendRawTransactionSync")]
    async fn send_raw_transaction_sync(
        &self,
        bytes: Bytes,
    ) -> RpcResult<alloy::rpc::types::TransactionReceipt>;
}

/// Forwarding handler for the eth submission methods.
#[derive(Debug, Clone)]
pub(crate) struct EthSubmitForwarded<Api> {
    /// The reth `EthApi`, used only for the receipt wait of the sync method.
    eth_api: Api,
    /// The process-wide relay every worker's RPC server shares.
    forwarder: Arc<TxForwarder>,
    /// The `--rpc.txfeecap` value, enforced before forwarding.
    cap: TxFeeCapWei,
    /// The `--forward-txs-mirror` copy into this worker's pool, `None` when the flag is off.
    mirror: Option<ForwardMirror>,
}

impl<Api> EthSubmitForwarded<Api> {
    /// Create the handler from the built `EthApi`, the shared forwarder, the fee cap and, with
    /// `--forward-txs-mirror`, this worker's pool copy.
    pub(crate) const fn new(
        eth_api: Api,
        forwarder: Arc<TxForwarder>,
        cap: TxFeeCapWei,
        mirror: Option<ForwardMirror>,
    ) -> Self {
        Self { eth_api, forwarder, cap, mirror }
    }

    /// Forward `bytes` and, once a target accepted them, start the mirror copy.
    ///
    /// The copy starts only on `Ok`: a target's error (including `already known`) or the
    /// unavailable error leaves the pool untouched, so nothing a target refused enters it.
    async fn forward(&self, bytes: &Bytes) -> RpcResult<B256> {
        let hash = self.forwarder.submit(bytes).await?;
        if let Some(mirror) = &self.mirror {
            mirror.insert_accepted(bytes.clone());
        }
        Ok(hash)
    }

    /// Run [`Self::precheck`] and count a refusal as `rejected_locally`.
    fn local_check(&self, bytes: &[u8]) -> Result<(), EthApiError> {
        self.precheck(bytes).inspect_err(|_| {
            RpcTxForwardMetrics::record_outcome(RpcTxForwardOutcome::RejectedLocally);
        })
    }

    /// The checks a submission must pass before any target sees it.
    ///
    /// Without `--sanitize-txs`, the `--rpc.txfeecap` guard exactly as a non-forwarding node runs
    /// it: with the default cap of 0 nothing is decoded and the client's bytes go out untouched,
    /// and with a cap the transaction is decoded, without signer recovery, to price it. With
    /// `--sanitize-txs`, [`SanitizeRules::check`], which runs the same cap check on its one
    /// decode.
    fn precheck(&self, bytes: &[u8]) -> Result<(), EthApiError> {
        match self.forwarder.sanitize() {
            Some(rules) => rules.check(bytes, self.cap),
            None => self.cap.enforce(bytes),
        }
    }
}

#[async_trait]
impl<Api> ForwardedEthSubmitServer for EthSubmitForwarded<Api>
where
    Api: EthTransactions
        + LoadReceipt
        + EthApiTypes<NetworkTypes = alloy::network::Ethereum>
        + Clone
        + Send
        + Sync
        + 'static,
{
    async fn send_raw_transaction(&self, bytes: Bytes) -> RpcResult<B256> {
        // keep reth's request-trace parity on the node's submission path
        tracing::trace!(target: "rpc::eth", ?bytes, "Serving eth_sendRawTransaction");
        self.local_check(&bytes)?;
        self.forward(&bytes).await
    }

    async fn send_raw_transaction_sync(
        &self,
        bytes: Bytes,
    ) -> RpcResult<alloy::rpc::types::TransactionReceipt> {
        tracing::trace!(target: "rpc::eth", ?bytes, "Serving eth_sendRawTransactionSync");
        self.local_check(&bytes)?;
        // subscribe before forwarding so a block executed before the forward returns is seen
        let mut stream = self.eth_api.provider().canonical_state_stream();
        let hash = self.forward(&bytes).await?;
        let duration = self.eth_api.send_raw_transaction_sync_timeout();
        let found = tokio::time::timeout(duration, async {
            while let Some(notification) = stream.next().await {
                let chain = notification.committed();
                let receipt = chain.find_transaction_and_receipt_by_hash(hash).and_then(
                    |(block, tx, receipt, all_receipts)| {
                        convert_transaction_receipt(
                            block,
                            all_receipts,
                            tx,
                            receipt,
                            self.eth_api.converter(),
                        )
                    },
                );
                if receipt.is_some() {
                    return receipt;
                }
            }
            None
        })
        .await;
        match found {
            Ok(Some(Ok(receipt))) => Ok(receipt),
            Ok(Some(Err(err))) => Err(Api::Error::from(err).into()),
            // the stream ended or the wait ran out: reth's own answer for an unconfirmed
            // transaction, the same one the validator would return
            Ok(None) | Err(_) => {
                Err(EthApiError::TransactionConfirmationTimeout { hash, duration }.into())
            }
        }
    }
}

/// How many accepted transactions may wait for their `--forward-txs-mirror` copy. The copy is
/// best effort: one that finds the queue full is not mirrored, and its target still holds it.
const MIRROR_QUEUE_CAPACITY: usize = 1024;

/// The `--forward-txs-mirror` copy: puts each transaction a target accepted into one worker's
/// pool as a private transaction.
///
/// The copies go in one at a time, in the order the targets accepted them: they wait in one
/// queue that a single task drains. [`WorkerTxPool::add_forwarded_private`] relies on that order
/// when it replaces a private copy at the same sender and nonce, since the copy already pooled is
/// then the older one. A task per copy ran them in no set order, so a replacement's copy could go
/// in first and then be removed for the transaction it replaced.
#[derive(Debug, Clone)]
pub(crate) struct ForwardMirror {
    /// The copies waiting to go in, in acceptance order. Shared by every clone of the handler.
    queue: mpsc::Sender<Bytes>,
    /// What the draining task needs, until the first copy starts it. The task starts from a
    /// request rather than at construction, so building the server needs no runtime.
    drain: Arc<Mutex<Option<MirrorDrain>>>,
}

/// The receiving end of a [`ForwardMirror`]'s queue, with the pool it inserts into and the
/// spawner that runs it.
#[derive(Debug)]
struct MirrorDrain {
    /// The queue's receiver.
    copies: mpsc::Receiver<Bytes>,
    /// The pool of the worker whose RPC server took the submissions.
    pool: WorkerTxPool,
    /// Runs the draining task, on the env's task manager.
    spawner: TaskSpawner,
}

impl MirrorDrain {
    /// Start the task that inserts each queued copy in turn, until every sender is dropped.
    ///
    /// A failed insert changes nothing the client sees, since the target already holds the
    /// transaction, so it is logged at debug and dropped: this node's pool may be full, or may
    /// lag the target's state.
    fn start(self) {
        let Self { mut copies, pool, spawner } = self;
        spawner.spawn_task("forward-txs-mirror", async move {
            while let Some(bytes) = copies.recv().await {
                if let Err(error) = pool.add_forwarded_private(&bytes).await {
                    tracing::debug!(
                        target: "tn::rpc::forward",
                        %error,
                        "accepted transaction not mirrored into the local pool"
                    );
                }
            }
            Ok(())
        });
    }
}

impl ForwardMirror {
    /// A mirror into `pool` whose queue is drained by a task on `spawner`.
    pub(crate) fn new(pool: WorkerTxPool, spawner: TaskSpawner) -> Self {
        let (queue, copies) = mpsc::channel(MIRROR_QUEUE_CAPACITY);
        let drain = MirrorDrain { copies, pool, spawner };
        Self { queue, drain: Arc::new(Mutex::new(Some(drain))) }
    }

    /// Queue `bytes`, which a target just accepted, for its copy into the pool.
    ///
    /// The client's answer does not wait for the decode, signer recovery and pool validation
    /// the insert costs. An older copy at the same sender and nonce is replaced
    /// ([`WorkerTxPool::add_forwarded_private`]). A copy that finds
    /// [`MIRROR_QUEUE_CAPACITY`] copies waiting is skipped and logged at debug.
    pub(crate) fn insert_accepted(&self, bytes: Bytes) {
        if let Some(drain) = self.drain.lock().take() {
            drain.start();
        }
        if let Err(error) = self.queue.try_send(bytes) {
            tracing::debug!(
                target: "tn::rpc::forward",
                %error,
                "accepted transaction not queued for the local pool"
            );
        }
    }
}

/// The `--sanitize-txs` checks: what a submission must be before it is forwarded.
///
/// The checks mirror what a non-forwarding node does to the same bytes: reth's
/// `recover_raw_transaction` (decode, then signer recovery), the pool's transaction type gate
/// and its chain id check. Each refusal is the error object reth returns for that case, so a
/// client whose transaction has a single defect gets the answer a non-forwarding node gives for
/// the same bytes. Reth's pool also checks the data size, the gas limit and the tip against the
/// fee cap between the type gate and the chain id check, and those stay with the validator, so a
/// transaction with several defects can get a different error here than from a validator; both
/// refuse it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SanitizeRules {
    /// The chain id of this node's chain. A transaction that names another chain is refused.
    chain_id: u64,
}

impl SanitizeRules {
    /// The checks for a node on chain `chain_id`.
    pub(crate) const fn new(chain_id: u64) -> Self {
        Self { chain_id }
    }

    /// Check one raw submission, decoding it once.
    ///
    /// The order matches reth's submission path, with the fee cap ahead of signer recovery as
    /// the cap guard documents (`crate::rpc_fee_cap`): empty bytes, undecodable bytes, the fee
    /// cap, an invalid or high-s signature, a type outside the batch allowlist, then a chain id
    /// that is present and differs from this node's. A legacy transaction without a chain id
    /// passes, as it does in reth's pool validator.
    fn check(&self, raw: &[u8], cap: TxFeeCapWei) -> Result<(), EthApiError> {
        if raw.is_empty() {
            return Err(EthApiError::EmptyRawTransactionData);
        }
        let tx = PooledTransaction::decode_2718_exact(raw)
            .map_err(|_| EthApiError::FailedToDecodeSignedTransaction)?;
        cap.enforce_decoded(&tx)?;
        let tx = SignedTransaction::try_into_recovered(tx)
            .map_err(|_| EthApiError::InvalidTransactionSignature)?;
        if !batch_allowlisted_tx_type(tx.inner()) {
            return Err(EthApiError::InvalidTransaction(
                RpcInvalidTransactionError::TxTypeNotSupported,
            ));
        }
        if tx.chain_id().is_some_and(|chain_id| chain_id != self.chain_id) {
            return Err(EthApiError::InvalidTransaction(
                RpcInvalidTransactionError::InvalidChainId,
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests;
