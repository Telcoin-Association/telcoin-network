//! Block validator

use lru::LruCache;
use rayon::iter::{IntoParallelRefIterator as _, ParallelIterator as _};
#[cfg(any(test, feature = "test-utils"))]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
    collections::HashMap,
    num::NonZeroUsize,
    sync::{Arc, Mutex, PoisonError},
};
use tn_reth::{
    decode_signed_transaction, recover_raw_transaction, verify_transaction_signature, RethEnv,
    TxPool as _, WorkerTxPool,
};
use tn_types::{
    batch_allowlisted_tx_type, max_batch_gas, max_batch_size, BatchValidation,
    BatchValidationError, BlockHash, Epoch, SealedBatch, TransactionSigned, TransactionTrait as _,
    TxHash, Typed2718 as _, WorkerId,
};

/// Type convenience for implementing block validation errors.
type BatchValidationResult<T> = Result<T, BatchValidationError>;

/// Capacity of the cache of transaction hashes with a verified signature.
///
/// A full batch of minimal transfers holds about 10k transactions, so the cache spans several
/// full batches. Each entry is one 32 byte hash plus the LRU list overhead.
pub(crate) const VERIFIED_SIGNATURE_CACHE_CAPACITY: NonZeroUsize =
    NonZeroUsize::MIN.saturating_add(65_535);

/// Capacity of the set of transaction hashes whose signature failed signer recovery.
///
/// A full batch of minimal transfers holds about 10k transactions, so the set spans more than one
/// full batch of bad signatures. Recovery stops at the first failure, so one batch records only
/// the failures that completed before the stop, and the set fills slowly. Each entry is one 32
/// byte hash plus the LRU list overhead.
pub(crate) const REJECTED_SIGNATURE_CACHE_CAPACITY: NonZeroUsize =
    NonZeroUsize::MIN.saturating_add(16_383);

/// Batch validator
/// Important note about batch validation, we rely on libp2p to verify that
/// batches came from a committee member.  This means we do not generate or
/// check our own signatures for batches since they all came from current
/// committee members.
#[derive(Clone, Debug)]
pub struct BatchValidator {
    /// Database provider to encompass tree and provider factory.
    reth_env: RethEnv,
    /// A handle to the transaction pool for submitting gossipped transactions.
    tx_pool: Option<WorkerTxPool>,
    /// Worker id for this validator.
    worker_id: WorkerId,
    /// Base fee for this validator's worker for the current epoch.
    ///
    /// Base fee is constant within an epoch and the validator is recreated each epoch, so this is
    /// a plain `u64` snapshot taken at epoch start rather than a shared container.
    base_fee: u64,
    /// Epoch we are validating for.
    epoch: Epoch,
    /// Hashes of transactions whose signature passed signer recovery.
    ///
    /// The transaction hash covers the signature bytes, so one hash has one validity. The batch
    /// beneficiary is not validated, so a peer can resend the same signed transactions under a
    /// fresh digest. The cache lets each resend skip recovery. The worker bounds the stored
    /// copies per committee key on the report path and the gossip prefetch (issue #1794); the
    /// vote path is not bounded yet. The node builds a new validator for each epoch, so the
    /// cache lives for one epoch. Clones share the cache.
    verified_signatures: Arc<Mutex<LruCache<TxHash, ()>>>,
    /// Hashes of transactions whose signature failed signer recovery (issue #1795).
    ///
    /// The transaction hash covers the signature bytes, so a hash that failed recovery once can
    /// never pass. A batch that carries one of these hashes fails before any recovery, whatever
    /// its digest, so a peer cannot make this validator recover the same transactions again by
    /// resending a failed batch under a new beneficiary. The set lives for one epoch, like the
    /// verified cache. Clones share the set.
    ///
    /// The set is in memory only. A restart, or a mode-change re-entry in the middle of an
    /// epoch, builds a fresh validator with an empty set. The set is a least-recently-used
    /// cache, so distinct failing batches can evict older hashes. A hit is promoted, so a hash
    /// that is resent stays resident.
    rejected_signatures: Arc<Mutex<LruCache<TxHash, ()>>>,
    /// Count of the signer recoveries that this validator performed.
    ///
    /// This is an observable for tests. It shows which checks run before recovery and that the
    /// cache skips known hashes. Clones share the count.
    #[cfg(any(test, feature = "test-utils"))]
    signer_recoveries: Arc<AtomicUsize>,
}

impl BatchValidation for BatchValidator {
    /// Validate a peer's batch.
    ///
    /// Workers do not execute full batches. This method validates the required information.
    ///
    /// The checks run cheapest first, and each check costs less than the next (issue #1774). The
    /// digest, the worker id, the epoch, and the base fee read only the batch header, so a wrong
    /// header fails before any transaction is decoded. The byte size check reads only the
    /// lengths. Decode does not recover signers. The type allowlist and the gas sum read the
    /// decoded transactions. Signer recovery costs one ECDSA operation for each transaction, so
    /// it runs last, and only for transaction hashes that are not in the verified cache. A hash
    /// that failed recovery earlier in this epoch fails the batch before any recovery (issue
    /// #1795).
    ///
    /// On success (and only on success) the batch's transaction hashes are recorded in the
    /// worker pool's deferral window, so this node's batch builder skips them while the peer
    /// batch is in flight (issue #1329). A node without a pool (an observer) records nothing.
    fn validate_batch(&self, sealed_batch: SealedBatch) -> BatchValidationResult<()> {
        // ensure digest matches batch
        let (batch, digest) = sealed_batch.split();
        let verified_hash = batch.clone().seal_slow().digest();
        if digest != verified_hash {
            return Err(BatchValidationError::InvalidDigest);
        }

        // A validator belongs to a worker and that worker only handles batches with it's id.
        if batch.worker_id != self.worker_id {
            return Err(BatchValidationError::InvalidWorkerId {
                expected_worker_id: self.worker_id,
                worker_id: batch.worker_id,
            });
        }

        if batch.epoch != self.epoch {
            return Err(BatchValidationError::InvalidEpoch {
                expected: self.epoch,
                found: batch.epoch,
            });
        }

        // validate base fee: all batches for a worker and epoch have the same base fee. The fee is
        // a header field, so a wrong fee fails before any transaction is decoded.
        self.validate_basefee(batch.base_fee_per_gas)?;

        // obtain info for validation
        let transactions = batch.transactions();

        // validate batch size (bytes)
        // Use the parent timestamp for consistency with the batch builder.
        self.validate_batch_size_bytes(transactions, batch.epoch)?;

        // validate txs decode, without signer recovery
        let decoded_txs = self.decode_transactions(transactions, digest)?;

        // validate every tx type is on the executable allowlist
        self.validate_tx_type_allowlist(&decoded_txs)?;

        // validate gas limit
        // Use the parent timestamp for consistency with the batch builder.
        self.validate_batch_gas(&decoded_txs, batch.epoch)?;

        // verify signatures last: signer recovery is the most expensive check, and the cache
        // skips transactions that this validator already verified
        self.verify_signatures(&decoded_txs, digest)?;

        // the batch is valid: remember its transactions so this node's own builder does not pack
        // a copy of something a peer is already proposing (issue #1329). Recording happens only
        // after every check passes, so an invalid batch never defers anything, and the deferral
        // expires on its own (see `PEER_BATCH_DEFER_TTL`) if the peer batch is abandoned.
        if let Some(pool) = &self.tx_pool {
            let hashes: Vec<TxHash> = decoded_txs.iter().map(|tx| *tx.hash()).collect();
            pool.record_peer_batch(&hashes);
        }

        Ok(())
    }

    /// Submit a transaction received from the gossip pool to the worker's transaction pool.
    /// This method is only active if the node is part of the committee.
    ///
    /// Routes by sender address so all transactions from the same account land on the same
    /// validator, preserving nonce ordering.
    fn submit_txn_if_mine(&self, tx_bytes: &[u8], committee_size: u64, committee_slot: u64) {
        if let Ok(recovered) = recover_raw_transaction(tx_bytes) {
            if let Some(tx_pool) = &self.tx_pool {
                let tx_pool = tx_pool.clone();
                let sender = recovered.signer();
                let mut bytes = [0_u8; 8];
                bytes.copy_from_slice(&sender.as_slice()[0..8]);
                if (u64::from_le_bytes(bytes) % committee_size) == committee_slot {
                    let hash = *recovered.hash();
                    let task_name = format!("submit-tx-{hash}");
                    self.reth_env.get_task_spawner().spawn_task(task_name, async move {
                        let _ = tx_pool.add_recovered_transaction_external(recovered).await;
                        Ok(())
                    });
                }
            }
        }
    }
}

impl BatchValidator {
    /// Create a new instance of [Self].
    ///
    /// The verified signature cache and the rejected signature set start empty. The node builds
    /// a new validator for each epoch, so neither outlives its epoch.
    pub fn new(
        reth_env: RethEnv,
        tx_pool: Option<WorkerTxPool>,
        worker_id: WorkerId,
        base_fee: u64,
        epoch: Epoch,
    ) -> Self {
        Self {
            reth_env,
            tx_pool,
            worker_id,
            base_fee,
            epoch,
            verified_signatures: Arc::new(Mutex::new(LruCache::new(
                VERIFIED_SIGNATURE_CACHE_CAPACITY,
            ))),
            rejected_signatures: Arc::new(Mutex::new(LruCache::new(
                REJECTED_SIGNATURE_CACHE_CAPACITY,
            ))),
            #[cfg(any(test, feature = "test-utils"))]
            signer_recoveries: Arc::default(),
        }
    }

    /// Create a validator for tests: worker 0, epoch 0 and the minimum protocol base fee.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn new_for_test(reth_env: RethEnv, tx_pool: Option<WorkerTxPool>) -> Self {
        Self::new(reth_env, tx_pool, 0, tn_types::MIN_PROTOCOL_BASE_FEE, 0)
    }

    /// Return the count of the signer recoveries that this validator performed.
    ///
    /// Clones share the count. Tests read it to prove the check order and the cache.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn signer_recoveries(&self) -> usize {
        self.signer_recoveries.load(Ordering::Relaxed)
    }

    /// Validate the size of transactions (in bytes).
    fn validate_batch_size_bytes(
        &self,
        transactions: &[Vec<u8>],
        epoch: Epoch,
    ) -> BatchValidationResult<()> {
        // calculate size (in bytes) of included transactions
        let total_bytes = transactions
            .iter()
            .map(|tx| tx.len())
            .reduce(|total, size| total + size)
            .ok_or(BatchValidationError::EmptyBatch)?;
        let max_tx_bytes = max_batch_size(epoch);

        // allow txs that equal max tx bytes
        if total_bytes > max_tx_bytes {
            return Err(BatchValidationError::HeaderTransactionBytesExceedsMax(total_bytes));
        }

        Ok(())
    }

    /// Decode transactions to ensure encode/decode is valid.
    ///
    /// Decode does not recover signers. The decoded transactions are then used to validate the
    /// type allowlist and max batch gas. `Self::verify_signatures` checks the signatures last. A
    /// decode failure maps to `RecoverTransaction`, the same error as a bad signature.
    #[inline]
    fn decode_transactions(
        &self,
        transactions: &Vec<Vec<u8>>,
        digest: BlockHash,
    ) -> BatchValidationResult<Vec<TransactionSigned>> {
        transactions
            .par_iter()
            .map(|tx| Self::decode_and_validate(tx, digest))
            .collect::<BatchValidationResult<Vec<_>>>()
    }

    /// Possible gas used needs to be less than block's gas limit.
    ///
    /// Actual amount of gas used cannot be determined until execution.
    #[inline]
    fn validate_batch_gas(
        &self,
        transactions: &[TransactionSigned],
        epoch: Epoch,
    ) -> BatchValidationResult<()> {
        // `Self::validate_batch_size_bytes` checks for empty batch
        //
        // calculate total using tx gas limit and return error for u64 overflow
        let total_possible_gas =
            transactions.iter().map(|tx| tx.gas_limit()).try_fold(0_u64, |total, gas| {
                total.checked_add(gas).ok_or(BatchValidationError::GasOverflow)
            })?;

        // ensure total tx gas limit fits into block's gas limit
        let max_tx_gas = max_batch_gas(epoch);
        if total_possible_gas > max_tx_gas {
            return Err(BatchValidationError::HeaderMaxGasExceedsGasLimit {
                total_possible_gas,
                gas_limit: max_tx_gas,
            });
        }

        Ok(())
    }

    /// Validate the block's basefee
    fn validate_basefee(&self, base_fee: u64) -> BatchValidationResult<()> {
        let expected_base_fee = self.base_fee;
        if base_fee != expected_base_fee {
            Err(BatchValidationError::InvalidBaseFee { expected_base_fee, base_fee })
        } else {
            Ok(())
        }
    }

    /// Validate every transaction's EIP-2718 type is on the executable allowlist.
    ///
    /// The protocol admits only legacy, EIP-2930, and EIP-1559 envelopes in batches,
    /// uniformly across chain configurations; the batch builder and the worker gateway
    /// enforce the same `batch_allowlisted_tx_type` predicate on the producing side.
    /// EIP-4844 keeps its dedicated error for continuity with existing peer penalties;
    /// any other decodable type (EIP-7702 today) maps to `UnsupportedTxType`. A type
    /// byte outside the envelope's decodable set never reaches this check: it fails
    /// transaction decode first and surfaces as `RecoverTransaction`.
    fn validate_tx_type_allowlist(
        &self,
        transactions: &[TransactionSigned],
    ) -> BatchValidationResult<()> {
        transactions.iter().find(|tx| !batch_allowlisted_tx_type(*tx)).map_or(Ok(()), |tx| {
            if tx.is_eip4844() {
                Err(BatchValidationError::InvalidTx4844(*tx.hash()))
            } else {
                Err(BatchValidationError::UnsupportedTxType { tx_type: tx.ty(), hash: *tx.hash() })
            }
        })
    }

    /// Helper function for decoding one transaction without signer recovery.
    fn decode_and_validate(
        tx: &[u8],
        digest: BlockHash,
    ) -> BatchValidationResult<TransactionSigned> {
        decode_signed_transaction(tx)
            .map_err(|e| BatchValidationError::RecoverTransaction(digest, e.to_string()))
    }

    /// Verify every transaction signature by signer recovery, and skip hashes in the cache.
    ///
    /// This is the most expensive check, so `validate_batch` runs it last. One lock refuses the
    /// batch when it carries a hash in the rejected set, before any recovery (issue #1795). One
    /// lock then collects the distinct hashes that the verified cache does not hold. Recovery
    /// runs in parallel with neither lock held, and the batch fails at the first failed
    /// recovery: the other threads stop at their next item. Each recovery records its own
    /// outcome as it completes, a verified hash in the verified cache and a failed hash in the
    /// rejected set. A failed batch therefore keeps every recovery that completed before the
    /// stop. A resend of the same transactions under a new digest is refused by the rejected
    /// set, and a resend of only the valid transactions recovers only the hashes that the stop
    /// skipped.
    fn verify_signatures(
        &self,
        transactions: &[TransactionSigned],
        digest: BlockHash,
    ) -> BatchValidationResult<()> {
        self.refuse_rejected_signatures(transactions, digest)?;

        let missing: HashMap<TxHash, &TransactionSigned> = {
            let cache = self.verified_signatures.lock().unwrap_or_else(PoisonError::into_inner);
            transactions
                .iter()
                .map(|tx| (*tx.hash(), tx))
                .filter(|(hash, _)| !cache.contains(hash))
                .collect()
        };

        missing.par_iter().try_for_each(|(hash, tx)| {
            #[cfg(any(test, feature = "test-utils"))]
            self.signer_recoveries.fetch_add(1, Ordering::Relaxed);
            verify_transaction_signature(tx)
                .map(|()| self.record_verified_signature(*hash))
                .map_err(|e| self.record_rejected_signature(*hash, digest, e.to_string()))
        })
    }

    /// Refuse `transactions` when one of them already failed signer recovery in this epoch.
    ///
    /// The check reads the rejected set under one lock and runs no recovery, so a resend of a
    /// failed batch costs the checks that run before it (digest, decode, allowlist, gas sum) and
    /// one set lookup for each transaction, and no recovery, whatever the digest of the resend
    /// (issue #1795). The error names the first rejected hash. A hit is promoted in the set, so
    /// a hash that is resent stays resident.
    fn refuse_rejected_signatures(
        &self,
        transactions: &[TransactionSigned],
        digest: BlockHash,
    ) -> BatchValidationResult<()> {
        let mut rejected = self.rejected_signatures.lock().unwrap_or_else(PoisonError::into_inner);
        transactions.iter().map(|tx| tx.hash()).find(|hash| rejected.promote(*hash)).map_or(
            Ok(()),
            |hash| {
                Err(BatchValidationError::RecoverTransaction(
                    digest,
                    format!("transaction {hash} failed signer recovery earlier in this epoch"),
                ))
            },
        )
    }

    /// Record a verified signature as soon as its recovery completes.
    ///
    /// The lock is held for one insert, so the parallel recoveries of the other transactions
    /// proceed. The hash enters the cache even when another transaction of the same batch fails.
    fn record_verified_signature(&self, hash: TxHash) {
        self.verified_signatures.lock().unwrap_or_else(PoisonError::into_inner).put(hash, ());
    }

    /// Record a failed signer recovery and build the batch error for it.
    ///
    /// The hash enters the rejected set before the batch fails, so a resend that carries it is
    /// refused by [`Self::refuse_rejected_signatures`] before any recovery.
    fn record_rejected_signature(
        &self,
        hash: TxHash,
        digest: BlockHash,
        reason: String,
    ) -> BatchValidationError {
        self.rejected_signatures.lock().unwrap_or_else(PoisonError::into_inner).put(hash, ());
        BatchValidationError::RecoverTransaction(digest, reason)
    }
}

/// Noop validation struct that validates any block.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Default, Clone, Debug)]
pub struct NoopBatchValidator;

#[cfg(any(test, feature = "test-utils"))]
impl BatchValidation for NoopBatchValidator {
    fn validate_batch(&self, _batch: SealedBatch) -> Result<(), BatchValidationError> {
        Ok(())
    }

    fn submit_txn_if_mine(&self, _tx_bytes: &[u8], _committee_size: u64, _committee_slot: u64) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use assert_matches::assert_matches;
    use std::{path::Path, str::FromStr, sync::Arc};
    use tempfile::TempDir;
    use tn_reth::{test_utils::TransactionFactory, RethChainSpec};
    use tn_test_utils::wait_until;
    use tn_types::{
        gas_accumulator::BaseFeeContainer, max_batch_gas, test_genesis, Address, Batch, Bytes,
        Decodable2718 as _, Encodable2718 as _, EthSignature, FromHex, GenesisAccount,
        SignableTransaction as _, TaskManager, B256, MIN_PROTOCOL_BASE_FEE, U256,
    };

    /// Return the next valid sealed batch
    fn next_valid_sealed_batch(chain: Arc<RethChainSpec>) -> SealedBatch {
        // create valid transactions
        let mut tx_factory = TransactionFactory::new();
        let value = U256::from(10).checked_pow(U256::from(18)).expect("1e18 doesn't overflow U256");
        let gas_price = 7;

        // create 3 transactions
        let transaction1 = tx_factory.create_eip1559_encoded(
            chain.clone(),
            None,
            gas_price,
            Some(Address::ZERO),
            value, // 1 TEL
            Bytes::new(),
        );

        let transaction2 = tx_factory.create_eip1559_encoded(
            chain.clone(),
            None,
            gas_price,
            Some(Address::ZERO),
            value, // 1 TEL
            Bytes::new(),
        );

        let transaction3 = tx_factory.create_eip1559_encoded(
            chain,
            None,
            gas_price,
            Some(Address::ZERO),
            value, // 1 TEL
            Bytes::new(),
        );

        let valid_txs = vec![transaction1, transaction2, transaction3];
        let batch = Batch {
            transactions: valid_txs,
            epoch: 0,
            beneficiary: Address::ZERO,
            base_fee_per_gas: MIN_PROTOCOL_BASE_FEE,
            worker_id: 0,
            received_at: None,
        };

        batch.seal_slow()
    }

    /// Convenience type for creating test assets.
    struct TestTools {
        /// The expected sealed batch.
        valid_batch: SealedBatch,
        /// Validator
        validator: BatchValidator,
        /// Transaction pool for verifying submissions.
        tx_pool: WorkerTxPool,
    }

    /// Create an instance of block validator for tests.
    async fn test_tools(path: &Path, task_manager: &TaskManager) -> TestTools {
        // genesis with default TransactionFactory funded
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let reth_env =
            RethEnv::new_for_temp_chain(chain.clone(), path, task_manager, None).unwrap();
        let tx_pool = reth_env.init_txn_pool(BaseFeeContainer::default()).unwrap();
        let validator = BatchValidator::new_for_test(reth_env, Some(tx_pool.clone()));
        let valid_batch = next_valid_sealed_batch(chain);

        // block validator
        TestTools { valid_batch, validator, tx_pool }
    }

    #[tokio::test]
    async fn test_valid_batch() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let result = validator.validate_batch(valid_batch.clone());
        assert!(result.is_ok());

        // ensure non-serialized data does not affect validity
        let (mut batch, _) = valid_batch.split();
        batch.received_at = Some(tn_types::now());
        let different_block = batch.seal_slow();
        let result = validator.validate_batch(different_block);
        assert!(result.is_ok());
    }

    /// Each worker accepts its own otherwise-valid batch and rejects every other worker's batch.
    #[tokio::test]
    async fn test_multi_worker_batch_validation_isolation() -> std::io::Result<()> {
        let tmp_dir = TempDir::new()?;
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let (batch, _) = valid_batch.split();

        (0..3).for_each(|validator_worker| {
            let validator = BatchValidator { worker_id: validator_worker, ..validator.clone() };
            (0..3).for_each(|batch_worker| {
                // Reseal after changing the ID so a digest mismatch cannot mask the worker check.
                let batch = Batch { worker_id: batch_worker, ..batch.clone() }.seal_slow();
                let result = validator.validate_batch(batch);
                if validator_worker == batch_worker {
                    assert!(result.is_ok(), "worker {validator_worker}: {result:?}");
                } else {
                    assert_matches!(
                        result,
                        Err(BatchValidationError::InvalidWorkerId {
                            expected_worker_id,
                            worker_id,
                        }) if expected_worker_id == validator_worker && worker_id == batch_worker
                    );
                }
            });
        });
        Ok(())
    }

    //#[tokio::test]
    // This is not checked currently, leaving test for bit to make sure we want this.
    // This check will lead to occasional false errors and should not be critical since
    // we should be validating parentage when building actual blocks (including any
    // needed waits for execution).
    async fn _test_invalid_batch_wrong_parent_hash() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let (batch, _) = valid_batch.split();
        let Batch { transactions, beneficiary, base_fee_per_gas, received_at, .. } = batch;
        let wrong_parent_hash = B256::random();
        let invalid_batch = Batch {
            transactions,
            epoch: 0,
            beneficiary,
            base_fee_per_gas,
            worker_id: 0,
            received_at,
        };
        assert_matches!(
            validator.validate_batch(invalid_batch.seal_slow()),
            Err(BatchValidationError::CanonicalChain { block_hash }) if block_hash == wrong_parent_hash
        );
    }

    #[tokio::test]
    async fn test_invalid_batch_wrong_epoch() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let (mut batch, _) = valid_batch.split();

        batch.epoch += 1;

        assert_matches!(
            validator.validate_batch(batch.clone().seal_slow()),
            Err(BatchValidationError::InvalidEpoch{expected, found}) if expected == 0 && found == 1
        );
    }

    #[tokio::test]
    async fn test_invalid_batch_excess_gas_used() {
        // Set excessive gas limit.
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let (batch, _) = valid_batch.split();

        // sign excessive transaction
        let mut tx_factory = TransactionFactory::new();
        let value = U256::from(10).checked_pow(U256::from(18)).expect("1e18 doesn't overflow U256");
        let gas_price = 7;
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());

        // create transaction with max gas limit above the max allowed
        let invalid_transaction = tx_factory.create_eip1559_encoded(
            chain.clone(),
            Some(max_batch_gas(batch.epoch) + 1),
            gas_price,
            Some(Address::ZERO),
            value, // 1 TEL
            Bytes::new(),
        );

        let Batch { beneficiary, epoch, base_fee_per_gas, received_at, .. } = batch;
        let invalid_batch = Batch {
            transactions: vec![invalid_transaction],
            epoch,
            beneficiary,
            base_fee_per_gas,
            worker_id: 0,
            received_at,
        };

        let decoded_txs = validator
            .decode_transactions(invalid_batch.transactions(), invalid_batch.digest())
            .expect("txs decode correctly");

        assert_matches!(
            validator.validate_batch_gas(&decoded_txs, invalid_batch.epoch),
            Err(BatchValidationError::HeaderMaxGasExceedsGasLimit {
                total_possible_gas: _,
                gas_limit: _
            })
        );
    }

    #[tokio::test]
    async fn test_invalid_batch_gas_overflow() {
        // Set excessive gas limit.
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let (batch, _) = valid_batch.split();

        // sign excessive transaction
        let mut tx_factory = TransactionFactory::new();
        let value = U256::from(10).checked_pow(U256::from(18)).expect("1e18 doesn't overflow U256");
        let gas_price = 7;
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());

        // create transaction with max gas limit above the max allowed
        let u64_max_transaction = tx_factory.create_eip1559_encoded(
            chain.clone(),
            Some(u64::MAX),
            gas_price,
            Some(Address::ZERO),
            value, // 1 TEL
            Bytes::new(),
        );

        let overflow_transaction = tx_factory.create_eip1559_encoded(
            chain.clone(),
            Some(1_000),
            gas_price,
            Some(Address::ZERO),
            value, // 1 TEL
            Bytes::new(),
        );

        let Batch { beneficiary, epoch, base_fee_per_gas, received_at, .. } = batch;
        let invalid_batch = Batch {
            transactions: vec![u64_max_transaction, overflow_transaction],
            beneficiary,
            epoch,
            base_fee_per_gas,
            worker_id: 0,
            received_at,
        };

        let decoded_txs = validator
            .decode_transactions(invalid_batch.transactions(), invalid_batch.digest())
            .expect("txs decode correctly");

        assert_matches!(
            validator.validate_batch_gas(&decoded_txs, invalid_batch.epoch),
            Err(BatchValidationError::GasOverflow)
        );
    }

    #[tokio::test]
    async fn test_invalid_batch_wrong_size_in_bytes() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        // create enough transactions to exceed 1MB
        // because validator uses provided with same genesis
        // and tx_factory needs funds
        let genesis = test_genesis();

        // use new tx factory to ensure correct nonces are tracked
        let mut tx_factory = TransactionFactory::new();
        let factory_address = tx_factory.address();

        // fund factory with 99mil TEL
        let account = vec![(
            factory_address,
            GenesisAccount::default().with_balance(
                U256::from_str("0x51E410C0F93FE543000000").expect("account balance is parsed"),
            ),
        )];

        let genesis = genesis.extend_accounts(account);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());

        // The fee is a fixed 7 wei in every build: the validator never reads a transaction's fee,
        // and the counts and sizes asserted below depend on its one-byte encoding.
        // currently: 9714 txs
        let mut too_many_txs = Vec::new();
        let mut total_bytes = 0;
        while total_bytes < max_batch_size(0) {
            let tx = tx_factory
                .create_explicit_eip1559(
                    Some(chain.chain.id()),
                    None,                    // default nonce
                    None,                    // no tip
                    Some(7),                 // fixed fee, see above
                    Some(1),                 // low gas limit to prevent excess gas used error
                    Some(Address::random()), // send to random address
                    Some(U256::from(100)),   // send low amount
                    None,                    // no input
                    None,                    // no access list
                )
                .encoded_2718();

            // track totals
            total_bytes += tx.len();
            too_many_txs.push(tx);
        }

        // NOTE: these assertions aren't important but want to know if tx size changes
        assert_eq!(too_many_txs.len(), 9714);

        // update header so tx root is correct
        let (mut block, _hash) = valid_batch.split();
        block.transactions = too_many_txs;
        let invalid_batch = block.clone().seal_slow();

        assert_matches!(
            validator.validate_batch(invalid_batch),
            Err(BatchValidationError::HeaderTransactionBytesExceedsMax(wrong)) if wrong == total_bytes
        );

        // Generate 1MB vec of 1s - total bytes are: 1_000_213
        let big_input = vec![1u8; 1_000_000];

        // create giant tx
        let max_gas = max_batch_gas(0);
        let giant_tx = tx_factory.create_explicit_eip1559(
            Some(chain.chain.id()),
            Some(0),                      // make this first tx in block 1
            None,                         // no tip
            Some(7),                      // fixed fee, see above
            Some(max_gas),                // high gas limit bc this is a lot of data
            None,                         // create tx
            Some(U256::ZERO),             // no transfer
            Some(Bytes::from(big_input)), // no input
            None,                         // no access list
        );

        // NOTE: the actual size just needs to be above 1MB but want to know if tx size ever changes
        let too_big = giant_tx.encoded_2718();
        let expected_len = too_big.len();
        assert_eq!(expected_len, 1_000_090);

        let invalid_txs = vec![too_big];
        block.transactions = invalid_txs;
        // ensure size method correctly accounts for struct+txs
        assert_eq!(block.size(), 1_000_170);
        let invalid_batch = block.seal_slow();
        // ensure size method correct accounts for struct+txs+digest
        assert_eq!(invalid_batch.size(), 1_000_202);
        assert_matches!(
            validator.validate_batch(invalid_batch),
            Err(BatchValidationError::HeaderTransactionBytesExceedsMax(wrong)) if wrong == expected_len
        );
    }

    #[tokio::test]
    async fn test_invalid_batch_empty_transactions() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let (mut batch, _) = valid_batch.split();

        // test batch with no transactions
        batch.transactions = Vec::new();

        assert_matches!(
            validator.validate_batch(batch.clone().seal_slow()),
            Err(BatchValidationError::EmptyBatch)
        );
    }

    #[tokio::test]
    async fn test_invalid_batch_decode_transactions() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let (mut batch, _) = valid_batch.split();

        // test batch with bad decode
        batch.transactions = vec![b"this is a bad batch".to_vec()];

        assert_matches!(
            validator.validate_batch(batch.clone().seal_slow()),
            Err(BatchValidationError::RecoverTransaction(_, _))
        );
    }

    #[tokio::test]
    async fn test_invalid_batch_base_fee_for_gas() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        // Note validator will use MIN_PROROCOL_BASE_FEE.
        let (mut batch, _) = valid_batch.split();

        assert_matches!(validator.validate_batch(batch.clone().seal_slow()), Ok(()));

        batch.base_fee_per_gas = 0;
        assert_matches!(
            validator.validate_batch(batch.clone().seal_slow()),
            Err(BatchValidationError::InvalidBaseFee { expected_base_fee: _, base_fee: _ })
        );

        let badfee = MIN_PROTOCOL_BASE_FEE * 100;
        batch.base_fee_per_gas = badfee;
        assert_matches!(
            validator.validate_batch(batch.clone().seal_slow()),
            Err(BatchValidationError::InvalidBaseFee { expected_base_fee: _, base_fee: _ })
        );
    }

    #[tokio::test]
    async fn test_invalid_tx_eip4844() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let (mut batch, _) = valid_batch.split();

        // eip4844 transaction
        let mut tx_factory = TransactionFactory::new_random();
        // known versioned hash for zero blob `c00...000`
        let blob_versioned_hash = vec![B256::from_hex(
            "010657f37554c781402a22917dee2f75def7ab966d7b770905398eba3c444014",
        )
        .expect("known versioned hash is valid")];

        // create signed tx
        let signed_tx = tx_factory.create_eip4844(
            validator.reth_env.chainspec().chain_id(),
            None,
            7,
            blob_versioned_hash,
        );

        // test batch with eip4844 tx
        batch.transactions = vec![signed_tx.encoded_2718()];

        assert_matches!(
            validator.validate_batch(batch.clone().seal_slow()),
            Err(BatchValidationError::InvalidTx4844(_))
        );
    }

    #[tokio::test]
    async fn test_invalid_tx_eip7702() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let (mut batch, _) = valid_batch.split();

        // eip7702 set-code transaction carrying a signed authorization, so the
        // only invalid thing about the envelope is its type byte
        let mut tx_factory = TransactionFactory::new_random();
        let signed_tx =
            tx_factory.create_eip7702(validator.reth_env.chainspec().chain_id(), None, 7);

        // test batch with eip7702 tx
        batch.transactions = vec![signed_tx.encoded_2718()];

        assert_matches!(
            validator.validate_batch(batch.clone().seal_slow()),
            Err(BatchValidationError::UnsupportedTxType { tx_type: 4, hash: _ })
        );
    }

    #[tokio::test]
    async fn test_valid_batch_legacy_and_eip2930() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let (mut batch, _) = valid_batch.split();

        // positive control for the admit direction of the allowlist: the valid
        // fixture already proves EIP-1559, so cover legacy and EIP-2930
        let mut tx_factory = TransactionFactory::new_random();
        let chain_id = validator.reth_env.chainspec().chain_id();
        let legacy_tx = tx_factory
            .create_explicit_legacy_tx(
                Some(chain_id),
                None,
                None,
                None,
                Some(Address::ZERO),
                None,
                None,
            )
            .encoded_2718();
        let eip2930_tx = tx_factory.create_eip2930(chain_id, None, 7, Address::ZERO).encoded_2718();
        batch.transactions = vec![legacy_tx, eip2930_tx];

        assert_matches!(validator.validate_batch(batch.clone().seal_slow()), Ok(()));
    }

    /// A wrong header base fee fails before decode, so an undecodable transaction costs nothing.
    #[tokio::test]
    async fn test_invalid_base_fee_rejected_before_decode() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let (batch, _) = valid_batch.split();

        // replace the first transaction with bytes that do not decode
        let Batch { transactions, epoch, beneficiary, worker_id, received_at, .. } = batch;
        let undecodable_batch = Batch {
            transactions: std::iter::once(b"this is a bad transaction".to_vec())
                .chain(transactions.into_iter().skip(1))
                .collect(),
            epoch,
            beneficiary,
            base_fee_per_gas: MIN_PROTOCOL_BASE_FEE,
            worker_id,
            received_at,
        };

        // control: with the correct fee, the batch fails decode
        assert_matches!(
            validator.validate_batch(undecodable_batch.clone().seal_slow()),
            Err(BatchValidationError::RecoverTransaction(_, _))
        );

        // with a wrong fee, the header check fails first
        let badfee = MIN_PROTOCOL_BASE_FEE * 100;
        let invalid_batch = Batch { base_fee_per_gas: badfee, ..undecodable_batch };
        assert_matches!(
            validator.validate_batch(invalid_batch.seal_slow()),
            Err(BatchValidationError::InvalidBaseFee { expected_base_fee, base_fee })
                if expected_base_fee == MIN_PROTOCOL_BASE_FEE && base_fee == badfee
        );
        assert_eq!(validator.signer_recoveries(), 0);
    }

    /// An over-gas batch fails the gas sum before any signer recovery.
    #[tokio::test]
    async fn test_gas_checked_before_signer_recovery() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let (batch, _) = valid_batch.split();

        // sign excessive transaction
        let mut tx_factory = TransactionFactory::new();
        let value = U256::from(10).checked_pow(U256::from(18)).expect("1e18 doesn't overflow U256");
        let gas_price = 7;
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());

        // create transaction with max gas limit above the max allowed
        let invalid_transaction = tx_factory.create_eip1559_encoded(
            chain,
            Some(max_batch_gas(batch.epoch) + 1),
            gas_price,
            Some(Address::ZERO),
            value, // 1 TEL
            Bytes::new(),
        );

        let Batch { beneficiary, epoch, base_fee_per_gas, received_at, .. } = batch;
        let invalid_batch = Batch {
            transactions: vec![invalid_transaction],
            epoch,
            beneficiary,
            base_fee_per_gas,
            worker_id: 0,
            received_at,
        };

        assert_matches!(
            validator.validate_batch(invalid_batch.seal_slow()),
            Err(BatchValidationError::HeaderMaxGasExceedsGasLimit {
                total_possible_gas: _,
                gas_limit: _
            })
        );
        assert_eq!(validator.signer_recoveries(), 0);
    }

    /// The same signed transactions resent under a fresh digest skip signer recovery.
    #[tokio::test]
    async fn test_signature_recovery_cached_per_tx_hash() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let first_digest = valid_batch.digest();
        let (batch, _) = valid_batch.split();
        let tx_count = batch.transactions.len();

        assert_matches!(validator.validate_batch(batch.clone().seal_slow()), Ok(()));
        assert_eq!(validator.signer_recoveries(), tx_count);

        // the beneficiary is not validated, so the same transactions arrive under a new digest
        let resent = Batch { beneficiary: Address::random(), ..batch }.seal_slow();
        assert_ne!(resent.digest(), first_digest);
        assert_matches!(validator.validate_batch(resent), Ok(()));
        assert_eq!(validator.signer_recoveries(), tx_count);
    }

    /// Encode the first transaction of `batch` with a signature that decodes but fails recovery.
    ///
    /// An `s` value above half the secp256k1 order still encodes and decodes, but EIP-2 signer
    /// recovery rejects it. The hash covers the signature, so the result has a new hash. A caller
    /// encodes it with `encoded_2718` and reads its hash with `hash`.
    fn tamper_first_signature(batch: &Batch) -> TransactionSigned {
        let signed = TransactionSigned::decode_2718_exact(
            batch.transactions.first().expect("batch has transactions"),
        )
        .expect("fixture tx decodes");
        let eip1559 = signed.as_eip1559().expect("fixture tx is eip1559");
        let signature = eip1559.signature();
        let bad_signature = EthSignature::new(signature.r(), U256::MAX, signature.v());
        TransactionSigned::from(eip1559.tx().clone().into_signed(bad_signature))
    }

    /// Return `batch` with one transaction appended whose signature fails recovery, and the
    /// hash of that transaction.
    fn with_bad_signature(batch: &Batch) -> (Batch, TxHash) {
        let bad = tamper_first_signature(batch);
        let bad_hash = *bad.hash();
        let mixed = Batch {
            transactions: batch.transactions.iter().cloned().chain([bad.encoded_2718()]).collect(),
            ..batch.clone()
        };
        (mixed, bad_hash)
    }

    /// Return a batch of `count` distinct transfers from the funded test account that passes
    /// validation.
    ///
    /// The validator reads no account state, so the transactions only need distinct nonces.
    /// Each transfer declares 21,000 gas, so a batch of several hundred of them stays under the
    /// batch gas limit.
    fn valid_batch_of(chain: Arc<RethChainSpec>, count: usize) -> Batch {
        let mut tx_factory = TransactionFactory::new();
        let transactions = (0..count)
            .map(|_| {
                tx_factory.create_eip1559_encoded(
                    chain.clone(),
                    Some(21_000),
                    7,
                    Some(Address::ZERO),
                    U256::from(1),
                    Bytes::new(),
                )
            })
            .collect();
        Batch {
            transactions,
            epoch: 0,
            beneficiary: Address::ZERO,
            base_fee_per_gas: MIN_PROTOCOL_BASE_FEE,
            worker_id: 0,
            received_at: None,
        }
    }

    /// A decodable transaction with a signature that fails recovery is rejected. The failed hash
    /// is kept, so a resend of the same batch is refused before any recovery (issue #1795).
    #[tokio::test]
    async fn test_invalid_signature_still_rejected() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { valid_batch, validator, .. } =
            test_tools(tmp_dir.path(), &task_manager).await;
        let (mut batch, _) = valid_batch.split();
        batch.transactions = vec![tamper_first_signature(&batch).encoded_2718()];

        assert_matches!(
            validator.validate_batch(batch.clone().seal_slow()),
            Err(BatchValidationError::RecoverTransaction(_, _))
        );
        assert_eq!(validator.signer_recoveries(), 1);

        // a failed recovery is kept: a resend is refused without recovery and fails again
        assert_matches!(
            validator.validate_batch(batch.seal_slow()),
            Err(BatchValidationError::RecoverTransaction(_, _))
        );
        assert_eq!(validator.signer_recoveries(), 1);
    }

    /// A batch with one bad signature fails, but each recovery that completed before the stop is
    /// kept. The test pins the failing call directly: right after it, the verified cache holds
    /// one hash for each started recovery except the bad one, and the rejected set holds the bad
    /// hash, so the test cannot pass on the unfixed code. A resend of the valid transactions then
    /// recovers only the ones the stop skipped, so over both batches each transaction is
    /// recovered once, the bad one included (issue #1795).
    #[tokio::test]
    async fn test_failed_batch_keeps_completed_recoveries() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { validator, .. } = test_tools(tmp_dir.path(), &task_manager).await;
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let valid = valid_batch_of(chain, 128);
        let valid_count = valid.transactions.len();
        let (mixed, bad_hash) = with_bad_signature(&valid);

        assert_matches!(
            validator.validate_batch(mixed.seal_slow()),
            Err(BatchValidationError::RecoverTransaction(_, _))
        );

        // recovery ran: the bad one and each valid one that started before the stop
        let started = validator.signer_recoveries();
        assert!(started >= 1);
        // each started valid recovery is kept in the verified cache, and the bad one is rejected
        assert_eq!(
            validator.verified_signatures.lock().unwrap_or_else(PoisonError::into_inner).len(),
            started - 1
        );
        assert!(validator
            .rejected_signatures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&bad_hash));

        // the stop skipped some valid transactions; the resend recovers exactly those, so the
        // total over both batches is one recovery for each distinct transaction
        assert_matches!(validator.validate_batch(valid.seal_slow()), Ok(()));
        assert_eq!(validator.signer_recoveries(), valid_count + 1);
    }

    /// A resend of a failed batch under a new digest is refused before any recovery. The batch
    /// beneficiary is not validated, so a new beneficiary gives a new digest over the same
    /// transactions. The failed hash is in the rejected set, so the resend costs no recovery, not
    /// even for the valid transactions that the stop skipped. Without the fix the resend recovers
    /// again and the count rises (issue #1795).
    #[tokio::test]
    async fn test_failed_signature_refuses_resend_under_new_digest() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { validator, .. } = test_tools(tmp_dir.path(), &task_manager).await;
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let (mixed, bad_hash) = with_bad_signature(&valid_batch_of(chain, 128));
        let first_digest = mixed.clone().seal_slow().digest();

        assert_matches!(
            validator.validate_batch(mixed.clone().seal_slow()),
            Err(BatchValidationError::RecoverTransaction(_, _))
        );
        // recovery ran, and the bad hash is in the rejected set, so the refusal of the resend
        // below comes from the pre-scan
        let after_failure = validator.signer_recoveries();
        assert!(after_failure >= 1);
        assert!(validator
            .rejected_signatures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&bad_hash));

        let resent = Batch { beneficiary: Address::random(), ..mixed }.seal_slow();
        assert_ne!(resent.digest(), first_digest);
        assert_matches!(
            validator.validate_batch(resent),
            Err(BatchValidationError::RecoverTransaction(_, _))
        );
        assert_eq!(validator.signer_recoveries(), after_failure);
    }

    /// Compute the committee slot a sender address would be routed to.
    fn compute_sender_slot(address: &Address, committee_size: u64) -> u64 {
        let mut bytes = [0_u8; 8];
        bytes.copy_from_slice(&address.as_slice()[0..8]);
        u64::from_le_bytes(bytes) % committee_size
    }

    #[tokio::test]
    async fn test_submit_txn_if_mine_routes_to_correct_slot() -> eyre::Result<()> {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { validator, tx_pool, .. } = test_tools(tmp_dir.path(), &task_manager).await;

        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let mut tx_factory = TransactionFactory::new();
        let encoded = tx_factory.create_eip1559_encoded(
            chain,
            None,
            u128::from(MIN_PROTOCOL_BASE_FEE),
            Some(Address::ZERO),
            U256::from(100),
            Bytes::new(),
        );

        let committee_size = 4u64;
        let expected_slot = compute_sender_slot(&tx_factory.address(), committee_size);

        validator.submit_txn_if_mine(&encoded, committee_size, expected_slot);

        // Poll for the spawned task to complete
        wait_until(std::time::Duration::from_secs(5), "txs inserted into pool", || async {
            Ok(tx_pool.pool_size().pending >= 1)
        })
        .await?;
        assert_eq!(tx_pool.pool_size().pending, 1);

        Ok(())
    }

    #[tokio::test]
    async fn test_submit_txn_if_mine_skips_wrong_slot() {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { validator, tx_pool, .. } = test_tools(tmp_dir.path(), &task_manager).await;

        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let mut tx_factory = TransactionFactory::new();
        let encoded = tx_factory.create_eip1559_encoded(
            chain,
            None,
            u128::from(MIN_PROTOCOL_BASE_FEE),
            Some(Address::ZERO),
            U256::from(100),
            Bytes::new(),
        );

        let committee_size = 4u64;
        let expected_slot = compute_sender_slot(&tx_factory.address(), committee_size);
        let wrong_slot = (expected_slot + 1) % committee_size;

        validator.submit_txn_if_mine(&encoded, committee_size, wrong_slot);

        // Give time for any task to run (there shouldn't be one)
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert_eq!(tx_pool.pool_size().pending, 0);
    }

    #[tokio::test]
    async fn test_submit_txn_if_mine_same_sender_same_slot() -> eyre::Result<()> {
        let tmp_dir = TempDir::new().unwrap();
        let task_manager = TaskManager::default();
        let TestTools { validator, tx_pool, .. } = test_tools(tmp_dir.path(), &task_manager).await;

        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let mut tx_factory = TransactionFactory::new();
        let committee_size = 4u64;
        let expected_slot = compute_sender_slot(&tx_factory.address(), committee_size);

        // Create 3 transactions from the same sender (auto-incrementing nonce)
        for _ in 0..3 {
            let encoded = tx_factory.create_eip1559_encoded(
                chain.clone(),
                None,
                u128::from(MIN_PROTOCOL_BASE_FEE),
                Some(Address::ZERO),
                U256::from(100),
                Bytes::new(),
            );
            validator.submit_txn_if_mine(&encoded, committee_size, expected_slot);
        }

        // Poll for all 3 spawned tasks to complete
        wait_until(std::time::Duration::from_secs(5), "txs inserted into pool", || async {
            Ok(tx_pool.pool_size().pending >= 3)
        })
        .await?;
        assert_eq!(tx_pool.pool_size().pending, 3);

        Ok(())
    }

    #[test]
    fn test_submit_txn_if_mine_routing_determinism() {
        let committee_size = 4u64;

        // Same seed -> same address -> same slot
        let factory1 = TransactionFactory::new();
        let factory2 = TransactionFactory::new();
        let slot1 = compute_sender_slot(&factory1.address(), committee_size);
        let slot2 = compute_sender_slot(&factory2.address(), committee_size);
        assert_eq!(slot1, slot2);

        // Different random addresses produce valid slots
        let factory3 = TransactionFactory::new_random();
        let slot3 = compute_sender_slot(&factory3.address(), committee_size);
        assert!(slot3 < committee_size);
    }
}
