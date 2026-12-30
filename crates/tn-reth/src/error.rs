//! Error type to wrap various Reth errors.

use alloy::primitives::{Address, Bytes, B256, U256};
use reth_errors::BlockExecutionError;
use reth_primitives_traits::Account;
use reth_provider::ProviderError;
use reth_rpc_builder::error::RpcError;
use reth_rpc_eth_types::EthApiError;
use tn_types::WorkerId;

/// Result alias for [`TnRethError`].
pub type TnRethResult<T> = Result<T, TnRethError>;

/// Core error variants when executing the output from consensus and extending the canonical block.
#[derive(Debug, thiserror::Error)]
pub enum TnRethError {
    /// Error retrieving data from Provider.
    #[error(transparent)]
    Provider(#[from] ProviderError),
    /// Error recovering transaction from bytes.
    #[error(transparent)]
    RecoverTransactionBytes(#[from] EthApiError),
    /// The executed block failed.
    #[error("Block execution failed: {0}")]
    BlockExecution(#[from] BlockExecutionError),
    /// An RPC failed.
    #[error("RPC failed: {0}")]
    Rpc(#[from] RpcError),
    /// Error decoding alloy abi.
    #[error("Error encoding/decoding abi for sol type: {0}")]
    SolAbi(#[from] alloy::sol_types::Error),
    /// Error with EVM calls.
    #[error("{0}")]
    EVMCustom(String),
    /// Error forwarding executed block to tree.
    #[error("Failed to forward executed block to tree.")]
    TreeChannelClosed,
    /// Error forwarding engine update to consensus.
    #[error("Failed to forward engine update to consensus.")]
    EngineUpdateChannelClosed,
    /// Receipts are missing for a block that exists (DB inconsistency).
    ///
    /// Surfaced during ExEx replay: returning an empty receipt set would make a
    /// non-empty block look empty to a stateful indexer (silent corruption), so
    /// it is treated as an error instead.
    #[error("receipts not found for existing block {0} during replay")]
    ReplayReceiptsMissing(u64),
    /// A block built again without the execution cache, after a checked cache hit was stale,
    /// saw a stale hit too. Impossible by construction (the rebuild reads no cache): a bug in
    /// `RethEnv::build_recovered_block`, the build behind every block-building entry point.
    /// Carries the block's parent hash.
    #[error("execution cache: the uncached rebuild of a block on parent {0} saw a stale hit")]
    ExecutionCacheStaleOnRebuild(alloy::primitives::B256),
    /// Failed to recover a transaction's signer from its signature.
    #[error(transparent)]
    SignerRecovery(#[from] alloy::consensus::crypto::RecoveryError),
    /// The persisted finalized marker points past the persisted canonical tip.
    ///
    /// The marker only ever trails or equals the tip (it commits atomically with the
    /// blocks; pre-fix versions committed the blocks first), so a marker ahead of the
    /// tip means the execution database lost blocks this node already attested as
    /// final. Surfaced by the startup heal (`RethEnv::heal_finalized_to_persisted_tip`)
    /// to refuse startup instead of silently re-executing past attested state.
    #[error(
        "finalized marker {finalized} is ahead of the persisted canonical tip {tip}: \
         execution db is behind a marker this node already attested; refusing to start"
    )]
    FinalizedMarkerAheadOfTip {
        /// The persisted finalized-block marker.
        finalized: u64,
        /// The persisted canonical tip.
        tip: u64,
    },
    /// Failure exporting or restoring an EVM state snapshot.
    #[error("snapshot: {0}")]
    Snapshot(String),
    /// The shuffled committee is smaller than the on-chain target size.
    ///
    /// `shuffle_new_committee` trims the shuffled pool to `next_committee_size` with
    /// [`Vec::truncate`], which is a silent no-op when the eligible pool is already smaller than
    /// the target. The registry invariant `nextCommitteeSize <= eligibleValidatorCount` makes this
    /// unreachable in practice, and the on-chain `concludeEpoch` guard rejects a wrong-length
    /// committee, but assembling an undersized committee client-side is still a protocol fault:
    /// fail here with the exact counts instead of forwarding calldata that can only revert
    /// on-chain.
    #[error("shuffled committee is undersized: expected {expected} validators, assembled {got}")]
    UndersizedCommittee {
        /// The target committee size read from the consensus registry (`next_committee_size`).
        expected: usize,
        /// The number of validators actually assembled after the shuffle and truncate.
        got: usize,
    },
    /// Deriving a worker's RPC listener port left the valid port range.
    ///
    /// Worker `worker_id`'s band offset applied to the operator's configured port went
    /// below 1 or above `u16::MAX`. Failing startup loudly here replaces the pre-#1287
    /// behavior, where every worker bound the one shared endpoint config: the second
    /// worker unlinked worker 0's IPC socket silently and a fixed http/ws port failed
    /// later with `AddrInUse`.
    #[error(
        "worker {worker_id} {transport} rpc port derivation left the valid port range: \
         base port {base}, worker offset {offset}"
    )]
    WorkerRpcPort {
        /// The worker whose endpoint was being derived.
        worker_id: WorkerId,
        /// The transport whose port left the range (`"http"` or `"ws"`).
        transport: &'static str,
        /// The operator-configured port the offset applies to.
        base: u16,
        /// The band offset for this worker (stride times worker id).
        offset: u32,
    },
    /// Another process is serving the IPC socket this worker would bind.
    ///
    /// reth unlinks whatever is at the path before it listens, so a second node started on the
    /// same host without `--instance` or `--ipcpath` would silently take the socket over while
    /// the first kept serving an unlinked inode. A stale socket file (no listener) is not an
    /// error: reth replaces it, which keeps restart-after-crash working.
    #[error(
        "another process is serving the IPC socket {path}; stop it, or start this node with \
         --instance or --ipcpath"
    )]
    IpcSocketInUse {
        /// The socket path this worker would have bound.
        path: String,
    },
    /// Multi-worker RPC derivation needs the ws base port at or above the http base.
    ///
    /// http bands stride down and ws bands stride up from the operator's bases, so
    /// `ws_port >= http_port` (reth's own default layout; equality is the shared
    /// http+ws server) is what keeps every derived endpoint distinct across workers.
    /// Worker 0 binds the operator's ports as configured, so single-worker nodes
    /// never see this error; the first derived worker refuses startup loudly instead
    /// of colliding with another worker's endpoint at bind time.
    #[error(
        "worker {worker_id} rpc port derivation needs ws_port ({ws}) at or above http_port \
         ({http}): http bands stride down and ws bands stride up, so inverted bases collide \
         across workers"
    )]
    WorkerRpcPortOrder {
        /// The first derived worker that hit the inverted bases.
        worker_id: WorkerId,
        /// The operator-configured http base port.
        http: u16,
        /// The operator-configured ws base port.
        ws: u16,
    },
    /// A consensus output's build scope was handed a payload on a parent other than the block it
    /// was last advanced to.
    ///
    /// The scope's trie overlay describes the post-state of exactly that block; building on any
    /// other parent over it would compute wrong roots and fork the node, so the build fails
    /// closed instead.
    #[error("output build scope is at block {expected}, but the payload's parent is {got}")]
    ScopeParentMismatch {
        /// The block the scope was last advanced to.
        expected: B256,
        /// The payload's parent block.
        got: B256,
    },
    /// `RethEnv::set_persisted_batch_sink` was called on an environment that already has a sink:
    /// the first one stays.
    #[error("a persisted-batch sink is already installed")]
    PersistedBatchSinkAlreadySet,
    /// `RethEnv::replay_epoch_close` was called while another replay was running on this env.
    /// One runs at a time; call again once the other has returned.
    #[error("epoch close replay: another replay is running; block {0} was not replayed")]
    EpochCloseReplayBusy(B256),
    /// `RethEnv::replay_epoch_close` was given a block hash this node does not have.
    #[error("epoch close replay: block {0} not found")]
    EpochCloseBlockNotFound(B256),
    /// `RethEnv::replay_epoch_close` found the block but not its parent header, so there is no
    /// state to re-execute it over.
    #[error("epoch close replay: parent {parent} of block {block} not found")]
    EpochCloseParentNotFound {
        /// The block being replayed.
        block: B256,
        /// The parent hash its header names.
        parent: B256,
    },
    /// `RethEnv::replay_epoch_close` was given a block that does not close an epoch.
    ///
    /// An epoch-closing block stores the 32-byte committee-shuffle seed in `extra_data`; every
    /// other block leaves it empty.
    #[error(
        "epoch close replay: block {block} is not epoch-closing: extra_data is {extra_data_len} \
         bytes, expected 32"
    )]
    NotEpochClosingBlock {
        /// The block that was given.
        block: B256,
        /// The length of its `extra_data`.
        extra_data_len: usize,
    },
    /// The withdrawals of an epoch-closing block cannot be the leader counts the block was built
    /// from: missing, not matching the header's `withdrawals_root`, not in strictly ascending
    /// address order, or an `amount` above `u32::MAX`.
    #[error("epoch close replay: invalid withdrawals in block {block}: {reason}")]
    InvalidEpochCloseWithdrawals {
        /// The block being replayed.
        block: B256,
        /// Which check failed.
        reason: String,
    },
    /// Re-executing an epoch-closing block produced a gas total, receipts root or logs bloom
    /// other than the one its header commits to.
    #[error("epoch close replay: block {block} does not replay to its header: {reason}")]
    EpochCloseHeaderMismatch {
        /// The block being replayed.
        block: B256,
        /// Which value differed, with the header's and the replay's.
        reason: String,
    },
    /// Re-executing an epoch-closing block over its parent's state left an account or a storage
    /// slot other than this node stored for the block.
    #[error(
        "epoch close replay: block {block} replays to a different state than this node stored: \
         {diff}"
    )]
    EpochCloseStateMismatch {
        /// The block being replayed.
        block: B256,
        /// The first value that differs, in address order with accounts before slots.
        diff: Box<EpochCloseStateDiff>,
    },
}

/// A value after an epoch-closing block that its replay left other than this node stored, as
/// [`TnRethError::EpochCloseStateMismatch`] reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum EpochCloseStateDiff {
    /// An account. `None` is no account; two accounts are the same when their nonce, balance and
    /// code hash are, with no code and the empty code hash taken as one.
    Account {
        /// The account's address.
        address: Address,
        /// The account the replay left.
        replay: Option<Account>,
        /// The account this node stored.
        stored: Option<Account>,
    },
    /// A storage slot. Zero is an empty slot.
    Storage {
        /// The address whose storage holds the slot.
        address: Address,
        /// The slot.
        slot: B256,
        /// The value the replay left.
        replay: U256,
        /// The value this node stored.
        stored: U256,
    },
}

impl std::fmt::Display for EpochCloseStateDiff {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        /// An account as `(nonce, balance, code hash)`, or `none`.
        fn account(account: &Option<Account>) -> String {
            account.map_or_else(
                || "none".to_string(),
                |account| {
                    format!(
                        "(nonce {}, balance {}, code hash {})",
                        account.nonce,
                        account.balance,
                        account.get_bytecode_hash()
                    )
                },
            )
        }

        match self {
            Self::Account { address, replay, stored } => write!(
                f,
                "account {address}: replay {}, stored {}",
                account(replay),
                account(stored)
            ),
            Self::Storage { address, slot, replay, stored } => {
                write!(f, "slot {slot} of {address}: replay {replay:#x}, stored {stored:#x}")
            }
        }
    }
}

impl From<TnRethError> for EthApiError {
    fn from(value: TnRethError) -> Self {
        if let TnRethError::RecoverTransactionBytes(e) = value {
            e
        } else {
            EthApiError::EvmCustom(value.to_string())
        }
    }
}

/// Whether `err` comes from an execution database that has failed for good in this process:
/// tn-lmdb's failure latch (`MDBX_PANIC`: a failed write, sync or commit, or damage a read or
/// write found, stops every later write and commit until the node restarts and reopens the
/// database) or damage itself (`MDBX_CORRUPTED`, which latches it). No retry of the call in this
/// process can succeed. The codes mean the same on the MDBX build (a fatal environment error, a
/// corrupted database).
pub fn database_failed(err: &ProviderError) -> bool {
    use reth_db::{mdbx::Error as MdbxError, DatabaseError};
    let ProviderError::Database(db) = err else { return false };
    let code = match db {
        DatabaseError::Open(info)
        | DatabaseError::CreateTable(info)
        | DatabaseError::Read(info)
        | DatabaseError::Delete(info)
        | DatabaseError::Commit(info)
        | DatabaseError::InitTx(info)
        | DatabaseError::InitCursor(info)
        | DatabaseError::Stats(info) => info.code,
        DatabaseError::Write(write) => write.info.code,
        _ => return false,
    };
    [MdbxError::Panic, MdbxError::Corrupted].iter().any(|e| e.to_err_code() == code)
}

/// Test-only: the error a persist meets once tn-lmdb's failure latch has tripped (`MDBX_PANIC` at
/// the begin of its write transaction), which [`database_failed`] reports.
#[cfg(any(feature = "test-utils", test))]
pub fn latched_database_error() -> ProviderError {
    let info = reth_db::mdbx::Error::Panic.into();
    ProviderError::Database(reth_db::DatabaseError::InitTx(info))
}

impl<T> From<std::sync::mpsc::SendError<T>> for TnRethError {
    fn from(_: std::sync::mpsc::SendError<T>) -> Self {
        Self::TreeChannelClosed
    }
}

/// Failure executing a read-only on-chain EVM call.
///
/// Distinguishes a user-triggerable on-chain revert (revert bytes surfaced to RPC
/// clients eth_call-style) from internal node failures (never leaked to clients).
#[derive(Debug, thiserror::Error)]
pub enum EvmReadError {
    /// The EVM call reverted on-chain.
    #[error("execution reverted{}", .reason.as_ref().map(|r| format!(": {r}")).unwrap_or_default())]
    Revert {
        /// Raw ABI-encoded revert bytes.
        output: Bytes,
        /// Decoded human-readable reason, if available.
        reason: Option<String>,
    },
    /// Non-revert failure: state provider/DB, EVM construction, Halt, ABI decode.
    #[error("{0}")]
    Internal(String),
}

/// Result of a read-only on-chain EVM call.
///
/// The error is always an [`EvmReadError`], so consumers (e.g. the RPC layer) can match
/// revert-vs-internal directly instead of recovering it via a runtime downcast. Every non-revert
/// failure — state provider/EVM setup, `Halt`, ABI decode — is an [`EvmReadError::Internal`].
pub type EvmReadResult<T> = Result<T, EvmReadError>;

/// Failure reading system-contract state at a pinned block, classified by whether the failure is
/// deterministic across the committee.
///
/// [`Provider`](Self::Provider) is a node-local storage/provider fault: the pinned header not
/// resolving in this node's database, state-provider construction failing, or a database error
/// surfaced while the EVM lazily reads accounts/storage during the call. Another committee member
/// issuing the same read at the same block may succeed, so consensus-critical callers must NOT
/// assume peers share the failure — proceeding on stale values there can diverge from the
/// committee (retry or halt instead).
///
/// [`ChainGlobal`](Self::ChainGlobal) is a deterministic product of the pinned chain state and the
/// node's own code: contract absent at the block, on-chain revert or halt, ABI decode failure,
/// arity mismatch, or EVM environment construction. Every node reading the same block observes the
/// identical failure, so a keep-current fail-open policy stays committee-consistent.
#[derive(Debug, thiserror::Error)]
pub enum StateReadError {
    /// Node-local storage/provider fault; NOT committee-deterministic.
    #[error("provider fault reading pinned chain state: {0}")]
    Provider(String),
    /// Deterministic product of the pinned chain state; identical on every node.
    #[error("{0}")]
    ChainGlobal(String),
}

/// Result of a committee-determinism-classified state read (see [`StateReadError`]).
pub type StateReadResult<T> = Result<T, StateReadError>;

/// Refusal of a pinned state read below a restored datadir's state floor.
///
/// Raised by `RethEnv::read_only_state_db` (the shared state constructor for every pinned,
/// non-committing read) when the pinned block number is below the restored-state floor (the
/// snapshot's final block `B`, the only block whose state the restore imports). Below `B` the
/// datadir holds headers but no state, and reth's checkpoint-less history walk would answer the
/// read with every account "never written" instead of an error. Carried through
/// [`reth_errors::ProviderError::other`], so every caller observes it as a node-local provider
/// fault.
#[derive(Debug, thiserror::Error)]
#[error(
    "pinned read at block {pinned} is below this datadir's restored-state floor (block {floor}, \
     the snapshot's final block): the snapshot shipped no state below it"
)]
pub struct RestoredStateFloorError {
    /// The refused pin's block number.
    pinned: u64,
    /// The datadir's restored-state floor: the snapshot's final block `B`.
    floor: u64,
}

impl RestoredStateFloorError {
    /// Bundle the refused pin's block number with the floor it fell below.
    pub(crate) fn new(pinned: u64, floor: u64) -> Self {
        Self { pinned, floor }
    }
}

#[cfg(test)]
mod database_failed_tests {
    use super::*;
    use reth_db::{mdbx::Error as MdbxError, DatabaseError};

    /// A latched tn-lmdb environment (`MDBX_PANIC`) or damage (`MDBX_CORRUPTED`), whichever
    /// database call met it, has failed for good; any other database error, or a provider error
    /// that is not a database error, has not.
    #[test]
    fn a_latched_or_damaged_database_has_failed_for_good() {
        assert!(database_failed(&latched_database_error()));
        let errors = |code: MdbxError| {
            let info = || code.into();
            [
                DatabaseError::Open(info()),
                DatabaseError::CreateTable(info()),
                DatabaseError::Read(info()),
                DatabaseError::Delete(info()),
                DatabaseError::Commit(info()),
                DatabaseError::InitTx(info()),
                DatabaseError::InitCursor(info()),
                DatabaseError::Stats(info()),
            ]
        };
        for code in [MdbxError::Panic, MdbxError::Corrupted] {
            for err in errors(code) {
                assert!(database_failed(&ProviderError::Database(err.clone())), "{err:?}");
            }
        }
        for code in [MdbxError::Busy, MdbxError::MapFull, MdbxError::KeyExist] {
            for err in errors(code) {
                assert!(!database_failed(&ProviderError::Database(err.clone())), "{err:?}");
            }
        }
        assert!(!database_failed(&ProviderError::Database(DatabaseError::Decode)));
        assert!(!database_failed(&ProviderError::HeaderNotFound(0u64.into())));
    }
}
