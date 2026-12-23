//! Prometheus metrics for the reth execution environment.
//!
//! The counter series are exported under the `tn_reth` scope, in five unrelated groups.
//!
//! Block building. Two series count transactions that block building
//! (`build_block_from_batch_payload`, or `recover_output_signers` followed by
//! `build_block_from_recovered_payload`) declines to include in a block:
//! `tn_reth.unrecoverable_txs_dropped_total` (alertable - a certified batch carried a transaction
//! whose signer could not be recovered) and `tn_reth.invalid_txs_skipped_total` (expected -
//! duplicates/invalid transactions across independently-batching workers, labeled by `reason`, see
//! [`InvalidTxSkipReason`]). See [`RethEnvMetrics`] and the skip-reason docs for per-series
//! semantics. A third series, `tn_reth.exec_cache_stale_hits_total` (alertable), counts checked
//! hits of the cross-block execution cache that differed from the parent state, and a fourth,
//! `tn_reth.parallel_state_root_mismatches_total` (alertable), sampled block roots whose parallel
//! storage roots differed from the serial computation. A fifth,
//! `tn_reth.account_walk_fallbacks_total` (labeled by `reason`, see [`AccountWalkFallback`]),
//! counts blocks whose split account walk ran on one thread instead, and a sixth,
//! `tn_reth.storage_walk_fallbacks_total` (labeled by `reason`, see [`StorageWalkFallback`]), hot
//! storage tries whose split storage root was not used. Beside them,
//! `tn_reth.account_walk_splits_total` counts the blocks whose root the split account walk composed
//! and `tn_reth.storage_walk_splits_total` the hot storage tries whose storage root was composed
//! from the split's pieces, so the share of the splits that ran can be read (see
//! [`record_account_walk_split`] and [`record_storage_walk_splits`]). A seventh,
//! `tn_reth.parallel_state_root_task_failures_total` (labeled by `reason`, see
//! [`ParallelRootTaskFailure`]), counts the parallel state-root tasks that failed and left their
//! part to the serial computation.
//!
//! Persistence. `tn_reth.tx_body_inline_rows_total` counts transactions a datadir that stores
//! transactions by batch position stored inline instead (expected zero; see
//! [`record_tx_body_inline_rows`]).
//!
//! Transaction reads of such a datadir (`env::tx_bodies`): `tn_reth.tx_body_resolves_total`
//! (labeled by `source`: `recent`, `cold`, `live_pack`, `closed_pack`, `memory`, `scoped`) counts
//! the blocks whose position rows were resolved, `tn_reth.tx_body_resolve_failures_total` (labeled
//! by `reason`, alertable) those that failed, `tn_reth.tx_body_pack_opens_total` the closed-epoch
//! packs the resolver opened, the gauge `tn_reth.tx_body_cache_bytes` (labeled by `part`: `recent`,
//! `cold`) the decoded-batch cache's size, and the histogram `tn_reth.tx_body_resolve_seconds` the
//! resolves that read a pack. See [`register_tx_body_series`].
//!
//! Six histograms in the same group time the stages of each block built, one sample per block
//! each: `tn_reth.block_signer_recovery_seconds` (per batch, ahead of the build: in the bytes
//! build before the builder is set up, in `recover_output_signers` concurrently across the
//! output's batches), then `tn_reth.block_execute_seconds`, `tn_reth.block_finish_seconds` (with
//! `tn_reth.block_hashed_state_seconds` and `tn_reth.block_state_root_seconds` inside it), and
//! `tn_reth.block_overlay_extend_seconds`. Execute, finish and overlay extend run back to back.
//! See [`RethEnvMetrics`] for the span each one covers.
//!
//! Observer transaction forwarding. A base series counts every transaction handed to the
//! forwarder ([`crate::WorkerRpcForwarder`]): `tn_reth.forwarded_txns_queued_total`. Read
//! against it, `tn_reth.forwarded_txns_dropped_total` (labeled by `reason`, see
//! [`ForwardDropReason`]) counts the transactions the pipeline gave up on, and two series count
//! work the forwarder sheds to stay within its own bounds:
//! `tn_reth.forwarded_batches_shed_total` and `tn_reth.forwarded_txns_abandoned_total`. Two more
//! count the delivery feedback added for issue #1145:
//! `tn_reth.forward_endpoints_demoted_total` and `tn_reth.forwarded_txns_requeued_total`, and
//! `tn_reth.forwarded_txns_requeue_refused_total` (labeled by `reason`, see [`RequeueRefusal`])
//! counts the returns the worker's own pool refused. `tn_reth.forward_endpoint_pauses_total`
//! counts the pauses for endpoints that answered but were over a limit. One
//! further series, `tn_reth.forwarded_rejections_overridden_total`, is an integrity signal
//! rather than a loss: it counts validator verdicts that contradicted each other on one
//! forwarded transaction (issue #1167). See [`ForwarderMetrics`] for per-series semantics.
//!
//! Worker pool maintenance. `tn_reth.canon_state_lagged_total`
//! (alertable) counts broadcast lag events observed by the pool maintenance task;
//! `tn_reth.canon_state_notifications_missed_total` carries the magnitude behind each event;
//! and `tn_reth.canon_state_resync_read_failures_total` counts canonical account reads the
//! post-lag resync absorbed and retried. See [`RethEnvMetrics`] for per-series semantics.
//! `tn_reth.txpool_expired_txs_total` counts parked transactions removed by the age sweep.
//! When a worker retires, `tn_reth.retired_pool_txns_moved_total` counts the transactions its
//! pool hands to an active worker, and `tn_reth.retired_pool_txns_dropped_total` (labeled by
//! `reason`, see [`HandoffDropReason`]) counts the ones the active worker refused.
//!
//! RPC submission forwarding (`--forward-txs`). `tn_reth.rpc_tx_forwarded_total` counts every
//! raw submission by how it ended (labeled by `outcome`, see [`RpcTxForwardOutcome`]), and
//! `tn_reth.rpc_tx_forward_target_failures_total` counts failed attempts against one target
//! (labeled by the target's index and the failure `kind`, see [`RpcTxForwardFailure`]). See
//! [`RpcTxForwardMetrics`].
//!
//! [`report_db_metrics`] additionally samples reth database metrics as a pre-scrape hook.
//!
//! Three gauges under the same scope report what the epoch-boundary system calls spend against
//! the budget they run under: [`EPOCH_CLOSE_SYSTEM_CALL_GAS_USED`] (labelled by `call`),
//! [`EPOCH_CLOSE_GAS_USED`], and [`EPOCH_CLOSE_SYSTEM_CALL_GAS_LIMIT`]. Nothing else can see that
//! gas — a system call is submitted with `gas_price: 0`, so it neither pays for gas nor enters
//! the block's `gas_used`. See [`record_epoch_close_gas`] and `crates/tn-reth/README.md` for the
//! dashboard and alert queries they are meant to be read with, and for what they do not cover.
//!
//! # Two mechanisms in one module
//!
//! The counters and the block-timing histograms use the `reth_metrics::Metrics` derive; the
//! epoch-close gauges use the `metrics::gauge!` / `metrics::describe_gauge!` macros. The split
//! is not stylistic:
//!
//! 1. The per-call gauge carries a `call` label, which a derive field cannot express — the derive
//!    generates one unlabelled series per field.
//! 2. The macros re-resolve the recorder on every call, whereas the derive's `Default::default()`
//!    caches the whole struct in a `static OnceLock` (`metrics-derive` `expand.rs`), fixing which
//!    recorder every later handle records against. That is invisible in production, where one
//!    recorder is installed before any metric exists, but it makes a test that installs a local
//!    recorder pass or fail on test ordering. The counter tests below work around it with
//!    `new_with_labels`; the gauges get the property for free, which is what lets a real epoch
//!    close be asserted on (`env/epoch.rs`).
//!
//! The block-timing histograms stay on the derive despite that: they record on every block, and
//! a cached handle records without the registry lookup a macro makes on each call. The test that
//! drives them through real block building (`env/execution.rs`) therefore binds the static
//! itself, under its own recorder, which holds because nextest runs each test in its own
//! process.
//!
//! Everything here binds to the process-global `metrics` recorder, so
//! `tn_metrics::install_recorder` must run first — the node installs it before opening the
//! database (`RethEnv::new_database`), and the registration entry points ([`init`], called
//! from `RethEnv::new`, [`ForwarderMetrics::init`], called from `WorkerRpcForwarder::new`, and
//! [`RpcTxForwardMetrics::init`], called when `RethEnv::new` builds the submission forwarder)
//! then force registration so every counter exists at zero from process start.

use alloy_evm::InvalidTxError;
use reth_metrics::{
    metrics::{Counter, Histogram},
    Metrics,
};
use reth_revm::context::result::InvalidTransaction;
use reth_transaction_pool::error::PoolErrorKind;
use std::sync::LazyLock;
use tracing::warn;

use crate::{evm::SYSTEM_CALL_GAS_LIMIT, RethDb};

/// Process-wide metrics for [`crate::RethEnv`].
///
/// A `LazyLock` static is justified here for the same reason as the engine's
/// `ENGINE_METRICS`: there is exactly one execution environment per process, and threading a
/// handle through `RethEnvInner` would touch every construction site and caller signature for
/// these counters.
///
/// First use must happen after the global recorder is installed. `tn_metrics::install_recorder`
/// runs before `RethEnv::new_database` (that ordering is a documented invariant of the
/// recorder), so a first use inside a `RethEnv` method binds to the real recorder rather than
/// the noop one.
pub(crate) static RETH_METRICS: LazyLock<RethEnvMetrics> = LazyLock::new(RethEnvMetrics::default);

/// Register every [`RethEnvMetrics`] counter, every labeled skip series and every retired-pool
/// handoff series with the global recorder without recording an event.
///
/// For the derive-based counters, registration happens when the `LazyLock` is first forced.
/// Register before the expiry task or any drop or lag-recovery path first uses the counters.
/// Otherwise a scrape before that first use would have no series: an absent series is
/// indistinguishable from a broken exporter or a mistyped metric name, so the "alert on any
/// nonzero value" rule can never be verified in its negative case; and `rate()` over a series
/// whose very first sample is already nonzero renders no step, so a one-shot drop burst on an
/// otherwise quiet node stays invisible on the dashboard. The labeled skip series need the
/// same treatment per label value, which [`register_invalid_tx_skip_series`] provides.
///
/// Called from [`crate::RethEnv::new`], which runs after `tn_metrics::install_recorder`, so
/// every counter baselines at zero from process start . . . the same way the worker and
/// executor counters they sit beside on the dashboard already do. A lag event is exactly the
/// moment an operator needs the series to already exist with a zero baseline, or `rate()`
/// renders no step for the first event.
pub(crate) fn init() {
    LazyLock::force(&RETH_METRICS);
    metrics::counter!(TX_BODY_INLINE_ROWS).increment(0);
    register_invalid_tx_skip_series();
    register_account_walk_fallback_series();
    register_storage_walk_fallback_series();
    register_walk_split_series();
    register_parallel_root_task_failure_series();
    register_retired_pool_handoff_series();
    register_tx_body_series();
}

/// Metrics for the execution environment: block building from certified batch payloads, plus
/// the worker pool's canonical-state subscription health and parked-transaction expiry.
///
/// The `block_*_seconds` histograms time the stages of each block built
/// (`build_block_from_batch_payload`, or `build_block_from_recovered_payload` after
/// `recover_output_signers`). Each records one sample per block, when its span completes without
/// error, so a failed build leaves no sample for the stage that failed or any stage after it.
///
/// The unrecoverable-drop counter and the labeled skip series under [`INVALID_TXS_SKIPPED`]
/// cover transactions that `build_block_from_batch_payload` silently declines to include in
/// the block it returns. The two drop sites have opposite expectedness, so they are counted
/// separately rather than summed - see the per-series docs. The skip series lives outside
/// this struct because it carries a `reason` label, which the derive cannot express (see the
/// module docs).
#[derive(Metrics)]
#[metrics(scope = "tn_reth")]
pub(crate) struct RethEnvMetrics {
    /// Parked (queued/basefee) transactions removed by the age-based expiry sweep.
    ///
    /// Counts actual removals, not stale candidates: canonical maintenance may remove a
    /// transaction between the scan and removal. Reth's removed-transactions counter does
    /// not include this path. A flat value alone does not imply a stalled sweep, since an
    /// empty pool, unexpired transactions, or exempt local origins also cause no removals.
    txpool_expired_txs_total: Counter,

    /// Transactions dropped while building a block because their signer could not be recovered.
    ///
    /// Counted at recovery: in the bytes build per block, before the builder is set up (a build
    /// that then fails still counts its drops), and in `recover_output_signers` per consensus
    /// output, which the engine runs when the output is queued, ahead of its blocks (an output
    /// dropped from the queue at shutdown and replayed after a restart counts twice). Counting
    /// ahead of the blocks also counts drops for blocks never built: an output dropped from the
    /// queue unexecuted (the max-round return, or an earlier output's execution error) has
    /// already counted its drops, and when one of an output's blocks fails, the counter already
    /// holds the drops of the batches after it.
    ///
    /// Alert on any nonzero value. A certified sub-DAG is fixed and identical on every honest
    /// node, so an unrecoverable transaction is dropped rather than halting the network (see
    /// issues #933 / #938); reaching that path at all means a batch carrying undecodable
    /// transaction bytes was certified, i.e. batch validation was bypassed somewhere upstream.
    pub(crate) unrecoverable_txs_dropped_total: Counter,

    /// Checked hits of the cross-block execution cache that differed from the parent state.
    ///
    /// Alert on any nonzero value. One hit of each kind in `CHECK_ONE_HIT_IN` is re-read from
    /// the parent state (`env/exec_cache.rs`); a stale one means an invariant of the cache failed.
    /// That block is discarded and built again without the cache, so it is the block a node
    /// without the cache builds. Earlier blocks are not checked again: unchecked stale hits in
    /// them may already have forked this node from its peers, and they are persisted. The node's
    /// leader check (it goes inactive) or a certified epoch record other than its own (it stops)
    /// finds such a block later; nothing repairs it short of a sync from scratch. Compare its
    /// recent block hashes with a peer's before trusting it, and report it. `TN_EXEC_CACHE=0` on
    /// this node (read when the env is created, so a restart) turns the cache off; that is safe on
    /// one node, since a node without the cache builds the blocks a correct cache must. The
    /// sample follows this node's own cache's hit counts, so a zero on one node says nothing
    /// about another.
    pub(crate) exec_cache_stale_hits_total: Counter,

    /// Compared block roots whose parallel storage roots gave another root or other trie updates
    /// than the serial computation.
    ///
    /// Alert on any nonzero value. The blocks whose number is a multiple of
    /// `CHECK_ONE_BLOCK_IN`, of those with parallel work (storage-root tasks or a split account
    /// walk), are also computed serially (`env/output_overlay/parallel.rs`); a difference means
    /// the parallel path is wrong. The block uses the serial result. Every node checks the same
    /// blocks, but the unchecked blocks the same bug hit carry the wrong root: on every node for a
    /// bug every path shares, on some for a bug in one path that scheduling picks. The check
    /// cannot see a wrong trie node an unchecked block persisted. The response is network-wide:
    /// switch the parallel paths off on every node (`TN_PARALLEL_STATE_ROOT=0`; read at the first
    /// block, so a restart) and report it; switching one node off only parts it from its peers,
    /// and switching off repairs no persisted node. A node whose pool runs one thread runs the
    /// same parallel code. The error log says whether the split composed the block's root; a
    /// block the split composed is also counted as [`AccountWalkFallback::Mismatch`], a block
    /// with composed storage roots as [`StorageWalkFallback::Mismatch`]. Those say which splits
    /// ran, not which part was wrong.
    pub(crate) parallel_state_root_mismatches_total: Counter,

    /// Canonical-state broadcast lag events observed by the worker pool maintenance task.
    ///
    /// Alert on any nonzero value. Each increment means the pool task fell more than the
    /// broadcast channel's capacity behind `notify_canon_state` and lost `Commit`
    /// notifications it can never replay; the task marks every pool sender dirty and reloads
    /// canonical account state in bounded chunks to recover (see `txn_pool.rs`). A nonzero
    /// rate means the worker cannot keep up with per-round pool maintenance - resync bounds
    /// the damage, but sustained lag warrants investigation. The magnitude of each event
    /// lives in [`RethEnvMetrics::canon_state_notifications_missed_total`].
    pub(crate) canon_state_lagged_total: Counter,

    /// Canonical-state notifications the worker pool maintenance task lost to broadcast lag.
    ///
    /// The magnitude behind [`RethEnvMetrics::canon_state_lagged_total`], which counts lag
    /// EVENTS: one increment there reads identically whether one notification was dropped or
    /// ten thousand were, and the count otherwise exists only in the `missed` field of the
    /// accompanying `warn!`. Read the two together - `rate(missed) / rate(lagged)` is the
    /// average gap per event, and it is the gap, not the event count, that says how much
    /// sender state the pool had to rebuild.
    pub(crate) canon_state_notifications_missed_total: Counter,

    /// Canonical account reads that failed while resyncing pool senders after a lag event.
    ///
    /// Alert on a sustained rate, not on any nonzero value. A failed read leaves its sender
    /// in the dirty set to be retried on a later maintenance iteration, so isolated
    /// increments are the intended absorption of a transient provider fault. A rate that
    /// does not fall back to zero means the resync is stuck retrying the same senders and
    /// the pool's view of them stays stale.
    pub(crate) canon_state_resync_read_failures_total: Counter,

    /// Time to execute one block's transactions.
    ///
    /// Spans creating the block builder, the pre-execution changes and the transaction loop, and
    /// ends where [`RethEnvMetrics::block_finish_seconds`] starts. Signer recovery runs before it
    /// ([`RethEnvMetrics::block_signer_recovery_seconds`]).
    pub(crate) block_execute_seconds: Histogram,

    /// Time to recover the signers of one batch's transactions, in parallel on rayon: one sample
    /// per batch, and so per block built from a batch.
    ///
    /// Not part of [`RethEnvMetrics::block_execute_seconds`]: the bytes build recovers before the
    /// builder is set up, and the engine recovers a whole output's batches concurrently in
    /// `recover_output_signers` on a background job, ahead of the output's blocks, so the samples
    /// of one output can overlap each other and earlier outputs' execution.
    pub(crate) block_signer_recovery_seconds: Histogram,

    /// Time for the block builder's `finish` on one block.
    ///
    /// Spans the post-execution changes (on an epoch-closing block, the closing system calls),
    /// merging the state transitions, hashing the post-state
    /// ([`RethEnvMetrics::block_hashed_state_seconds`]), the state root
    /// ([`RethEnvMetrics::block_state_root_seconds`]) and assembling the block. It ends where
    /// [`RethEnvMetrics::block_overlay_extend_seconds`] starts.
    pub(crate) block_finish_seconds: Histogram,

    /// Time to hash one block's post-execution bundle state (`hashed_post_state`).
    ///
    /// Part of [`RethEnvMetrics::block_finish_seconds`].
    pub(crate) block_hashed_state_seconds: Histogram,

    /// Time to compute one block's state root and trie updates over the output's accumulated
    /// overlay (`OutputTrieOverlay::layered_root_with_updates`), including opening and closing
    /// the read-only database transaction the root runs over.
    ///
    /// Part of [`RethEnvMetrics::block_finish_seconds`].
    pub(crate) block_state_root_seconds: Histogram,

    /// Time from the end of `finish` to the built block: taking the bundle, sorting the block's
    /// hashed state and trie updates, then extending the output's overlay with them
    /// (`OutputTrieOverlay::extend_from_block`).
    pub(crate) block_overlay_extend_seconds: Histogram,
}

impl RethEnvMetrics {
    /// Record the number of parked transactions actually removed by an expiry sweep.
    pub(crate) fn record_txpool_expired_transactions(&self, removed: usize) {
        self.txpool_expired_txs_total.increment(u64::try_from(removed).unwrap_or(u64::MAX));
    }
}

/// Counter name for transactions a datadir that stores transactions by batch position stored
/// inline: those of a persisted block that had no positions (`RethEnv::persist_executed_output`).
///
/// Expected zero in production. A block is stored inline when its batch does not hash to its
/// header's `ommers_hash`, which happens on adiri's duplicate-batch epochs (at or below
/// `ADIRI_DUP_BATCH_EPOCH`); anywhere else a nonzero rate means positions were lost on the way
/// to the persist. Inline rows read correctly; they cost the space the pointer format saves. The
/// first such persist in a process logs a warning naming the block and the reason. A datadir that
/// stores every transaction inline never counts here.
const TX_BODY_INLINE_ROWS: &str = "tn_reth.tx_body_inline_rows_total";

/// Count `rows` transactions stored inline in a datadir that stores them by batch position (see
/// [`TX_BODY_INLINE_ROWS`]). The macro path keeps the series observable from a unit test.
pub(crate) fn record_tx_body_inline_rows(rows: u64) {
    metrics::counter!(TX_BODY_INLINE_ROWS).increment(rows);
}

/// Counter name for transactions skipped while building a block because the EVM rejected them
/// as invalid, kept next to its only emission helper so the registration in
/// [`register_invalid_tx_skip_series`] and the increment in [`record_invalid_tx_skipped`]
/// cannot drift apart.
///
/// Not an error signal, and not alertable: workers batch independently, so the same
/// transaction can legitimately reach execution twice within one consensus output and the
/// second copy is skipped as a duplicate. A steady nonzero rate is normal operation. The
/// alertable counter is [`RethEnvMetrics::unrecoverable_txs_dropped_total`].
///
/// One series per [`InvalidTxSkipReason`], so a dashboard reads the total as a sum over the
/// `reason` label. The label restores in metrics what issue #1263 / PR #1274 moved out of the
/// default operator log: the skip cause is now a `debug!` line, so without the label a
/// climbing counter cannot be told apart into expected duplicates and everything else
/// (issue #1284).
const INVALID_TXS_SKIPPED: &str = "tn_reth.invalid_txs_skipped_total";

/// Why the EVM rejected a transaction that was skipped while building a block.
///
/// The variants label [`INVALID_TXS_SKIPPED`], one series per reason, all registered at zero
/// by [`register_invalid_tx_skip_series`]. The set is closed on purpose: the underlying
/// [`InvalidTransaction`] enum is wide and version-owned by revm, so mapping it onto a small
/// fixed vocabulary keeps the label cardinality bounded across dependency upgrades. The named
/// variants are the causes block building actually produces from certified batches; everything
/// else collapses into [`Self::Other`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InvalidTxSkipReason {
    /// The transaction's nonce was already consumed. The expected-duplicate signal: workers
    /// batch independently, so the same transaction can appear in two batches of one consensus
    /// output, and every copy after the first fails execution with exactly this cause. A
    /// steady rate here is normal operation.
    NonceTooLow,
    /// The transaction's nonce is ahead of the sender's state, i.e. a later transaction
    /// arrived without its predecessor. Batches admit transactions the pool ordered, so a
    /// sustained rate means gaps between what workers batch and what execution sees.
    NonceTooHigh,
    /// The sender could not cover `value + gas_limit * gas_price` at execution time. Balance
    /// is validated at batch admission, so this fires when earlier transactions in the same
    /// consensus output drained the account first.
    InsufficientFunds,
    /// The transaction's fee cap fell below the block base fee. Batches are validated against
    /// the base fee their worker advertised, so this cause marks a base-fee disagreement
    /// between batch admission and execution.
    FeeCapBelowBaseFee,
    /// Every other [`InvalidTransaction`] cause, and any invalid-transaction error that does
    /// not expose one. The bounded catch-all that keeps the label set fixed; the `debug!` line
    /// at the skip site still carries the exact error for anyone who needs it.
    Other,
}

impl InvalidTxSkipReason {
    /// Every variant, for zero-registration in [`register_invalid_tx_skip_series`].
    ///
    /// Hand-maintained: the exhaustive match in [`Self::label`] is the compile-time tripwire
    /// a new variant hits, and this list must be extended in the same edit - a variant
    /// missing here skips zero-registration silently, and the register-at-zero test cannot
    /// notice because it iterates this same list.
    const ALL: [Self; 5] = [
        Self::NonceTooLow,
        Self::NonceTooHigh,
        Self::InsufficientFunds,
        Self::FeeCapBelowBaseFee,
        Self::Other,
    ];

    /// The `reason` label value this variant records under.
    const fn label(self) -> &'static str {
        match self {
            Self::NonceTooLow => "nonce_too_low",
            Self::NonceTooHigh => "nonce_too_high",
            Self::InsufficientFunds => "insufficient_funds",
            Self::FeeCapBelowBaseFee => "fee_cap_below_base_fee",
            Self::Other => "other",
        }
    }

    /// Map the EVM's rejection of one transaction onto the bounded label set.
    ///
    /// The match on [`InvalidTransaction`] is exhaustive so that a revm upgrade that adds a
    /// variant fails to compile here rather than silently landing in a bucket nobody chose.
    /// An error that exposes no underlying [`InvalidTransaction`] is [`Self::Other`]: it
    /// cannot be classified, and the catch-all is exactly the series for that.
    ///
    /// The parameter is a trait object because that is the shape the caller holds:
    /// `BlockValidationError::InvalidTx` stores `Box<dyn InvalidTxError>`, so the erasure is
    /// upstream's, and a generic here would monomorphize over the same `dyn` type anyway.
    pub(crate) fn classify(error: &dyn InvalidTxError) -> Self {
        error.as_invalid_tx_err().map_or(Self::Other, |cause| match cause {
            InvalidTransaction::NonceTooLow { .. } => Self::NonceTooLow,
            InvalidTransaction::NonceTooHigh { .. } => Self::NonceTooHigh,
            InvalidTransaction::LackOfFundForMaxFee { .. } => Self::InsufficientFunds,
            InvalidTransaction::GasPriceLessThanBasefee => Self::FeeCapBelowBaseFee,
            InvalidTransaction::PriorityFeeGreaterThanMaxFee
            | InvalidTransaction::CallerGasLimitMoreThanBlock
            | InvalidTransaction::CallGasCostMoreThanGasLimit { .. }
            | InvalidTransaction::GasFloorMoreThanGasLimit { .. }
            | InvalidTransaction::RejectCallerWithCode
            | InvalidTransaction::OverflowPaymentInTransaction
            | InvalidTransaction::NonceOverflowInTransaction
            | InvalidTransaction::CreateInitCodeSizeLimit
            | InvalidTransaction::InvalidChainId
            | InvalidTransaction::MissingChainId
            | InvalidTransaction::TxGasLimitGreaterThanCap { .. }
            | InvalidTransaction::AccessListNotSupported
            | InvalidTransaction::MaxFeePerBlobGasNotSupported
            | InvalidTransaction::BlobVersionedHashesNotSupported
            | InvalidTransaction::BlobGasPriceGreaterThanMax { .. }
            | InvalidTransaction::EmptyBlobs
            | InvalidTransaction::BlobCreateTransaction
            | InvalidTransaction::TooManyBlobs { .. }
            | InvalidTransaction::BlobVersionNotSupported
            | InvalidTransaction::AuthorizationListNotSupported
            | InvalidTransaction::AuthorizationListInvalidFields
            | InvalidTransaction::EmptyAuthorizationList
            | InvalidTransaction::Eip2930NotSupported
            | InvalidTransaction::Eip1559NotSupported
            | InvalidTransaction::Eip4844NotSupported
            | InvalidTransaction::Eip7702NotSupported
            | InvalidTransaction::Eip7873NotSupported
            | InvalidTransaction::Eip7873MissingTarget
            | InvalidTransaction::Str(_) => Self::Other,
        })
    }
}

/// Register one skip series per [`InvalidTxSkipReason`] with the current recorder without
/// recording an event.
///
/// Called from [`init`]. The per-reason zero registrations carry the same weight as the
/// unlabeled ones documented there: a reason that only appears once it fires cannot be told
/// apart from a mistyped label value, and its first `rate()` step is lost.
fn register_invalid_tx_skip_series() {
    InvalidTxSkipReason::ALL.iter().for_each(|reason| {
        metrics::counter!(INVALID_TXS_SKIPPED, "reason" => reason.label()).increment(0);
    });
}

/// Count one transaction skipped while building a block, labeled by [`InvalidTxSkipReason`].
///
/// The call site pairs with a `debug!` line carrying the exact error, so the counter is the
/// dashboard-visible half of a skip the debug log already describes (issue #1284). The macro
/// path re-resolves the recorder on every call, matching [`ForwarderMetrics`] and keeping the
/// series observable from a unit test.
pub(crate) fn record_invalid_tx_skipped(reason: InvalidTxSkipReason) {
    metrics::counter!(INVALID_TXS_SKIPPED, "reason" => reason.label()).increment(1);
}

/// Counter name for blocks whose state root would split the account walk but ran it on one thread
/// (`env/output_overlay/account_split.rs`), kept next to its only emission helper so the
/// registration in [`register_account_walk_fallback_series`] and the increment in
/// [`record_account_walk_fallback`] cannot drift apart. One series per [`AccountWalkFallback`].
const ACCOUNT_WALK_FALLBACKS: &str = "tn_reth.account_walk_fallbacks_total";

/// Why a block's split account walk ran on one thread (or, for [`Self::Mismatch`], why its
/// result was replaced by the serial one). Labels [`ACCOUNT_WALK_FALLBACKS`].
///
/// Only blocks the split would take count: a node with `TN_PARALLEL_ACCOUNT_WALK=0` or
/// `TN_PARALLEL_STATE_ROOT=0` counts nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AccountWalkFallback {
    /// Fewer changed accounts than `SPLIT_MIN_ACCOUNTS`: the split's fixed costs are not worth
    /// paying. Expected on most blocks of a quiet chain.
    FewChanges,
    /// The stored account trie failed the pre-check (a first nibble's node missing or with a leaf
    /// or an extension child): a trie of a few thousand accounts or fewer, as a chain has from
    /// genesis. Not tried, so free: the walk ran on one thread with the storage-root tasks, as
    /// with `TN_PARALLEL_ACCOUNT_WALK=0`. Expected on every block the split would take while the
    /// trie is small.
    SmallTrie,
    /// The trie passed the pre-check, but the block's own changes left a shape the split does not
    /// compose: a first nibble's node with a leaf or an extension child (the block removed all
    /// but one account under a second-level path, or added the first under an empty one), fewer
    /// than two non-empty first nibbles, or a rebuilt node that failed its hash check. Rare. The
    /// block paid for the subtries, and then the walk on one thread computed again every storage
    /// root they had taken from the tasks.
    Shape,
    /// The database holds an account-trie node at the empty path, which reth never writes.
    /// Alert on any nonzero value: the stored trie is not one reth wrote.
    StoredRootNode,
    /// A sampled serial check found the root or trie updates wrong on a block whose root the
    /// split composed; the block used the serial result. It says the split ran, not that the
    /// split was the wrong part: the storage-root tasks and the storage split ran too, and a
    /// block with composed storage roots also counts [`StorageWalkFallback::Mismatch`]. Alert on
    /// any nonzero value: also counted in `tn_reth.parallel_state_root_mismatches_total`, whose
    /// response (`TN_PARALLEL_STATE_ROOT=0` on every node) applies.
    Mismatch,
}

impl AccountWalkFallback {
    /// Every variant, for zero-registration in [`register_account_walk_fallback_series`]. Extend
    /// it with [`Self::label`]'s match.
    const ALL: [Self; 5] =
        [Self::FewChanges, Self::SmallTrie, Self::Shape, Self::StoredRootNode, Self::Mismatch];

    /// The `reason` label value this variant records under.
    const fn label(self) -> &'static str {
        match self {
            Self::FewChanges => "few_changes",
            Self::SmallTrie => "small_trie",
            Self::Shape => "shape",
            Self::StoredRootNode => "stored_root_node",
            Self::Mismatch => "mismatch",
        }
    }
}

/// Register one account-walk fallback series per [`AccountWalkFallback`] at zero. Called from
/// [`init`], for the reasons given there.
fn register_account_walk_fallback_series() {
    AccountWalkFallback::ALL.iter().for_each(|reason| {
        metrics::counter!(ACCOUNT_WALK_FALLBACKS, "reason" => reason.label()).increment(0);
    });
}

/// Count one block whose split account walk fell back, labeled by [`AccountWalkFallback`]. The
/// macro path re-resolves the recorder on every call, keeping the series observable from a unit
/// test.
pub(crate) fn record_account_walk_fallback(reason: AccountWalkFallback) {
    metrics::counter!(ACCOUNT_WALK_FALLBACKS, "reason" => reason.label()).increment(1);
}

/// Counter name for hot storage tries whose storage root would be split by first nibble but was
/// computed on one task or by the walk (`env/output_overlay/storage_split.rs`), kept next to its
/// only emission helper so the registration in [`register_storage_walk_fallback_series`] and the
/// increment in [`record_storage_walk_fallback`] cannot drift apart. One series per
/// [`StorageWalkFallback`].
const STORAGE_WALK_FALLBACKS: &str = "tn_reth.storage_walk_fallbacks_total";

/// Why a hot storage trie (a storage-root target with at least `SPLIT_MIN_SLOTS` changed slots)
/// was not split, or its split result not used. Labels [`STORAGE_WALK_FALLBACKS`]; counted once
/// per such trie and block.
///
/// Only tries the split would take count: a node with `TN_PARALLEL_STORAGE_WALK=0` or
/// `TN_PARALLEL_STATE_ROOT=0` counts nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StorageWalkFallback {
    /// The stored trie failed the pre-check (a first-nibble node missing or with a leaf or
    /// extension child): a trie of a few thousand slots or fewer. Not tried, so free: its storage
    /// root ran on one task.
    SmallTrie,
    /// The pieces composed nothing (the block's changes left a first-nibble node that is not a
    /// branch over hashed children, fewer than two non-empty first nibbles, or an empty storage):
    /// the block paid for the pieces and then the walk computed the storage root serially.
    Shape,
    /// The database holds a storage-trie node at the empty path, which reth never writes. Alert
    /// on any nonzero value: the stored trie is not one reth wrote.
    StoredRootNode,
    /// A sampled serial check found the root or trie updates wrong on a block with at least one
    /// composed storage root; the block used the serial result. Counted once per such block, not
    /// per trie. It says the split ran, not that the split was the wrong part: a block the
    /// account split composed also counts [`AccountWalkFallback::Mismatch`]. Alert on any nonzero
    /// value: also counted in `tn_reth.parallel_state_root_mismatches_total`, whose response
    /// (`TN_PARALLEL_STATE_ROOT=0` on every node) applies.
    Mismatch,
}

impl StorageWalkFallback {
    /// Every variant, for zero-registration in [`register_storage_walk_fallback_series`]. Extend
    /// it with [`Self::label`]'s match.
    const ALL: [Self; 4] = [Self::SmallTrie, Self::Shape, Self::StoredRootNode, Self::Mismatch];

    /// The `reason` label value this variant records under.
    const fn label(self) -> &'static str {
        match self {
            Self::SmallTrie => "small_trie",
            Self::Shape => "shape",
            Self::StoredRootNode => "stored_root_node",
            Self::Mismatch => "mismatch",
        }
    }
}

/// Register one storage-walk fallback series per [`StorageWalkFallback`] at zero. Called from
/// [`init`], for the reasons given there.
fn register_storage_walk_fallback_series() {
    StorageWalkFallback::ALL.iter().for_each(|reason| {
        metrics::counter!(STORAGE_WALK_FALLBACKS, "reason" => reason.label()).increment(0);
    });
}

/// Count one hot storage trie whose split fell back, labeled by [`StorageWalkFallback`]. The
/// macro path re-resolves the recorder on every call, keeping the series observable from a unit
/// test.
pub(crate) fn record_storage_walk_fallback(reason: StorageWalkFallback) {
    metrics::counter!(STORAGE_WALK_FALLBACKS, "reason" => reason.label()).increment(1);
}

/// Counter name for blocks whose root the split account walk composed
/// (`env/output_overlay/account_split.rs`), kept next to its only emission helper,
/// [`record_account_walk_split`]. Read against [`ACCOUNT_WALK_FALLBACKS`]: the two together, less
/// its `mismatch` reason (a composed block also counted there), are the blocks the split would
/// take.
const ACCOUNT_WALK_SPLITS: &str = "tn_reth.account_walk_splits_total";

/// Counter name for hot storage tries whose storage root the walk took composed from the split's
/// pieces (`env/output_overlay/storage_split.rs`), once per trie and block, kept next to its only
/// emission helper, [`record_storage_walk_splits`]. Read against [`STORAGE_WALK_FALLBACKS`]: the
/// two together are the hot tries the split would take, less the `mismatch` reason (counted per
/// block) and the tries with a piece that failed or was never computed (in neither; a failed piece
/// is counted in [`PARALLEL_ROOT_TASK_FAILURES`]).
const STORAGE_WALK_SPLITS: &str = "tn_reth.storage_walk_splits_total";

/// Register [`ACCOUNT_WALK_SPLITS`] and [`STORAGE_WALK_SPLITS`] at zero. Called from [`init`], for
/// the reasons given there.
fn register_walk_split_series() {
    metrics::counter!(ACCOUNT_WALK_SPLITS).increment(0);
    metrics::counter!(STORAGE_WALK_SPLITS).increment(0);
}

/// Count one block whose root the split account walk composed. Called once per such block, on the
/// thread that computed its root, after the walk; the macro path re-resolves the recorder on every
/// call, keeping the series observable from a unit test, at one registry lookup per block.
pub(crate) fn record_account_walk_split() {
    metrics::counter!(ACCOUNT_WALK_SPLITS).increment(1);
}

/// Count `tries` hot storage tries whose storage root was composed from the split's pieces. Called
/// once per block, on the thread that computed its root, after the walk; a block with none records
/// nothing.
pub(crate) fn record_storage_walk_splits(tries: usize) {
    if tries > 0 {
        metrics::counter!(STORAGE_WALK_SPLITS).increment(tries as u64);
    }
}

/// Counter name for parallel state-root work (a storage-root task, a walk helper, an account
/// subtrie or a storage piece) that failed and left its part to the serial computation
/// (`env/output_overlay/parallel.rs`), kept next to its only emission helper so the registration
/// in [`register_parallel_root_task_failure_series`] and the increment in
/// [`record_parallel_root_task_failure`] cannot drift apart. One series per
/// [`ParallelRootTaskFailure`].
const PARALLEL_ROOT_TASK_FAILURES: &str = "tn_reth.parallel_state_root_task_failures_total";

/// Why a piece of a block's parallel state-root work failed. Labels
/// [`PARALLEL_ROOT_TASK_FAILURES`]; counted once per failed task, helper, subtrie or piece.
///
/// A failure costs time, not correctness: the block computes that part serially, on this node
/// only. It is the one place a node's parallel work differs from its peers'.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ParallelRootTaskFailure {
    /// Opening the task's read-only transaction failed.
    Provider,
    /// A database read failed.
    Database,
    /// The task's transaction saw another finalized block than the walk's: something wrote the
    /// state or trie tables while an output's blocks were built. Alert on any nonzero value: the
    /// node has no such writer (`parallel.rs`'s module docs), and a writer that did not advance
    /// the finalized block would go unseen.
    TipMoved,
    /// The task panicked.
    Panicked,
}

impl ParallelRootTaskFailure {
    /// Every variant, for zero-registration in [`register_parallel_root_task_failure_series`].
    /// Extend it with [`Self::label`]'s match.
    const ALL: [Self; 4] = [Self::Provider, Self::Database, Self::TipMoved, Self::Panicked];

    /// The `reason` label value this variant records under.
    const fn label(self) -> &'static str {
        match self {
            Self::Provider => "provider",
            Self::Database => "database",
            Self::TipMoved => "tip_moved",
            Self::Panicked => "panicked",
        }
    }
}

/// Register one parallel-root task failure series per [`ParallelRootTaskFailure`] at zero.
/// Called from [`init`], for the reasons given there.
fn register_parallel_root_task_failure_series() {
    ParallelRootTaskFailure::ALL.iter().for_each(|reason| {
        metrics::counter!(PARALLEL_ROOT_TASK_FAILURES, "reason" => reason.label()).increment(0);
    });
}

/// Count one failed piece of parallel state-root work, labeled by [`ParallelRootTaskFailure`].
/// Called on the failure path only. The macro path re-resolves the recorder on every call,
/// keeping the series observable from a unit test.
pub(crate) fn record_parallel_root_task_failure(reason: ParallelRootTaskFailure) {
    metrics::counter!(PARALLEL_ROOT_TASK_FAILURES, "reason" => reason.label()).increment(1);
}

/// Counter names for the retired-worker pool handoff, kept next to their only emission sites so
/// the registration in [`register_retired_pool_handoff_series`] and the increments below cannot
/// drift apart.
///
/// When a node runs fewer workers, each retired worker hands its pool to an active worker
/// (`WorkerTxPool::migrate_transactions_to`). The moved series is the denominator. The dropped
/// series counts the transactions the active worker refused, one series per
/// [`HandoffDropReason`]. This node's RPC accepted those transactions, and the handoff discards
/// them.
const RETIRED_POOL_TXNS_MOVED: &str = "tn_reth.retired_pool_txns_moved_total";
const RETIRED_POOL_TXNS_DROPPED: &str = "tn_reth.retired_pool_txns_dropped_total";

/// Why an active worker refused a transaction from a retired worker's pool.
///
/// The variants label [`RETIRED_POOL_TXNS_DROPPED`], one series per reason, all registered at
/// zero by [`register_retired_pool_handoff_series`]. Each variant maps one refusing
/// [`PoolErrorKind`]. `AlreadyImported` maps to no reason, because the active worker already
/// holds the transaction and the handoff is complete.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum HandoffDropReason {
    /// Validation refused the transaction (nonce, balance, size, gas limit, fee or type).
    Invalid,
    /// The active worker holds a transaction with the same sender and nonce at a higher price.
    ReplacementUnderpriced,
    /// The fee cap is below the protocol minimum.
    FeeCapBelowMinimum,
    /// The sender already fills its slot capacity in the active worker's pool.
    SpammerExceededCapacity,
    /// The active worker's pool was full and discarded the transaction on insert.
    DestinationFull,
    /// The sender has a transaction of a conflicting type (blob or normal) in the active worker.
    ConflictingTransactionType,
    /// Any other insertion or validation failure, for example an unreachable validation service.
    Other,
}

impl HandoffDropReason {
    /// Every variant, for zero-registration in [`register_retired_pool_handoff_series`].
    ///
    /// Hand-maintained like [`ForwardDropReason::ALL`]: extend it in the same edit as a new
    /// variant, because the register-at-zero test iterates this same list.
    const ALL: [Self; 7] = [
        Self::Invalid,
        Self::ReplacementUnderpriced,
        Self::FeeCapBelowMinimum,
        Self::SpammerExceededCapacity,
        Self::DestinationFull,
        Self::ConflictingTransactionType,
        Self::Other,
    ];

    /// The `reason` label value this variant records under.
    const fn label(self) -> &'static str {
        match self {
            Self::Invalid => "invalid",
            Self::ReplacementUnderpriced => "replacement_underpriced",
            Self::FeeCapBelowMinimum => "fee_cap_below_minimum",
            Self::SpammerExceededCapacity => "spammer_exceeded_capacity",
            Self::DestinationFull => "destination_full",
            Self::ConflictingTransactionType => "conflicting_transaction_type",
            Self::Other => "other",
        }
    }

    /// Classify a pool insertion error. Return `None` when the destination already holds the
    /// transaction, because that is a completed handoff and not a refusal.
    pub(crate) fn from_kind(kind: &PoolErrorKind) -> Option<Self> {
        match kind {
            PoolErrorKind::AlreadyImported => None,
            PoolErrorKind::InvalidTransaction(_) => Some(Self::Invalid),
            PoolErrorKind::ReplacementUnderpriced => Some(Self::ReplacementUnderpriced),
            PoolErrorKind::FeeCapBelowMinimumProtocolFeeCap(_) => Some(Self::FeeCapBelowMinimum),
            PoolErrorKind::SpammerExceededCapacity(_) => Some(Self::SpammerExceededCapacity),
            PoolErrorKind::DiscardedOnInsert => Some(Self::DestinationFull),
            PoolErrorKind::ExistingConflictingTransactionType(..) => {
                Some(Self::ConflictingTransactionType)
            }
            PoolErrorKind::Other(_) => Some(Self::Other),
        }
    }
}

/// Register the retired-pool moved series and one dropped series per [`HandoffDropReason`] at
/// zero.
///
/// A shrink is rare, so without a zero baseline the first refusal burst renders no `rate()`
/// step, and a reason that never fired cannot be told apart from a mistyped label value.
fn register_retired_pool_handoff_series() {
    metrics::counter!(RETIRED_POOL_TXNS_MOVED).increment(0);
    HandoffDropReason::ALL.iter().for_each(|reason| {
        metrics::counter!(RETIRED_POOL_TXNS_DROPPED, "reason" => reason.label()).increment(0);
    });
}

/// Count transactions an active worker accepted from a retired worker's pool.
///
/// The denominator the dropped series reads against. A transaction the active worker already
/// held is not counted here, because this pass did not move it.
pub(crate) fn record_retired_pool_txns_moved(count: u64) {
    metrics::counter!(RETIRED_POOL_TXNS_MOVED).increment(count);
}

/// Count transactions an active worker refused from a retired worker's pool, labeled by
/// [`HandoffDropReason`].
///
/// The call site pairs this with one summary `warn!` per handoff pass. Each transaction counted
/// here was accepted by this node's RPC and is discarded.
pub(crate) fn record_retired_pool_txns_dropped(reason: HandoffDropReason, count: u64) {
    metrics::counter!(RETIRED_POOL_TXNS_DROPPED, "reason" => reason.label()).increment(count);
}

/// Counter names for the observer forwarder, kept next to their only emission sites so the
/// registration in [`ForwarderMetrics::init`] and the increments below cannot drift apart.
const FORWARDED_BATCHES_SHED: &str = "tn_reth.forwarded_batches_shed_total";
const FORWARDED_TXNS_ABANDONED: &str = "tn_reth.forwarded_txns_abandoned_total";
const FORWARD_ENDPOINTS_DEMOTED: &str = "tn_reth.forward_endpoints_demoted_total";

/// See [`ForwarderMetrics::record_endpoint_paused`].
const FORWARD_ENDPOINT_PAUSES: &str = "tn_reth.forward_endpoint_pauses_total";
const FORWARDED_TXNS_REQUEUED: &str = "tn_reth.forwarded_txns_requeued_total";
const FORWARDED_TXNS_REQUEUE_REFUSED: &str = "tn_reth.forwarded_txns_requeue_refused_total";
const FORWARDED_TXNS_QUEUED: &str = "tn_reth.forwarded_txns_queued_total";
const FORWARDED_TXNS_DROPPED: &str = "tn_reth.forwarded_txns_dropped_total";
const FORWARDED_REJECTIONS_OVERRIDDEN: &str = "tn_reth.forwarded_rejections_overridden_total";

/// Why the forwarding pipeline gave up on a forward attempt it had accepted.
///
/// The variants label `tn_reth.forwarded_txns_dropped_total`, one series per reason, all
/// registered at zero by [`ForwarderMetrics::init`]. Together with
/// `tn_reth.forwarded_txns_abandoned_total` they account for every queued transaction that was
/// not delivered, so `queued - dropped - abandoned` is the number a dashboard can trust as
/// delivered (issue #1133). The accounting is per attempt: the pre-admission reasons
/// (`EmptyCommittee`, `NoUsableEndpoint`, `BatchShed`) refuse the batch so the caller keeps
/// its transactions and requeues them on a later build (issue #1132), while `Rejected`,
/// `Unconfirmed` and `Unreached` happen after admission, when the transactions are already
/// evicted as mined. A `Rejected` transaction is a final loss; an `Unconfirmed` or `Unreached`
/// one got no verdict, so the task also returns it to the worker's own pool (issue #1145) and a
/// later build repackages it into a fresh attempt. A return the pool refuses is counted on
/// `tn_reth.forwarded_txns_requeue_refused_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ForwardDropReason {
    /// The batch reached the forwarder with an empty committee or no advertised endpoint, so
    /// there was nowhere to route to. A silent no-op before it was counted; on the production
    /// path the worker guards this case first and counts it under its own scope
    /// (`tn_worker.forwarded_txns_dropped_total`).
    EmptyCommittee,
    /// Endpoints were advertised but none resolved to a usable provider - every one was
    /// refused by the [`crate::ForwardTargetPolicy`], failed to parse, or is held back after a
    /// failed send or a busy answer. Alertable: the node cannot hand on the transactions it
    /// accepts while this condition lasts.
    NoUsableEndpoint,
    /// The whole batch was shed at admission because every forward permit was in flight. The
    /// transaction-level twin of `tn_reth.forwarded_batches_shed_total`, so shed batches also
    /// subtract from the queued denominator.
    BatchShed,
    /// A validator's RPC returned a considered rejection (bad nonce, underpriced, invalid)
    /// that stood: a second validator confirmed it, or no further validator was reachable to
    /// contradict it (issue #1167). Not alertable on its own: an honest rejection repeats at
    /// every validator, the same way `tn_reth.invalid_txs_skipped_total` is expected traffic
    /// at execution. A rejection a later delivery contradicted is not counted here - the
    /// transaction was delivered, and the contradiction is surfaced on
    /// `tn_reth.forwarded_rejections_overridden_total`.
    Rejected,
    /// One validator rejected the transaction, no second one confirmed or contradicted it, and
    /// another validator answered that it could not judge it (a full pool, an internal error,
    /// an inactive worker, an endpoint over a limit). The transaction went back to the pool. After
    /// eight such walks of one transaction the next one counts it as `Rejected` instead. A
    /// sustained rate means the committee's pools are full, or its endpoints over their limits,
    /// while one validator keeps rejecting.
    Unconfirmed,
    /// The whole fallback chain was tried inside the transaction's budget and no validator
    /// accepted or rejected the transaction: each was unreachable, over a limit, could not judge
    /// it, or refused it for a reason of its own. Alertable on a sustained rate: the committee
    /// takes nothing from this node while it keeps accepting transactions.
    Unreached,
}

impl ForwardDropReason {
    /// Every variant, for zero-registration in [`ForwarderMetrics::init`].
    ///
    /// Hand-maintained: the exhaustive match in [`Self::label`] is the compile-time tripwire
    /// a new variant hits, and this list must be extended in the same edit - a variant
    /// missing here skips zero-registration silently, and the register-at-zero test cannot
    /// notice because it iterates this same list.
    const ALL: [Self; 6] = [
        Self::EmptyCommittee,
        Self::NoUsableEndpoint,
        Self::BatchShed,
        Self::Rejected,
        Self::Unconfirmed,
        Self::Unreached,
    ];

    /// The `reason` label value this variant records under.
    const fn label(self) -> &'static str {
        match self {
            Self::EmptyCommittee => "empty_committee",
            Self::NoUsableEndpoint => "no_usable_endpoint",
            Self::BatchShed => "batch_shed",
            Self::Rejected => "rejected",
            Self::Unconfirmed => "unconfirmed",
            Self::Unreached => "unreached",
        }
    }
}

/// Why the worker's own pool did not take back a forwarded transaction returned to it.
///
/// Labels `tn_reth.forwarded_txns_requeue_refused_total`, one series per reason, all registered
/// at zero by [`ForwarderMetrics::init`]. A pool refusal is classified with the same
/// [`HandoffDropReason`] mapping the retired-pool handoff uses, so the two read alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequeueRefusal {
    /// The retained bytes no longer recover to a signed transaction.
    Unrecoverable,
    /// The pool refused the insert.
    Pool(HandoffDropReason),
}

impl RequeueRefusal {
    /// The `reason` label value this refusal records under.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Unrecoverable => "unrecoverable",
            Self::Pool(reason) => reason.label(),
        }
    }
}

/// Metrics for the observer transaction forwarder ([`crate::WorkerRpcForwarder`]).
///
/// The shed, abandoned, and dropped series count forwarding work the node deliberately gives
/// up on to keep its own resource use bounded; the queued series is the intake denominator
/// they read against. Forwarding is best-effort, so shedding is a correct outcome rather
/// than an error - but it is an *absorbed* failure, invisible until it is not, which is
/// exactly the category that needs to show up somewhere other than a `warn!` line. Transactions
/// counted here were accepted by this node's RPC and not delivered to a validator by that
/// attempt; [`ForwardDropReason`] documents which drops are final and which go back to the pool.
///
/// The overridden series is different in kind: it counts validator verdicts that contradicted
/// each other on one transaction, which is an integrity signal about the committee rather than
/// a resource decision by this node (issue #1167).
///
/// Associated functions rather than instance handles, matching the epoch manager's
/// `record_provider_fault_retry`: the emission sites are inside a spawned task that holds no
/// metrics handle, and late binding to the current recorder is what makes the counters
/// observable from a unit test.
pub(crate) struct ForwarderMetrics;

impl ForwarderMetrics {
    /// Register every forwarder series (shed, abandoned, demoted, requeued, one requeue-refused
    /// series per [`RequeueRefusal`], queued, one dropped series per [`ForwardDropReason`], and
    /// the rejection-overridden series) with the current recorder without recording an event.
    ///
    /// Called from `WorkerRpcForwarder::new`, which runs at epoch start, long after the CLI
    /// installs the global recorder. The reason to register eagerly is the same one [`init`]
    /// documents for the block-building counters: an absent series is indistinguishable from a
    /// broken exporter or a mistyped name, and a `rate()` over a series whose first sample is
    /// already nonzero renders no step, so a one-shot shed burst on an otherwise quiet node
    /// would stay invisible.
    pub(crate) fn init() {
        metrics::counter!(FORWARDED_BATCHES_SHED).increment(0);
        metrics::counter!(FORWARDED_TXNS_ABANDONED).increment(0);
        metrics::counter!(FORWARD_ENDPOINTS_DEMOTED).increment(0);
        metrics::counter!(FORWARD_ENDPOINT_PAUSES).increment(0);
        metrics::counter!(FORWARDED_TXNS_REQUEUED).increment(0);
        std::iter::once(RequeueRefusal::Unrecoverable)
            .chain(HandoffDropReason::ALL.map(RequeueRefusal::Pool))
            .for_each(|reason| {
                metrics::counter!(FORWARDED_TXNS_REQUEUE_REFUSED, "reason" => reason.label())
                    .increment(0);
            });
        metrics::counter!(FORWARDED_TXNS_QUEUED).increment(0);
        ForwardDropReason::ALL.iter().for_each(|reason| {
            metrics::counter!(FORWARDED_TXNS_DROPPED, "reason" => reason.label()).increment(0);
        });
        metrics::counter!(FORWARDED_REJECTIONS_OVERRIDDEN).increment(0);
    }

    /// Count one sealed batch dropped without being forwarded because every forward permit was
    /// already in flight (`MAX_CONCURRENT_FORWARDS`).
    ///
    /// Alertable on a sustained rate. An occasional shed means one committee RPC window was
    /// slow; a sustained one means this node is accepting transactions faster than it can hand
    /// them on, and the transactions it sheds are lost to the network unless resubmitted.
    pub(crate) fn record_batch_shed() {
        metrics::counter!(FORWARDED_BATCHES_SHED).increment(1);
    }

    /// Count transactions left unforwarded because their batch hit `FORWARD_BATCH_BUDGET`.
    ///
    /// Distinct from a shed batch: these belong to a batch that was admitted and partly
    /// forwarded, so a nonzero value means committee endpoints were slow enough that one batch
    /// could not be walked inside its budget.
    pub(crate) fn record_txns_abandoned(count: u64) {
        metrics::counter!(FORWARDED_TXNS_ABANDONED).increment(count);
    }

    /// Count endpoints demoted from forward admission after a connection-level send failure
    /// (issue #1145).
    ///
    /// A steady rate on one committee means an advertised endpoint is persistently dead: every
    /// cooldown expiry admits one probe batch against it and demotes it again. That is the
    /// intended containment, but the advertisement itself is the operator-actionable fault.
    pub(crate) fn record_endpoints_demoted(count: u64) {
        metrics::counter!(FORWARD_ENDPOINTS_DEMOTED).increment(count);
    }

    /// Count one pause of an endpoint that answered HTTP 429 or 503.
    ///
    /// A steady rate means this node forwards more than a validator's gateway admits from one
    /// client, or that a gateway is over its shared limits or has no worker ready.
    pub(crate) fn record_endpoint_paused() {
        metrics::counter!(FORWARD_ENDPOINT_PAUSES).increment(1);
    }

    /// Count transactions returned to the worker's own pool after their forward got no verdict
    /// (issue #1145). These are recovered, not lost: the batch builder repackages them on a
    /// later build. Pairs with [`Self::record_txns_abandoned`] and the `Unreached` label of
    /// [`Self::record_txns_dropped`], whose transactions are the ones this requeue rescues.
    pub(crate) fn record_txns_requeued(count: u64) {
        metrics::counter!(FORWARDED_TXNS_REQUEUED).increment(count);
    }

    /// Count one forwarded transaction the worker's own pool refused to take back, labeled by
    /// [`RequeueRefusal`]: a requeue after the forward got no verdict, or a retry after its
    /// inclusion window passed.
    ///
    /// Each one is a transaction this node accepted and now holds nowhere, so a sustained rate
    /// on `destination_full` or `spammer_exceeded_capacity` is alertable. `invalid` includes
    /// transactions another submission already executed, which are not lost.
    pub(crate) fn record_requeue_refused(reason: RequeueRefusal) {
        metrics::counter!(FORWARDED_TXNS_REQUEUE_REFUSED, "reason" => reason.label()).increment(1);
    }

    /// Count transactions handed to the forwarder, before any admission decision.
    ///
    /// The denominator the drop and abandon counters read against: without it a dashboard can
    /// see what was lost but not what fraction of the intake that loss is.
    pub(crate) fn record_txns_queued(count: u64) {
        metrics::counter!(FORWARDED_TXNS_QUEUED).increment(count);
    }

    /// Count transactions the forwarding pipeline gave up on, labeled by [`ForwardDropReason`].
    ///
    /// Every call site pairs with a `warn!` (or a documented silent no-op), so the counter is
    /// the dashboard-visible half of a loss the logs already describe: transactions counted
    /// here were accepted by this node's RPC and never delivered to a validator.
    pub(crate) fn record_txns_dropped(reason: ForwardDropReason, count: u64) {
        metrics::counter!(FORWARDED_TXNS_DROPPED, "reason" => reason.label()).increment(count);
    }

    /// Count one considered rejection that a later validator contradicted by accepting the
    /// same transaction (issue #1167).
    ///
    /// Alertable on a sustained rate. Honest validators share consensus state, so their
    /// verdicts on one transaction should agree; a rejection followed by an acceptance means
    /// the rejecting validator answered from divergent state or lied. A rare blip can be an
    /// honest race (the sender's account state moved between the two calls); a sustained rate,
    /// or any rate whose `rejected_by` log lines point at one validator, is a byzantine
    /// signal.
    pub(crate) fn record_rejection_overridden() {
        metrics::counter!(FORWARDED_REJECTIONS_OVERRIDDEN).increment(1);
    }
}

/// Counter names for `--forward-txs` submission forwarding (`crate::rpc_tx_forward`), kept next
/// to their only emission sites so registration and increments cannot drift apart.
const RPC_TX_FORWARDED: &str = "tn_reth.rpc_tx_forwarded_total";
const RPC_TX_FORWARD_TARGET_FAILURES: &str = "tn_reth.rpc_tx_forward_target_failures_total";

/// How one raw submission on a forwarding node ended.
///
/// Labels `tn_reth.rpc_tx_forwarded_total`, one series per outcome, all registered at zero by
/// [`RpcTxForwardMetrics::init`]. The four outcomes partition the submissions the forwarding
/// handler received.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RpcTxForwardOutcome {
    /// A target returned a transaction hash.
    Accepted,
    /// A target returned a JSON-RPC error, which the client received unchanged, or the request
    /// was too large to forward (a target answered HTTP 413, or the client's own size cap refused
    /// it) and the client received the oversized-request error. Expected traffic (nonce too low,
    /// already known, underpriced), but alertable when it climbs while `accepted` stays flat: a
    /// target that answers every request with an error (method not found on a port without the
    /// `eth` namespace) is never failed over.
    UpstreamError,
    /// The node's own checks refused the transaction before any target saw it.
    RejectedLocally,
    /// No target answered within the submission budget, and the client received the fixed
    /// unavailable error. Alertable: the node is refusing every submission while this lasts.
    Unavailable,
}

impl RpcTxForwardOutcome {
    /// Every variant, for zero-registration in [`RpcTxForwardMetrics::init`].
    ///
    /// Hand-maintained alongside the exhaustive match in [`Self::label`].
    const ALL: [Self; 4] =
        [Self::Accepted, Self::UpstreamError, Self::RejectedLocally, Self::Unavailable];

    /// The `outcome` label value this variant records under.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::UpstreamError => "upstream_error",
            Self::RejectedLocally => "rejected_locally",
            Self::Unavailable => "unavailable",
        }
    }
}

/// Why one forward attempt against one target ended without a JSON-RPC reply.
///
/// Labels `tn_reth.rpc_tx_forward_target_failures_total` together with the target's index.
/// Every such failure demotes the target and moves the submission to the next one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RpcTxForwardFailure {
    /// The target did not answer within the attempt timeout.
    Timeout,
    /// The connection failed, the target answered with a non-2xx status other than 413, or its
    /// body was oversized, empty or not JSON.
    Transport,
    /// The target answered 2xx with JSON that is not a JSON-RPC reply to the request: it does not
    /// parse as a response, carries another request's id, or its result is not a hash.
    Malformed,
}

impl RpcTxForwardFailure {
    /// Every variant, for zero-registration in [`RpcTxForwardMetrics::init`].
    ///
    /// Hand-maintained alongside the exhaustive match in [`Self::label`].
    const ALL: [Self; 3] = [Self::Timeout, Self::Transport, Self::Malformed];

    /// The `kind` label value this variant records under.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Transport => "transport",
            Self::Malformed => "malformed",
        }
    }
}

/// Metrics for `--forward-txs` submission forwarding (`crate::rpc_tx_forward`).
///
/// A target is labeled by its index in the configured list, never by its URL: the list is
/// private operator configuration, and a scrape endpoint is not. Associated functions rather
/// than instance handles, for the same late-binding reason as [`ForwarderMetrics`].
pub(crate) struct RpcTxForwardMetrics;

impl RpcTxForwardMetrics {
    /// Register every outcome series, and every failure series of each of the `target_count`
    /// targets, at zero.
    ///
    /// Called once when `RethEnv::new` builds the forwarder, after the CLI installed the
    /// global recorder, for the reason [`init`] gives.
    pub(crate) fn init(target_count: usize) {
        RpcTxForwardOutcome::ALL.iter().for_each(|outcome| {
            metrics::counter!(RPC_TX_FORWARDED, "outcome" => outcome.label()).increment(0);
        });
        (0..target_count).for_each(|index| {
            RpcTxForwardFailure::ALL.iter().for_each(|kind| {
                metrics::counter!(
                    RPC_TX_FORWARD_TARGET_FAILURES,
                    "target" => index.to_string(),
                    "kind" => kind.label()
                )
                .increment(0);
            });
        });
    }

    /// Count one submission by how it ended.
    pub(crate) fn record_outcome(outcome: RpcTxForwardOutcome) {
        metrics::counter!(RPC_TX_FORWARDED, "outcome" => outcome.label()).increment(1);
    }

    /// Count one failed attempt against the target at `index` in the configured list.
    ///
    /// The call site pairs with a `debug!` line carrying the error, which names the target by
    /// the same index.
    pub(crate) fn record_target_failure(index: usize, kind: RpcTxForwardFailure) {
        metrics::counter!(
            RPC_TX_FORWARD_TARGET_FAILURES,
            "target" => index.to_string(),
            "kind" => kind.label()
        )
        .increment(1);
    }
}

/// Report sampled reth database metrics (table sizes, page usage, freelist).
///
/// Intended as a pre-scrape hook for the prometheus metrics endpoint. Lives here to keep
/// reth-db types out of the node crate.
pub fn report_db_metrics(db: &RethDb) {
    use reth_db::database_metrics::DatabaseMetrics;
    db.report_metrics();
}

/// Gas spent by the epoch-boundary system calls together.
///
/// The committed calls the closing block issues to conclude the epoch, NOT every system call it
/// makes — see the README for what is excluded and why. Each call gets its own budget, so this
/// total is not the figure [`SYSTEM_CALL_GAS_LIMIT`] bounds; [`EPOCH_CLOSE_SYSTEM_CALL_GAS_USED`]
/// is.
const EPOCH_CLOSE_GAS_USED: &str = "tn_reth.epoch_close_gas_used";

/// Gas spent by one epoch-boundary system call, labelled by `call`.
///
/// The `call` label is closed over the calls an epoch-closing block can make
/// (`registry_migration`, `apply_incentives`, `apply_slashes`, `conclude_epoch`,
/// `record_base_fees`), so it adds no cardinality that grows with the chain.
const EPOCH_CLOSE_SYSTEM_CALL_GAS_USED: &str = "tn_reth.epoch_close_system_call_gas_used";

/// The per-call gas budget every epoch-boundary system call runs under.
///
/// A constant, published so a dashboard or alert expresses headroom as a ratio against the budget
/// the node actually compiled in rather than against a hardcoded 100000000.
const EPOCH_CLOSE_SYSTEM_CALL_GAS_LIMIT: &str = "tn_reth.epoch_close_system_call_gas_limit";

/// Gas one epoch-boundary system call may spend before the close logs a warning: four fifths of
/// [`SYSTEM_CALL_GAS_LIMIT`], or 80M gas.
///
/// A warning here is not an incident, it is lead time. [`SYSTEM_CALL_GAS_LIMIT`] participates in
/// consensus, so raising it is a lockstep fleet upgrade that has to be scheduled; a threshold
/// that only fired once the budget was gone would provide none.
///
/// `registry_migration` is the call the 100M headroom exists for — it walks every validator in one
/// shot — so it is the one that may legitimately trip this threshold, once, at the fork boundary.
/// The README's alert query excludes it for that reason.
const EPOCH_CLOSE_GAS_WARN_THRESHOLD: u64 = SYSTEM_CALL_GAS_LIMIT / 5 * 4;

/// The warning must land strictly before the halt it predicts, or it is not a warning.
///
/// A build error rather than a test: the threshold is derived from [`SYSTEM_CALL_GAS_LIMIT`], so
/// the only way to break the ordering is to edit this arithmetic, and that should not compile.
const _: () = assert!(EPOCH_CLOSE_GAS_WARN_THRESHOLD < SYSTEM_CALL_GAS_LIMIT);

/// Whether one call has crossed [`EPOCH_CLOSE_GAS_WARN_THRESHOLD`].
///
/// Split out from the recording so the boundary is testable without capturing a log line.
const fn is_thin_headroom(gas: u64) -> bool {
    gas >= EPOCH_CLOSE_GAS_WARN_THRESHOLD
}

/// The gas a call SPENT, before EIP-3529 refunds.
///
/// This is the quantity a gas limit bounds, and it is not what `ExecutionResult::gas_used`
/// carries. revm distinguishes `Gas::spent()` (`limit - remaining`) from `Gas::used()`
/// (`spent - refunded`), and `gas_used` is the latter. The refund is computed after execution and
/// capped at a fifth of the spend, so it never buys the call more room: a call that exhausts its
/// limit still halts, while reporting up to a fifth less than it spent.
///
/// Publishing `gas_used` would therefore slide the warning threshold with the refund. A call
/// earning the full refund reports four fifths of its spend, so the 80%-of-budget warning would
/// not fire until the spend reached the whole 100M — the halt the warning exists to predict. The
/// refundless case is just as wrong in the other direction: a `conclude_epoch` that exhausted its
/// budget would be published as 80M, the figure a dashboard reads as a fifth still to spare.
///
/// Saturating: two EVM gas figures cannot approach `u64::MAX`, but this runs on a path that is
/// fatal to the block, so a metric must not be a panic site there.
pub(crate) const fn gas_spent(gas_used: u64, gas_refunded: u64) -> u64 {
    gas_used.saturating_add(gas_refunded)
}

/// What each epoch-boundary system call spent, in the order the closing block issued them.
///
/// A list, not a field per call. The boundary's call set is not stable — two calls, then three
/// (#1012), then four (#1101), plus the legacy pre-fork pair and the one-shot fork migration — and
/// a fixed struct has to be re-typed for every change. A list absorbs a call that was added, one
/// that was skipped (`record_base_fees` issues nothing when no worker is EIP-1559), and the legacy
/// path's shorter sequence, with no type churn.
///
/// A call that did not run pushes nothing, so it leaves its series untouched rather than
/// publishing a zero that reads as "ran, and was free".
#[derive(Debug, Default)]
pub(crate) struct EpochCloseGas(Vec<(&'static str, u64)>);

impl EpochCloseGas {
    /// Record what one system call spent, under the `call` label it is published with.
    pub(crate) fn push(&mut self, call: &'static str, gas: u64) {
        self.0.push((call, gas));
    }

    /// Gas spent by every call that ran.
    ///
    /// Saturating: a handful of EVM gas figures cannot sum to anywhere near `u64::MAX`, but the
    /// total is a metric and must not be a panic site on a path that is fatal to the block.
    fn total(&self) -> u64 {
        self.0.iter().fold(0u64, |total, (_, gas)| total.saturating_add(*gas))
    }

    /// Whether no epoch-boundary system call was recorded.
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Record the gas an epoch-closing block's system calls spent, and warn on thin headroom.
///
/// Called once per epoch close from `TNBlockExecutor::finish`, after the boundary calls have
/// succeeded: a failed call aborts the block, so there is no partial epoch close to report gas
/// for. Every node runs that closing block, so the series is fleet-wide rather than
/// proposer-only, and it covers closing blocks re-executed while syncing — a replayed value is
/// still a true observation of what that epoch cost, which is what makes a `max_over_time` query
/// over these gauges meaningful. RPC re-execution of a sealed closing block does not call it
/// (`TNBlockExecutionCtx::replay`), so an RPC client cannot overwrite the gauges.
///
/// Publishes nothing at all when no call was recorded, rather than a zero total that would read
/// as a free boundary — the same rule the per-call series follows.
pub(crate) fn record_epoch_close_gas(gas: &EpochCloseGas) {
    if gas.is_empty() {
        return;
    }

    metrics::describe_gauge!(
        EPOCH_CLOSE_GAS_USED,
        "Gas spent by the epoch-boundary system calls together (not every system call of the \
         closing block)"
    );
    metrics::describe_gauge!(
        EPOCH_CLOSE_SYSTEM_CALL_GAS_USED,
        "Gas spent by each epoch-boundary system call, before EIP-3529 refunds"
    );
    metrics::describe_gauge!(
        EPOCH_CLOSE_SYSTEM_CALL_GAS_LIMIT,
        "Gas budget each epoch-boundary system call runs under"
    );

    metrics::gauge!(EPOCH_CLOSE_GAS_USED).set(gas.total() as f64);
    metrics::gauge!(EPOCH_CLOSE_SYSTEM_CALL_GAS_LIMIT).set(SYSTEM_CALL_GAS_LIMIT as f64);

    for &(call, spent) in &gas.0 {
        metrics::gauge!(EPOCH_CLOSE_SYSTEM_CALL_GAS_USED, "call" => call).set(spent as f64);

        if is_thin_headroom(spent) {
            warn!(
                target: "engine",
                call,
                gas_spent = spent,
                gas_limit = SYSTEM_CALL_GAS_LIMIT,
                "epoch-boundary system call is approaching its gas budget — exhausting it halts \
                 the chain at an epoch boundary",
            );
        }
    }
}

/// Counter of the blocks whose transactions, stored by batch position, were resolved, labeled by
/// where the batch was found (`source`).
const TX_BODY_RESOLVES: &str = "tn_reth.tx_body_resolves_total";

/// Counter of the blocks whose transactions, stored by batch position, could not be resolved,
/// labeled by why (`reason`). Alert on any nonzero value: the read returned an error, and every
/// later read of those transactions will until the packs are restored. `permit_timeout` is the
/// exception: the node's pack reads were all busy (a burst of RPC history reads), and the same
/// read answers once they are not.
const TX_BODY_RESOLVE_FAILURES: &str = "tn_reth.tx_body_resolve_failures_total";

/// Counter of the closed epochs' consensus packs the transaction resolver opened. Each open reads
/// about 4 MiB of bloom filters; a steady rate means history reads keep moving between more than
/// four epochs.
const TX_BODY_PACK_OPENS: &str = "tn_reth.tx_body_pack_opens_total";

/// Gauge of the bytes the decoded-batch cache holds, labeled by `part` (`recent`, `cold`).
const TX_BODY_CACHE_BYTES: &str = "tn_reth.tx_body_cache_bytes";

/// Histogram of the resolves that read a consensus pack, in seconds.
const TX_BODY_RESOLVE_SECONDS: &str = "tn_reth.tx_body_resolve_seconds";

/// Register the transaction resolver's series at zero, every label value of each labeled one.
/// Called from [`init`].
fn register_tx_body_series() {
    use crate::env::tx_bodies::{BatchSource, TxBodyErrorKind};

    for source in BatchSource::LABELS {
        metrics::counter!(TX_BODY_RESOLVES, "source" => source).increment(0);
    }
    for reason in TxBodyErrorKind::LABELS {
        metrics::counter!(TX_BODY_RESOLVE_FAILURES, "reason" => reason).increment(0);
    }
    metrics::counter!(TX_BODY_PACK_OPENS).increment(0);
    for part in ["recent", "cold"] {
        metrics::gauge!(TX_BODY_CACHE_BYTES, "part" => part).set(0.0);
    }
}

/// Count one block whose position rows were resolved from `source`.
pub(crate) fn record_tx_body_resolve(source: &'static str) {
    metrics::counter!(TX_BODY_RESOLVES, "source" => source).increment(1);
}

/// Count one block whose position rows failed to resolve, for `reason`.
pub(crate) fn record_tx_body_resolve_failure(reason: &'static str) {
    metrics::counter!(TX_BODY_RESOLVE_FAILURES, "reason" => reason).increment(1);
}

/// Count one closed-epoch pack the resolver opened.
pub(crate) fn record_tx_body_pack_open() {
    metrics::counter!(TX_BODY_PACK_OPENS).increment(1);
}

/// Set the bytes the decoded-batch cache's `part` holds.
pub(crate) fn set_tx_body_cache_bytes(part: &'static str, bytes: usize) {
    metrics::gauge!(TX_BODY_CACHE_BYTES, "part" => part).set(bytes as f64);
}

/// Record the time of one resolve that read a pack.
pub(crate) fn record_tx_body_resolve_seconds(elapsed: std::time::Duration) {
    metrics::histogram!(TX_BODY_RESOLVE_SECONDS).record(elapsed);
}

#[cfg(test)]
mod tests {
    use super::*;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshot};

    /// Block-building and expiry counters record their own events independently.
    #[test]
    fn test_metrics_register_and_update() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            // construct directly (not via the static) so handles bind to the local recorder
            let metrics = RethEnvMetrics::new_with_labels(Vec::<metrics::Label>::new());
            metrics.unrecoverable_txs_dropped_total.increment(2);
            metrics.record_txpool_expired_transactions(3);
            metrics.record_txpool_expired_transactions(0);
            metrics.record_txpool_expired_transactions(1);
        });

        let snapshot = snapshotter.snapshot().into_vec();
        let find = |name: &str| snapshot.iter().find(|(key, ..)| key.key().name() == name);

        assert!(matches!(
            find("tn_reth.unrecoverable_txs_dropped_total"),
            Some((_, _, _, DebugValue::Counter(2)))
        ));
        assert!(matches!(
            find("tn_reth.txpool_expired_txs_total"),
            Some((_, _, _, DebugValue::Counter(4)))
        ));
    }

    /// Construction alone must register every derive-based series at zero, with no event
    /// having happened.
    ///
    /// This is the property [`init`] relies on: a healthy node that never drops a transaction
    /// or falls behind the canonical-state broadcast still exports every counter, so
    /// `absent()` distinguishes "no events" from "exporter broken" and the first event
    /// renders as a step from zero rather than as a series that appears already nonzero.
    #[test]
    fn test_metrics_register_at_zero_without_any_event() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            // `new_with_labels` rather than `default()`: the derive caches `default()` in a
            // per-type `OnceLock`, so it would bind to whichever recorder ran first in this
            // process and make the assertion depend on test ordering
            let _metrics = RethEnvMetrics::new_with_labels(Vec::<metrics::Label>::new());
        });

        let snapshot = snapshotter.snapshot().into_vec();
        let find = |name: &str| snapshot.iter().find(|(key, ..)| key.key().name() == name);

        [
            "tn_reth.unrecoverable_txs_dropped_total",
            "tn_reth.canon_state_lagged_total",
            "tn_reth.canon_state_notifications_missed_total",
            "tn_reth.canon_state_resync_read_failures_total",
            "tn_reth.txpool_expired_txs_total",
        ]
        .into_iter()
        .for_each(|name| assert!(matches!(find(name), Some((_, _, _, DebugValue::Counter(0))))));
    }

    /// [`ForwarderMetrics::init`] must register every forwarder series at zero, and each record
    /// helper must move only its own series.
    ///
    /// The negative half matters as much as the positive one: a single mistyped counter name
    /// would still produce a nonzero series, so each assertion pins the other counter at the
    /// value `init` left it with.
    #[test]
    fn test_forwarder_metrics_register_at_zero_and_count_separately() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            ForwarderMetrics::init();
        });

        let snapshot = snapshotter.snapshot().into_vec();
        assert!(matches!(series(&snapshot, FORWARDED_BATCHES_SHED), DebugValue::Counter(0)));
        assert!(matches!(series(&snapshot, FORWARDED_TXNS_ABANDONED), DebugValue::Counter(0)));
        assert!(matches!(series(&snapshot, FORWARD_ENDPOINTS_DEMOTED), DebugValue::Counter(0)));
        assert!(matches!(series(&snapshot, FORWARD_ENDPOINT_PAUSES), DebugValue::Counter(0)));
        assert!(matches!(series(&snapshot, FORWARDED_TXNS_REQUEUED), DebugValue::Counter(0)));

        metrics::with_local_recorder(&recorder, || {
            ForwarderMetrics::record_batch_shed();
            ForwarderMetrics::record_batch_shed();
            ForwarderMetrics::record_txns_abandoned(7);
            ForwarderMetrics::record_endpoints_demoted(3);
            ForwarderMetrics::record_endpoint_paused();
            ForwarderMetrics::record_txns_requeued(5);
        });

        let snapshot = snapshotter.snapshot().into_vec();
        assert!(matches!(series(&snapshot, FORWARDED_BATCHES_SHED), DebugValue::Counter(2)));
        assert!(matches!(series(&snapshot, FORWARDED_TXNS_ABANDONED), DebugValue::Counter(7)));
        assert!(matches!(series(&snapshot, FORWARD_ENDPOINTS_DEMOTED), DebugValue::Counter(3)));
        assert!(matches!(series(&snapshot, FORWARD_ENDPOINT_PAUSES), DebugValue::Counter(1)));
        assert!(matches!(series(&snapshot, FORWARDED_TXNS_REQUEUED), DebugValue::Counter(5)));
    }

    /// [`ForwarderMetrics::init`] must register the queued base series and one dropped series
    /// per [`ForwardDropReason`] at zero, and a recorded drop must move only its own reason's
    /// series.
    ///
    /// The per-reason zero registrations carry the same weight as the unlabeled ones: a reason
    /// that only appears once it fires cannot be told apart from a mistyped label value, and
    /// its first `rate()` step is lost.
    #[test]
    fn test_forward_drop_reasons_register_at_zero_and_count_separately() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            ForwarderMetrics::init();
        });

        let snapshot = snapshotter.snapshot().into_vec();
        assert!(matches!(series(&snapshot, FORWARDED_TXNS_QUEUED), DebugValue::Counter(0)));
        ForwardDropReason::ALL.into_iter().for_each(|reason| {
            assert!(
                matches!(
                    reason_series(&snapshot, FORWARDED_TXNS_DROPPED, reason.label()),
                    DebugValue::Counter(0)
                ),
                "reason {} must be registered at zero by init",
                reason.label()
            );
        });

        metrics::with_local_recorder(&recorder, || {
            ForwarderMetrics::record_txns_queued(9);
            ForwarderMetrics::record_txns_dropped(ForwardDropReason::BatchShed, 3);
        });

        let snapshot = snapshotter.snapshot().into_vec();
        assert!(matches!(series(&snapshot, FORWARDED_TXNS_QUEUED), DebugValue::Counter(9)));
        assert!(matches!(
            reason_series(&snapshot, FORWARDED_TXNS_DROPPED, "batch_shed"),
            DebugValue::Counter(3)
        ));
        ForwardDropReason::ALL
            .into_iter()
            .filter(|reason| *reason != ForwardDropReason::BatchShed)
            .for_each(|reason| {
                assert!(
                    matches!(
                        reason_series(&snapshot, FORWARDED_TXNS_DROPPED, reason.label()),
                        DebugValue::Counter(0)
                    ),
                    "a batch_shed drop must not move the {} series",
                    reason.label()
                );
            });
    }

    /// [`ForwarderMetrics::init`] must register one requeue-refused series per
    /// [`RequeueRefusal`] at zero, and a recorded refusal must move only its own reason's series.
    #[test]
    fn test_requeue_refusals_register_at_zero_and_count_separately() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let reasons: Vec<RequeueRefusal> = std::iter::once(RequeueRefusal::Unrecoverable)
            .chain(HandoffDropReason::ALL.map(RequeueRefusal::Pool))
            .collect();

        metrics::with_local_recorder(&recorder, ForwarderMetrics::init);

        let snapshot = snapshotter.snapshot().into_vec();
        reasons.iter().for_each(|reason| {
            assert!(
                matches!(
                    reason_series(&snapshot, FORWARDED_TXNS_REQUEUE_REFUSED, reason.label()),
                    DebugValue::Counter(0)
                ),
                "reason {} must be registered at zero by init",
                reason.label()
            );
        });

        let full = RequeueRefusal::Pool(HandoffDropReason::DestinationFull);
        metrics::with_local_recorder(&recorder, || {
            ForwarderMetrics::record_requeue_refused(full);
            ForwarderMetrics::record_requeue_refused(full);
        });

        let snapshot = snapshotter.snapshot().into_vec();
        reasons.iter().for_each(|reason| {
            let expected = if *reason == full { 2 } else { 0 };
            assert!(
                matches!(
                    reason_series(&snapshot, FORWARDED_TXNS_REQUEUE_REFUSED, reason.label()),
                    DebugValue::Counter(count) if *count == expected
                ),
                "the {} series must read {expected}",
                reason.label()
            );
        });
    }

    /// [`init`] must register the retired-pool moved series and one dropped series per
    /// [`HandoffDropReason`] at zero, and a recorded refusal must move only its own reason's
    /// series.
    #[test]
    fn test_retired_pool_handoff_series_register_at_zero_and_count_separately() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, register_retired_pool_handoff_series);

        let snapshot = snapshotter.snapshot().into_vec();
        assert!(matches!(series(&snapshot, RETIRED_POOL_TXNS_MOVED), DebugValue::Counter(0)));
        HandoffDropReason::ALL.into_iter().for_each(|reason| {
            assert!(
                matches!(
                    reason_series(&snapshot, RETIRED_POOL_TXNS_DROPPED, reason.label()),
                    DebugValue::Counter(0)
                ),
                "reason {} must be registered at zero",
                reason.label()
            );
        });

        metrics::with_local_recorder(&recorder, || {
            record_retired_pool_txns_moved(5);
            record_retired_pool_txns_dropped(HandoffDropReason::DestinationFull, 2);
        });

        let snapshot = snapshotter.snapshot().into_vec();
        assert!(matches!(series(&snapshot, RETIRED_POOL_TXNS_MOVED), DebugValue::Counter(5)));
        assert!(matches!(
            reason_series(&snapshot, RETIRED_POOL_TXNS_DROPPED, "destination_full"),
            DebugValue::Counter(2)
        ));
        HandoffDropReason::ALL
            .into_iter()
            .filter(|reason| *reason != HandoffDropReason::DestinationFull)
            .for_each(|reason| {
                assert!(
                    matches!(
                        reason_series(&snapshot, RETIRED_POOL_TXNS_DROPPED, reason.label()),
                        DebugValue::Counter(0)
                    ),
                    "a destination_full refusal must not move the {} series",
                    reason.label()
                );
            });
    }

    /// A duplicate is a completed handoff; every other insertion error is a refusal.
    #[test]
    fn test_handoff_drop_reason_classifies_pool_errors() {
        assert_eq!(HandoffDropReason::from_kind(&PoolErrorKind::AlreadyImported), None);
        assert_eq!(
            HandoffDropReason::from_kind(&PoolErrorKind::DiscardedOnInsert),
            Some(HandoffDropReason::DestinationFull)
        );
        assert_eq!(
            HandoffDropReason::from_kind(&PoolErrorKind::ReplacementUnderpriced),
            Some(HandoffDropReason::ReplacementUnderpriced)
        );
    }

    /// [`register_invalid_tx_skip_series`] must register one skip series per
    /// [`InvalidTxSkipReason`] at zero, and a recorded skip must move only its own reason's
    /// series.
    ///
    /// Same property the forwarder drop series is held to: a reason that only appears once it
    /// fires cannot be told apart from a mistyped label value, and its first `rate()` step is
    /// lost.
    #[test]
    fn test_invalid_tx_skip_reasons_register_at_zero_and_count_separately() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            register_invalid_tx_skip_series();
        });

        let snapshot = snapshotter.snapshot().into_vec();
        InvalidTxSkipReason::ALL.into_iter().for_each(|reason| {
            assert!(
                matches!(
                    reason_series(&snapshot, INVALID_TXS_SKIPPED, reason.label()),
                    DebugValue::Counter(0)
                ),
                "reason {} must be registered at zero",
                reason.label()
            );
        });

        metrics::with_local_recorder(&recorder, || {
            record_invalid_tx_skipped(InvalidTxSkipReason::NonceTooLow);
            record_invalid_tx_skipped(InvalidTxSkipReason::NonceTooLow);
        });

        let snapshot = snapshotter.snapshot().into_vec();
        assert!(matches!(
            reason_series(&snapshot, INVALID_TXS_SKIPPED, "nonce_too_low"),
            DebugValue::Counter(2)
        ));
        InvalidTxSkipReason::ALL
            .into_iter()
            .filter(|reason| *reason != InvalidTxSkipReason::NonceTooLow)
            .for_each(|reason| {
                assert!(
                    matches!(
                        reason_series(&snapshot, INVALID_TXS_SKIPPED, reason.label()),
                        DebugValue::Counter(0)
                    ),
                    "a nonce_too_low skip must not move the {} series",
                    reason.label()
                );
            });
    }

    /// [`register_storage_walk_fallback_series`] registers one series per
    /// [`StorageWalkFallback`] at zero, and a recorded fallback moves only its own reason's.
    #[test]
    fn test_storage_walk_fallbacks_register_at_zero_and_count_separately() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, register_storage_walk_fallback_series);
        let snapshot = snapshotter.snapshot().into_vec();
        StorageWalkFallback::ALL.into_iter().for_each(|reason| {
            assert!(
                matches!(
                    reason_series(&snapshot, STORAGE_WALK_FALLBACKS, reason.label()),
                    DebugValue::Counter(0)
                ),
                "reason {} must be registered at zero",
                reason.label()
            );
        });

        metrics::with_local_recorder(&recorder, || {
            record_storage_walk_fallback(StorageWalkFallback::SmallTrie);
            record_storage_walk_fallback(StorageWalkFallback::SmallTrie);
        });
        let snapshot = snapshotter.snapshot().into_vec();
        StorageWalkFallback::ALL.into_iter().for_each(|reason| {
            let expected = if reason == StorageWalkFallback::SmallTrie { 2 } else { 0 };
            assert!(
                matches!(
                    reason_series(&snapshot, STORAGE_WALK_FALLBACKS, reason.label()),
                    DebugValue::Counter(n) if *n == expected
                ),
                "reason {} must read {expected}",
                reason.label()
            );
        });
    }

    /// [`register_walk_split_series`] registers both split counters at zero; each record moves only
    /// its own, and a block with no composed storage root records nothing.
    #[test]
    fn test_walk_splits_register_at_zero_and_count_separately() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let counts = || {
            let snapshot = snapshotter.snapshot().into_vec();
            [ACCOUNT_WALK_SPLITS, STORAGE_WALK_SPLITS].map(|name| {
                snapshot
                    .iter()
                    .find(|(key, ..)| key.key().name() == name)
                    .map(|(.., value)| match value {
                        DebugValue::Counter(n) => *n,
                        other => panic!("{name} is not a counter: {other:?}"),
                    })
                    .unwrap_or_else(|| panic!("{name} not registered"))
            })
        };
        metrics::with_local_recorder(&recorder, register_walk_split_series);
        assert_eq!(counts(), [0, 0]);

        metrics::with_local_recorder(&recorder, || {
            record_account_walk_split();
            record_storage_walk_splits(0);
        });
        assert_eq!(counts(), [1, 0]);
        // a snapshot reads each counter's increments since the last one
        metrics::with_local_recorder(&recorder, || record_storage_walk_splits(3));
        assert_eq!(counts(), [0, 3]);
    }

    /// [`register_account_walk_fallback_series`] registers one series per
    /// [`AccountWalkFallback`] at zero, and a recorded fallback moves only its own reason's.
    #[test]
    fn test_account_walk_fallbacks_register_at_zero_and_count_separately() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, register_account_walk_fallback_series);
        let snapshot = snapshotter.snapshot().into_vec();
        AccountWalkFallback::ALL.into_iter().for_each(|reason| {
            assert!(
                matches!(
                    reason_series(&snapshot, ACCOUNT_WALK_FALLBACKS, reason.label()),
                    DebugValue::Counter(0)
                ),
                "reason {} must be registered at zero",
                reason.label()
            );
        });

        metrics::with_local_recorder(&recorder, || {
            record_account_walk_fallback(AccountWalkFallback::Shape);
            record_account_walk_fallback(AccountWalkFallback::Shape);
        });
        let snapshot = snapshotter.snapshot().into_vec();
        AccountWalkFallback::ALL.into_iter().for_each(|reason| {
            let expected = if reason == AccountWalkFallback::Shape { 2 } else { 0 };
            assert!(
                matches!(
                    reason_series(&snapshot, ACCOUNT_WALK_FALLBACKS, reason.label()),
                    DebugValue::Counter(n) if *n == expected
                ),
                "reason {} must read {expected}",
                reason.label()
            );
        });
    }

    /// [`register_parallel_root_task_failure_series`] registers one series per
    /// [`ParallelRootTaskFailure`] at zero, and a recorded failure moves only its own reason's.
    #[test]
    fn test_parallel_root_task_failures_register_at_zero_and_count_separately() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, register_parallel_root_task_failure_series);
        let snapshot = snapshotter.snapshot().into_vec();
        ParallelRootTaskFailure::ALL.into_iter().for_each(|reason| {
            assert!(
                matches!(
                    reason_series(&snapshot, PARALLEL_ROOT_TASK_FAILURES, reason.label()),
                    DebugValue::Counter(0)
                ),
                "reason {} must be registered at zero",
                reason.label()
            );
        });

        metrics::with_local_recorder(&recorder, || {
            record_parallel_root_task_failure(ParallelRootTaskFailure::TipMoved);
            record_parallel_root_task_failure(ParallelRootTaskFailure::TipMoved);
        });
        let snapshot = snapshotter.snapshot().into_vec();
        ParallelRootTaskFailure::ALL.into_iter().for_each(|reason| {
            let expected = if reason == ParallelRootTaskFailure::TipMoved { 2 } else { 0 };
            assert!(
                matches!(
                    reason_series(&snapshot, PARALLEL_ROOT_TASK_FAILURES, reason.label()),
                    DebugValue::Counter(n) if *n == expected
                ),
                "reason {} must read {expected}",
                reason.label()
            );
        });
    }

    /// [`InvalidTxSkipReason::classify`] must map each named cause to its own label and
    /// everything else - including an error that exposes no [`InvalidTransaction`] - to
    /// [`InvalidTxSkipReason::Other`].
    #[test]
    fn test_invalid_tx_skip_reason_classification() {
        assert_eq!(
            InvalidTxSkipReason::classify(&InvalidTransaction::NonceTooLow { tx: 1, state: 2 }),
            InvalidTxSkipReason::NonceTooLow
        );
        assert_eq!(
            InvalidTxSkipReason::classify(&InvalidTransaction::NonceTooHigh { tx: 9, state: 2 }),
            InvalidTxSkipReason::NonceTooHigh
        );
        assert_eq!(
            InvalidTxSkipReason::classify(&InvalidTransaction::LackOfFundForMaxFee {
                fee: Box::default(),
                balance: Box::default(),
            }),
            InvalidTxSkipReason::InsufficientFunds
        );
        assert_eq!(
            InvalidTxSkipReason::classify(&InvalidTransaction::GasPriceLessThanBasefee),
            InvalidTxSkipReason::FeeCapBelowBaseFee
        );
        assert_eq!(
            InvalidTxSkipReason::classify(&InvalidTransaction::RejectCallerWithCode),
            InvalidTxSkipReason::Other
        );
        assert_eq!(InvalidTxSkipReason::classify(&OpaqueTxError), InvalidTxSkipReason::Other);
    }

    /// An invalid-transaction error that exposes no underlying [`InvalidTransaction`],
    /// exercising the unclassifiable branch of [`InvalidTxSkipReason::classify`].
    #[derive(Debug)]
    struct OpaqueTxError;

    impl std::fmt::Display for OpaqueTxError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("opaque invalid-transaction error")
        }
    }

    impl std::error::Error for OpaqueTxError {}

    impl InvalidTxError for OpaqueTxError {
        fn as_invalid_tx_err(&self) -> Option<&InvalidTransaction> {
            None
        }
    }

    /// One series of a [`DebuggingRecorder`] snapshot, looked up by metric name.
    ///
    /// A free function rather than the closures the two tests above use, because this one is
    /// called against two different snapshots: it has to borrow from its argument rather than
    /// from a captured binding, and a closure cannot express that lifetime. Returning an owned
    /// value instead is not an option either, since `DebugValue` is not `Clone`.
    fn series<'a>(
        snapshot: &'a [(
            metrics_util::CompositeKey,
            Option<metrics::Unit>,
            Option<metrics::SharedString>,
            DebugValue,
        )],
        name: &str,
    ) -> &'a DebugValue {
        snapshot
            .iter()
            .find(|(key, ..)| key.key().name() == name)
            .map(|(.., value)| value)
            .unwrap_or_else(|| panic!("metric {name} not registered without an event"))
    }

    /// The series of a `reason`-labeled counter for one label value.
    ///
    /// [`series`] cannot serve here: all reasons share the metric name, so a name-only lookup
    /// returns whichever series the snapshot happens to list first.
    fn reason_series<'a>(
        snapshot: &'a [(
            metrics_util::CompositeKey,
            Option<metrics::Unit>,
            Option<metrics::SharedString>,
            DebugValue,
        )],
        name: &str,
        reason: &str,
    ) -> &'a DebugValue {
        snapshot
            .iter()
            .find(|(key, ..)| {
                key.key().name() == name
                    && key.key().labels().any(|l| l.key() == "reason" && l.value() == reason)
            })
            .map(|(.., value)| value)
            .unwrap_or_else(|| panic!("{name} series for reason {reason} not registered"))
    }

    /// Read one gauge out of a snapshot, selecting by `call` label when one is given.
    ///
    /// Generic over the description slot so the recorder's own string type never has to be named
    /// here.
    fn gauge<D>(
        snapshot: &[(metrics_util::CompositeKey, Option<metrics::Unit>, D, DebugValue)],
        name: &str,
        call: Option<&str>,
    ) -> Option<f64> {
        snapshot
            .iter()
            .find(|(key, ..)| {
                key.key().name() == name
                    && call.is_none_or(|call| {
                        key.key().labels().any(|l| l.key() == "call" && l.value() == call)
                    })
            })
            .and_then(|(.., value)| match value {
                DebugValue::Gauge(g) => Some(g.0),
                DebugValue::Counter(_) | DebugValue::Histogram(_) => None,
            })
    }

    /// Record the given calls under a local recorder and return the snapshot.
    fn record(calls: &[(&'static str, u64)]) -> Snapshot {
        let mut gas = EpochCloseGas::default();
        for &(call, spent) in calls {
            gas.push(call, spent);
        }

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || record_epoch_close_gas(&gas));
        snapshotter.snapshot()
    }

    /// A successful call's spend is its `gas_used` plus the refund it earned.
    ///
    /// The whole point of [`gas_spent`]: `ExecutionResult::gas_used` is already net of the refund,
    /// and these gauges have to publish the figure the budget bounds. Returning `gas_used` here
    /// would understate a call's budget consumption by up to a fifth.
    #[test]
    fn test_gas_spent_adds_the_refund_back() {
        // the worst case: a full EIP-3529 refund on a call that exhausted its budget
        assert_eq!(
            gas_spent(80_000_000, 20_000_000),
            SYSTEM_CALL_GAS_LIMIT,
            "spend is used + refunded"
        );
        assert_eq!(gas_spent(21_000, 0), 21_000, "no refund leaves the figure unchanged");
    }

    #[test]
    fn test_records_a_series_per_call_plus_the_total_and_the_budget() {
        let snapshot = record(&[
            ("apply_incentives", 1_000),
            ("apply_slashes", 2_000),
            ("conclude_epoch", 3_000),
            ("record_base_fees", 4_000),
        ])
        .into_vec();

        assert_eq!(
            gauge(&snapshot, EPOCH_CLOSE_GAS_USED, None),
            Some(10_000.0),
            "the total gauge must sum every call that ran"
        );
        assert_eq!(
            gauge(&snapshot, EPOCH_CLOSE_SYSTEM_CALL_GAS_LIMIT, None),
            Some(SYSTEM_CALL_GAS_LIMIT as f64),
            "the budget gauge must publish the compiled-in limit"
        );

        for (call, expected) in [
            ("apply_incentives", 1_000.0),
            ("apply_slashes", 2_000.0),
            ("conclude_epoch", 3_000.0),
            ("record_base_fees", 4_000.0),
        ] {
            assert_eq!(
                gauge(&snapshot, EPOCH_CLOSE_SYSTEM_CALL_GAS_USED, Some(call)),
                Some(expected),
                "call={call} gas"
            );
        }
    }

    /// A skipped call must leave its series absent, not publish a zero.
    ///
    /// `record_base_fees` is the live case: a closing block with no EIP-1559 worker issues no
    /// system call at all. `registry_migration` is the other, on every close but one.
    #[test]
    fn test_a_call_that_did_not_run_publishes_no_series() {
        let snapshot = record(&[("apply_incentives", 2_000), ("conclude_epoch", 3_000)]).into_vec();

        for absent in ["registry_migration", "apply_slashes", "record_base_fees"] {
            assert!(
                gauge(&snapshot, EPOCH_CLOSE_SYSTEM_CALL_GAS_USED, Some(absent)).is_none(),
                "a skipped call ({absent}) must not publish a zero"
            );
        }
        assert_eq!(
            gauge(&snapshot, EPOCH_CLOSE_SYSTEM_CALL_GAS_USED, Some("conclude_epoch")),
            Some(3_000.0),
            "the calls that ran must still be recorded"
        );
    }

    /// The same rule applied to the aggregate gauges: no observation, no series.
    ///
    /// A zero total would read as an epoch boundary that concluded for free, which is exactly the
    /// misreading the per-call rule above exists to prevent.
    #[test]
    fn test_a_close_that_recorded_nothing_publishes_nothing() {
        let snapshot = record(&[]).into_vec();
        assert!(snapshot.is_empty(), "an empty close must publish no series at all: {snapshot:?}");
    }

    /// Pin the warning boundary itself, not just the constant's arithmetic.
    ///
    /// The warning is the only signal that fires without a dashboard, so an inverted or deleted
    /// comparison has to fail a test. Asserting on the constant alone would catch neither. (That
    /// the threshold sits below the budget at all is a build-time assertion, not a test.)
    ///
    /// The literal is deliberate: raising [`SYSTEM_CALL_GAS_LIMIT`] should break this test, since
    /// the README quotes both figures in its alert query.
    #[test]
    fn test_warn_fires_at_four_fifths_of_the_budget_and_not_below() {
        assert_eq!(EPOCH_CLOSE_GAS_WARN_THRESHOLD, 80_000_000);

        assert!(!is_thin_headroom(0), "an idle boundary must not warn");
        assert!(
            !is_thin_headroom(EPOCH_CLOSE_GAS_WARN_THRESHOLD - 1),
            "one gas below the threshold must not warn"
        );
        assert!(is_thin_headroom(EPOCH_CLOSE_GAS_WARN_THRESHOLD), "the threshold itself must warn");
        assert!(is_thin_headroom(SYSTEM_CALL_GAS_LIMIT), "an exhausted budget must warn");
    }

    /// Recording twice in one process must reach the recorder installed for the second close.
    ///
    /// This is the ordering hazard that rules out the `Metrics` derive for these gauges: handles
    /// cached by `Default::default()` bind to whichever recorder ran first, so the second close
    /// would land in the first recorder and this snapshot would come back empty.
    #[test]
    fn test_a_second_close_binds_to_the_live_recorder() {
        let first = record(&[("apply_incentives", 1), ("conclude_epoch", 1)]).into_vec();
        let second = record(&[("apply_incentives", 2_000), ("conclude_epoch", 3_000)]).into_vec();

        assert_eq!(gauge(&first, EPOCH_CLOSE_GAS_USED, None), Some(2.0));
        assert_eq!(
            gauge(&second, EPOCH_CLOSE_GAS_USED, None),
            Some(5_000.0),
            "the second close must be recorded against the recorder installed for it"
        );
    }
}
