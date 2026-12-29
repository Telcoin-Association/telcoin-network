//! Database for storing [`EpochRecord`] and [`EpochCertificate`] data.
//!
//! Two log files are maintained:
//! - A records file containing [`EpochRecord`] entries, indexed by epoch number (position index)
//!   and by digest (hash index).
//! - A certs file containing [`EpochCertificate`] entries, indexed by digest only.
//!
//! ## Where things are
//! - `EpochRecordDb`: the handle; `run_db_loop` is its actor thread.
//! - Validation: `EpochRecordValidation`, `epoch_committee_valid`, `validate_record_against_anchor`
//!   and `CertifiedRecordError`.
//! - `impl EpochRecordDb`: the API.
//! - `impl Inner`: the two logs: open, recovery, appends and reads.
//! - `EpochDbError` and the bundle helpers (`write_bounded_pack`, `append_bundle_increment`), then
//!   `mod test`.

use std::{
    collections::HashSet,
    error::Error,
    fmt::Display,
    future::Future,
    hash::BuildHasherDefault,
    io,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread::JoinHandle,
    time::Duration,
};

use parking_lot::Mutex;
use tn_types::{BlsPublicKey, Epoch, EpochCertificate, EpochDigest, EpochRecord, B256};
use tokio::sync::{
    mpsc::{self, Receiver, Sender},
    oneshot,
};
use tracing::{debug, error, warn};

use crate::{
    archive::{
        data_file::create_dir_synced,
        digest_index::HdxIndex,
        error::{fetch::FetchError, load_header::LoadHeaderError, open::OpenError},
        fxhasher::FxHasher,
        index::Index as _,
        pack::{DataHeader, Pack, PackCompression, DATA_HEADER_BYTES},
        position_index::index::PositionIndex,
    },
    consensus_pack::fetch_error_is_absent,
};

/// Current version of the epoch pack file.
const EPOCH_PACK_VERSION: u16 = 0;

/// Interval between lookups in the bounded waits [`EpochRecordDb::cert_by_digest_with_timeout`]
/// and [`EpochRecordDb::certified_record_by_epoch_with_timeout`].
const POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Where the actor returns its verdict on one write, to the caller that sent it.
type WriteReply = oneshot::Sender<Result<(), EpochDbError>>;

enum EpochDbMessage {
    /// Save a "dummy" epoch 0 [`EpochRecord`] without a certificate.
    SaveDummy0Record(EpochRecord, WriteReply),
    /// Save an [`EpochRecord`] without a certificate.
    SaveRecord(EpochRecord, WriteReply),
    /// Save an [`EpochRecord`] and its corresponding [`EpochCertificate`].
    /// If the record is already stored, only the certificate is saved.
    Save(EpochRecord, EpochCertificate, WriteReply),
    /// Save an [`EpochCertificate`] keyed by its record digest.
    SaveCertificate(EpochDigest, EpochCertificate, WriteReply),
    /// Retrieve an [`EpochRecord`] by epoch number.
    RecordByEpoch(Epoch, oneshot::Sender<Option<EpochRecord>>),
    /// Retrieve an [`EpochRecord`] by epoch number without collapsing storage failures into
    /// absence: `Ok(None)` only when the record is genuinely not stored.
    TryRecordByEpoch(Epoch, oneshot::Sender<Result<Option<EpochRecord>, FetchError>>),
    /// Retrieve an [`EpochRecord`] by its digest.
    RecordByDigest(EpochDigest, oneshot::Sender<Option<EpochRecord>>),
    /// Retrieve an [`EpochCertificate`] by its epoch_hash digest.
    CertByDigest(EpochDigest, oneshot::Sender<Option<EpochCertificate>>),
    /// Retrieve an [`EpochCertificate`] by its epoch_hash digest without collapsing storage
    /// failures into absence: `Ok(None)` only when no certificate is stored for the digest.
    TryCertByDigest(EpochDigest, oneshot::Sender<Result<Option<EpochCertificate>, FetchError>>),
    /// Retrieve an [`EpochRecord`] and its certificate (if stored) by epoch number in one turn,
    /// so the caller pays a single actor round trip instead of a record read followed by a
    /// separate cert read.
    EpochByNumber(Epoch, oneshot::Sender<Option<(EpochRecord, Option<EpochCertificate>)>>),
    /// Retrieve an [`EpochRecord`] and its certificate (if stored) by record digest in one turn,
    /// so the caller pays a single actor round trip instead of a record read followed by a
    /// separate cert read.
    EpochByHash(EpochDigest, oneshot::Sender<Option<(EpochRecord, Option<EpochCertificate>)>>),
    /// Retrieve what a downloaded record for the given epoch is checked against, in one turn, so
    /// that no save comes between the anchor and the answer to how certain it is.
    AnchorFor(Epoch, oneshot::Sender<Option<RecordAnchor>>),
    /// True if the database contains a record for the given epoch number.
    ContainsEpoch(Epoch, oneshot::Sender<bool>),
    /// True if the database contains a dummy record for the given epoch 0.
    ContainsDummyEpoch0(oneshot::Sender<bool>),
    /// True if the database contains a record with the given digest.
    ContainsRecordDigest(EpochDigest, oneshot::Sender<bool>),
    /// Return the latest (highest epoch) [`EpochRecord`] stored, if any.
    LatestRecord(oneshot::Sender<Option<EpochRecord>>),
    /// Return the first epoch in `0..tip` whose record or certificate is not yet stored,
    /// resuming from (and advancing) the actor's contiguous-certified-prefix watermark.
    FirstMissingHistoricalCert(Epoch, oneshot::Sender<Option<Epoch>>),
    /// Flush all pending writes to disk.
    Persist(oneshot::Sender<Result<(), EpochDbError>>),
    Shutdown,
    /// Async shutdown: clean-close the DB, then confirm on the channel (an async drop, so callers
    /// avoid the blocking thread join in `Drop`).
    AsyncShutdown(oneshot::Sender<()>),
}

/// What this node checks a downloaded [`EpochRecord`] against (see [`Inner::anchor_for`]).
#[derive(Debug)]
struct RecordAnchor {
    /// The parent hash the record must name.
    parent_hash: EpochDigest,
    /// The committee the record's own must be compatible with.
    committee: Vec<BlsPublicKey>,
    /// Whether this is the genesis committee or comes from a record whose certificate this node
    /// holds, rather than from this node's own uncertified record.
    certified: bool,
}

/// Handle to the epoch records database.
///
/// Operations are dispatched to a background thread that owns the file handles. Every write
/// waits for the thread's verdict on it, so each caller learns the outcome of its own write and
/// never another's: the handle is shared (the epoch-close path, the vote collector and state-sync
/// write through it concurrently), and a failure reported to whichever caller looked next could
/// leave the writer believing its record saved. `persist` is the durability barrier for what has
/// been written: it reports the flush's own failure.
#[derive(Debug, Clone)]
pub struct EpochRecordDb {
    /// Channel to send commands to the background thread.
    tx: Sender<EpochDbMessage>,
    /// Join handle for the background thread running commands.
    handle: Arc<Mutex<Option<JoinHandle<()>>>>,
    /// Vector to map epochs to the last consensus header number.
    /// Used for quickly deducing an epoch for a given consensus header number. Built from the
    /// stored records at open, then extended by the database's thread as records are stored.
    final_numbers: Arc<Mutex<Vec<u64>>>,
    /// Set the first time a read wrapper sees the actor's channel closed, so a dead actor is
    /// logged once per handle rather than on every poll (`cert_by_digest_with_timeout` polls
    /// every 200 ms).
    dead_logged: Arc<AtomicBool>,
}

fn run_db_loop(
    mut inner: Inner,
    mut rx: Receiver<EpochDbMessage>,
    final_numbers: Arc<Mutex<Vec<u64>>>,
) {
    // An async shutdown stashes its confirmation here so it can be sent AFTER the clean-close
    // below.
    let mut async_confirm: Option<oneshot::Sender<()>> = None;
    // Note, that code called in this thread should NEVER panic since that will orphan the db
    // files. This is acceptable since panic should never occur in properly written Inner code.
    while let Some(msg) = rx.blocking_recv() {
        match msg {
            // Each write's verdict goes back to its own caller (see `EpochRecordDb`); every
            // failure is also logged here.
            EpochDbMessage::SaveDummy0Record(record, tx) => {
                let res = inner.save_dummy_epoch0(record);
                if let Err(e) = &res {
                    error!(target: "epoch-db", %e, "failed to save dummy epoch 0 record");
                }
                let _ = tx.send(res);
            }
            EpochDbMessage::SaveRecord(record, tx) => {
                let res = inner.save_record(record);
                if let Err(e) = &res {
                    error!(target: "epoch-db", %e, "failed to save epoch record");
                }
                // Whatever the outcome: a save can store its record and still fail (its
                // certificate), and the routing follows what is stored.
                sync_routing(&mut inner, &final_numbers);
                let _ = tx.send(res);
            }
            EpochDbMessage::Save(record, cert, tx) => {
                let res = inner.save(record, cert);
                if let Err(e) = &res {
                    error!(target: "epoch-db", %e, "failed to save epoch record and certificate");
                }
                sync_routing(&mut inner, &final_numbers);
                let _ = tx.send(res);
            }
            EpochDbMessage::SaveCertificate(digest, cert, tx) => {
                let res = inner.save_certificate(digest, cert);
                if let Err(e) = &res {
                    error!(target: "epoch-db", %e, "failed to save epoch certificate");
                }
                let _ = tx.send(res);
            }
            EpochDbMessage::RecordByEpoch(epoch, tx) => {
                let _ = tx.send(inner.record_by_epoch(epoch));
            }
            EpochDbMessage::TryRecordByEpoch(epoch, tx) => {
                let _ = tx.send(inner.try_record_by_epoch(epoch));
            }
            EpochDbMessage::RecordByDigest(digest, tx) => {
                let _ = tx.send(inner.record_by_digest(digest));
            }
            EpochDbMessage::CertByDigest(digest, tx) => {
                let _ = tx.send(inner.cert_by_digest(digest));
            }
            EpochDbMessage::TryCertByDigest(digest, tx) => {
                let _ = tx.send(inner.try_cert_by_digest(digest));
            }
            EpochDbMessage::EpochByNumber(epoch, tx) => {
                // Resolve record and cert in one actor turn: an atomic snapshot with no save
                // interleaving between the two reads. Same failure-collapsing semantics as the
                // separate `RecordByEpoch`/`CertByDigest` arms.
                let result = match inner.record_by_epoch(epoch) {
                    Some(record) => {
                        let cert = inner.cert_by_digest(record.digest());
                        Some((record, cert))
                    }
                    None => None,
                };
                let _ = tx.send(result);
            }
            EpochDbMessage::EpochByHash(hash, tx) => {
                // Same single-turn atomic snapshot as `EpochByNumber`, keyed by record digest.
                let result = match inner.record_by_digest(hash) {
                    Some(record) => {
                        let cert = inner.cert_by_digest(record.digest());
                        Some((record, cert))
                    }
                    None => None,
                };
                let _ = tx.send(result);
            }
            EpochDbMessage::AnchorFor(epoch, tx) => {
                let _ = tx.send(inner.anchor_for(epoch));
            }
            EpochDbMessage::ContainsEpoch(epoch, tx) => {
                let _ = tx.send(inner.contains_epoch(epoch));
            }
            EpochDbMessage::ContainsDummyEpoch0(tx) => {
                let _ = tx.send(inner.contains_dummy_epoch0());
            }
            EpochDbMessage::ContainsRecordDigest(digest, tx) => {
                let _ = tx.send(inner.contains_record_digest(digest));
            }
            EpochDbMessage::LatestRecord(tx) => {
                let _ = tx.send(inner.latest_record());
            }
            EpochDbMessage::FirstMissingHistoricalCert(tip_epoch, tx) => {
                let _ = tx.send(inner.first_missing_historical_cert(tip_epoch));
            }
            EpochDbMessage::Persist(tx) => {
                let _ = tx.send(inner.persist());
            }
            EpochDbMessage::Shutdown => break,
            EpochDbMessage::AsyncShutdown(tx) => {
                // Confirm AFTER the clean-close below so `close().await` returns only once the DB
                // is fully sealed.
                async_confirm = Some(tx);
                break;
            }
        }
    }
    // Clean-close: persist, then seal the epochs + certs packs. Do it before confirming an async
    // shutdown; it also runs for the sync `Shutdown` and channel-closed paths (the sync `Drop`'s
    // `join()` waits on this return).
    inner.close();
    if let Some(tx) = async_confirm {
        let _ = tx.send(());
    }
}

/// Extend the by-number routing `finals` to every epoch the database stores, each from its stored
/// (first-write-wins) record, read with [`Inner::try_record_by_epoch`]'s checks.
/// [`EpochRecordDb::open`] builds the routing with it, and [`sync_routing`] extends it after every
/// save. It stops at the first stored epoch whose record does not read back, naming it, rather than
/// leave a hole: a number past there routes to that epoch. Records are stored contiguously in epoch
/// order, so the routing stays sorted.
fn extend_routing(inner: &mut Inner, finals: &mut Vec<u64>) -> Result<(), EpochDbError> {
    let stored_end = inner.start_epoch as usize + inner.epoch_idx.len();
    if finals.is_empty() {
        // Epochs before the first stored one route to it.
        finals.resize(inner.start_epoch as usize, 0);
    }
    while finals.len() < stored_end {
        let epoch = finals.len() as Epoch;
        let record = inner
            .try_record_by_epoch(epoch)
            .and_then(|record| record.ok_or(FetchError::NotFound))
            .map_err(EpochDbError::unreadable(format!("epoch {epoch}'s record")))?;
        finals.push(record.final_consensus.number);
    }
    Ok(())
}

/// [`extend_routing`], run on the database's thread after every record save, whatever its outcome
/// (a save can store its record and then fail on its certificate), before the writer hears back:
/// so a stored record is routed by then, a refused one never is, and the routing never has a gap.
/// A record that does not read back is logged and the routing stops before it; the next save tries
/// again.
fn sync_routing(inner: &mut Inner, final_numbers: &Mutex<Vec<u64>>) {
    if let Err(e) = extend_routing(inner, &mut final_numbers.lock()) {
        error!(target: "epoch-db", %e, "stored epoch record unreadable; routing stops before it");
    }
}

impl Drop for EpochRecordDb {
    fn drop(&mut self) {
        if Arc::strong_count(&self.handle) == 1 {
            // Reaching this with a live handle means close() was NOT used: a correct close().await
            // already took the handle, so the block below is skipped. Drop is the safety net; the
            // proper async path is close().await.
            if let Some(handle) = self.handle.lock().take() {
                warn!(target: "epoch-db", "EpochRecordDb dropped without calling close(); sealing as a fallback");
                if self.tx.try_send(EpochDbMessage::Shutdown).is_err() {
                    // Full bounded channel — detach. The actor clean-closes when the last Sender
                    // drops; only the synchronous "sealed on return" wait is lost, and only on this
                    // misuse path.
                    error!(target: "epoch-db", "Failed to send shutdown message to EpochRecordDb (should be using close())");
                    return;
                }
                let join = move || {
                    if let Err(e) = handle.join() {
                        error!(target: "epoch-db", ?e, "Failed to join epoch records thread");
                    }
                };
                // Never block a multi-threaded runtime worker on the clean-close fsyncs: offload
                // the join to the blocking pool. On a current-thread runtime
                // (nothing else to starve) or no runtime, a synchronous join keeps
                // "sealed on return" for callers/tests that drop then immediately
                // reopen. `close().await` is still the intended path.
                match tokio::runtime::Handle::try_current() {
                    Ok(rt) if rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                        rt.spawn_blocking(join);
                    }
                    _ => join(),
                }
            }
        }
    }
}

/// Outcome of validating a downloaded [`EpochRecord`] and [`EpochCertificate`] against the
/// locally-trusted committee for the requested epoch.
///
/// A downloaded record is never trusted on the strength of its own embedded committee: it must
/// be anchored to the committee the local node already trusts for that epoch. This is the single
/// result type shared by the state-sync ingest path and the failed-quorum recovery path so
/// neither can accept a record under weaker rules than the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EpochRecordValidation {
    /// The record is anchored to the locally-trusted committee, has the expected parent hash, and
    /// carries a super-quorum certificate from that committee.
    Valid,
    /// The record was checked against the trusted committee but failed one or more of the anchor
    /// checks. The booleans record which checks passed, for diagnostics. `epoch_matches` is false
    /// when the record is for a different epoch than the one that was requested.
    Invalid {
        /// True if the record is for the epoch that was requested.
        epoch_matches: bool,
        /// True if the record's parent hash matches the trusted anchor.
        parents_match: bool,
        /// True if the record is anchored to the locally-trusted committee.
        committee_valid: bool,
        /// True if the record carries a valid super-quorum certificate from that committee.
        cert_valid: bool,
        /// True if this node is certain of the committee it expected, so that a committee which
        /// does not match is the record's fault: the anchor is the genesis committee or a record
        /// whose certificate this node holds, or the record names that very anchor as its parent.
        /// False when the anchor is this node's own uncertified record, which may be the wrong
        /// one of the two.
        anchor_certain: bool,
    },
    /// No locally-trusted anchor is available for the record's epoch (the previous epoch record,
    /// or the genesis committee, is not stored locally), so the record cannot be validated.
    /// Callers should retry once the anchor is available rather than treat the record as invalid.
    /// The two checks that need no anchor are made all the same.
    NoAnchor {
        /// True if the record is for the epoch that was requested.
        epoch_matches: bool,
        /// True if the record carries a valid super-quorum certificate from its own committee.
        cert_valid: bool,
    },
}

impl EpochRecordValidation {
    /// True only for [`EpochRecordValidation::Valid`].
    pub fn is_valid(&self) -> bool {
        match self {
            EpochRecordValidation::Valid => true,
            EpochRecordValidation::Invalid { .. } | EpochRecordValidation::NoAnchor { .. } => false,
        }
    }

    /// True if the failed checks prove that the peer that sent the record sent a false one, so it
    /// can be penalized. A node serves a record only with its certificate, and built or accepted
    /// it by these same rules, so no honest peer sends:
    ///
    /// - a record for another epoch than the one requested;
    /// - a certificate that does not verify, which the answer alone shows;
    /// - a committee that the previous epoch's record does not hand over to, when this node is
    ///   certain of that previous record.
    ///
    /// The first two need no anchor, so they count without one as well.
    ///
    /// Record 0 is the one record whose producer does not check its committee, having no record
    /// before it. Its committee is the genesis one less any validator ejected during epoch 0, so an
    /// honest record 0 fails the third rule only if more were ejected than
    /// [`EpochRecord::committee_compatible`] allows, and then every node refuses it.
    ///
    /// A record that only names another parent is not proof: this node's own uncertified record of
    /// the previous epoch may be the wrong one. Nor is it when the anchor is certified, since then
    /// a super-quorum of the right committee signed the record and the sender only relayed it.
    pub fn is_sender_fault(&self) -> bool {
        match self {
            EpochRecordValidation::Invalid {
                epoch_matches,
                committee_valid,
                cert_valid,
                anchor_certain,
                ..
            } => !epoch_matches || !cert_valid || (!committee_valid && *anchor_certain),
            EpochRecordValidation::NoAnchor { epoch_matches, cert_valid } => {
                !epoch_matches || !cert_valid
            }
            EpochRecordValidation::Valid => false,
        }
    }
}

/// Return true if the record's committee is compatible with `committee` (the locally-trusted
/// committee, normally the previous epoch record's `next_committee`).
///
/// Delegates to the shared [`EpochRecord::committee_compatible`] predicate so this verifier and
/// the epoch record producer accept exactly the same committee shapes. The committees are usually
/// equal, but a validator can be ejected on-chain mid-epoch, leaving the record's committee a
/// sane-sized subset of the trusted committee.
fn epoch_committee_valid(
    epoch_rec: &EpochRecord,
    committee: &std::collections::BTreeSet<BlsPublicKey>,
) -> bool {
    epoch_rec.committee_compatible(committee)
}

/// Apply the epoch-record acceptance rules to `record` + `cert` for the epoch slot `epoch`, against
/// an anchor supplied by the caller rather than read from a database.
///
/// This is the one place the four acceptance checks live.
/// [`EpochRecordDb::validate_downloaded_record`] derives `parent_hash` / `committee` from local
/// database state and delegates here; a caller that holds the trusted anchor in memory — the `db
/// load-state` pre-import chain walk, which must reject a bad bundle before it opens any database —
/// calls it directly. Sharing the predicate is what keeps a record from being acceptable on one
/// path and not the other.
///
/// `parent_hash` and `committee` must describe the epoch the caller trusts *before* `record`:
/// [`EpochDigest::default()`] plus the genesis committee for epoch 0, otherwise record `epoch -
/// 1`'s digest and its `next_committee`. Anchoring against the requested `epoch` (rather than the
/// record's self-declared `record.epoch`) is what makes a record for the wrong slot fail
/// `epoch_matches`.
///
/// `anchor_certified` says whether that anchor is the genesis committee or a record the caller
/// holds a certificate for, rather than an own uncertified record; it changes no acceptance rule,
/// only who is at fault for a refusal ([`EpochRecordValidation::is_sender_fault`]).
///
/// Never returns [`EpochRecordValidation::NoAnchor`] — the caller supplying the anchor is what
/// resolves that case; the variant exists for the database path, which can fail to find one.
pub fn validate_record_against_anchor(
    epoch: Epoch,
    record: &EpochRecord,
    cert: &EpochCertificate,
    parent_hash: EpochDigest,
    committee: &std::collections::BTreeSet<BlsPublicKey>,
    anchor_certified: bool,
) -> EpochRecordValidation {
    let epoch_matches = record.epoch == epoch;
    let parents_match = parent_hash == record.parent_hash;
    let committee_valid = epoch_committee_valid(record, committee);
    let cert_valid = record.verify_with_cert(cert);
    if epoch_matches && parents_match && committee_valid && cert_valid {
        EpochRecordValidation::Valid
    } else {
        EpochRecordValidation::Invalid {
            epoch_matches,
            parents_match,
            committee_valid,
            cert_valid,
            // epoch 0 names no parent, so there its parent hash says nothing about the anchor
            anchor_certain: anchor_certified || (epoch > 0 && parents_match),
        }
    }
}

/// Why a *certified* epoch record could not be resolved.
///
/// Returned by [`EpochRecordDb::certified_record_by_epoch`] and its timeout variant, for callers
/// (e.g. the epoch-close seed-anchor capture) that must never consume a record digest the
/// record's committee did not actually seal. The variants are distinguished because they heal
/// differently: a missing record or certificate can still arrive asynchronously (epoch record
/// collector, vote aggregation), while a stored-but-invalid certificate is permanent — the
/// certificate store is append-once per digest — and must surface loudly instead of being
/// retried. A storage-level read failure is likewise permanent from the poller's point of
/// view: re-reading corrupt bytes cannot repair them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CertifiedRecordError {
    /// No [`EpochRecord`] is stored for the requested epoch.
    MissingRecord(Epoch),
    /// A record is stored for the epoch, but no [`EpochCertificate`] is stored under its digest
    /// (yet). Carries the record's digest for diagnostics.
    MissingCertificate(Epoch, EpochDigest),
    /// A certificate is stored under the record's digest but fails
    /// [`EpochRecord::verify_with_cert`]: it does not carry a verified super-quorum of the
    /// record's committee over that digest. Carries the record's digest for diagnostics.
    InvalidCertificate(Epoch, EpochDigest),
    /// Resolving the record or its certificate failed at the storage layer for a reason other
    /// than genuine absence (I/O error, CRC mismatch, decode failure, or an unreachable
    /// database thread — everything `fetch_error_is_absent` rejects). The underlying error is
    /// logged at `error!` at the classification site; only the epoch is carried so the enum
    /// stays `Copy`. Never retryable: polling corrupt bytes can only mask the corruption behind
    /// a misleading "missing" timeout.
    Storage(Epoch),
}

impl CertifiedRecordError {
    /// True when re-reading later could legitimately succeed.
    ///
    /// A missing record or certificate can still be supplied by the epoch record collector or
    /// the epoch-vote aggregation task; an invalid stored certificate can never be replaced
    /// (certificate writes are append-once per digest), and a storage-level failure cannot be
    /// repaired by re-reading, so retrying either would only mask the failure.
    pub fn is_retryable(&self) -> bool {
        match self {
            CertifiedRecordError::MissingRecord(_)
            | CertifiedRecordError::MissingCertificate(_, _) => true,
            CertifiedRecordError::InvalidCertificate(_, _) | CertifiedRecordError::Storage(_) => {
                false
            }
        }
    }
}

impl Error for CertifiedRecordError {}

impl Display for CertifiedRecordError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CertifiedRecordError::MissingRecord(epoch) => {
                write!(f, "no epoch record stored for epoch {epoch}")
            }
            CertifiedRecordError::MissingCertificate(epoch, digest) => {
                write!(f, "epoch record {digest} for epoch {epoch} has no stored certificate")
            }
            CertifiedRecordError::InvalidCertificate(epoch, digest) => {
                write!(
                    f,
                    "stored certificate for epoch record {digest} (epoch {epoch}) failed \
                     super-quorum verification"
                )
            }
            CertifiedRecordError::Storage(epoch) => {
                write!(
                    f,
                    "storage-level failure (not a miss) resolving the certified epoch record \
                     for epoch {epoch}; see the error log for the underlying error"
                )
            }
        }
    }
}

impl EpochRecordDb {
    /// Open (or create) the epoch records database at `path` for append.
    ///
    /// This singleton chain always starts at epoch 0. When reopening an existing database the start
    /// epoch is derived from the first stored record.
    pub fn open<P: Into<PathBuf>>(path: P) -> Result<Self, EpochDbError> {
        let (tx, rx) = mpsc::channel(1000);
        let path: PathBuf = path.into();
        let mut inner = Inner::open_append(path, 0)?;
        // Build `final_numbers` from the records the actor serves, as its thread extends it after
        // each save (`extend_routing`): the position index's (first-write-wins) record for each
        // epoch, not a raw walk of the log, where a duplicate left by an interrupted save may
        // differ from the indexed record. A stored record that does not read back fails the open,
        // naming its epoch.
        let mut final_numbers =
            Vec::with_capacity(inner.start_epoch as usize + inner.epoch_idx.len());
        extend_routing(&mut inner, &mut final_numbers)?;
        let final_numbers = Arc::new(Mutex::new(final_numbers));
        let routing = final_numbers.clone();
        let handle = std::thread::spawn(move || run_db_loop(inner, rx, routing));
        Ok(Self {
            tx,
            handle: Arc::new(Mutex::new(Some(handle))),
            final_numbers,
            dead_logged: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Read-only prediction of what [`Self::open`] would do with the epoch-record logs under
    /// `path`, for `db repair`'s dry run. Nothing is written.
    ///
    /// - `Ok(None)`: both logs are cleanly sealed and decode to the end.
    /// - `Ok(Some(what))`: `open` would heal them (an unclean log's torn tail truncated, indexes
    ///   rebuilt), or would create them.
    /// - `Err`: what `open` would refuse with: a sealed log that does not decode, acked records
    ///   damaged behind a tear, or a missing (or empty) log whose index attests records.
    pub fn assess<P: AsRef<Path>>(path: P) -> Result<Option<String>, EpochDbError> {
        let dir = path.as_ref();
        let mut heals = Vec::new();
        let records = Inner::assess_open::<EpochRecord>(
            dir,
            Inner::RECORDS_NAME,
            Inner::PACK_EPOCH,
            Inner::RECORD_HASH_NAME,
            "records",
            &mut heals,
        )?;
        if let Some(records) = &records {
            Inner::assess_log(
                records,
                &dir.join(Inner::RECORD_HASH_NAME),
                Some(&dir.join(Inner::EPOCH_POS_NAME)),
                "records",
                &mut heals,
            )?;
        }
        let certs = Inner::assess_open::<EpochCertificate>(
            dir,
            Inner::CERTS_NAME,
            Inner::CERT_PACK_EPOCH,
            Inner::CERT_HASH_NAME,
            "certs",
            &mut heals,
        )?;
        if let Some(certs) = &certs {
            Inner::assess_log(certs, &dir.join(Inner::CERT_HASH_NAME), None, "certs", &mut heals)?;
        }
        // The open also rebuilds indexes that were not cleanly sealed or whose tracked length
        // disagrees with their log, even when the logs themselves are sealed.
        if let (true, Some(records)) = (heals.is_empty(), &records) {
            if let Some(what) = Inner::assess_indexes(dir, records, certs.as_ref()) {
                heals.push(what);
            }
        }
        Ok((!heals.is_empty()).then(|| heals.join("; ")))
    }

    /// Read every [`EpochRecord`] from a bare records pack file (e.g. an `epoch_records` file
    /// copied out of an export bundle) without needing its sidecar indexes. Records come back
    /// in stored (epoch-ascending) order.
    ///
    /// Used by `db load-state` to rebuild a fully-indexed records database from a data-only bundle:
    /// the returned records are re-saved through [`EpochRecordDb::save_record`] (which rebuilds the
    /// indexes) and also supply the previous-epoch / final-consensus-number context needed to
    /// stream-import the matching consensus pack.
    pub fn read_records_from_pack<P: Into<PathBuf>>(
        path: P,
    ) -> Result<Vec<EpochRecord>, EpochDbError> {
        let pack = Pack::<EpochRecord>::open(
            path.into(),
            Inner::PACK_EPOCH,
            true,
            PackCompression::ZStd,
            EPOCH_PACK_VERSION,
        )?;
        let mut records = Vec::new();
        for record in pack.raw_iter().map_err(|e| EpochDbError::HeaderLoad(e.to_string()))? {
            records.push(record.map_err(|e| {
                EpochDbError::CorruptLog(format!("records pack record {}: {e}", records.len()))
            })?);
        }
        Ok(records)
    }

    /// Read every [`EpochCertificate`] from a bare certs pack file (e.g. an `epoch_certs` file
    /// copied out of an export bundle) without needing its sidecar index. Certificates come back in
    /// stored order; match one to its record with `cert.epoch_hash == record.digest()`.
    ///
    /// Used by `db load-state` to verify each restored epoch record against its certificate.
    pub fn read_certs_from_pack<P: Into<PathBuf>>(
        path: P,
    ) -> Result<Vec<EpochCertificate>, EpochDbError> {
        let pack = Pack::<EpochCertificate>::open(
            path.into(),
            Inner::CERT_PACK_EPOCH,
            true,
            PackCompression::ZStd,
            EPOCH_PACK_VERSION,
        )?;
        let mut certs = Vec::new();
        for cert in pack.raw_iter().map_err(|e| EpochDbError::HeaderLoad(e.to_string()))? {
            certs.push(cert.map_err(|e| {
                EpochDbError::CorruptLog(format!("certs pack record {}: {e}", certs.len()))
            })?);
        }
        Ok(certs)
    }

    /// Read every [`EpochRecord`] of this node's records log at `path` at rest (read-only, no
    /// index), as the node's open recovers the log (`replay_records`, `drop_torn_tail`): a log
    /// an unclean stop left unsealed (no clean-close sentinel, zero padding past its data) ends at
    /// its first record that does not decode, the unacked tail the open drops. A sealed log that
    /// stops decoding is at-rest damage, and a read the disk fails is never a torn tail: both
    /// are errors, as at the open. Records come back in stored order (one stored twice comes
    /// back twice; the open keeps the first).
    ///
    /// For `db import-epoch`, which reads the datadir's own records with the node stopped. A
    /// bundle's records are read strictly ([`Self::read_records_from_pack`]).
    pub fn read_records_at_rest(path: &Path) -> Result<Vec<EpochRecord>, EpochDbError> {
        read_log_at_rest(path, Inner::PACK_EPOCH, "records")
    }

    /// Read every [`EpochCertificate`] of this node's certificates log at `path` at rest, as the
    /// node's open recovers the log (`replay_certs`): see [`Self::read_records_at_rest`].
    pub fn read_certs_at_rest(path: &Path) -> Result<Vec<EpochCertificate>, EpochDbError> {
        read_log_at_rest(path, Inner::CERT_PACK_EPOCH, "certs")
    }

    /// Send one write to the background thread and wait for its verdict on it.
    async fn write(
        &self,
        message: impl FnOnce(WriteReply) -> EpochDbMessage,
    ) -> Result<(), EpochDbError> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(message(tx)).await.map_err(|_| EpochDbError::SendFailed)?;
        rx.await.map_err(|_| EpochDbError::ReceiveFailed)?
    }

    /// Save an [`EpochRecord`] without a certificate.
    /// Returns `Ok(())` idempotently if the record is already stored.
    pub async fn save_dummy_epoch0(&self, record: EpochRecord) -> Result<(), EpochDbError> {
        self.write(|tx| EpochDbMessage::SaveDummy0Record(record, tx)).await
    }

    /// Save an [`EpochRecord`] without a certificate.
    /// Returns `Ok(())` idempotently if the record is already stored; a different record for an
    /// already-stored epoch is refused ([`EpochDbError::ConflictingRecord`]).
    pub async fn save_record(&self, record: EpochRecord) -> Result<(), EpochDbError> {
        self.write(|tx| EpochDbMessage::SaveRecord(record, tx)).await
    }

    /// Save an [`EpochRecord`] and its [`EpochCertificate`] to the database.
    /// If the record is already stored, only the certificate is saved; a different record for an
    /// already-stored epoch is refused ([`EpochDbError::ConflictingRecord`]) with nothing saved.
    /// A stored certificate that does not read back is reported ([`EpochDbError::Unreadable`]),
    /// not replaced.
    ///
    /// The caller verifies the pair first. Storage checks only that `cert.epoch_hash` is the
    /// record's digest ([`EpochDbError::CertificateMismatch`]) and keeps one record per epoch; the
    /// certificate's signatures and quorum, and the record's anchoring to the locally trusted
    /// committee, are the caller's to verify ([`Self::validate_downloaded_record`],
    /// [`EpochRecord::verify_with_cert`]).
    pub async fn save(
        &self,
        record: EpochRecord,
        cert: EpochCertificate,
    ) -> Result<(), EpochDbError> {
        self.write(|tx| EpochDbMessage::Save(record, cert, tx)).await
    }

    /// Save an [`EpochCertificate`] keyed by `digest` (the corresponding [`EpochRecord`]'s digest).
    /// Idempotent: returns `Ok(())` if a certificate for this digest is already stored and reads
    /// back; one that does not read back is reported ([`EpochDbError::Unreadable`]), not replaced.
    ///
    /// The caller verifies the certificate first. Storage checks only that `cert.epoch_hash` is
    /// `digest` ([`EpochDbError::CertificateMismatch`]); its signatures and quorum against the
    /// record's committee are the caller's to verify ([`EpochRecord::verify_with_cert`]).
    pub async fn save_certificate(
        &self,
        digest: EpochDigest,
        cert: EpochCertificate,
    ) -> Result<(), EpochDbError> {
        self.write(|tx| EpochDbMessage::SaveCertificate(digest, cert, tx)).await
    }

    /// True while the background actor's command channel is open. A dead actor answers every read
    /// as "not found" (see [`Self::ask`]); callers that must distinguish an empty DB from a
    /// dead one can check this. Mirrors
    /// [`ConsensusPack::is_alive`](crate::consensus_pack::ConsensusPack::is_alive).
    pub fn is_alive(&self) -> bool {
        !self.tx.is_closed()
    }

    /// `error!`-log a dead actor once per handle (throttled by `dead_logged`), so a closed channel
    /// is surfaced instead of silently masquerading as an empty DB — but a 200 ms poll loop
    /// does not spam.
    fn log_dead_actor(&self, op: &str) {
        if !self.dead_logged.swap(true, Ordering::Relaxed) {
            error!(
                target: "epoch-db",
                op,
                "epoch-records db actor unavailable (channel closed); reporting not-found"
            );
        }
    }

    /// Send a query to the actor and await its reply, returning `dead_default` and logging once if
    /// the channel is closed or the reply is dropped (a dead/dying actor). A dead actor is NOT
    /// a real miss; silently collapsing it to `None`/`false` makes the state-sync collector
    /// re-download and the vote collector/RPC misreport. Mirrors the ConsensusPack #21 read
    /// wrappers.
    async fn ask<T>(
        &self,
        make_msg: impl FnOnce(oneshot::Sender<T>) -> EpochDbMessage,
        dead_default: T,
        op: &str,
    ) -> T {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(make_msg(tx)).await.is_ok() {
            if let Ok(v) = rx.await {
                return v;
            }
        }
        self.log_dead_actor(op);
        dead_default
    }

    /// Retrieve an [`EpochRecord`] by epoch number.
    pub async fn record_by_epoch(&self, epoch: Epoch) -> Option<EpochRecord> {
        self.ask(|tx| EpochDbMessage::RecordByEpoch(epoch, tx), None, "record_by_epoch").await
    }

    /// Poll `lookup` every [`POLL_INTERVAL`] until it yields a value or `timeout` elapses,
    /// whichever happens first.
    ///
    /// The wait always ends with a lookup at the deadline rather than with a sleep: the deadline
    /// is tested before sleeping, and each sleep is clamped to it. A value stored during the last
    /// poll interval is therefore still observed, which is the case both callers exist to cover.
    /// They bridge a known arrival race, so a wait that runs long is precisely a wait whose value
    /// is likely to land near the deadline. Clamping also keeps a `timeout` shorter than
    /// [`POLL_INTERVAL`] from being rounded up to a full interval.
    ///
    /// Every message is served on one background thread in enqueue order, so a save enqueued
    /// strictly before the deadline is visible to that final lookup. The residual race is the
    /// first lookup only: a `timeout` shorter than one round trip to that thread can expire while
    /// the lookup is in flight, missing a save enqueued behind it. The wait still ends within one
    /// round trip of the deadline.
    async fn poll_until_deadline<T, F, Fut>(timeout: Duration, lookup: F) -> Option<T>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Option<T>>,
    {
        let deadline = tokio::time::Instant::now() + timeout;
        // TODO issue 573, clean this up: an event-driven wait would replace this poll entirely.
        loop {
            if let Some(found) = lookup().await {
                return Some(found);
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return None;
            }
            tokio::time::sleep_until(deadline.min(now + POLL_INTERVAL)).await;
        }
    }

    /// Retrieve the [`EpochRecord`] for `epoch` only when a stored [`EpochCertificate`]
    /// cryptographically verifies against it.
    ///
    /// The verification reuses [`EpochRecord::verify_with_cert`] — the same super-quorum BLS
    /// aggregate check the vote-quorum and peer-recovery paths run before storing a certificate
    /// — so a record is only released when its own committee actually sealed its digest. This
    /// closes the gap left by [`Self::record_by_epoch`], which is a raw first-write-wins fetch:
    /// a record that no committee member ever certified (e.g. a divergent record built locally
    /// at an epoch close that failed quorum) is returned by the raw fetch but refused here, so
    /// consensus-critical consumers (the epoch-close seed anchor) can never silently adopt it.
    ///
    /// Threat model: both the record and the certificate come from the local, validated ingest
    /// paths (a record's embedded committee is anchored at download time by
    /// [`Self::validate_downloaded_record`], or derived from executed on-chain state at epoch
    /// close), so this check defends against *local divergence* — holding a digest the previous
    /// committee never certified — not against an attacker with arbitrary DB write access.
    ///
    /// Unlike the raw [`Self::record_by_epoch`] / [`Self::cert_by_digest`] fetches, the reads
    /// here do NOT collapse storage failures into absence: only a genuine miss (per the shared
    /// absence classification, `fetch_error_is_absent`) reports
    /// [`CertifiedRecordError::MissingRecord`] / [`CertifiedRecordError::MissingCertificate`];
    /// corruption or an unreachable db thread reports the non-retryable
    /// [`CertifiedRecordError::Storage`] so the timeout variant fails loudly at once instead of
    /// polling corrupt bytes until the deadline and mislabeling them "missing".
    pub async fn certified_record_by_epoch(
        &self,
        epoch: Epoch,
    ) -> Result<EpochRecord, CertifiedRecordError> {
        let record = self
            .certified_read_record(epoch)
            .await?
            .ok_or(CertifiedRecordError::MissingRecord(epoch))?;
        let digest = record.digest();
        let cert = self
            .certified_read_cert(epoch, digest)
            .await?
            .ok_or(CertifiedRecordError::MissingCertificate(epoch, digest))?;
        record
            .verify_with_cert(&cert)
            .then_some(record)
            .ok_or(CertifiedRecordError::InvalidCertificate(epoch, digest))
    }

    /// Non-collapsing record read for the certified path: `Ok(None)` only on genuine absence.
    ///
    /// This is the classification site for [`CertifiedRecordError::Storage`]: the underlying
    /// error (a [`FetchError`] from the background thread, or a dead command channel) is logged
    /// at `error!` here before being reduced to the `Copy` variant, so no detail is lost.
    async fn certified_read_record(
        &self,
        epoch: Epoch,
    ) -> Result<Option<EpochRecord>, CertifiedRecordError> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(EpochDbMessage::TryRecordByEpoch(epoch, tx)).await.map_err(|_| {
            error!(target: "epoch-db", epoch, "epoch record read failed: db thread unreachable (send)");
            CertifiedRecordError::Storage(epoch)
        })?;
        rx.await
            .map_err(|_| {
                error!(target: "epoch-db", epoch, "epoch record read failed: db thread unreachable (recv)");
                CertifiedRecordError::Storage(epoch)
            })?
            .map_err(|e| {
                error!(target: "epoch-db", epoch, "epoch record read failed (not a miss): {e}");
                CertifiedRecordError::Storage(epoch)
            })
    }

    /// Non-collapsing certificate read for the certified path; same classification (and
    /// logging) as [`Self::certified_read_record`], keyed by the record's `digest`.
    async fn certified_read_cert(
        &self,
        epoch: Epoch,
        digest: EpochDigest,
    ) -> Result<Option<EpochCertificate>, CertifiedRecordError> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(EpochDbMessage::TryCertByDigest(digest, tx)).await.map_err(|_| {
            error!(target: "epoch-db", epoch, ?digest, "epoch certificate read failed: db thread unreachable (send)");
            CertifiedRecordError::Storage(epoch)
        })?;
        rx.await
            .map_err(|_| {
                error!(target: "epoch-db", epoch, ?digest, "epoch certificate read failed: db thread unreachable (recv)");
                CertifiedRecordError::Storage(epoch)
            })?
            .map_err(|e| {
                error!(target: "epoch-db", epoch, ?digest, "epoch certificate read failed (not a miss): {e}");
                CertifiedRecordError::Storage(epoch)
            })
    }

    /// Waits up to `timeout` for the record and its certificate to arrive, polling every
    /// [`POLL_INTERVAL`] (see `certified_record_poll`).
    ///
    /// Only the retryable outcomes are waited on (see [`CertifiedRecordError::is_retryable`]):
    /// a record or certificate that has not arrived yet can still be supplied asynchronously,
    /// while a stored-but-invalid certificate fails immediately because certificate writes are
    /// append-once per digest, so re-reading can never observe a repaired one. A storage-level
    /// failure ([`CertifiedRecordError::Storage`]) likewise fails immediately: re-reading
    /// corrupt bytes for the full timeout would only relabel corruption as "missing".
    pub async fn certified_record_by_epoch_with_timeout(
        &self,
        epoch: Epoch,
        timeout: Duration,
    ) -> Result<EpochRecord, CertifiedRecordError> {
        let deadline = tokio::time::Instant::now() + timeout;
        self.certified_record_poll(epoch, deadline).await
    }

    /// Polling loop of [`Self::certified_record_by_epoch_with_timeout`].
    ///
    /// Always performs at least one check, then checks again every [`POLL_INTERVAL`] only while
    /// the failure is retryable and `deadline` has not passed; the final (non-retryable or
    /// timed-out) error is returned to the caller intact. Each sleep is clamped to `deadline`, so
    /// the wait ends with a check at the deadline, as in [`Self::poll_until_deadline`].
    async fn certified_record_poll(
        &self,
        epoch: Epoch,
        deadline: tokio::time::Instant,
    ) -> Result<EpochRecord, CertifiedRecordError> {
        loop {
            let outcome = self.certified_record_by_epoch(epoch).await;
            let now = tokio::time::Instant::now();
            if now >= deadline || !outcome.as_ref().is_err_and(|e| e.is_retryable()) {
                return outcome;
            }
            tokio::time::sleep_until(deadline.min(now + POLL_INTERVAL)).await;
        }
    }

    /// Retrieve an [`EpochRecord`] by its digest.
    pub async fn record_by_digest(&self, digest: EpochDigest) -> Option<EpochRecord> {
        self.ask(|tx| EpochDbMessage::RecordByDigest(digest, tx), None, "record_by_digest").await
    }

    /// Retrieve an [`EpochCertificate`] by its `epoch_hash` digest.
    pub async fn cert_by_digest(&self, digest: EpochDigest) -> Option<EpochCertificate> {
        self.ask(|tx| EpochDbMessage::CertByDigest(digest, tx), None, "cert_by_digest").await
    }

    /// Retrieve an [`EpochCertificate`] by its `epoch_hash` digest.
    /// This version will wait up to timeout time for the cert to show up if not available.
    ///
    /// A just-closed epoch's certificate is only aggregated at the next epoch's start, so a caller
    /// that needs epoch N's cert immediately after N closes (e.g. the state exporter) must give the
    /// collector a bounded window to produce it.
    ///
    /// The wait ends with a lookup at the deadline, so a certificate saved during the last poll
    /// interval is still returned (see `poll_until_deadline`).
    pub async fn cert_by_digest_with_timeout(
        &self,
        digest: EpochDigest,
        timeout: Duration,
    ) -> Option<EpochCertificate> {
        Self::poll_until_deadline(timeout, || self.cert_by_digest(digest)).await
    }

    /// True if the database contains a record for the given epoch number.
    pub async fn contains_epoch(&self, epoch: Epoch) -> bool {
        self.ask(|tx| EpochDbMessage::ContainsEpoch(epoch, tx), false, "contains_epoch").await
    }

    /// True if the database contains a dummy record for epoch 0.
    pub async fn contains_dummy_epoch0(&self) -> bool {
        self.ask(EpochDbMessage::ContainsDummyEpoch0, false, "contains_dummy_epoch0").await
    }

    /// True if the database contains a record with the given digest.
    pub async fn contains_record_digest(&self, digest: EpochDigest) -> bool {
        self.ask(
            |tx| EpochDbMessage::ContainsRecordDigest(digest, tx),
            false,
            "contains_record_digest",
        )
        .await
    }

    /// Return the latest (highest epoch number) [`EpochRecord`] stored, if any.
    pub async fn latest_record(&self) -> Option<EpochRecord> {
        self.ask(EpochDbMessage::LatestRecord, None, "latest_record").await
    }

    /// Flush everything written so far to disk.
    ///
    /// This flushes every write the actor has processed so far: the caller's own, and any other
    /// caller's queued before it (including a write whose caller stopped waiting for its verdict).
    /// Durability of a particular write is that write's own `Ok` followed by a successful
    /// `persist()`: callers that treat it as proof of durability, such as the epoch-close path,
    /// check their write's result first.
    pub async fn persist(&self) -> Result<(), EpochDbError> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(EpochDbMessage::Persist(tx)).await.map_err(|_| EpochDbError::SendFailed)?;
        rx.await.map_err(|_| EpochDbError::ReceiveFailed)?
    }

    /// Take ownership and clean-close the DB asynchronously, so `Drop` does not block a thread on a
    /// `join()`. Only closes if this is the last reference; awaits confirmation that the background
    /// thread sealed the packs. Essentially an async drop (mirrors `ConsensusPack::close`).
    pub async fn close(self) {
        if Arc::strong_count(&self.handle) == 1 {
            self.seal_now().await;
        }
    }

    /// Clean-close the DB now REGARDLESS of remaining clones (mirrors `ConsensusPack::seal_now`).
    /// Idempotent/drop-safe: the join handle is taken under the lock, so only the first caller
    /// seals. Used at graceful shutdown when a clone outlived the sole-owner drain — sealing
    /// then is better than leaving the packs unsealed and forcing a rebuild on the next open.
    /// Normal path: `close`.
    ///
    /// Memory-safe under a live clone for the same reason as
    /// [`ConsensusPack::seal_now`](crate::consensus_pack::ConsensusPack::seal_now): a clone is a
    /// channel-only handle (`tx` + `handle`), the record/cert `MmapDataFile`s live solely in the
    /// actor's `Inner`, and a surviving clone's reads/writes fail cleanly on the closed channel
    /// after the actor exits.
    pub(crate) async fn seal_now(&self) {
        let Some(_handle) = self.handle.lock().take() else {
            return;
        };
        let (tx, rx) = oneshot::channel();
        if self.tx.send(EpochDbMessage::AsyncShutdown(tx)).await.is_ok() {
            // Async wait for the clean-close confirmation instead of a sync `join()`.
            let _ = rx.await;
        }
    }

    /// Retrieve the committee keys for `epoch` if available.
    /// Tries the exact epoch first; falls back to the previous epoch's `next_committee`.
    /// Returns as a `BTreeSet` to enforce a stable order.
    pub async fn get_committee_keys(
        &self,
        epoch: Epoch,
    ) -> Option<std::collections::BTreeSet<BlsPublicKey>> {
        if let Some(record) = self.record_by_epoch(epoch).await {
            return Some(record.committee.into_iter().collect());
        }
        if epoch > 0 {
            if let Some(record) = self.record_by_epoch(epoch - 1).await {
                return Some(record.next_committee.into_iter().collect());
            }
        }
        None
    }

    /// Retrieve the epoch record and certificate (if available) by epoch number.
    ///
    /// One actor round trip: the record and cert are resolved together on the background thread
    /// (see `EpochDbMessage::EpochByNumber`) rather than as two separate lookups.
    pub async fn get_epoch_by_number(
        &self,
        epoch: Epoch,
    ) -> Option<(EpochRecord, Option<EpochCertificate>)> {
        self.ask(|tx| EpochDbMessage::EpochByNumber(epoch, tx), None, "get_epoch_by_number").await
    }

    /// Scan the historical epochs `0..tip_epoch` and return the first whose certificate (or record)
    /// is not yet stored, or `None` if every one has a cert. Cheap: a single actor round-trip that
    /// resumes from the actor's contiguous-certified-prefix watermark, so per-boundary work is
    /// bounded by the epochs newly certified since the previous scan rather than by the chain's
    /// age. Run before the export's plain-state walk so it can skip early when a required
    /// historical cert is permanently missing (e.g. a network-wide failed-quorum epoch no peer can
    /// supply) instead of walking the whole state and then failing.
    ///
    /// `tip_epoch` itself is EXCLUDED: the exported tip's own cert is only aggregated at the next
    /// epoch's start, so it is normally still pending at export time and is waited for separately.
    pub async fn first_missing_historical_cert(&self, tip_epoch: Epoch) -> Option<Epoch> {
        // On a dead or dying actor, report epoch 0 as unconfirmed (whenever any historical epoch
        // exists) so the caller skips the export rather than proceeding blind; the per-epoch
        // lookups this scan replaced degraded the same way. `ask` also logs the dead actor once.
        self.ask(
            |tx| EpochDbMessage::FirstMissingHistoricalCert(tip_epoch, tx),
            (tip_epoch > 0).then_some(0),
            "first_missing_historical_cert",
        )
        .await
    }

    /// Retrieve the epoch record and certificate (if available) by record digest.
    ///
    /// One actor round trip: the record and cert are resolved together on the background thread
    /// (see `EpochDbMessage::EpochByHash`) rather than as two separate lookups.
    pub async fn get_epoch_by_hash(
        &self,
        hash: EpochDigest,
    ) -> Option<(EpochRecord, Option<EpochCertificate>)> {
        self.ask(|tx| EpochDbMessage::EpochByHash(hash, tx), None, "get_epoch_by_hash").await
    }

    /// Write a bounded export bundle covering epochs `0..=through_epoch` into fresh records/certs
    /// pack files at `records_path` and `certs_path`.
    ///
    /// Unlike copying the live shared `epochs.pack` / `epoch_certs.pack`, this selects an explicit,
    /// bounded record set through the actor, so a later epoch appending to the live packs cannot
    /// race into the exported bundle. The written files are bare pack `data` streams (no sidecar
    /// indexes) that round-trip through [`read_records_from_pack`](Self::read_records_from_pack) /
    /// [`read_certs_from_pack`](Self::read_certs_from_pack).
    ///
    /// A certificate is required for every epoch, including epoch 0: the importer fully verifies
    /// each record against its cert — epoch 0 against the seeded genesis committee — so a missing
    /// cert would make the bundle unverifiable. A missing cert is therefore a hard error.
    pub async fn export_bounded_bundle(
        &self,
        through_epoch: Epoch,
        records_path: &Path,
        certs_path: &Path,
    ) -> Result<(), EpochDbError> {
        // Collect the bounded record+cert set from the actor first, so the on-disk write below sees
        // a fixed snapshot even if a later epoch is appended concurrently to the live packs.
        let mut records = Vec::with_capacity(through_epoch as usize + 1);
        let mut certs = Vec::with_capacity(through_epoch as usize + 1);
        for epoch in 0..=through_epoch {
            let (record, cert) =
                self.get_epoch_by_number(epoch).await.ok_or(EpochDbError::MissingRecord(epoch))?;
            match cert {
                Some(cert) => certs.push(cert),
                None => return Err(EpochDbError::MissingCertificate(epoch)),
            }
            records.push(record);
        }

        let records_path = records_path.to_path_buf();
        let certs_path = certs_path.to_path_buf();
        // These are blocking calls that may take some time, so don't jamb up an async thread.
        tokio::task::spawn_blocking(move || -> Result<(), EpochDbError> {
            write_bounded_pack(&records_path, Inner::PACK_EPOCH, &records)?;
            write_bounded_pack(&certs_path, Inner::CERT_PACK_EPOCH, &certs)?;
            Ok(())
        })
        .await
        .map_err(|_| EpochDbError::JoinError)??;
        Ok(())
    }

    /// Write the bounded export bundle covering `0..=through_epoch`, reusing the previous
    /// boundary's published bundle when one is supplied.
    ///
    /// The incremental path copies the previous bundle's records/certs packs to the destination
    /// paths, validates the copies against epoch `through_epoch`'s record (each pack must hold
    /// exactly `through_epoch` entries and end at epoch `through_epoch - 1`, anchored by digest),
    /// and appends only the new epoch's record and certificate. That removes the full rebuild's
    /// per-epoch actor round-trips, deserialization, and ZStd recompression; per-boundary work
    /// is still linear in the chain length (the copy itself, plus a validation walk of the
    /// copied packs' record-size chain that CRC-checks every copied entry), but as cheap
    /// sequential local file I/O off the DB actor's single thread. The produced bundle is the
    /// same self-contained `0..=through_epoch` bundle that round-trips through
    /// [`read_records_from_pack`](Self::read_records_from_pack) /
    /// [`read_certs_from_pack`](Self::read_certs_from_pack).
    ///
    /// Any failure on the incremental path falls back unconditionally to
    /// [`export_bounded_bundle`](Self::export_bounded_bundle), which remains the correctness
    /// baseline: the previous bundle can be legitimately absent (first exported epoch, a skipped
    /// or failed prior export, operator pruning) or fail validation. The previous bundle is only
    /// ever read, never appended to in place, so published bundles stay immutable and the
    /// caller's atomic tmp-then-rename publish contract is unchanged.
    pub async fn export_incremental_bundle(
        &self,
        through_epoch: Epoch,
        prev_bundle: Option<(PathBuf, PathBuf)>,
        records_path: &Path,
        certs_path: &Path,
    ) -> Result<(), EpochDbError> {
        let incremental = self
            .try_append_previous_bundle(through_epoch, prev_bundle, records_path, certs_path)
            .await;
        if let Err(reason) = &incremental {
            debug!(
                target: "epoch-db", %reason, through_epoch,
                "incremental bundle append unavailable; rebuilding the full bundle"
            );
        }
        if incremental.is_ok() {
            incremental
        } else {
            self.export_bounded_bundle(through_epoch, records_path, certs_path).await
        }
    }

    /// Attempt the incremental copy + append against the previous bundle's packs.
    ///
    /// Every error (absent previous bundle, failed validation, IO) aborts before the destination
    /// holds a committed pack, so the caller can rebuild over the same paths. Fetches only epoch
    /// `through_epoch`'s record and certificate from the actor; the historical entries come from
    /// the copied files.
    async fn try_append_previous_bundle(
        &self,
        through_epoch: Epoch,
        prev_bundle: Option<(PathBuf, PathBuf)>,
        records_path: &Path,
        certs_path: &Path,
    ) -> Result<(), EpochDbError> {
        let (prev_records, prev_certs) = prev_bundle
            .filter(|_| through_epoch > 0)
            .ok_or_else(|| EpochDbError::BundleValidation("no previous bundle to extend".into()))?;

        // The only per-boundary actor traffic on the incremental path: the new epoch's own
        // record and certificate.
        let (record, cert) = self
            .get_epoch_by_number(through_epoch)
            .await
            .ok_or(EpochDbError::MissingRecord(through_epoch))?;
        let cert = cert.ok_or(EpochDbError::MissingCertificate(through_epoch))?;

        let records_dest = records_path.to_path_buf();
        let certs_dest = certs_path.to_path_buf();
        // Blocking file work (copy, validate, append, commit) off the async threads.
        tokio::task::spawn_blocking(move || {
            append_bundle_increment(
                &prev_records,
                &prev_certs,
                &records_dest,
                &certs_dest,
                &record,
                &cert,
            )
        })
        .await
        .map_err(|_| EpochDbError::JoinError)?
    }

    /// Find the epoch for a consensus header number.
    ///
    /// Uses binary search (`partition_point`) over `final_numbers` for O(log n)
    /// lookup. The vector is sorted because the database's thread extends it from the stored
    /// records, which are stored in epoch order ([`sync_routing`]). If `number` is beyond the last
    /// stored epoch, returns `last_epoch + 1` (the current in-progress epoch).
    pub fn number_to_epoch(&self, number: u64) -> Epoch {
        let finals = self.final_numbers.lock();
        finals.partition_point(|final_num| number > *final_num) as u32
    }

    /// Validate a downloaded [`EpochRecord`] and its [`EpochCertificate`] against the
    /// locally-trusted committee for `epoch`, the epoch slot that was requested from the peer.
    ///
    /// The trusted committee and expected parent hash are derived from local state only, never
    /// from the downloaded record itself: for epoch 0 the genesis committee, or this node's own
    /// record 0's once it holds one, otherwise the previous epoch record's `next_committee`. The
    /// record is accepted ([`EpochRecordValidation::Valid`]) only when it is actually for `epoch`,
    /// has the expected parent hash, its committee is anchored to that trusted committee, and its
    /// certificate carries a super-quorum of signatures from that committee. Anchoring against the
    /// requested `epoch` (rather than the record's self-declared epoch) prevents a peer from
    /// satisfying a request for one slot with a self-consistent record for a different slot.
    ///
    /// This is the single validation routine shared by the state-sync ingest path and the
    /// failed-quorum recovery path, so a downloaded record cannot be accepted under weaker rules
    /// on one path than the other. It looks the anchor up locally and then applies
    /// [`validate_record_against_anchor`], which holds the acceptance rules themselves; callers
    /// that already hold the trusted anchor in memory (and have no database to consult) call
    /// that directly rather than reimplementing the checks.
    pub async fn validate_downloaded_record(
        &self,
        epoch: Epoch,
        record: &EpochRecord,
        cert: &EpochCertificate,
    ) -> EpochRecordValidation {
        let anchor = self.ask(|tx| EpochDbMessage::AnchorFor(epoch, tx), None, "anchor_for").await;
        match anchor {
            Some(RecordAnchor { parent_hash, committee, certified }) => {
                validate_record_against_anchor(
                    epoch,
                    record,
                    cert,
                    parent_hash,
                    &committee.into_iter().collect(),
                    certified,
                )
            }
            None => EpochRecordValidation::NoAnchor {
                epoch_matches: record.epoch == epoch,
                cert_valid: record.verify_with_cert(cert),
            },
        }
    }
}

/// File name of the epoch-records data log within the epoch DB directory.
pub const RECORDS_NAME: &str = Inner::RECORDS_NAME;
/// File name of the epoch-certificates data log within the epoch DB directory.
pub const CERTS_NAME: &str = Inner::CERTS_NAME;

/// Lift a raw index/pack read into the non-collapsing shape: `Ok(Some(v))` on success,
/// `Ok(None)` when the error means the key is genuinely not present (per
/// `fetch_error_is_absent`, the single absence classification shared with the consensus
/// pack), and `Err` for every real storage failure.
fn absent_to_none<T>(res: Result<T, FetchError>) -> Result<Option<T>, FetchError> {
    res.map(Some).or_else(|e| fetch_error_is_absent(&e).then_some(None).ok_or(e))
}

/// Roll `log` back to `to` after a failed save (see [`Pack::rewind_to`]) and flush the zeros
/// written over the abandoned bytes: they may already be on disk (the system's writeback), and a
/// power loss could otherwise bring the failed save back. A failed flush poisons the log, so it
/// refuses later writes and is not sealed: the next open recovers it.
fn rewind_after_failed_save<V>(log: &mut Pack<V>, to: u64)
where
    V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
{
    if let Some(cut) = log.rewind_to(to) {
        if let Err(e) = log.view().msync(cut.start, cut.end) {
            error!(target: "epoch-db", %e, "failed to flush a failed save's rollback; the log refuses writes until reopened");
            log.poison();
        }
    }
}

/// The error for a read of the `name` log at `pos` that the disk failed (see
/// [`FetchError::is_read_failure`]): the log is left as it is, for a retry once the disk reads
/// again.
fn read_failure(name: &str, pos: u64, source: FetchError) -> EpochDbError {
    EpochDbError::Unreadable {
        what: format!("the {name} log at offset {pos} (a read error, not a torn tail)"),
        source: Arc::new(source),
    }
}

/// The values of the `name` log at `path`, read at rest as the open's replay recovers it: see
/// [`EpochRecordDb::read_records_at_rest`].
fn read_log_at_rest<V>(path: &Path, uid_idx: u64, name: &str) -> Result<Vec<V>, EpochDbError>
where
    V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
{
    let log = Pack::<V>::open(path, uid_idx, true, PackCompression::ZStd, EPOCH_PACK_VERSION)?;
    let mut iter = log.raw_iter().map_err(|e| EpochDbError::HeaderLoad(e.to_string()))?;
    let mut values = Vec::new();
    loop {
        let pos = iter.logical_position();
        match iter.next() {
            None => return Ok(values),
            Some(Ok(value)) => values.push(value),
            Some(Err(e)) if e.is_read_failure() => return Err(read_failure(name, pos, e)),
            // the unacked torn tail the open drops (`Inner::drop_torn_tail`)
            Some(Err(_)) if log.opened_unclean() => return Ok(values),
            Some(Err(e)) => {
                return Err(EpochDbError::CorruptLog(format!(
                    "sealed {name} log stops decoding at offset {pos} of {} ({e}); at-rest \
                     corruption",
                    log.file_len()
                )))
            }
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Test-only: the next `Inner::attested_end` on this thread reads its digest index as a disk
    /// fails the read (`EIO`).
    static FAIL_NEXT_ATTESTED_END: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The error for an index of the `name` log whose attestation (see [`AttestedLog`]) the disk failed
/// to read: what it attests is unknown, and an unknown attestation is no proof that nothing was
/// acked, so the open refuses before it cuts or discards anything, for a retry once the disk reads
/// again.
fn attestation_read_failure(name: &str, index: &Path, source: io::Error) -> EpochDbError {
    EpochDbError::Unreadable {
        what: format!(
            "the {name} log's index {} (a read error, so what it attests is unknown; nothing was \
             cut)",
            index.display()
        ),
        source: Arc::new(FetchError::IO(source)),
    }
}

/// What is on disk about how far one log was acked, read before any index is touched: the digest
/// index's durably synced data length (the acked end; `0` when that index is absent or damaged,
/// which attests nothing), the position index's recorded record offsets (empty when the log has
/// no position index, or it is absent or damaged), and the log's own tail commit marker (see
/// [`Inner::persist`]; `None` when absent), which needs no index at all. An index the disk fails
/// to read is not "nothing attested": reading the attestation fails
/// ([`attestation_read_failure`]), since a read error is never a torn tail.
#[derive(Debug, Default)]
struct AttestedLog {
    end: u64,
    offsets: Vec<u64>,
    committed: Option<u64>,
}

#[derive(Debug)]
struct Inner {
    /// Log file for [`EpochRecord`] entries.
    records: Pack<EpochRecord>,
    /// Log file for [`EpochCertificate`] entries.
    certs: Pack<EpochCertificate>,
    /// Position index: (epoch - start_epoch) → byte offset in `records`.
    epoch_idx: PositionIndex<u64>,
    /// Hash index: EpochRecord digest → byte offset in `records`.
    record_digests: HdxIndex,
    /// Hash index: EpochCertificate epoch_hash → byte offset in `certs`.
    cert_digests: HdxIndex,
    /// The first epoch stored in this database.
    start_epoch: Epoch,
    /// Store a dummy record for epoch 0 to allow chain to start.
    dummy_epoch0: Option<EpochRecord>,
    /// Every epoch in `0..certified_watermark` has both a record and a stored certificate (a
    /// contiguous certified prefix, counted from absolute epoch 0 regardless of `start_epoch`).
    /// Never persisted: recomputed per process at open, because the heal step or a full index
    /// rebuild can truncate trailing records or certs after a crash. Advances only while the
    /// epoch at the watermark is certified, so a hole (a cert that arrives late via
    /// failed-quorum recovery or state-sync backfill) parks it until a later scan observes the
    /// backfill.
    certified_watermark: Epoch,
    /// The logs' lengths at the last successful [`Self::persist`] (`records`, `certs`). The
    /// digest indexes' data-length markers advance on every save, ahead of the commit, and a
    /// digest index makes its marker durable when it closes. So when a commit fails the markers
    /// are rolled back to these, or the close would attest records that never reached disk and
    /// the next open would refuse to truncate that unacked tail.
    committed_lens: (u64, u64),
    /// Set by a failed save that invalidated the digest index's data-length marker (`records`,
    /// `certs`); holds that marker at `0` for the rest of this handle's life, so neither a later
    /// successful save nor a failed persist makes a possibly damaged index look trusted again,
    /// and the next open rebuilds it from the log (mirrors `CertificatePack`'s
    /// `index_invalidated`).
    index_invalidated: (bool, bool),
    /// Certificates already reported unreadable (see [`Self::cert_by_digest`]), so each is
    /// reported once rather than on every read of a caller that polls for it.
    unreadable_certs: HashSet<EpochDigest>,
    /// Test-only: when set, the next record index-save fails right after the data append, so tests
    /// can exercise the atomic rollback (mirrors ConsensusPack's `fail_save_after_append`).
    /// Consumed once.
    #[cfg(test)]
    fail_index_save_after_append: bool,
    /// Test-only: when set, the next record save fails after indexing the record's digest and
    /// before its epoch slot, so tests can see the digest entry a failed save leaves behind.
    /// Consumed once.
    #[cfg(test)]
    fail_epoch_slot_save_after_digest: bool,
}

/// Would a writable open of a log that failed to open read-only with `error` simply initialise it?
/// True for an empty (0-length) file, whose read-only open fails writing the fresh header, and
/// for a sized-but-unwritten one ([`LoadHeaderError::Unwritten`]).
fn open_would_initialise(error: &OpenError) -> bool {
    match error {
        OpenError::DataFileOpen(LoadHeaderError::Unwritten) => true,
        OpenError::DataFileOpen(LoadHeaderError::IO(e)) => {
            e.kind() == io::ErrorKind::ReadOnlyFilesystem
        }
        _ => false,
    }
}

impl Inner {
    const RECORDS_NAME: &str = "epochs.pack";
    const CERTS_NAME: &str = "epoch_certs.pack";
    const EPOCH_POS_NAME: &str = "epochs.idx";
    const RECORD_HASH_NAME: &str = "epochs.hash";
    const CERT_HASH_NAME: &str = "epoch_certs.hash";
    /// Sentinel pack-header tag for the records file.
    const PACK_EPOCH: u64 = 0;
    /// Sentinel pack-header tag for the certs file.
    const CERT_PACK_EPOCH: u64 = 1;

    /// Trim records and its indexes back to a consistent state.
    fn heal_records(
        records: &mut Pack<EpochRecord>,
        epoch_idx: &mut PositionIndex<u64>,
        record_digests: &HdxIndex,
    ) -> Result<(), EpochDbError> {
        // Reached only on a clean open: the log is sealed and its indexes agree with its length, so
        // anything short of "the last indexed record decodes" is at-rest corruption of committed
        // data, refused rather than trimmed (INV4). Only the zero padding below is ever rolled
        // back.
        let records_len = records.file_len();
        let digest_final = record_digests.data_file_length();
        if records_len > digest_final && digest_final > DATA_HEADER_BYTES as u64 {
            return Err(EpochDbError::CorruptLog(format!(
                "sealed records log is {records_len} bytes but its digest index attests only \
                 {digest_final}; at-rest corruption; `telcoin-network db repair` names the recovery"
            )));
        }
        if !epoch_idx.is_empty() {
            let last = epoch_idx.len() as u64 - 1;
            if let Err(e) = epoch_idx.load(last).and_then(|position| records.record_size(position))
            {
                return Err(EpochDbError::CorruptLog(format!(
                    "sealed records log: its last indexed record does not decode ({e}); at-rest \
                     corruption; `telcoin-network db repair` names the recovery"
                )));
            }
        }
        // A header-only log left at mmap capacity by an unclean close: nothing was ever appended,
        // so neither the digest marker (== DATA_HEADER_BYTES) nor the position index (empty, or
        // just wiped above because every entry was zero capacity-padding) bounds the log, and
        // `raw_iter` would decode the zero padding as a CRC-failing 0-size record. Roll the logical
        // end back to the header (INV1) with `rewind_to` — no physical truncate/remap (no SIGBUS
        // window; keeps capacity so a first append doesn't re-grow), matching the consensus pack's
        // save rollback. Content-gated (not `opened_unclean()`-gated) so a log whose padding a
        // prior failed open already sealed under a sentinel heals too; `any_content_after`
        // never trims real bytes.
        if epoch_idx.is_empty()
            && records.file_len() > DATA_HEADER_BYTES as u64
            && !records.any_content_after(DATA_HEADER_BYTES as u64)
        {
            records.rewind_to(DATA_HEADER_BYTES as u64);
        }
        Ok(())
    }

    /// Trim the certs file back to a consistent state.
    fn heal_certs(
        certs: &mut Pack<EpochCertificate>,
        cert_digests: &HdxIndex,
    ) -> Result<(), EpochDbError> {
        // Clean open, as for the records log: a sealed log longer than its index attests is
        // corruption, not a tail to trim.
        let certs_len = certs.file_len();
        let digest_final = cert_digests.data_file_length();
        if certs_len > digest_final && digest_final > DATA_HEADER_BYTES as u64 {
            return Err(EpochDbError::CorruptLog(format!(
                "sealed certs log is {certs_len} bytes but its digest index attests only \
                 {digest_final}; at-rest corruption; `telcoin-network db repair` names the recovery"
            )));
        } else if certs_len > DATA_HEADER_BYTES as u64
            && !certs.any_content_after(DATA_HEADER_BYTES as u64)
        {
            // Header-only padding: no cert was ever appended (see `heal_records`). Roll the logical
            // end back to the header with `rewind_to` so a clean close does not seal 1 MiB of
            // padding.
            certs.rewind_to(DATA_HEADER_BYTES as u64);
        }
        Ok(())
    }

    /// Open the position + digest indexes for append (writable). Mirrors the three index opens in
    /// [`Self::open_append`]; factored out so [`Self::reset_indexes`] can reopen fresh copies after
    /// wiping the sidecar directories.
    fn try_open_indexes(
        base_dir: &Path,
        records: &Pack<EpochRecord>,
        certs: &Pack<EpochCertificate>,
    ) -> Result<(PositionIndex<u64>, HdxIndex, HdxIndex), OpenError> {
        let epoch_idx: PositionIndex<u64> = PositionIndex::open_pdx_file(
            base_dir.join(Self::EPOCH_POS_NAME),
            records.header(),
            "index.pdx",
            false,
        )
        .map_err(OpenError::IndexFileOpen)?;
        let record_digests = HdxIndex::open_hdx_file(
            base_dir.join(Self::RECORD_HASH_NAME),
            records.header(),
            BuildHasherDefault::<FxHasher>::default(),
            false,
        )
        .map_err(OpenError::IndexFileOpen)?;
        let cert_digests = HdxIndex::open_hdx_file(
            base_dir.join(Self::CERT_HASH_NAME),
            certs.header(),
            BuildHasherDefault::<FxHasher>::default(),
            false,
        )
        .map_err(OpenError::IndexFileOpen)?;
        Ok((epoch_idx, record_digests, cert_digests))
    }

    /// Discard the position + digest index sidecar directories and reopen fresh (empty) copies.
    /// Used when an index fails to open or was left inconsistent by an unclean shutdown; the
    /// caller then rebuilds them from the data logs (see [`Self::rebuild_indexes`]). A missing
    /// directory is tolerated. Mirrors `ConsensusPack`'s index reset (`open_indexes_for_append`).
    fn reset_indexes(
        base_dir: &Path,
        records: &Pack<EpochRecord>,
        certs: &Pack<EpochCertificate>,
    ) -> Result<(PositionIndex<u64>, HdxIndex, HdxIndex), EpochDbError> {
        for name in [Self::EPOCH_POS_NAME, Self::RECORD_HASH_NAME, Self::CERT_HASH_NAME] {
            match std::fs::remove_dir_all(base_dir.join(name)) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Self::try_open_indexes(base_dir, records, certs).map_err(Into::into)
    }

    /// Rebuild the position + digest indexes by replaying the data logs, the authoritative source
    /// (mirrors `ConsensusPack::recover_pack`/`replay_wal`). For each log: capture
    /// `logical_position()` before each `next()` as the record's stored offset, advance the
    /// consistent end only past a fully-decoded record, and stop at the first torn/short record so
    /// an incomplete tail is dropped; then roll the log back to that end and reconcile the
    /// digest marker. The records log keys the position index by insertion order and the
    /// record-digest index by [`EpochRecord::digest`]; the certs log keys the cert-digest index
    /// by `EpochCertificate::epoch_hash` (the digest of the record it certifies).
    fn rebuild_indexes(
        records: &mut Pack<EpochRecord>,
        certs: &mut Pack<EpochCertificate>,
        epoch_idx: &mut PositionIndex<u64>,
        record_digests: &mut HdxIndex,
        cert_digests: &mut HdxIndex,
    ) -> Result<(), EpochDbError> {
        let (consistent_end, stop) = Self::replay_records(records, epoch_idx, record_digests)?;
        Self::drop_torn_tail(records, consistent_end, stop, "records")?;
        record_digests.set_data_file_length(records.file_len());

        let (consistent_end, stop) = Self::replay_certs(certs, cert_digests)?;
        Self::drop_torn_tail(certs, consistent_end, stop, "certs")?;
        cert_digests.set_data_file_length(certs.file_len());
        Ok(())
    }

    /// Replay the records log into the position + record-digest indexes, returning the end of its
    /// last fully-decoded record and, if a record failed to decode there, why.
    ///
    /// The position index is keyed by the record's OWN epoch (relative to the first record's
    /// epoch), not by a running ordinal: an interrupted-then-retried save can leave a duplicate
    /// record in the log, and an ordinal counter would give it a second slot and shift every later
    /// epoch. A duplicate epoch (slot below the next expected) is skipped first-write-wins, and a
    /// gap (slot above it) is corruption in a contiguous chain and fails closed.
    fn replay_records(
        records: &Pack<EpochRecord>,
        epoch_idx: &mut PositionIndex<u64>,
        record_digests: &mut HdxIndex,
    ) -> Result<(u64, Option<FetchError>), EpochDbError> {
        let mut iter = records.raw_iter().map_err(|e| EpochDbError::HeaderLoad(e.to_string()))?;
        let mut expected_slot = 0u64;
        let mut base_epoch: Option<Epoch> = None;
        let mut consistent_end = iter.logical_position();
        let stop = loop {
            let pos = iter.logical_position();
            match iter.next() {
                None => break None,
                Some(Ok(record)) => {
                    let base = *base_epoch.get_or_insert(record.epoch);
                    let slot = (record.epoch as u64).checked_sub(base as u64).ok_or_else(|| {
                        EpochDbError::CorruptLog(format!(
                            "records log: epoch {} at offset {pos} precedes the first stored \
                             epoch {base}",
                            record.epoch
                        ))
                    })?;
                    if slot < expected_slot {
                        // Duplicate of an already-indexed epoch: first-write-wins, skip it. It
                        // stays as dead bytes in the log but no index references it. One that is
                        // not the indexed record itself is worth an operator's attention.
                        if record_digests.load(record.digest().into()).is_err() {
                            warn!(
                                target: "epoch-db",
                                epoch = record.epoch,
                                offset = pos,
                                "records log holds a second, different record for an already \
                                 stored epoch; keeping the first"
                            );
                        }
                        consistent_end = iter.logical_position();
                        continue;
                    }
                    if slot > expected_slot {
                        // A missing epoch in a contiguous chain is corruption; fail closed.
                        return Err(EpochDbError::CorruptLog(format!(
                            "records log: epoch {} at offset {pos} follows epoch {}, skipping \
                             the epochs between",
                            record.epoch,
                            base as u64 + expected_slot - 1
                        )));
                    }
                    epoch_idx
                        .save(expected_slot, pos)
                        .map_err(|e| EpochDbError::IndexAppend(format!("epoch position: {e}")))?;
                    record_digests
                        .save(record.digest().into(), pos)
                        .map_err(|e| EpochDbError::IndexAppend(format!("record digest: {e}")))?;
                    expected_slot += 1;
                    consistent_end = iter.logical_position();
                }
                Some(Err(e)) if e.is_read_failure() => return Err(read_failure("records", pos, e)),
                Some(Err(e)) => break Some(e),
            }
        };
        Ok((consistent_end, stop))
    }

    /// Replay the certs log into the cert-digest index (keyed by `EpochCertificate::epoch_hash`,
    /// the digest of the record it certifies), returning the end of its last fully-decoded
    /// certificate and, if a certificate failed to decode there, why.
    fn replay_certs(
        certs: &Pack<EpochCertificate>,
        cert_digests: &mut HdxIndex,
    ) -> Result<(u64, Option<FetchError>), EpochDbError> {
        let mut iter = certs.raw_iter().map_err(|e| EpochDbError::HeaderLoad(e.to_string()))?;
        let mut consistent_end = iter.logical_position();
        let stop = loop {
            let pos = iter.logical_position();
            match iter.next() {
                None => break None,
                Some(Ok(cert)) => {
                    cert_digests
                        .save(cert.epoch_hash.into(), pos)
                        .map_err(|e| EpochDbError::IndexAppend(format!("cert digest: {e}")))?;
                    consistent_end = iter.logical_position();
                }
                Some(Err(e)) if e.is_read_failure() => return Err(read_failure("certs", pos, e)),
                Some(Err(e)) => break Some(e),
            }
        };
        Ok((consistent_end, stop))
    }

    /// Roll `log` back to `consistent_end` (the end of its last fully-decoded record) when a replay
    /// stopped short of its end, `stop` being the decode failure it stopped at. A cleanly-sealed
    /// log is complete by construction, so there a decode failure is at-rest corruption, not an
    /// unacked torn tail: fail closed instead of silently dropping acked records (INV4). In an
    /// unclean log the trailing record was interrupted mid-write (unacked): drop it (INV1), logged
    /// so a truncation is never invisible, and flush the zeros written over it.
    fn drop_torn_tail<V>(
        log: &mut Pack<V>,
        consistent_end: u64,
        stop: Option<FetchError>,
        name: &str,
    ) -> Result<(), EpochDbError>
    where
        V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
    {
        if consistent_end >= log.file_len() {
            return Ok(());
        }
        let cause = stop.map_or_else(|| "no further record".to_string(), |e| e.to_string());
        if !log.opened_unclean() {
            return Err(EpochDbError::CorruptLog(format!(
                "sealed {name} log stops decoding at offset {consistent_end} of {} ({cause}); \
                 at-rest corruption; `telcoin-network db repair` names the recovery",
                log.file_len()
            )));
        }
        warn!(
            target: "epoch-db",
            log = name,
            offset = consistent_end,
            bytes_dropped = log.file_len() - consistent_end,
            %cause,
            "truncating torn tail of unclean log"
        );
        if let Some(cut) = log.rewind_to(consistent_end) {
            // The unclean open's sync made the torn tail durable, and its zeros are only in the
            // mapping: flush them now, or a power loss before writeback could bring stale records
            // back behind the ones written next (mirrors tndb's `recover`).
            log.view().msync(cut.start, cut.end)?;
        }
        Ok(())
    }

    /// Does a main bucket of `index` fail its CRC (or hold writes that were never CRC'd)? A clean
    /// open checks only the first bucket, so a bucket damaged at rest would otherwise be trusted:
    /// its keys would not read back and a save into it would be refused, in every session, until a
    /// crash forced a rebuild. A failed save invalidates the index for the next open (see
    /// `index_invalidated`), but a read, or a bloom false positive that fails the idempotency
    /// read before any append, invalidates nothing. The epoch indexes are small enough to scan on
    /// every open.
    fn buckets_damaged(index: &HdxIndex) -> bool {
        let report = index.bucket_crc_scan();
        report.corrupt + report.dirty > 0
    }

    /// The index-side part of [`EpochRecordDb::assess`]: `Some(why)` when [`Self::open_append`]
    /// would discard and rebuild the indexes of otherwise clean logs (one that will not open,
    /// was not cleanly sealed, whose tracked data length disagrees with its log, or with a
    /// damaged bucket).
    fn assess_indexes(
        base_dir: &Path,
        records: &Pack<EpochRecord>,
        certs: Option<&Pack<EpochCertificate>>,
    ) -> Option<String> {
        let unclean_or_lagging = |name: &str, index: Result<HdxIndex, _>, log_len: u64| match index
        {
            Ok(index) if index.opened_unclean() || index.data_file_length() != log_len => {
                Some(format!("{name} index was not cleanly sealed or lags its log"))
            }
            Ok(index) if Self::buckets_damaged(&index) => {
                Some(format!("{name} index has a bucket that fails its CRC"))
            }
            Ok(_) => None,
            Err(e) => Some(format!("{name} index will not open ({e})")),
        };
        let open_hdx = |dir: PathBuf, header: &DataHeader| {
            HdxIndex::<32, BuildHasherDefault<FxHasher>>::open_hdx_file(
                dir,
                header,
                BuildHasherDefault::<FxHasher>::default(),
                true,
            )
        };
        let record_index = open_hdx(base_dir.join(Self::RECORD_HASH_NAME), records.header());
        let records_indexed = record_index.as_ref().is_ok_and(|index| !index.is_empty());
        let record_digests = unclean_or_lagging("record-digest", record_index, records.file_len());
        let epoch_idx = PositionIndex::<u64>::open_pdx_file(
            base_dir.join(Self::EPOCH_POS_NAME),
            records.header(),
            "index.pdx",
            true,
        );
        let position = match epoch_idx {
            Ok(index) if index.opened_unclean() => {
                Some("position index was not cleanly sealed".to_string())
            }
            Ok(index) if index.is_empty() && records_indexed => {
                Some("position index is empty beside a populated record-digest index".to_string())
            }
            Ok(_) => None,
            Err(e) => Some(format!("position index will not open ({e})")),
        };
        let cert_digests = certs.and_then(|certs| {
            unclean_or_lagging(
                "cert-digest",
                open_hdx(base_dir.join(Self::CERT_HASH_NAME), certs.header()),
                certs.file_len(),
            )
        });
        let why: Vec<String> =
            [position, record_digests, cert_digests].into_iter().flatten().collect();
        (!why.is_empty())
            .then(|| format!("indexes would be rebuilt from the logs: {}", why.join(", ")))
    }

    /// Open one log read-only for [`EpochRecordDb::assess`]. `None` (described into `heals`) when
    /// the writable open would create it (missing) or initialise it (empty, or sized but never
    /// written): nothing in it to assess or to lose, unless its digest index attests records
    /// (see [`Self::refuse_a_lost_log`]), which is refused here as the open refuses it.
    fn assess_open<V>(
        dir: &Path,
        log_name: &str,
        uid_idx: u64,
        digest_name: &str,
        name: &str,
        heals: &mut Vec<String>,
    ) -> Result<Option<Pack<V>>, EpochDbError>
    where
        V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
    {
        let header = DataHeader::new(uid_idx, PackCompression::ZStd, EPOCH_PACK_VERSION);
        let attested_end = Self::attested_end(&dir.join(digest_name), &header, name)?;
        let path = dir.join(log_name);
        if !std::fs::exists(&path)? {
            Self::refuse_a_lost_log::<V>(None, attested_end, name)?;
            heals.push(format!("the {name} log is missing; it would be created"));
            return Ok(None);
        }
        match Pack::<V>::open(path, uid_idx, true, PackCompression::ZStd, EPOCH_PACK_VERSION) {
            Ok(log) => {
                Self::refuse_a_lost_log(Some(&log), attested_end, name)?;
                Ok(Some(log))
            }
            Err(e) if open_would_initialise(&e) => {
                Self::refuse_a_lost_log::<V>(None, attested_end, name)?;
                heals.push(format!("the {name} log is empty; it would be initialised"));
                Ok(None)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// The data length the digest index in `digest_dir` durably attests for the `name` log whose
    /// header is `header` (see [`AttestedLog::end`]), read with a read-only open: `0` when the
    /// index is absent or damaged (its contents: a short or invalid header), which attests
    /// nothing. A read the disk fails is an error ([`attestation_read_failure`]).
    fn attested_end(
        digest_dir: &Path,
        header: &DataHeader,
        name: &str,
    ) -> Result<u64, EpochDbError> {
        let opened = HdxIndex::<32, BuildHasherDefault<FxHasher>>::open_hdx_file(
            digest_dir,
            header,
            BuildHasherDefault::<FxHasher>::default(),
            true,
        );
        #[cfg(test)]
        let opened = match FAIL_NEXT_ATTESTED_END.with(|fail| fail.replace(false)) {
            true => Err(LoadHeaderError::IO(io::Error::from_raw_os_error(libc::EIO))),
            false => opened,
        };
        match opened {
            Ok(index) => Ok(index.data_file_length()),
            Err(LoadHeaderError::IO(e))
                if !matches!(e.kind(), io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof) =>
            {
                Err(attestation_read_failure(name, digest_dir, e))
            }
            Err(_) => Ok(0),
        }
    }

    /// Refuse (`CorruptLog`) a log that holds no record (`None`: missing, or one the open would
    /// initialise) while its digest index attests acked records past the header: the log was lost
    /// (deleted, or left out of a copy or restore), and a writable open recreates it empty.
    /// Absent counts as corrupt, never new: rebuilding the indexes to match would drop every acked
    /// record silently. Judged by the log's content, not by whether this open created it, so a
    /// retry refuses the same way after the first attempt left a fresh log behind; and whatever
    /// the index's seal state, since the attested length is synced only after the data it covers.
    fn refuse_a_lost_log<V>(
        log: Option<&Pack<V>>,
        attested_end: u64,
        name: &str,
    ) -> Result<(), EpochDbError>
    where
        V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
    {
        let header = DATA_HEADER_BYTES as u64;
        if attested_end > header && !log.is_some_and(|log| log.any_content_after(header)) {
            return Err(EpochDbError::CorruptLog(format!(
                "the {name} log holds no record but its digest index attests {attested_end} \
                 bytes of acked records; the log was lost; `telcoin-network db repair` names the \
                 recovery"
            )));
        }
        Ok(())
    }

    /// One log's part of [`EpochRecordDb::assess`]: decode it read-only and classify it the way
    /// [`Self::open_append`] would. `digest_dir` is its digest index, whose on-disk data length
    /// attests the acked end, and `position_dir` its position index if it has one. A heal is
    /// described into `heals`; a refusal is returned.
    fn assess_log<V>(
        log: &Pack<V>,
        digest_dir: &Path,
        position_dir: Option<&Path>,
        name: &str,
        heals: &mut Vec<String>,
    ) -> Result<(), EpochDbError>
    where
        V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
    {
        let mut iter = log.raw_iter().map_err(|e| EpochDbError::HeaderLoad(e.to_string()))?;
        let mut consistent_end = iter.logical_position();
        let stop = loop {
            let pos = iter.logical_position();
            match iter.next() {
                None => break None,
                Some(Ok(_)) => consistent_end = iter.logical_position(),
                Some(Err(e)) if e.is_read_failure() => return Err(read_failure(name, pos, e)),
                Some(Err(e)) => break Some(e),
            }
        };
        drop(iter);
        if !log.opened_unclean() {
            let Some(cause) = stop else { return Ok(()) };
            return Err(EpochDbError::CorruptLog(format!(
                "sealed {name} log stops decoding at offset {consistent_end} of {} ({cause}); \
                 at-rest corruption; `telcoin-network db repair` names the recovery",
                log.file_len()
            )));
        }
        Self::refuse_dropping_acked(
            log,
            &Self::attested_log(log, digest_dir, position_dir, name)?,
            name,
        )?;
        heals.push(format!(
            "{name} log was not cleanly closed: {} byte(s) past offset {consistent_end} would be \
             truncated and its indexes rebuilt",
            log.file_len().saturating_sub(consistent_end)
        ));
        Ok(())
    }

    /// What the on-disk indexes of the `name` log attest ([`AttestedLog`]), read with read-only
    /// opens before any index is opened for writing or discarded. An index the disk fails to read
    /// fails this ([`attestation_read_failure`]): an unknown attestation must not pass for none.
    fn attested_log<V>(
        log: &Pack<V>,
        digest_dir: &Path,
        position_dir: Option<&Path>,
        name: &str,
    ) -> Result<AttestedLog, EpochDbError>
    where
        V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
    {
        let end = Self::attested_end(digest_dir, log.header(), name)?;
        // Read straight from the index file: a read-only open refuses an unsealed (crashed)
        // index, and a writable one would heal it, while this must attest the same offsets
        // whether the caller is the writable open or the read-only assessment.
        let offsets = match position_dir {
            Some(dir) => {
                let path = dir.join("index.pdx");
                PositionIndex::<u64>::raw_entries(&path, log.header())
                    .map_err(|e| attestation_read_failure(name, &path, e))?
            }
            None => Vec::new(),
        };
        Ok(AttestedLog { end, offsets, committed: log.committed_end() })
    }

    /// Does `log` hold an acked record that a rebuild would drop? The rebuild truncates the log at
    /// its first undecodable record, so this asks whether a record AFTER that tear was acked:
    /// one that decodes and ends within `attested.end`, the digest index's durably synced data
    /// length. Such a record was acked after the damaged one, so the damage is at-rest
    /// corruption of acked data, not an unacked torn tail (mirrors `ConsensusPack`'s
    /// `output_after_tear`). Records past `attested.end` were never acked (a crash can persist
    /// unacked records out of order) and do not count, and a physically truncated tail has
    /// nothing after it, so both still heal (INV1).
    ///
    /// Two ways to find such a record. The walk continues past the tear frame by frame, skipping
    /// undecodable frames while it makes forward progress. A damaged size prefix desyncs that
    /// walk, so the position index's recorded offsets are tried too: an attested record that
    /// still decodes at its recorded offset past the tear (mirrors `ConsensusPack`'s
    /// `attested_record_survives`).
    ///
    /// Independently of both, a tail commit marker past the point the rebuild would keep means
    /// acked data would be dropped, even with nothing decodable after the damage and no readable
    /// index (mirrors `ConsensusPack::recover_pack`).
    ///
    /// A read the disk fails is an error, never a tear: the walk cannot tell what lies behind it.
    fn acked_damage_after_tear<V>(
        log: &Pack<V>,
        attested: &AttestedLog,
        name: &str,
    ) -> Result<bool, EpochDbError>
    where
        V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
    {
        let mut iter = log.raw_iter().map_err(|e| EpochDbError::HeaderLoad(e.to_string()))?;
        let mut tear: Option<u64> = None;
        let mut last_pos = iter.logical_position();
        loop {
            match iter.next() {
                None => break,
                Some(Ok(_)) => {
                    let end = iter.logical_position();
                    if tear.is_some() && end <= attested.end {
                        return Ok(true);
                    }
                    last_pos = end;
                }
                Some(Err(e)) if e.is_read_failure() => {
                    return Err(read_failure(name, iter.logical_position(), e));
                }
                Some(Err(_)) => {
                    tear.get_or_insert(last_pos);
                    let pos = iter.logical_position();
                    if pos <= last_pos {
                        break; // no forward progress: the walk cannot see past here
                    }
                    last_pos = pos;
                }
            }
        }
        // The rebuild keeps the log up to its first undecodable record (or all of it).
        let kept_end = tear.unwrap_or(last_pos);
        if attested.committed.is_some_and(|committed| kept_end < committed) {
            return Ok(true);
        }
        let Some(tear) = tear else { return Ok(false) };
        for &offset in attested.offsets.iter().filter(|&&offset| offset > tear) {
            if Self::record_decodes_within(log, offset, attested.end, name)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Does the record at `offset` of `log` decode, ending within `attested_end`? A read the disk
    /// fails is an error (see [`Self::acked_damage_after_tear`]).
    fn record_decodes_within<V>(
        log: &Pack<V>,
        offset: u64,
        attested_end: u64,
        name: &str,
    ) -> Result<bool, EpochDbError>
    where
        V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
    {
        let mut iter = log.raw_iter().map_err(|e| EpochDbError::HeaderLoad(e.to_string()))?;
        if iter.set_position(offset).is_err() {
            return Ok(false);
        }
        match iter.next() {
            Some(Ok(_)) => Ok(iter.logical_position() <= attested_end),
            Some(Err(e)) if e.is_read_failure() => Err(read_failure(name, offset, e)),
            _ => Ok(false),
        }
    }

    /// Before a log's indexes are discarded and rebuilt, refuse (`CorruptLog`, nothing changed)
    /// if the rebuild would drop an ACKED record (see [`Self::acked_damage_after_tear`]).
    /// `attested` must have been read before any index was reset, so the refusal is repeatable:
    /// a retry still sees the same attested end. A `0` (invalidated, or unreadable index) or
    /// header-only digest-index marker attests nothing; the log's own commit marker still does.
    fn refuse_dropping_acked<V>(
        log: &Pack<V>,
        attested: &AttestedLog,
        name: &str,
    ) -> Result<(), EpochDbError>
    where
        V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
    {
        let attests = attested.end > DATA_HEADER_BYTES as u64 || attested.committed.is_some();
        if attests && Self::acked_damage_after_tear(log, attested, name)? {
            return Err(EpochDbError::CorruptLog(format!(
                "{name} log has an undecodable record followed by acked records (durably synced \
                 through offset {}); at-rest corruption of acked data; \
                 `telcoin-network db repair` names the recovery",
                attested.end
            )));
        }
        Ok(())
    }

    fn open_append<P: AsRef<Path>>(path: P, start_epoch: Epoch) -> Result<Self, EpochDbError> {
        let base_dir = path.as_ref();
        create_dir_synced(base_dir)?;
        let have_records = std::fs::exists(base_dir.join(Self::RECORDS_NAME))?;
        let have_certs = std::fs::exists(base_dir.join(Self::CERTS_NAME))?;

        let mut records = Pack::<EpochRecord>::open(
            base_dir.join(Self::RECORDS_NAME),
            Self::PACK_EPOCH,
            false,
            PackCompression::ZStd,
            EPOCH_PACK_VERSION,
        )?;
        let mut certs = Pack::<EpochCertificate>::open(
            base_dir.join(Self::CERTS_NAME),
            Self::CERT_PACK_EPOCH,
            false,
            PackCompression::ZStd,
            EPOCH_PACK_VERSION,
        )?;

        // What the indexes attest about the logs, read before any index is opened for writing or
        // discarded: a rebuild below must refuse to drop an acked record, and once an index is
        // reset its attestation is gone. Read read-only and per index, so one damaged index
        // (which the rebuild replaces anyway) never blinds the check for the others. An index
        // the disk fails to read fails the open here, before anything is cut or discarded.
        let attested_records = Self::attested_log(
            &records,
            &base_dir.join(Self::RECORD_HASH_NAME),
            Some(&base_dir.join(Self::EPOCH_POS_NAME)),
            "records",
        )?;
        let attested_certs =
            Self::attested_log(&certs, &base_dir.join(Self::CERT_HASH_NAME), None, "certs")?;
        // A log that holds no record beside an index that attests acked ones was lost, not new:
        // refuse before any index is reset or stamped to the fresh length.
        Self::refuse_a_lost_log(Some(&records), attested_records.end, "records")?;
        Self::refuse_a_lost_log(Some(&certs), attested_certs.end, "certs")?;

        // Open the position + digest indexes; if any is unreadable, fall back to a fresh set and
        // force a rebuild from the data logs below rather than failing the open. A corrupt sidecar
        // index must not brick the node -- the data logs are authoritative. Validate before
        // mutating: the rebuild must not drop acked records, and the refusal must come before the
        // reset so a retry finds the same on-disk state.
        let (mut epoch_idx, mut record_digests, mut cert_digests, index_open_failed) =
            match Self::try_open_indexes(base_dir, &records, &certs) {
                Ok((epoch_idx, record_digests, cert_digests)) => {
                    (epoch_idx, record_digests, cert_digests, false)
                }
                Err(e) => {
                    warn!(
                        target: "epoch-db",
                        "epoch-records index failed to open ({e}); discarding and rebuilding all \
                         indexes from the data logs"
                    );
                    Self::refuse_dropping_acked(&records, &attested_records, "records")?;
                    Self::refuse_dropping_acked(&certs, &attested_certs, "certs")?;
                    let (epoch_idx, record_digests, cert_digests) =
                        Self::reset_indexes(base_dir, &records, &certs)?;
                    (epoch_idx, record_digests, cert_digests, true)
                }
            };

        // A freshly created log (its index attests nothing, checked above): initialise the stored
        // data length in its digest index.
        if !have_records {
            record_digests.set_data_file_length(records.file_len());
        }
        if !have_certs {
            cert_digests.set_data_file_length(certs.file_len());
        }

        // Rebuild the indexes from the authoritative data logs when they were unreadable (above),
        // were not cleanly sealed, or their tracked data length disagrees with the log -- e.g. an
        // hdx split whose new buckets reached disk but whose header/`data_file_length` did not,
        // silently dropping the moved keys (see `ConsensusPack::recover_pack`). Do NOT run the
        // index-trusting `heal_*` first: a stale position index could mis-bound the log and
        // permanently drop durable records. On a clean open the indexes are trusted and only the
        // cheap `heal_*` validation runs. An empty position index beside a digest index that holds
        // records was lost (its directory removed, or recreated empty), not new: a writable open
        // creates a missing one fresh and clean, and trusting it would miss every by-epoch read
        // (mirrors `ConsensusPack::files_consistent`). Both digest indexes are small (an entry per
        // epoch), so every bucket's CRC is checked, not only the first one their open checks: a
        // clean open would otherwise trust a damaged bucket (see `buckets_damaged`).
        let must_rebuild = index_open_failed
            || records.opened_unclean()
            || certs.opened_unclean()
            || epoch_idx.opened_unclean()
            || record_digests.opened_unclean()
            || cert_digests.opened_unclean()
            || record_digests.data_file_length() != records.file_len()
            || cert_digests.data_file_length() != certs.file_len()
            || (epoch_idx.is_empty() && !record_digests.is_empty())
            || Self::buckets_damaged(&record_digests)
            || Self::buckets_damaged(&cert_digests);
        if must_rebuild {
            // Validate before mutating: a recovery that fails must leave the state a retry needs.
            // (Already checked above when an index failed to open.)
            if !index_open_failed {
                Self::refuse_dropping_acked(&records, &attested_records, "records")?;
                Self::refuse_dropping_acked(&certs, &attested_certs, "certs")?;
            }
            let (idx, rdig, cdig) = Self::reset_indexes(base_dir, &records, &certs)?;
            epoch_idx = idx;
            record_digests = rdig;
            cert_digests = cdig;
            Self::rebuild_indexes(
                &mut records,
                &mut certs,
                &mut epoch_idx,
                &mut record_digests,
                &mut cert_digests,
            )?;
            // Recovery made both logs + rebuilt indexes self-consistent; clear their unclean flags
            // so the clean `Drop` re-seals them and the next open skips this rebuild (rather than
            // rebuilding on every restart). A durability failure still independently blocks the
            // seal.
            records.mark_consistent();
            certs.mark_consistent();
            epoch_idx.mark_consistent();
            record_digests.mark_consistent();
            cert_digests.mark_consistent();
        } else {
            // Clean open: nothing was unclean, so the handles will seal normally; only the cheap
            // index-lag heal runs.
            Self::heal_records(&mut records, &mut epoch_idx, &record_digests)?;
            Self::heal_certs(&mut certs, &cert_digests)?;
        }

        // Derive start_epoch from the first stored record if present.
        let start_epoch = if !epoch_idx.is_empty() {
            epoch_idx
                .load(0)
                .and_then(|pos| records.fetch(pos))
                .map_err(EpochDbError::unreadable("the first stored record"))?
                .epoch
        } else {
            start_epoch
        };

        // Recovery (or a clean open) has just proven everything in the logs durable.
        let (records_len, certs_len) = (records.file_len(), certs.file_len());
        let mut inner = Self {
            records,
            certs,
            epoch_idx,
            record_digests,
            cert_digests,
            start_epoch,
            dummy_epoch0: None,
            certified_watermark: 0,
            committed_lens: (records_len, certs_len),
            index_invalidated: (false, false),
            #[cfg(test)]
            fail_index_save_after_append: false,
            #[cfg(test)]
            fail_epoch_slot_save_after_digest: false,
            unreadable_certs: HashSet::new(),
        };
        inner.seed_certified_watermark();
        Ok(inner)
    }

    /// Save an [`EpochRecord`] without a certificate.
    /// Returns `Ok(())` idempotently if the record is already stored.
    /// This saves a tempary epoch 0 zero record to allow the chain to start.
    fn save_dummy_epoch0(&mut self, record: EpochRecord) -> Result<(), EpochDbError> {
        if record.epoch == 0 {
            self.dummy_epoch0 = Some(record);
            Ok(())
        } else {
            Err(EpochDbError::EpochOutOfOrder(record.epoch, 0))
        }
    }

    /// Save an [`EpochRecord`] without a certificate.
    /// Idempotent: returns `Ok(())` if the record is already stored.
    ///
    /// **Atomic** (mirrors `ConsensusPack::rollback_output`): the record is appended to the data
    /// log *before* its indexes are written, so if an index save fails after the append the
    /// appended bytes would otherwise be left orphaned and a retry would append a duplicate. On
    /// any error the append + index writes are rolled back, so a retry re-appends cleanly at
    /// the same offset and, if the process reopens first, the desynced digest marker forces an
    /// index rebuild from the (rewound) data log.
    fn save_record(&mut self, record: EpochRecord) -> Result<(), EpochDbError> {
        let epoch = record.epoch;
        let idx = epoch.saturating_sub(self.start_epoch) as u64;

        if (idx as usize) < self.epoch_idx.len() {
            // Already stored: idempotent success for the same record. Epoch records are identical
            // on every node, so a different one is divergence, refused rather than silently
            // dropped. (An epoch before the first stored one has nothing to compare against.)
            if epoch >= self.start_epoch {
                let stored = self
                    .epoch_idx
                    .load(idx)
                    .and_then(|pos| self.records.fetch(pos))
                    .map_err(EpochDbError::unreadable(format!("epoch {epoch}'s stored record")))?
                    .digest();
                let offered = record.digest();
                if stored != offered {
                    return Err(EpochDbError::ConflictingRecord { epoch, stored, offered });
                }
            }
            return Ok(());
        } else if idx as usize != self.epoch_idx.len() {
            return Err(EpochDbError::EpochOutOfOrder(
                self.start_epoch + self.epoch_idx.len() as Epoch,
                epoch,
            ));
        }

        let data_start = self.records.file_len();
        let idx_len = self.epoch_idx.len();
        if let Err(e) = self.append_and_index_record(&record, idx) {
            self.rollback_record(data_start, idx_len);
            return Err(e);
        }
        // Once invalidated, the marker stays at `0` until a reopen rebuilds the index: a later
        // successful save must not make a possibly damaged index look trusted again.
        if !self.index_invalidated.0 {
            self.record_digests.set_data_file_length(self.records.file_len());
        }
        Ok(())
    }

    /// Append the record and write both of its indexes. The caller snapshots the pre-append lengths
    /// and calls [`Self::rollback_record`] if this returns `Err`, so the save is atomic.
    fn append_and_index_record(
        &mut self,
        record: &EpochRecord,
        idx: u64,
    ) -> Result<(), EpochDbError> {
        let record_digest = record.digest();
        let record_pos =
            self.records.append(record).map_err(|e| EpochDbError::Append(e.to_string()))?;
        // Test-only injection: fail the index save after the append to exercise the rollback.
        #[cfg(test)]
        if std::mem::take(&mut self.fail_index_save_after_append) {
            return Err(EpochDbError::IndexAppend(
                "injected post-append index failure".to_string(),
            ));
        }
        self.record_digests
            .save(record_digest.into(), record_pos)
            .map_err(|e| EpochDbError::IndexAppend(format!("record digest: {e}")))?;
        #[cfg(test)]
        if std::mem::take(&mut self.fail_epoch_slot_save_after_digest) {
            return Err(EpochDbError::IndexAppend("injected epoch slot failure".to_string()));
        }
        self.epoch_idx
            .save(idx, record_pos)
            .map_err(|e| EpochDbError::IndexAppend(format!("epoch position: {e}")))?;
        Ok(())
    }

    /// Undo a partial [`Self::append_and_index_record`]: roll the data log + position index back to
    /// their pre-append lengths and invalidate the digest commit marker so the next open rebuilds
    /// every index from the (now-rewound) data log. `0` can never equal a real data length (it is
    /// always `>=` the pack header), so `files_consistent` always fails — same discipline as
    /// `ConsensusPack::rollback_output`. The invalidation is sticky (see `index_invalidated`).
    fn rollback_record(&mut self, data_start: u64, idx_len: usize) {
        rewind_after_failed_save(&mut self.records, data_start);
        self.epoch_idx.rewind_to_len(idx_len);
        self.index_invalidated.0 = true;
        self.record_digests.set_data_file_length(0);
    }

    /// Save an [`EpochRecord`] paired with its [`EpochCertificate`].
    /// If the record is already stored, only the certificate is saved.
    /// The certificate save is idempotent: a stored certificate that reads back is kept (see
    /// [`Self::cert_stored`]).
    fn save(&mut self, record: EpochRecord, cert: EpochCertificate) -> Result<(), EpochDbError> {
        let record_digest = record.digest();
        // The cert is filed under the record's digest: refuse one that certifies another record
        // before anything is written.
        if cert.epoch_hash != record_digest {
            return Err(EpochDbError::CertificateMismatch {
                record: record_digest,
                certified: cert.epoch_hash,
            });
        }

        // Save the record (idempotent, atomic).
        self.save_record(record)?;

        if self.cert_stored(record_digest)? {
            return Ok(());
        }

        self.save_cert_atomic(record_digest.into(), &cert)
    }

    /// Save an [`EpochCertificate`] keyed by `digest`. Idempotent (see [`Self::cert_stored`]).
    fn save_certificate(
        &mut self,
        digest: EpochDigest,
        cert: EpochCertificate,
    ) -> Result<(), EpochDbError> {
        if cert.epoch_hash != digest {
            return Err(EpochDbError::CertificateMismatch {
                record: digest,
                certified: cert.epoch_hash,
            });
        }
        if self.cert_stored(digest)? {
            return Ok(());
        }
        self.save_cert_atomic(digest.into(), &cert)
    }

    /// Whether a certificate for `digest` is already stored, judged by reading it back, not by
    /// the index alone. One that is indexed but does not read back is an error carrying the cause,
    /// never "stored" (a save would be a silent no-op) nor "absent": a replacement appended after
    /// it would leave the damaged certificate in the log, where an unclean reopen's rebuild
    /// refuses to drop the acked certificates past it, so the cure is a backup of the epoch-records
    /// files (`db repair` names the recovery).
    fn cert_stored(&mut self, digest: EpochDigest) -> Result<bool, EpochDbError> {
        self.try_cert_by_digest(digest).map(|cert| cert.is_some()).map_err(
            EpochDbError::unreadable(format!("the stored certificate for record {digest}")),
        )
    }

    /// Atomically append a certificate and index it by `key` (same rollback discipline as
    /// [`Self::save_record`]).
    fn save_cert_atomic(&mut self, key: B256, cert: &EpochCertificate) -> Result<(), EpochDbError> {
        let data_start = self.certs.file_len();
        let append_and_index = |this: &mut Self| -> Result<(), EpochDbError> {
            let cert_pos =
                this.certs.append(cert).map_err(|e| EpochDbError::Append(e.to_string()))?;
            this.cert_digests
                .save(key, cert_pos)
                .map_err(|e| EpochDbError::IndexAppend(format!("cert digest: {e}")))?;
            Ok(())
        };
        if let Err(e) = append_and_index(self) {
            rewind_after_failed_save(&mut self.certs, data_start);
            self.index_invalidated.1 = true;
            self.cert_digests.set_data_file_length(0);
            return Err(e);
        }
        if !self.index_invalidated.1 {
            self.cert_digests.set_data_file_length(self.certs.file_len());
        }
        Ok(())
    }

    /// Raw first-write-wins fetch of the record for `epoch`; collapses EVERY storage failure
    /// into `None` (logged). Callers that must distinguish corruption from absence use
    /// [`Self::try_record_by_epoch`] instead.
    fn record_by_epoch(&mut self, epoch: Epoch) -> Option<EpochRecord> {
        self.try_record_by_epoch(epoch)
            .inspect_err(|e| {
                error!(target: "epoch-db", epoch, %e, "epoch record read failed (not a miss); reporting it absent");
            })
            .ok()
            .flatten()
    }

    /// Non-collapsing read of the record for `epoch`.
    ///
    /// `Ok(None)` only on genuine absence — an index or pack lookup failing with an error
    /// `fetch_error_is_absent` accepts. Every other storage failure (I/O, CRC mismatch,
    /// decode) surfaces as `Err` so the certified read path can classify it as
    /// [`CertifiedRecordError::Storage`] instead of a retryable "missing".
    fn try_record_by_epoch(&mut self, epoch: Epoch) -> Result<Option<EpochRecord>, FetchError> {
        if epoch < self.start_epoch {
            return Ok(None);
        }
        if epoch == 0 && self.epoch_idx.is_empty() {
            Ok(self.dummy_epoch0.clone())
        } else {
            let Some(pos) = absent_to_none(self.epoch_idx.load((epoch - self.start_epoch) as u64))?
            else {
                return Ok(None);
            };
            let Some(record) = absent_to_none(self.records.fetch(pos))? else {
                return Ok(None);
            };
            // Defense in depth: the position index is keyed by `epoch - start_epoch`. If a
            // mis-keyed rebuild or a stale slot ever pointed this epoch at another epoch's record,
            // fail loud instead of returning the wrong epoch's record to the certified read path.
            if record.epoch != epoch {
                return Err(FetchError::CorruptIndex(format!(
                    "epoch index slot for epoch {epoch} resolves to a record for epoch {}",
                    record.epoch
                )));
            }
            Ok(Some(record))
        }
    }

    /// Fetch of the record stored under `digest`; collapses every storage failure into `None`
    /// (logged).
    ///
    /// An entry that resolves to no record, or to a record with another digest, is absent rather
    /// than damage: a save that fails after indexing its digest leaves the entry behind (the
    /// index has no removal, and the next successful save makes it durable), pointing at the end
    /// of the log or at whatever record a later save put there.
    fn record_by_digest(&mut self, digest: EpochDigest) -> Option<EpochRecord> {
        let read =
            absent_to_none(self.record_digests.load(digest.into())).and_then(|pos| match pos {
                Some(pos) if pos < self.records.file_len() => {
                    absent_to_none(self.records.fetch(pos))
                }
                _ => Ok(None),
            });
        match read {
            // The hash index has no per-hit CRC; verify the fetched record actually hashes to the
            // requested digest so a mis-keyed entry can't return a record for a different digest.
            Ok(record) => record.filter(|record| record.digest() == digest),
            Err(e) => {
                error!(target: "epoch-db", %digest, %e, "epoch record read by digest failed (not a miss); reporting it absent");
                None
            }
        }
    }

    /// Raw fetch of the certificate stored under `digest`; collapses EVERY storage failure
    /// into `None` (logged once per certificate: waiting never makes it readable, and a caller
    /// may poll). Callers that must distinguish corruption from absence use
    /// [`Self::try_cert_by_digest`] instead.
    fn cert_by_digest(&mut self, digest: EpochDigest) -> Option<EpochCertificate> {
        match self.try_cert_by_digest(digest) {
            Ok(cert) => cert,
            Err(e) => {
                if self.unreadable_certs.insert(digest) {
                    error!(target: "epoch-db", %digest, %e, "epoch certificate read failed (not a miss); reporting it absent");
                }
                None
            }
        }
    }

    /// Non-collapsing read of the certificate stored under `digest`; same absence semantics as
    /// [`Self::try_record_by_epoch`].
    fn try_cert_by_digest(
        &mut self,
        digest: EpochDigest,
    ) -> Result<Option<EpochCertificate>, FetchError> {
        let Some(pos) = absent_to_none(self.cert_digests.load(digest.into()))? else {
            return Ok(None);
        };
        let Some(cert) = absent_to_none(self.certs.fetch(pos))? else {
            return Ok(None);
        };
        // The hash index has no per-hit CRC; verify the fetched cert is actually keyed by the
        // requested digest so a mis-keyed/damaged index entry can't return a cert for a different
        // epoch (mirrors `record_by_digest` / `ConsensusPack::batch`).
        if cert.epoch_hash != digest {
            return Err(FetchError::CorruptIndex(format!(
                "cert-digest index for {digest} resolved a certificate for {}",
                cert.epoch_hash
            )));
        }
        Ok(Some(cert))
    }

    fn contains_epoch(&self, epoch: Epoch) -> bool {
        if epoch < self.start_epoch {
            return false;
        }
        if epoch == 0 && self.epoch_idx.is_empty() {
            self.dummy_epoch0.is_some()
        } else {
            ((epoch - self.start_epoch) as u64) < self.epoch_idx.len() as u64
        }
    }

    fn contains_dummy_epoch0(&self) -> bool {
        if self.epoch_idx.is_empty() {
            self.dummy_epoch0.is_some()
        } else {
            false
        }
    }

    /// What a downloaded record for `epoch` is checked against, `None` when this node does not
    /// store it: for epoch 0 the committee of the stored record 0, otherwise the digest and the
    /// `next_committee` of the record before.
    ///
    /// The dummy record 0 carries the genesis committee, which is certain. This node's own record
    /// 0 replaces it and, like any own record, may differ from the network's until it is
    /// certified.
    fn anchor_for(&mut self, epoch: Epoch) -> Option<RecordAnchor> {
        let genesis = epoch == 0 && self.contains_dummy_epoch0();
        let anchor = self.record_by_epoch(epoch.saturating_sub(1))?;
        let digest = anchor.digest();
        let certified = genesis || self.cert_by_digest(digest).is_some();
        Some(if epoch == 0 {
            let parent_hash = EpochDigest::default();
            RecordAnchor { parent_hash, committee: anchor.committee, certified }
        } else {
            RecordAnchor { parent_hash: digest, committee: anchor.next_committee, certified }
        })
    }

    /// Whether a record with `digest` is stored: read back and verified like
    /// [`Self::record_by_digest`], since the digest index alone can hold an entry a failed save
    /// left behind.
    fn contains_record_digest(&mut self, digest: EpochDigest) -> bool {
        self.record_by_digest(digest).is_some()
    }

    fn latest_record(&mut self) -> Option<EpochRecord> {
        if self.epoch_idx.is_empty() {
            self.dummy_epoch0.clone()
        } else {
            let latest_epoch = self.start_epoch + self.epoch_idx.len() as Epoch - 1;
            self.record_by_epoch(latest_epoch)
        }
    }

    /// True if `epoch` has both a stored record and a stored certificate for that record, each
    /// read back: a certificate that is indexed but does not read back does not count, so the
    /// certified watermark stops at it.
    ///
    /// The epoch-0 dummy record deliberately fails this check: it exists only to let the chain
    /// start and never has a certificate.
    fn epoch_certified(&mut self, epoch: Epoch) -> bool {
        self.record_by_epoch(epoch)
            .is_some_and(|record| self.cert_by_digest(record.digest()).is_some())
    }

    /// Return the first epoch in `0..tip_epoch` without a stored record + certificate pair, or
    /// `None` when every one is certified, resuming from (and advancing) the
    /// contiguous-certified-prefix watermark.
    ///
    /// The watermark only advances while the epoch at the watermark is certified, never to a
    /// max-certified-epoch: certs for older epochs legitimately arrive after newer epochs are
    /// certified (failed-quorum recovery and state-sync backfill), so the scan waits at the hole
    /// and self-heals on the scan after the backfill lands. Epochs below the watermark are
    /// immutable within a process: record insertion is idempotent and gap-rejecting, certs are
    /// append-only, and no delete message exists.
    fn first_missing_historical_cert(&mut self, tip_epoch: Epoch) -> Option<Epoch> {
        let resume_from = self.certified_watermark;
        let first_missing = (resume_from..tip_epoch)
            .find(|epoch| !self.epoch_certified(*epoch))
            .unwrap_or(tip_epoch);
        self.certified_watermark = self.certified_watermark.max(first_missing);
        (first_missing < tip_epoch).then_some(first_missing)
    }

    /// Seed the certified-prefix watermark from on-disk state at open (after the heal step), so
    /// the process's first boundary scan resumes instead of rescanning from epoch 0. Bounded by
    /// the stored epochs: epochs at or beyond `start_epoch + len` have no record yet, and the
    /// scan stops at the first uncertified epoch anyway.
    fn seed_certified_watermark(&mut self) {
        let stored_end = self
            .start_epoch
            .saturating_add(Epoch::try_from(self.epoch_idx.len()).unwrap_or(Epoch::MAX));
        let _ = self.first_missing_historical_cert(stored_end);
    }

    /// Clean-close: persist, then drop (which seals every file). Persisting first matters when the
    /// commit fails: `persist` then pulls the digest markers back to the last committed lengths
    /// before the indexes' drop makes them durable, so a close never attests records whose data
    /// was not made durable. A failure is logged; the next open recovers from it.
    fn close(mut self) {
        if let Err(e) = self.persist() {
            error!(target: "epoch-db", %e, "failed to persist the epoch-record logs at close");
        }
    }

    fn persist(&mut self) -> Result<(), EpochDbError> {
        if self.records.read_only() {
            return Ok(());
        }
        let committed = self.records.commit().and_then(|()| self.certs.commit());
        if let Err(e) = committed {
            // The data past the last successful commit is of unknown durability: pull the digest
            // markers back to it so a close cannot attest that tail (see `committed_lens`). An
            // invalidated marker stays at `0`.
            if !self.index_invalidated.0 {
                self.record_digests.set_data_file_length(self.committed_lens.0);
            }
            if !self.index_invalidated.1 {
                self.cert_digests.set_data_file_length(self.committed_lens.1);
            }
            return Err(EpochDbError::PersistError(e.to_string()));
        }
        self.committed_lens = (self.records.file_len(), self.certs.file_len());
        // Stamp each log's tail commit marker AFTER its data msync, so it can never point past
        // durable data. Best-effort and sync-free (a write into the mmap capacity padding): an
        // index-free record of the acked end that recovery refuses to truncate below, even when
        // the digest index that normally attests it will not open (see `refuse_dropping_acked`).
        self.records.stamp_commit_marker();
        self.certs.stamp_commit_marker();
        self.epoch_idx.sync().map_err(|e| EpochDbError::PersistError(e.to_string()))?;
        self.record_digests.sync().map_err(|e| EpochDbError::PersistError(e.to_string()))?;
        self.cert_digests.sync().map_err(|e| EpochDbError::PersistError(e.to_string()))?;
        Ok(())
    }
}

/// Errors returned by the epoch-records database.
#[derive(Debug, Clone)]
pub enum EpochDbError {
    /// An underlying I/O error.
    IO(Arc<io::Error>),
    /// Failed to load or decode a record header.
    HeaderLoad(String),
    /// Failed to append a record to a data log.
    Append(String),
    /// Failed to append an entry to an index.
    IndexAppend(String),
    /// Failed to open a data file or one of its indexes.
    Open(Arc<OpenError>),
    /// A stored entry did not read back: a storage failure, not a miss.
    Unreadable {
        /// The entry that was read, e.g. an epoch's record.
        what: String,
        /// Why it did not read back.
        source: Arc<FetchError>,
    },
    /// A record for this epoch was already saved.
    EpochAlreadySaved,
    /// Epoch records must be saved in order (expected, got).
    EpochOutOfOrder(Epoch, Epoch),
    /// No certificate is stored for the epoch.
    MissingCertificate(Epoch),
    /// No record is stored for the epoch.
    MissingRecord(Epoch),
    /// Failed to send a request to the database's background task.
    SendFailed,
    /// Failed to receive a response from the database's background task.
    ReceiveFailed,
    /// Failed to durably persist the database.
    PersistError(String),
    /// The epoch-records database is corrupt.
    CorruptDb,
    /// A data log does not decode, or is out of order, where it must: a cleanly-sealed log that
    /// stops decoding, damage below the acked frontier, a gap in the record chain, or a damaged
    /// bundle pack. Corruption to surface rather than silently truncate (INV4). Carries a
    /// human-readable location and cause.
    CorruptLog(String),
    /// An export bundle failed validation on the incremental append path.
    BundleValidation(String),
    /// A different record was offered for an epoch whose record is already stored. Epoch records
    /// are identical on every node, so this is divergence, never a routine re-save.
    ConflictingRecord {
        /// The epoch both records claim.
        epoch: Epoch,
        /// Digest of the record already stored.
        stored: EpochDigest,
        /// Digest of the record offered.
        offered: EpochDigest,
    },
    /// A certificate was saved with a record it does not certify: its `epoch_hash` is the digest
    /// of another record.
    CertificateMismatch {
        /// Digest of the record the certificate was saved with.
        record: EpochDigest,
        /// Digest of the record the certificate actually certifies.
        certified: EpochDigest,
    },
    /// Failed to join a background thread for the database.
    JoinError,
}

impl Error for EpochDbError {}

impl EpochDbError {
    /// Map a read failure of `what` (e.g. "epoch 7's record") to [`Self::Unreadable`].
    fn unreadable(what: impl Into<String>) -> impl FnOnce(FetchError) -> Self {
        let what = what.into();
        move |source| Self::Unreadable { what, source: Arc::new(source) }
    }

    /// Whether this is our own epoch store failing rather than a record or certificate it
    /// refused. A save or persist that fails locally stops the node for operator intervention
    /// (`manage_epoch_votes`, `collect_epoch_records`); a refusal must not, because what it
    /// refuses can be a peer's, and stopping on it would hand peers a kill switch.
    ///
    /// Local: the IO, open, append, index, read-back, persist, corruption and background-thread
    /// variants. They describe this node's files or actor, which no input reaches: a peer's
    /// record is validated and then written like our own, so a failed append, a stored entry
    /// that does not read back or a dead actor is the disk or the process, never the record.
    ///
    /// Not local:
    /// - `ConflictingRecord`, `CertificateMismatch`, `EpochOutOfOrder`, `EpochAlreadySaved`: the
    ///   store is intact and declined the write. On the sync and recovery paths the offered record
    ///   or certificate is a peer's (a different record for a stored epoch, a certificate for
    ///   another record, a record past the next slot).
    /// - `MissingRecord`, `MissingCertificate`: raised only by the bundle export, for an epoch not
    ///   yet certified to us (a failed vote quorum leaves its certificate for peers to supply).
    ///   Absence is not a failed write, and reads report a failure as absent, so these prove
    ///   nothing about the disk.
    /// - `BundleValidation`: the incremental export's check of the previous bundle, a derived copy;
    ///   on failure the export rebuilds the bundle from the store.
    ///
    /// The `match` has no catch-all, so a new variant has to be classified here.
    pub fn is_local_storage_failure(&self) -> bool {
        match self {
            Self::IO(_)
            | Self::HeaderLoad(_)
            | Self::Append(_)
            | Self::IndexAppend(_)
            | Self::Open(_)
            | Self::Unreadable { .. }
            | Self::SendFailed
            | Self::ReceiveFailed
            | Self::PersistError(_)
            | Self::CorruptDb
            | Self::CorruptLog(_)
            | Self::JoinError => true,
            Self::ConflictingRecord { .. }
            | Self::CertificateMismatch { .. }
            | Self::EpochOutOfOrder(..)
            | Self::EpochAlreadySaved
            | Self::MissingRecord(_)
            | Self::MissingCertificate(_)
            | Self::BundleValidation(_) => false,
        }
    }

    /// Split a failed epoch-store save by [`Self::is_local_storage_failure`]: our own store
    /// failing is returned with `what` as its context, so the caller's task ends with an error
    /// that stops the node; a refused record or certificate is only logged, because it can be a
    /// peer's and must never stop the node.
    pub fn stop_on_local_failure(self, what: String) -> eyre::Result<()> {
        if self.is_local_storage_failure() {
            return Err(eyre::Report::new(self).wrap_err(what));
        }
        error!(target: "epoch-manager", e = ?self, "{what}");
        Ok(())
    }
}

impl Display for EpochDbError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EpochDbError::IO(e) => write!(f, "IO({e})"),
            EpochDbError::HeaderLoad(e) => write!(f, "Header load error ({e})"),
            EpochDbError::Append(e) => write!(f, "Data append error ({e})"),
            EpochDbError::IndexAppend(e) => write!(f, "Index append error ({e})"),
            EpochDbError::Open(e) => write!(f, "Open error: {e}"),
            EpochDbError::Unreadable { what, source } => {
                write!(f, "{what} does not read back: {source}")
            }
            EpochDbError::EpochAlreadySaved => write!(f, "Epoch record already saved"),
            EpochDbError::EpochOutOfOrder(expected, got) => {
                write!(f, "Epochs must be saved in order; expected {expected}, got {got}")
            }
            EpochDbError::MissingCertificate(epoch) => {
                write!(f, "Missing certificate for epoch {epoch}")
            }
            EpochDbError::MissingRecord(epoch) => {
                write!(f, "Missing record for epoch {epoch}")
            }
            EpochDbError::SendFailed => write!(f, "Internal channel send failed"),
            EpochDbError::ReceiveFailed => write!(f, "Internal channel receive failed"),
            EpochDbError::PersistError(e) => write!(f, "Failed to persist: {e}"),
            EpochDbError::CorruptDb => write!(f, "Epoch records database is corrupt"),
            EpochDbError::CorruptLog(e) => write!(f, "Data log is corrupt: {e}"),
            EpochDbError::BundleValidation(e) => {
                write!(f, "Export bundle validation failed: {e}")
            }
            EpochDbError::ConflictingRecord { epoch, stored, offered } => write!(
                f,
                "epoch {epoch} already holds record {stored}; refusing the different record {offered}"
            ),
            EpochDbError::CertificateMismatch { record, certified } => write!(
                f,
                "certificate certifies record {certified}, not the record {record} it was saved with"
            ),
            EpochDbError::JoinError => write!(f, "Failed to join a background thread for DB"),
        }
    }
}

impl From<OpenError> for EpochDbError {
    fn from(value: OpenError) -> Self {
        Self::Open(Arc::new(value))
    }
}

impl From<io::Error> for EpochDbError {
    fn from(value: io::Error) -> Self {
        Self::IO(Arc::new(value))
    }
}

/// Write `values` into a fresh pack `data` stream at `path`, tagged with `uid_idx` and encoded
/// byte-compatibly with the read paths (`ZStd`, `EPOCH_PACK_VERSION`).
///
/// Removes any pre-existing file at `path` first, so a re-run overwrites rather than appends —
/// `Pack::open` opens read-write in append mode, so writing over a leftover file would otherwise
/// prepend prior-attempt records. A removal failure other than `NotFound` is surfaced as
/// [`EpochDbError::IO`] rather than ignored, since the stale file would otherwise survive and be
/// appended onto. Then opens the pack (which creates the file and writes its header), appends
/// every value in order, and commits so the file is complete on disk. Keeps the sentinel tags and
/// codec inside this crate so the export bundle stays readable by `read_records_from_pack` /
/// `read_certs_from_pack`.
fn write_bounded_pack<V>(path: &Path, uid_idx: u64, values: &[V]) -> Result<(), EpochDbError>
where
    V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
{
    // Enforce the "fresh" contract: a leftover file (e.g. from a prior failed export attempt) would
    // be appended to, not replaced. NotFound is the normal case; any other removal failure means
    // the stale file may survive, so surface it instead of appending a doubled pack.
    std::fs::remove_file(path)
        .or_else(|e| (e.kind() == io::ErrorKind::NotFound).then_some(()).ok_or(e))?;
    let mut pack =
        Pack::<V>::open(path, uid_idx, false, PackCompression::ZStd, EPOCH_PACK_VERSION)?;
    for value in values {
        pack.append(value).map_err(|e| EpochDbError::Append(e.to_string()))?;
    }
    pack.commit().map_err(|e| EpochDbError::PersistError(e.to_string()))?;
    Ok(())
}

/// Entry count and byte position of the final entry in `pack`, derived by walking the
/// record-size chain from the data header to the end of the file (bundle packs carry no sidecar
/// indexes, so the chain is the only structure available). Errors if the pack holds no entries
/// or the chain does not land exactly on the file length, so a truncated or torn pack can never
/// validate. Metadata-only: no entry is decompressed or deserialized.
fn pack_entry_chain<V>(pack: &mut Pack<V>) -> Result<(u64, u64), EpochDbError>
where
    V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
{
    let file_len = pack.file_len();
    let start = u64::try_from(DATA_HEADER_BYTES).unwrap_or(u64::MAX);
    let positions = std::iter::successors((start < file_len).then_some(start), |&pos| {
        pack.record_size(pos)
            .ok()
            .map(|size| pos.saturating_add(u64::from(size)))
            .filter(|&next| next < file_len)
    });
    let (count, last) = positions.fold((0_u64, None), |(count, _), pos| (count + 1, Some(pos)));
    let last = last
        .ok_or_else(|| EpochDbError::BundleValidation("previous pack holds no entries".into()))?;
    let last_size = pack
        .record_size(last)
        .map_err(|e| EpochDbError::BundleValidation(format!("unreadable final entry: {e}")))?;
    (last.saturating_add(u64::from(last_size)) == file_len).then_some((count, last)).ok_or_else(
        || EpochDbError::BundleValidation("entry chain does not reach the file length".into()),
    )
}

/// Copy the previous bundle's pack at `prev` over `dest`, verify the copy holds exactly
/// `expected_entries` entries ending with an entry accepted by `last_entry_ok`, then append
/// `value` and commit.
///
/// Any error aborts before the append, leaving the caller to fall back to a full rebuild;
/// `dest` lives inside the export's temp dir, so a partial copy is discarded with it. `prev` is
/// opened only through `std::fs::copy`, never for writing.
fn append_to_copied_pack<V, F>(
    prev: &Path,
    dest: &Path,
    uid_idx: u64,
    expected_entries: u64,
    last_entry_ok: F,
    value: &V,
) -> Result<(), EpochDbError>
where
    V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
    F: FnOnce(&V) -> bool,
{
    // Enforce the "fresh" contract like `write_bounded_pack`: `std::fs::copy` truncates an
    // existing destination, but remove first so a failed copy cannot leave stale prior-attempt
    // bytes behind for a later step to append onto.
    let _ = std::fs::remove_file(dest);
    std::fs::copy(prev, dest)?;
    let mut pack =
        Pack::<V>::open(dest, uid_idx, false, PackCompression::ZStd, EPOCH_PACK_VERSION)?;
    let (entries, last_pos) = pack_entry_chain(&mut pack)?;
    let last: V = pack
        .fetch(last_pos)
        .map_err(|e| EpochDbError::BundleValidation(format!("unreadable final entry: {e}")))?;
    (entries == expected_entries && last_entry_ok(&last)).then_some(()).ok_or_else(|| {
        EpochDbError::BundleValidation(format!(
            "expected {expected_entries} entries ending at the previous epoch, found {entries}"
        ))
    })?;
    pack.append(value).map_err(|e| EpochDbError::Append(e.to_string()))?;
    pack.commit().map_err(|e| EpochDbError::PersistError(e.to_string()))?;
    Ok(())
}

/// Build the `0..=record.epoch` bundle at `records_dest` / `certs_dest` by copying the previous
/// boundary's published packs and appending only the new epoch's `record` and `cert`.
///
/// Validation anchors both copied packs to the new record before anything is appended: each pack
/// must hold exactly `record.epoch` entries (epochs `0..=record.epoch - 1`), the last copied
/// record must be the previous epoch's with the digest `record.parent_hash` names, and the last
/// copied certificate must certify that same digest. A previous bundle that is absent,
/// truncated, reordered, or from a different chain therefore fails closed and the caller
/// rebuilds the bundle in full.
fn append_bundle_increment(
    prev_records: &Path,
    prev_certs: &Path,
    records_dest: &Path,
    certs_dest: &Path,
    record: &EpochRecord,
    cert: &EpochCertificate,
) -> Result<(), EpochDbError> {
    let expected_entries = u64::from(record.epoch);
    let prev_epoch = record.epoch.saturating_sub(1);
    let parent = record.parent_hash;
    append_to_copied_pack(
        prev_records,
        records_dest,
        Inner::PACK_EPOCH,
        expected_entries,
        |last: &EpochRecord| last.epoch == prev_epoch && last.digest() == parent,
        record,
    )?;
    append_to_copied_pack(
        prev_certs,
        certs_dest,
        Inner::CERT_PACK_EPOCH,
        expected_entries,
        |last: &EpochCertificate| last.epoch_hash == parent,
        cert,
    )
}

#[cfg(test)]
mod test {
    use std::{
        collections::BTreeSet,
        fs::OpenOptions,
        hash::BuildHasherDefault,
        io::{Seek as _, SeekFrom},
        os::unix::fs::FileExt as _,
        path::Path,
        sync::Arc,
    };

    use rand::{rngs::StdRng, SeedableRng as _};
    use roaring::RoaringBitmap;
    use tempfile::TempDir;
    use tn_types::{
        BlsAggregateSignature, BlsKeypair, BlsPublicKey, BlsSignature, BlsSigner,
        ConsensusHeaderDigest, ConsensusNumHash, Epoch, EpochCertificate, EpochDigest, EpochRecord,
        Signer as _,
    };

    use crate::{
        archive::{
            digest_index::HdxIndex,
            fxhasher::FxHasher,
            pack::{DataHeader, Pack, PackCompression, DATA_HEADER_BYTES},
            position_index::index::PositionIndex,
        },
        epoch_records::{
            epoch_committee_valid, CertifiedRecordError, EpochDbError, EpochRecordDb,
            EpochRecordValidation, Inner, CERTS_NAME, EPOCH_PACK_VERSION, RECORDS_NAME,
        },
    };

    // Minimal BlsSigner wrapper around a BlsKeypair.
    #[derive(Clone)]
    struct TestSigner(Arc<BlsKeypair>);

    impl TestSigner {
        fn new(rng: &mut StdRng) -> Self {
            Self(Arc::new(BlsKeypair::generate(rng)))
        }
    }

    impl BlsSigner for TestSigner {
        fn request_signature_direct(&self, msg: &[u8]) -> BlsSignature {
            self.0.sign(msg)
        }

        fn public_key(&self) -> BlsPublicKey {
            *self.0.public()
        }
    }

    /// Build an [`EpochRecord`] + [`EpochCertificate`] pair signed by all provided signers.
    fn make_test_pair(
        epoch: Epoch,
        signers: &[TestSigner],
        parent_hash: EpochDigest,
    ) -> (EpochRecord, EpochCertificate) {
        let next_committee: Vec<BlsPublicKey> = signers.iter().map(|s| s.public_key()).collect();
        make_test_pair_with_next(epoch, signers, next_committee, parent_hash)
    }

    /// Like [`make_test_pair`], but with a `next_committee` that differs from the serving
    /// committee — the shape an epoch record takes when the validator set changes.
    fn make_test_pair_with_next(
        epoch: Epoch,
        signers: &[TestSigner],
        next_committee: Vec<BlsPublicKey>,
        parent_hash: EpochDigest,
    ) -> (EpochRecord, EpochCertificate) {
        let committee: Vec<BlsPublicKey> = signers.iter().map(|s| s.public_key()).collect();
        let record = EpochRecord {
            epoch,
            committee,
            next_committee,
            parent_hash,
            final_consensus: ConsensusNumHash::new(
                (epoch as u64 + 1) * 10,
                ConsensusHeaderDigest::default(),
            ),
            ..Default::default()
        };

        let votes: Vec<_> = signers.iter().map(|s| record.sign_vote(s)).collect();
        let sigs: Vec<BlsSignature> = votes.iter().map(|v| v.signature).collect();
        let aggregated =
            BlsAggregateSignature::aggregate(&sigs, true).expect("aggregate signatures");
        let signature = aggregated.to_signature();
        let mut signed_authorities = RoaringBitmap::new();
        for i in 0..signers.len() as u32 {
            signed_authorities.push(i);
        }
        let cert = EpochCertificate { epoch_hash: record.digest(), signature, signed_authorities };
        (record, cert)
    }

    /// Build an [`EpochCertificate`] correctly keyed to `record` (`epoch_hash == record.digest()`)
    /// but signed by `foreign_signers` instead of the record's own committee — so it is filed
    /// and looked up cleanly (the digest matches) yet fails cryptographic verification against
    /// `record`.
    fn make_cert_signed_by(
        record: &EpochRecord,
        foreign_signers: &[TestSigner],
    ) -> EpochCertificate {
        let sigs: Vec<BlsSignature> =
            foreign_signers.iter().map(|s| record.sign_vote(s).signature).collect();
        let signature =
            BlsAggregateSignature::aggregate(&sigs, true).expect("aggregate").to_signature();
        let mut signed_authorities = RoaringBitmap::new();
        for i in 0..foreign_signers.len() as u32 {
            signed_authorities.push(i);
        }
        EpochCertificate { epoch_hash: record.digest(), signature, signed_authorities }
    }

    #[tokio::test]
    async fn read_records_and_certs_from_pack_round_trips() {
        let temp_dir = TempDir::with_prefix("read_records_from_pack").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        // Write a handful of records with their certificates, flush, and close so the on-disk
        // `epochs.pack` / `epoch_certs.pack` are complete.
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let mut records = Vec::new();
        let mut certs = Vec::new();
        let mut parent = EpochDigest::default();
        for epoch in 0..6u32 {
            let (record, cert) = make_test_pair(epoch, &signers, parent);
            parent = record.digest();
            db.save(record.clone(), cert.clone()).await.expect("save record + cert");
            records.push(record);
            certs.push(cert);
        }
        db.persist().await.expect("persist");
        drop(db);

        // Reading the bare packs (no sidecar indexes) must return every record and cert in order.
        let got_records = EpochRecordDb::read_records_from_pack(temp_dir.path().join(RECORDS_NAME))
            .expect("read records from pack");
        assert_eq!(got_records.len(), records.len());
        for (got, want) in got_records.iter().zip(records.iter()) {
            assert_eq!(got.epoch, want.epoch);
            assert_eq!(got.digest(), want.digest());
        }

        let got_certs = EpochRecordDb::read_certs_from_pack(temp_dir.path().join(CERTS_NAME))
            .expect("read certs from pack");
        assert_eq!(got_certs.len(), certs.len());
        for (got, want) in got_certs.iter().zip(certs.iter()) {
            assert_eq!(got.epoch_hash, want.epoch_hash);
        }
    }

    /// Each write's failure goes back to the caller that made it, and to no one else. The handle is
    /// shared by concurrent writers (the epoch-close path, the vote collector, state-sync), so a
    /// failure handed to whichever caller looked next (#1065, #1148) could leave the writer that
    /// failed believing its record saved, with its `persist` vouching for it.
    #[tokio::test]
    async fn each_write_failure_reaches_its_own_caller() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let temp_dir = TempDir::with_prefix("write_failure_own_caller").expect("temp dir");
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let other_writer = db.clone();

        // Writes the actor rejects (epochs 5 and 7 are out of order on an empty db), sent straight
        // to the actor, whose own verdict is what reaches the caller.
        let rejected = |epoch| {
            let db = db.clone();
            async move {
                let (tx, rx) = tokio::sync::oneshot::channel();
                let record = EpochRecord { epoch, ..Default::default() };
                db.tx
                    .send(super::EpochDbMessage::SaveRecord(record, tx))
                    .await
                    .expect("queue save");
                rx.await.expect("the actor replies to the write")
            }
        };
        let first = rejected(5).await.expect_err("the actor rejects epoch 5");
        assert!(matches!(first, EpochDbError::EpochOutOfOrder(0, 5)), "got {first:?}");
        let second = rejected(7).await.expect_err("the actor rejects epoch 7");
        assert!(matches!(second, EpochDbError::EpochOutOfOrder(0, 7)), "got {second:?}");

        // Another writer is unaffected: its save and its flush report only their own outcome.
        let (record, cert) = make_test_pair(0, &signers, EpochDigest::default());
        other_writer.save(record.clone(), cert).await.expect("an unrelated save succeeds");
        other_writer.persist().await.expect("an unrelated flush succeeds");
        assert_eq!(db.record_by_epoch(0).await.map(|r| r.digest()), Some(record.digest()));
        assert!(db.record_by_epoch(5).await.is_none(), "a rejected write is not stored");
        db.close().await;
    }

    /// A save the database refuses never drops the by-number routing of a record another writer
    /// stored for the same epoch: with epoch 0 stored, a save of epoch 1 with a certificate for
    /// another record (refused) races a plain save of epoch 1 (stored), and afterwards epoch 1's
    /// numbers, and only those, route to epoch 1.
    #[tokio::test]
    async fn a_refused_save_does_not_drop_a_stored_epochs_routing() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let temp_dir = TempDir::with_prefix("refused_save_routing").expect("temp dir");
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (record0, cert0) = make_test_pair(0, &signers, EpochDigest::default());
        db.save(record0.clone(), cert0).await.expect("save epoch 0");
        let (record1, _) = make_test_pair(1, &signers, record0.digest());
        let (_, foreign_cert) = make_test_pair(2, &signers, record1.digest());

        let (refused, stored) =
            tokio::join!(db.save(record1.clone(), foreign_cert), db.save_record(record1.clone()));
        assert!(
            matches!(refused, Err(EpochDbError::CertificateMismatch { .. })),
            "got {refused:?}"
        );
        stored.expect("the plain save of epoch 1 is stored");
        assert_eq!(db.record_by_epoch(1).await.map(|r| r.digest()), Some(record1.digest()));

        let final1 = record1.final_consensus.number;
        assert_eq!(*db.final_numbers.lock(), vec![record0.final_consensus.number, final1]);
        assert_eq!(db.number_to_epoch(final1), 1, "epoch 1's last number");
        assert_eq!(db.number_to_epoch(final1 + 1), 2, "past epoch 1: the next epoch");
        db.close().await;
    }

    /// By-number routing follows exactly the records stored: a refused out-of-order save adds no
    /// entry, re-saving a stored record adds none, and a reopen rebuilds the same routing.
    #[tokio::test]
    async fn routing_follows_the_stored_records() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let temp_dir = TempDir::with_prefix("routing_follows_records").expect("temp dir");
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (record0, cert0) = make_test_pair(0, &signers, EpochDigest::default());
        let (record1, cert1) = make_test_pair(1, &signers, record0.digest());
        let (record3, _) = make_test_pair(3, &signers, EpochDigest::default());
        db.save(record0.clone(), cert0).await.expect("save epoch 0");
        db.save(record1.clone(), cert1).await.expect("save epoch 1");
        let routing = vec![record0.final_consensus.number, record1.final_consensus.number];
        assert_eq!(*db.final_numbers.lock(), routing);

        let gap = db.save_record(record3).await.expect_err("epoch 3 skips epoch 2");
        assert!(matches!(gap, EpochDbError::EpochOutOfOrder(2, 3)), "got {gap:?}");
        db.save_record(record1.clone()).await.expect("re-saving a stored record");
        assert_eq!(*db.final_numbers.lock(), routing, "neither adds an entry");

        db.persist().await.expect("persist");
        db.close().await;
        let reopened = EpochRecordDb::open(temp_dir.path()).expect("reopen db");
        assert_eq!(*reopened.final_numbers.lock(), routing, "rebuilt from the stored records");
        reopened.close().await;
    }

    /// A save that stores its record and then fails on the certificate (here a certificates log
    /// that refuses appends) still routes the record, so the next epoch's save leaves no gap: the
    /// routing stays sorted and every number reaches its epoch, wherever the failure lands.
    #[tokio::test]
    async fn a_record_stored_by_a_failed_save_is_still_routed() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        for k in [3_u32, 5, 11] {
            let dir = TempDir::with_prefix("failed_save_routing").expect("temp dir");
            let mut parent = EpochDigest::default();
            let pairs: Vec<_> = (0..k + 2)
                .map(|epoch| {
                    let pair = make_test_pair(epoch, &signers, parent);
                    parent = pair.0.digest();
                    pair
                })
                .collect();
            {
                let db = EpochRecordDb::open(dir.path()).expect("open db");
                for (record, cert) in pairs[..k as usize].iter().cloned() {
                    db.save(record, cert).await.expect("save");
                }
                db.persist().await.expect("persist");
                db.close().await;
            }
            // Reopen with the certificates log refusing appends.
            let mut inner = Inner::open_append(dir.path(), 0).expect("open");
            inner.certs.fail_next_append_for_test();
            let finals: Vec<u64> = pairs[..k as usize]
                .iter()
                .map(|(record, _)| record.final_consensus.number)
                .collect();
            let (tx, rx) = tokio::sync::mpsc::channel(1000);
            let final_numbers = Arc::new(parking_lot::Mutex::new(finals));
            let routing = final_numbers.clone();
            let handle = std::thread::spawn(move || super::run_db_loop(inner, rx, routing));
            let db = EpochRecordDb {
                tx,
                handle: Arc::new(parking_lot::Mutex::new(Some(handle))),
                final_numbers,
                dead_logged: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            };

            let (record_k, cert_k) = pairs[k as usize].clone();
            db.save(record_k.clone(), cert_k).await.expect_err("the certificate append fails");
            assert!(db.contains_epoch(k).await, "k={k}: the record is stored despite the error");
            // Routed at once, not only at the next save: a number past epoch k's last is k + 1's.
            let past_k = record_k.final_consensus.number + 1;
            assert_eq!(db.number_to_epoch(past_k), k + 1, "k={k}: routed by the failed save");
            db.save_record(pairs[k as usize + 1].0.clone()).await.expect("the next epoch's record");

            let finals = db.final_numbers.lock().clone();
            assert!(finals.windows(2).all(|w| w[0] <= w[1]), "k={k}: sorted routing {finals:?}");
            assert_eq!(finals.len(), k as usize + 2, "k={k}: both new epochs routed");
            for (epoch, (record, _)) in pairs.iter().enumerate() {
                let last = record.final_consensus.number;
                assert_eq!(db.number_to_epoch(last), epoch as Epoch, "k={k}: epoch {epoch}");
            }
            db.close().await;
        }
    }

    #[test]
    fn write_bounded_pack_overwrites_stale_file() {
        // Regression test for finding #14: `write_bounded_pack` must produce a FRESH pack. A
        // leftover file (e.g. from a prior failed export attempt) must be overwritten, not
        // appended to — otherwise the bundle would carry prior-attempt records prepended to
        // this attempt's.
        let dir = TempDir::with_prefix("write_bounded_fresh").expect("temp dir");
        let path = dir.path().join("epoch_records");
        let first: Vec<EpochRecord> =
            (0..3).map(|epoch| EpochRecord { epoch, ..Default::default() }).collect();
        let second: Vec<EpochRecord> =
            (0..2).map(|epoch| EpochRecord { epoch, ..Default::default() }).collect();

        super::write_bounded_pack(&path, super::Inner::PACK_EPOCH, &first).expect("first write");
        super::write_bounded_pack(&path, super::Inner::PACK_EPOCH, &second).expect("second write");

        // Fresh, not append: reading back yields exactly the second write (2 records), not 3+2=5.
        let got = EpochRecordDb::read_records_from_pack(&path).expect("read records");
        assert_eq!(
            got.len(),
            2,
            "second write must overwrite, not append (got {} records)",
            got.len()
        );
        assert_eq!(got.iter().map(|r| r.epoch).collect::<Vec<_>>(), vec![0, 1]);
    }

    /// Issue #1080: a non-`NotFound` `remove_file` failure must surface as an error instead of
    /// being swallowed. A stale file surviving a failed removal would be appended onto, silently
    /// doubling the pack.
    #[test]
    #[cfg(unix)]
    fn write_bounded_pack_surfaces_remove_file_failure() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = TempDir::with_prefix("write_bounded_remove_err").expect("temp dir");
        let path = dir.path().join("epoch_records");
        let first: Vec<EpochRecord> =
            (0..3).map(|epoch| EpochRecord { epoch, ..Default::default() }).collect();
        super::write_bounded_pack(&path, super::Inner::PACK_EPOCH, &first).expect("first write");
        let stale_bytes = std::fs::read(&path).expect("read stale pack");

        // A probe file distinguishes root (directory permissions are bypassed, removal succeeds)
        // from a genuine `PermissionDenied` environment.
        let probe = dir.path().join("root-probe");
        std::fs::write(&probe, b"probe").expect("write probe");

        // Read-only directory: `remove_file` on its entries now fails with `PermissionDenied`.
        let writable = std::fs::metadata(dir.path()).expect("dir metadata").permissions();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o555))
            .expect("make dir read-only");
        if std::fs::remove_file(&probe).is_ok() {
            // Running as root (directory permissions are bypassed): the error branch is
            // unreachable, so the regression is untestable here. Say so loudly rather than
            // report a silently vacuous pass, then restore cleanup permissions.
            eprintln!(
                "write_bounded_pack_surfaces_remove_file_failure: SKIPPED (root bypasses \
                 directory permissions, so nothing was tested)"
            );
            std::fs::set_permissions(dir.path(), writable).expect("restore permissions");
        } else {
            let second: Vec<EpochRecord> =
                (0..2).map(|epoch| EpochRecord { epoch, ..Default::default() }).collect();
            let result = super::write_bounded_pack(&path, super::Inner::PACK_EPOCH, &second);

            // Restore before asserting so `TempDir` cleanup works even if an assertion fails.
            std::fs::set_permissions(dir.path(), writable).expect("restore permissions");

            let err = result.expect_err("removal failure must surface, not append");
            assert!(matches!(err, super::EpochDbError::IO(_)), "unexpected error: {err:?}");
            // The stale pack is byte-identical: nothing was appended.
            assert_eq!(std::fs::read(&path).expect("re-read pack"), stale_bytes);
        }
    }

    #[tokio::test]
    async fn first_missing_historical_cert_excludes_pending_tip() {
        // Finding #8: the export pre-check verifies historical certs `0..tip` are present,
        // EXCLUDING the tip epoch (whose cert is legitimately still pending at export
        // time).
        let dir = TempDir::with_prefix("first_missing_tip").expect("temp dir");
        let db = EpochRecordDb::open(dir.path()).expect("open db");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        // epochs 0..=2 each with a cert; epoch 3's record saved but its cert still pending.
        let mut parent = EpochDigest::default();
        for epoch in 0..=2u32 {
            let (record, cert) = make_test_pair(epoch, &signers, parent);
            parent = record.digest();
            db.save(record, cert).await.expect("save with cert");
        }
        let (record3, _cert3) = make_test_pair(3, &signers, parent);
        db.save_record(record3).await.expect("save record only");

        // tip = 3 scans 0..3 — all have certs — so nothing is missing (tip 3 excluded).
        assert_eq!(db.first_missing_historical_cert(3).await, None);
        // tip = 4 scans 0..4 — epoch 3 has no cert — so it is the first missing.
        assert_eq!(db.first_missing_historical_cert(4).await, Some(3));
    }

    #[tokio::test]
    async fn first_missing_historical_cert_detects_middle_gap() {
        // A historical cert missing in the middle (epoch 1) must be caught before the tip.
        let dir = TempDir::with_prefix("first_missing_gap").expect("temp dir");
        let db = EpochRecordDb::open(dir.path()).expect("open db");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let (r0, c0) = make_test_pair(0, &signers, EpochDigest::default());
        let (r1, _c1) = make_test_pair(1, &signers, r0.digest());
        let (r2, c2) = make_test_pair(2, &signers, r1.digest());
        db.save(r0, c0).await.expect("save 0 with cert");
        db.save_record(r1).await.expect("save 1 record only"); // cert never arrived
        db.save(r2, c2).await.expect("save 2 with cert");

        // tip = 3 scans 0..3 — epoch 1 has a record but no cert.
        assert_eq!(db.first_missing_historical_cert(3).await, Some(1));
    }

    #[test]
    fn missing_record_error_display() {
        // The record-absent case in `export_bounded_bundle` uses `MissingRecord`, not the
        // misleading `EpochOutOfOrder` ("Epochs must be saved in order...").
        assert_eq!(EpochDbError::MissingRecord(5).to_string(), "Missing record for epoch 5");
    }

    /// Our own store failing is local (the node stops); a refused write, an epoch not yet
    /// certified to us and a stale export bundle are not.
    #[test]
    fn local_storage_failures_are_classified() {
        let digest = EpochDigest::default();
        let local = [
            EpochDbError::IO(Arc::new(std::io::Error::other("disk"))),
            EpochDbError::HeaderLoad("header".into()),
            EpochDbError::Append("append".into()),
            EpochDbError::IndexAppend("index".into()),
            EpochDbError::Open(Arc::new(crate::archive::error::open::OpenError::InvalidFiles)),
            EpochDbError::Unreadable {
                what: "epoch 1's record".into(),
                source: Arc::new(crate::archive::error::fetch::FetchError::CrcFailed),
            },
            EpochDbError::SendFailed,
            EpochDbError::ReceiveFailed,
            EpochDbError::PersistError("msync".into()),
            EpochDbError::CorruptDb,
            EpochDbError::CorruptLog("gap".into()),
            EpochDbError::JoinError,
        ];
        for err in &local {
            assert!(err.is_local_storage_failure(), "{err}: our own store failing is local");
        }
        let refused = [
            EpochDbError::ConflictingRecord { epoch: 1, stored: digest, offered: digest },
            EpochDbError::CertificateMismatch { record: digest, certified: digest },
            EpochDbError::EpochOutOfOrder(1, 3),
            EpochDbError::EpochAlreadySaved,
        ];
        for err in &refused {
            assert!(!err.is_local_storage_failure(), "{err}: a refused write is not local");
        }
        for err in [EpochDbError::MissingRecord(1), EpochDbError::MissingCertificate(1)] {
            assert!(!err.is_local_storage_failure(), "{err}: an absent epoch is not local");
        }
        let bundle = EpochDbError::BundleValidation("stale".into());
        assert!(!bundle.is_local_storage_failure(), "the export rebuilds a stale bundle");
    }

    /// The split behind every epoch-store save on the vote and record-sync paths: our own store
    /// failing is returned (the node stops), a refused record or certificate, which a peer can
    /// send, is only logged.
    #[test]
    fn only_local_store_failures_stop_the_node() {
        let digest = EpochDigest::default();
        let refused = EpochDbError::ConflictingRecord { epoch: 1, stored: digest, offered: digest };
        assert!(refused.stop_on_local_failure("refused".into()).is_ok());
        let err = EpochDbError::SendFailed
            .stop_on_local_failure("failed to save".into())
            .expect_err("a dead epoch store is local");
        assert!(format!("{err:#}").contains("failed to save"), "unexpected error: {err:#}");
    }

    #[tokio::test]
    async fn test_epoch_record_db() {
        let temp_dir = TempDir::with_prefix("test_epoch_record_db").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        // Create and populate an initial database.
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");

        let num_records: u32 = 20;
        let mut pairs = Vec::new();
        let mut parent = EpochDigest::default();
        for epoch in 0..num_records {
            let (record, cert) = make_test_pair(epoch, &signers, parent);
            parent = record.digest();
            db.save(record.clone(), cert.clone()).await.expect("save");
            pairs.push((record, cert));
        }

        // Verify lookup by epoch and digest.
        for (record, cert) in &pairs {
            let by_epoch = db.record_by_epoch(record.epoch).await.expect("record by epoch");
            assert_eq!(by_epoch.digest(), record.digest());

            let by_digest = db.record_by_digest(record.digest()).await.expect("record by digest");
            assert_eq!(by_digest.digest(), record.digest());

            let cert_back = db.cert_by_digest(record.digest()).await.expect("cert by digest");
            assert_eq!(cert_back.epoch_hash, cert.epoch_hash);

            assert!(db.contains_epoch(record.epoch).await);
            assert!(db.contains_record_digest(record.digest()).await);
        }

        // Latest record should be the last one saved.
        let latest = db.latest_record().await.expect("latest record");
        assert_eq!(latest.epoch, num_records - 1);

        // A live actor reports alive, and the `ask`-based wrappers return real values on it
        // (not the dead-actor default). The dead-actor path returns None/false and logs
        // once per handle.
        assert!(db.is_alive(), "a running db actor must report alive");

        db.persist().await.expect("persist");
        drop(db);

        // Reopen in append mode and add more records.
        let db = EpochRecordDb::open(temp_dir.path()).expect("reopen db");
        for epoch in num_records..(num_records * 2) {
            let (record, cert) = make_test_pair(epoch, &signers, parent);
            parent = record.digest();
            db.save(record.clone(), cert.clone()).await.expect("save after reopen");
            pairs.push((record, cert));
        }
        for (record, _) in &pairs {
            let by_epoch = db.record_by_epoch(record.epoch).await.expect("record by epoch 2");
            assert_eq!(by_epoch.digest(), record.digest());
        }
        db.persist().await.expect("persist 2");
        drop(db);

        // Open and verify all records are still accessible.
        let db = EpochRecordDb::open(temp_dir.path()).expect("db open");
        for (record, cert) in pairs.iter() {
            let by_epoch = db.record_by_epoch(record.epoch).await.expect("static: record by epoch");
            assert_eq!(by_epoch.digest(), record.digest());

            let cert_back =
                db.cert_by_digest(record.digest()).await.expect("static: cert by digest");
            assert_eq!(cert_back.epoch_hash, cert.epoch_hash);
        }
        assert!(!db.contains_epoch(num_records * 2).await);
        for number in 0..pairs.len() * 10 {
            let epoch = (number.saturating_sub(1) / 10) as u32;
            assert_eq!(
                epoch,
                db.number_to_epoch(number as u64),
                "failed to get epoch for {number}"
            );
        }
        assert!(!db.contains_epoch(num_records * 2).await);
        drop(db);

        // --- Damage test: truncate the last byte of the records file. ---
        let records_path = temp_dir.path().join(RECORDS_NAME);
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&records_path)
            .expect("open records file");
        // The clean close appended an 8-byte sentinel past the last record; strip it and one more
        // byte so the truncation actually damages the final record (not just the sentinel).
        let original_len = f.seek(SeekFrom::End(0)).expect("seek");
        f.set_len(original_len - crate::archive::data_file::SENTINEL_LEN - 1).expect("truncate");
        drop(f);

        // Reopen should heal: last record is dropped, all others remain readable.
        let db = EpochRecordDb::open(temp_dir.path()).expect("open after damage");
        for (record, _) in pairs.iter().take(pairs.len() - 1) {
            let by_epoch = db
                .record_by_epoch(record.epoch)
                .await
                .unwrap_or_else(|| panic!("damaged reopen: epoch {}", record.epoch));
            assert_eq!(by_epoch.digest(), record.digest());
        }
        // The damaged final record should be gone.
        assert!(db.record_by_epoch((num_records * 2) - 1).await.is_none());

        // Re-save the last record and confirm it round-trips.
        let (last_record, last_cert) = pairs.last().unwrap().clone();
        db.save(last_record.clone(), last_cert).await.expect("re-save last");
        let recovered = db.record_by_epoch(last_record.epoch).await.expect("recovered");
        assert_eq!(recovered.digest(), last_record.digest());
        db.persist().await.expect("persist after heal");
        drop(db);

        // File should be back to the original length after healing + re-save.
        let mut f = OpenOptions::new().read(true).open(&records_path).expect("open records file");
        let restored_len = f.seek(SeekFrom::End(0)).expect("seek");
        assert_eq!(original_len, restored_len, "file length should be restored after re-save");

        // --- Damage test: extend the file with 100 garbage bytes. ---
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&records_path)
            .expect("open records file");
        let extended_len = f.seek(SeekFrom::End(0)).expect("seek");
        f.set_len(extended_len + 100).expect("extend +100");
        drop(f);

        let db = EpochRecordDb::open(temp_dir.path()).expect("open after extend");
        for (record, _) in &pairs {
            let by_epoch = db
                .record_by_epoch(record.epoch)
                .await
                .unwrap_or_else(|| panic!("extended reopen: epoch {}", record.epoch));
            assert_eq!(by_epoch.digest(), record.digest());
        }
        drop(db);

        // Healing should have truncated the garbage back to the correct length.
        let mut f = OpenOptions::new().read(true).open(&records_path).expect("open records file");
        let healed_len = f.seek(SeekFrom::End(0)).expect("seek");
        assert_eq!(extended_len, healed_len, "garbage bytes should be removed on reopen");
    }

    /// `EpochRecordDb::close` is an async drop: it must seal the epochs + certs packs before
    /// returning, so a reopen finds every record without needing a rebuild.
    #[tokio::test]
    async fn test_epoch_record_db_close_seals() {
        let temp_dir = TempDir::with_prefix("test_epoch_db_close").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let mut parent = EpochDigest::default();
        let mut records = Vec::new();
        for epoch in 0..5u32 {
            let (record, cert) = make_test_pair(epoch, &signers, parent);
            parent = record.digest();
            db.save(record.clone(), cert).await.expect("save");
            records.push(record);
        }
        // Async-close (sole reference) instead of dropping.
        db.close().await;

        // Reopen and confirm every record survived the close.
        let db = EpochRecordDb::open(temp_dir.path()).expect("reopen db");
        for record in &records {
            let back = db.record_by_epoch(record.epoch).await.expect("record by epoch after close");
            assert_eq!(back.digest(), record.digest());
        }
    }

    #[test]
    fn test_fresh_unclean_reopen_heals_header_only_padding() {
        // Regression for the crash where a fresh (never-appended) EpochRecordDb, grown to mmap
        // capacity (1 MiB) on the header write, could not reopen after an unclean exit: heal left
        // the zero padding in place and `EpochRecordDb::open`'s raw_iter decoded it as a
        // CRC-failing 0-size record, so the node could not restart.
        let dir = TempDir::with_prefix("test_fresh_unclean_reopen").expect("temp dir");

        // Create the packs (writes headers, grows files to 1 MiB) then skip Drop to model a crash
        // before any clean close — no sentinel is written, so the reopen sees padded files.
        let inner = Inner::open_append(dir.path(), 0).expect("fresh open_append");
        std::mem::forget(inner);

        // With the fix the padding is trimmed and the reopen succeeds (was: CorruptDb / crc
        // mismatch).
        let db = EpochRecordDb::open(dir.path()).expect("reopen after unclean fresh exit");
        drop(db); // clean close seals both packs at the header

        // Both packs are back to header + sentinel — no 1 MiB of sealed padding.
        // Mirrors the drop-then-stat assertion in `test_epoch_record_db`.
        let sealed = DATA_HEADER_BYTES as u64 + crate::archive::data_file::SENTINEL_LEN;
        for name in [RECORDS_NAME, CERTS_NAME] {
            let len = std::fs::metadata(dir.path().join(name)).expect("stat").len();
            assert_eq!(len, sealed, "{name} not trimmed to header");
        }

        // Idempotent: a second reopen still succeeds.
        EpochRecordDb::open(dir.path()).expect("second reopen");
    }

    /// A position index that is missing, or present but empty, beside a records log its digest
    /// index says holds records was lost, not new: the open must rebuild it (every by-epoch read
    /// would otherwise miss and the next save fail out of order), and the read-only assessment
    /// must predict that rebuild.
    #[tokio::test]
    async fn test_lost_position_index_rebuilds() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        for header_only in [false, true] {
            let temp_dir = TempDir::with_prefix("epoch_lost_pdx").expect("temp dir");
            let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
            let mut records = Vec::new();
            let mut parent = EpochDigest::default();
            for epoch in 0..6u32 {
                let (record, cert) = make_test_pair(epoch, &signers, parent);
                parent = record.digest();
                db.save(record.clone(), cert).await.expect("save");
                records.push(record);
            }
            db.close().await;

            let pdx_dir = temp_dir.path().join(Inner::EPOCH_POS_NAME);
            std::fs::remove_dir_all(&pdx_dir).expect("remove position index");
            if header_only {
                // A fresh, cleanly sealed index holding no entry.
                let log = Pack::<EpochRecord>::open(
                    temp_dir.path().join(RECORDS_NAME),
                    Inner::PACK_EPOCH,
                    true,
                    PackCompression::ZStd,
                    EPOCH_PACK_VERSION,
                )
                .expect("open records log");
                drop(
                    PositionIndex::<u64>::open_pdx_file(&pdx_dir, log.header(), "index.pdx", false)
                        .expect("create empty position index"),
                );
            }

            assert!(
                matches!(EpochRecordDb::assess(temp_dir.path()), Ok(Some(_))),
                "header_only={header_only}: the assessment must predict the rebuild"
            );
            let db = EpochRecordDb::open(temp_dir.path()).expect("reopen");
            for record in &records {
                let by_epoch = db.record_by_epoch(record.epoch).await.expect("record by epoch");
                assert_eq!(by_epoch.digest(), record.digest(), "header_only={header_only}");
            }
            let (next, _) = make_test_pair(6, &signers, parent);
            db.save_record(next).await.expect("the next epoch saves in order");
            db.persist().await.expect("persist");
            db.close().await;
            assert!(
                matches!(EpochRecordDb::assess(temp_dir.path()), Ok(None)),
                "header_only={header_only}: the rebuilt db closes clean"
            );
        }
    }

    #[tokio::test]
    async fn test_epoch_index_open_failure_rebuilds() {
        // Regression for finding #8(b): an unreadable sidecar index must not brick
        // `EpochRecordDb::open`. The data logs are authoritative, so a corrupt position/digest
        // index is discarded and rebuilt from them instead of failing the open (was:
        // `OpenError::IndexFileOpen` -> node cannot start).
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        // One case per index file; each is destructive so needs its own fresh DB.
        for (dir_name, file_name) in [
            (Inner::EPOCH_POS_NAME, "index.pdx"),
            (Inner::RECORD_HASH_NAME, "index.hdx"),
            (Inner::CERT_HASH_NAME, "index.hdx"),
        ] {
            let temp_dir = TempDir::with_prefix("epoch_index_open_failure").expect("temp dir");

            // Populate and cleanly close so the sidecar indexes exist on disk.
            let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
            let mut pairs = Vec::new();
            let mut parent = EpochDigest::default();
            for epoch in 0..12u32 {
                let (record, cert) = make_test_pair(epoch, &signers, parent);
                parent = record.digest();
                db.save(record.clone(), cert.clone()).await.expect("save");
                pairs.push((record, cert));
            }
            db.close().await;

            // Corrupt the index header so it fails to open (mirrors `break_index_file`).
            let index_path = temp_dir.path().join(dir_name).join(file_name);
            let f =
                OpenOptions::new().write(true).open(&index_path).expect("open index to corrupt");
            f.set_len(4).expect("truncate index header");
            drop(f);

            // Reopen: the unreadable index is discarded and rebuilt from the data logs, so the open
            // succeeds and every record + cert is still reachable.
            let db = EpochRecordDb::open(temp_dir.path())
                .unwrap_or_else(|e| panic!("reopen must rebuild {dir_name}/{file_name}: {e}"));
            for (record, cert) in &pairs {
                let by_epoch = db.record_by_epoch(record.epoch).await.expect("record by epoch");
                assert_eq!(by_epoch.digest(), record.digest());
                let by_digest =
                    db.record_by_digest(record.digest()).await.expect("record by digest");
                assert_eq!(by_digest.digest(), record.digest());
                let cert_back = db.cert_by_digest(record.digest()).await.expect("cert by digest");
                assert_eq!(cert_back.epoch_hash, cert.epoch_hash);
            }
            db.close().await;
        }
    }

    /// A cleanly-sealed data log that stops decoding during a rebuild is at-rest corruption of
    /// complete (acked) data — the rebuild must fail closed (`CorruptLog`) rather than silently
    /// truncate it (INV4). A sidecar index is broken so `must_rebuild` runs the rebuild over the
    /// sealed-but-corrupt log.
    #[tokio::test]
    async fn rebuild_fails_closed_on_sealed_log_corruption() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let temp_dir = TempDir::with_prefix("epoch_sealed_corruption").expect("temp dir");

        // Populate and cleanly close so both logs + indexes carry a clean-close sentinel.
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let mut parent = EpochDigest::default();
        for epoch in 0..3u32 {
            let (record, cert) = make_test_pair(epoch, &signers, parent);
            parent = record.digest();
            db.save(record, cert).await.expect("save");
        }
        db.close().await;

        // Corrupt a record payload in the SEALED records log. An in-place byte flip keeps the file
        // length (and the trailing clean-close sentinel) intact, so the log still reopens *sealed*
        // — the case a rebuild must never silently truncate.
        let recs_path = temp_dir.path().join(RECORDS_NAME);
        let mut bytes = std::fs::read(&recs_path).expect("read records log");
        bytes[DATA_HEADER_BYTES + 10] ^= 0xFF;
        std::fs::write(&recs_path, &bytes).expect("write corrupted records log");

        // Break a sidecar index so `must_rebuild` fires and `rebuild_indexes` runs over the sealed
        // log.
        let hdx = temp_dir.path().join(Inner::RECORD_HASH_NAME).join("index.hdx");
        let f = OpenOptions::new().write(true).open(&hdx).expect("open index to corrupt");
        f.set_len(4).expect("truncate index header");
        drop(f);

        // The rebuild must fail closed, not silently drop the sealed log's acked records.
        let err = EpochRecordDb::open(temp_dir.path())
            .expect_err("open must fail closed on sealed-log corruption");
        assert!(matches!(err, EpochDbError::CorruptLog(_)), "expected CorruptLog, got {err:?}");
        assert!(err.to_string().contains("crc32 mismatch"), "the decode cause is kept: {err}");
    }

    #[tokio::test]
    async fn test_epoch_unclean_reopen_rebuilds_indexes() {
        // Regression for finding #8(a): after an unclean shutdown a digest index can be stale (an
        // hdx split whose new buckets reached disk but whose header did not), silently losing keys.
        // The reopen must detect the unclean state and rebuild every index from the authoritative
        // data logs, so all persisted records/certs stay reachable and a re-save is idempotent (no
        // duplicate cert appended -- the #8 duplicate-append symptom).
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let temp_dir = TempDir::with_prefix("epoch_unclean_rebuild").expect("temp dir");

        // Populate + persist (durable data logs + synced markers) via the sync `Inner`, then
        // `mem::forget` to skip the clean close: models a crash -- durable logs, no sentinel.
        let mut pairs = Vec::new();
        {
            let mut inner = Inner::open_append(temp_dir.path(), 0).expect("open_append");
            let mut parent = EpochDigest::default();
            for epoch in 0..16u32 {
                let (record, cert) = make_test_pair(epoch, &signers, parent);
                parent = record.digest();
                inner.save(record.clone(), cert.clone()).expect("save");
                pairs.push((record, cert));
            }
            inner.persist().expect("persist");
            std::mem::forget(inner);
        }

        // The read-only assessment predicts a heal (not a refusal) for a plain unclean exit.
        assert!(
            matches!(EpochRecordDb::assess(temp_dir.path()), Ok(Some(_))),
            "an unclean exit must assess as healable"
        );
        // Reopen: unclean (no sentinel) -> indexes rebuilt from the logs; everything reachable.
        let db = EpochRecordDb::open(temp_dir.path()).expect("reopen after unclean exit");
        for (record, cert) in &pairs {
            let by_epoch = db.record_by_epoch(record.epoch).await.expect("record by epoch");
            assert_eq!(by_epoch.digest(), record.digest());
            let cert_back = db.cert_by_digest(record.digest()).await.expect("cert by digest");
            assert_eq!(cert_back.epoch_hash, cert.epoch_hash);
        }

        // Re-saving an already-stored pair must be idempotent: the rebuilt cert-digest index still
        // resolves the key, so no duplicate cert is appended.
        let (record, cert) = pairs[0].clone();
        db.save(record, cert).await.expect("idempotent re-save");
        db.persist().await.expect("persist");
        db.close().await;
        let certs = EpochRecordDb::read_certs_from_pack(temp_dir.path().join(CERTS_NAME))
            .expect("read certs");
        assert_eq!(
            certs.len(),
            pairs.len(),
            "re-save must not append a duplicate cert (got {} certs)",
            certs.len()
        );
    }

    /// After an unclean shutdown the logs are rebuilt from their WAL, dropping only an unacked torn
    /// tail. At-rest damage to an ACKED record (below the digest index's durably synced data
    /// length) must instead fail the open with `CorruptLog`, not silently truncate every later
    /// certified record. The refusal must change nothing, so a second open refuses too.
    #[test]
    fn test_unclean_rebuild_refuses_to_drop_acked_records() {
        use crate::archive::index::Index as _;
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_acked_tear").expect("temp dir");
        let damaged_at = {
            let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
            let mut parent = EpochDigest::default();
            for epoch in 0..8u32 {
                let (record, cert) = make_test_pair(epoch, &signers, parent);
                parent = record.digest();
                inner.save(record, cert).expect("save");
            }
            inner.persist().expect("persist");
            let pos = inner.epoch_idx.load(2).expect("epoch 2 offset");
            std::mem::forget(inner); // crash: durable logs, no clean-close sentinel
            pos
        };

        // Flip a payload byte of epoch 2's (persisted, acked) record.
        let path = dir.path().join(RECORDS_NAME);
        let mut bytes = std::fs::read(&path).expect("read records log");
        bytes[damaged_at as usize + 8] ^= 0xFF;
        std::fs::write(&path, &bytes).expect("write records log");

        // `db repair`'s dry run predicts the refusal.
        assert!(
            matches!(EpochRecordDb::assess(dir.path()), Err(EpochDbError::CorruptLog(_))),
            "the read-only assessment must predict the refusal"
        );
        for attempt in 1..=2 {
            let err = EpochRecordDb::open(dir.path())
                .err()
                .unwrap_or_else(|| panic!("open {attempt} must refuse to drop acked records"));
            assert!(matches!(err, EpochDbError::CorruptLog(_)), "open {attempt}: {err:?}");
        }
        assert_eq!(
            std::fs::read(&path).expect("read records log"),
            bytes,
            "a refused recovery must leave the log untouched"
        );
    }

    /// Eight records saved and persisted, then a crash: durable logs, no clean-close sentinel.
    /// Returns the directory and the records log's offset of epoch `damaged`.
    fn crashed_db_with_eight_records(damaged: u64) -> (TempDir, u64) {
        use crate::archive::index::Index as _;
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_crashed_db").expect("temp dir");
        let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
        let mut parent = EpochDigest::default();
        for epoch in 0..8u32 {
            let (record, cert) = make_test_pair(epoch, &signers, parent);
            parent = record.digest();
            inner.save(record, cert).expect("save");
        }
        inner.persist().expect("persist");
        let pos = inner.epoch_idx.load(damaged).expect("damaged epoch offset");
        std::mem::forget(inner);
        (dir, pos)
    }

    /// The acked-record guard must hold even when one index will not open: the rebuild replaces
    /// that index anyway, and the other indexes' attestations are read before anything is reset.
    /// Here the cert-digest index header is torn beside the damaged records log; the open must
    /// still refuse, not discard every index and truncate the acked records.
    #[test]
    fn test_unclean_rebuild_refuses_acked_damage_even_with_a_torn_index() {
        let (dir, damaged_at) = crashed_db_with_eight_records(2);
        let path = dir.path().join(RECORDS_NAME);
        let mut bytes = std::fs::read(&path).expect("read records log");
        bytes[damaged_at as usize + 8] ^= 0xFF;
        std::fs::write(&path, &bytes).expect("write records log");
        std::fs::OpenOptions::new()
            .write(true)
            .open(dir.path().join(Inner::CERT_HASH_NAME).join("index.hdx"))
            .expect("open cert hdx")
            .set_len(16)
            .expect("tear the cert digest index header");

        assert!(
            matches!(EpochRecordDb::assess(dir.path()), Err(EpochDbError::CorruptLog(_))),
            "the read-only assessment must predict the refusal"
        );
        for attempt in 1..=2 {
            let err = EpochRecordDb::open(dir.path())
                .err()
                .unwrap_or_else(|| panic!("open {attempt} must refuse to drop acked records"));
            assert!(matches!(err, EpochDbError::CorruptLog(_)), "open {attempt}: {err:?}");
        }
        assert_eq!(std::fs::read(&path).expect("read records log"), bytes, "log rewritten");
    }

    /// A damaged size prefix desyncs the frame-by-frame walk, so it cannot see the acked records
    /// behind the damage. The position index's recorded offsets re-frame them: a record that
    /// still decodes at its recorded offset past the tear is acked data the rebuild would drop.
    #[test]
    fn test_unclean_rebuild_refuses_acked_damage_behind_a_bad_size_prefix() {
        let (dir, damaged_at) = crashed_db_with_eight_records(2);
        let path = dir.path().join(RECORDS_NAME);
        let mut bytes = std::fs::read(&path).expect("read records log");
        // Size prefix of epoch 2's record: far past any valid size, so the walk stops dead.
        bytes[damaged_at as usize..damaged_at as usize + 4].copy_from_slice(&[0xFF; 4]);
        std::fs::write(&path, &bytes).expect("write records log");

        assert!(
            matches!(EpochRecordDb::assess(dir.path()), Err(EpochDbError::CorruptLog(_))),
            "the read-only assessment must predict the refusal"
        );
        let err = EpochRecordDb::open(dir.path()).expect_err("open must refuse");
        assert!(matches!(err, EpochDbError::CorruptLog(_)), "got {err:?}");
        assert_eq!(std::fs::read(&path).expect("read records log"), bytes, "log rewritten");
    }

    /// Flip one payload byte of the record at `at` in the records log; returns the damaged bytes.
    fn damage_record(dir: &Path, at: u64) -> Vec<u8> {
        let path = dir.join(RECORDS_NAME);
        let mut bytes = std::fs::read(&path).expect("read records log");
        bytes[at as usize + 8] ^= 0xFF;
        std::fs::write(&path, &bytes).expect("write records log");
        bytes
    }

    /// The open (and the dry run) must refuse, twice, and leave the damaged log untouched.
    fn assert_refuses_to_drop_acked(dir: &Path, damaged: &[u8]) {
        assert!(
            matches!(EpochRecordDb::assess(dir), Err(EpochDbError::CorruptLog(_))),
            "the read-only assessment must predict the refusal"
        );
        for attempt in 1..=2 {
            let err = EpochRecordDb::open(dir)
                .err()
                .unwrap_or_else(|| panic!("open {attempt} must refuse to drop acked records"));
            assert!(matches!(err, EpochDbError::CorruptLog(_)), "open {attempt}: {err:?}");
        }
        assert_eq!(
            std::fs::read(dir.join(RECORDS_NAME)).expect("read records log"),
            damaged,
            "a refused recovery must leave the log untouched"
        );
    }

    /// The records log's own digest index is the usual witness of how far it was acked. When its
    /// header is torn too, the tail commit marker `persist` stamps into the log is the witness
    /// left, and the damaged acked record must still be refused rather than truncated together
    /// with every later record.
    #[test]
    fn test_unclean_rebuild_refuses_acked_damage_with_the_records_index_torn() {
        let (dir, damaged_at) = crashed_db_with_eight_records(2);
        let damaged = damage_record(dir.path(), damaged_at);
        std::fs::OpenOptions::new()
            .write(true)
            .open(dir.path().join(Inner::RECORD_HASH_NAME).join("index.hdx"))
            .expect("open records hdx")
            .set_len(16)
            .expect("tear the records digest index header");
        assert_refuses_to_drop_acked(dir.path(), &damaged);
    }

    /// Damage to the LAST acked record leaves nothing decodable after it, so only the tail commit
    /// marker shows it was acked: the open must refuse instead of truncating it as a torn tail.
    #[test]
    fn test_unclean_rebuild_refuses_damage_to_the_last_acked_record() {
        let (dir, damaged_at) = crashed_db_with_eight_records(7);
        let damaged = damage_record(dir.path(), damaged_at);
        assert_refuses_to_drop_acked(dir.path(), &damaged);
    }

    /// Closing with saves that were never persisted must not leave the digest index attesting
    /// them when the close's own commit fails: they were never acknowledged. Here the failed
    /// commit is the certs log's (poisoned by a failed append), the records log is then left as a
    /// failed data sync leaves it (unsealed), and its first unpersisted record is damaged while
    /// the second survives. The reopen must drop the unacknowledged tail, not refuse it as
    /// damage to acked records.
    #[tokio::test]
    async fn test_close_with_a_failed_commit_does_not_attest_unpersisted_records() {
        use crate::archive::index::Index as _;
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_close_failed_commit").expect("temp dir");
        let damaged_at = {
            let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
            let mut parent = EpochDigest::default();
            let mut pairs = Vec::new();
            for epoch in 0..4u32 {
                let (record, cert) = make_test_pair(epoch, &signers, parent);
                parent = record.digest();
                pairs.push((record, cert));
            }
            let (record, cert) = pairs[0].clone();
            inner.save(record, cert).expect("save epoch 0");
            inner.persist().expect("persist epoch 0");
            for (record, cert) in pairs[1..3].iter().cloned() {
                inner.save(record, cert).expect("save an unpersisted record");
            }
            let damaged_at = inner.epoch_idx.load(1).expect("epoch 1 offset");
            inner.certs.fail_next_append_for_test();
            let (record, cert) = pairs[3].clone();
            inner
                .save_certificate(record.digest(), cert)
                .expect_err("the injected append failure poisons the certs log");
            inner.close();
            damaged_at
        };

        let path = dir.path().join(RECORDS_NAME);
        let sealed = !Pack::<EpochRecord>::open(
            &path,
            Inner::PACK_EPOCH,
            true,
            PackCompression::ZStd,
            EPOCH_PACK_VERSION,
        )
        .expect("open records log")
        .opened_unclean();
        if sealed {
            let f = OpenOptions::new().write(true).open(&path).expect("open records log");
            let len = f.metadata().expect("metadata").len();
            f.set_len(len - crate::archive::data_file::SENTINEL_LEN).expect("strip sentinel");
        }
        let mut bytes = std::fs::read(&path).expect("read records log");
        bytes[damaged_at as usize + 8] ^= 0xFF;
        std::fs::write(&path, &bytes).expect("write records log");

        let db = EpochRecordDb::open(dir.path()).expect("the unacknowledged tail is dropped");
        assert!(db.record_by_epoch(0).await.is_some(), "the persisted record survives");
        assert!(db.record_by_epoch(1).await.is_none(), "the damaged unpersisted record is dropped");
        db.close().await;
    }

    /// A persist with no record yet leaves only the commit marker in the log's padding. After a
    /// crash that marker attests nothing past the header: the open heals to an empty log.
    #[tokio::test]
    async fn test_crash_after_an_empty_persist_reopens_empty() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_empty_persist").expect("temp dir");
        {
            let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
            inner.persist().expect("persist");
            std::mem::forget(inner);
        }
        let db = EpochRecordDb::open(dir.path()).expect("reopen after crash");
        let (record, cert) = make_test_pair(0, &signers, EpochDigest::default());
        db.save(record.clone(), cert).await.expect("save");
        assert_eq!(db.record_by_epoch(0).await.expect("record by epoch").digest(), record.digest());
        db.close().await;
    }

    /// A cleanly sealed log is complete by construction. When its last indexed record is damaged
    /// at rest, the clean open must refuse (as the dry run does), never trim the record and
    /// re-seal the shortened log.
    #[test]
    fn test_clean_open_refuses_a_sealed_log_with_a_damaged_last_record() {
        use crate::archive::index::Index as _;
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_sealed_last_damaged").expect("temp dir");
        let last_at = {
            let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
            let mut parent = EpochDigest::default();
            for epoch in 0..4u32 {
                let (record, cert) = make_test_pair(epoch, &signers, parent);
                parent = record.digest();
                inner.save(record, cert).expect("save");
            }
            inner.persist().expect("persist");
            let pos = inner.epoch_idx.load(3).expect("epoch 3 offset");
            drop(inner); // clean close: sealed logs and indexes
            pos
        };
        let path = dir.path().join(RECORDS_NAME);
        let mut bytes = std::fs::read(&path).expect("read records log");
        bytes[last_at as usize + 8] ^= 0xFF;
        std::fs::write(&path, &bytes).expect("write records log");

        let err = EpochRecordDb::assess(dir.path()).expect_err("the dry run predicts the refusal");
        assert!(matches!(err, EpochDbError::CorruptLog(_)), "got {err:?}");
        assert!(err.to_string().contains("crc32 mismatch"), "the dry run keeps the cause: {err}");
        let err = EpochRecordDb::open(dir.path()).expect_err("a sealed log is never trimmed");
        assert!(matches!(err, EpochDbError::CorruptLog(_)), "got {err:?}");
        assert!(err.to_string().contains("crc32 mismatch"), "the open keeps the cause: {err}");
        assert_eq!(std::fs::read(&path).expect("read records log"), bytes, "log rewritten");
    }

    /// A log a writable open would simply initialise (here an empty file, as a crash right after
    /// its creation leaves) assesses as a heal, not as a refusal, and the open then succeeds.
    #[test]
    fn test_assess_reports_an_empty_log_as_initialisable() {
        let dir = TempDir::with_prefix("epoch_assess_empty").expect("temp dir");
        std::fs::write(dir.path().join(RECORDS_NAME), b"").expect("create empty records log");
        assert!(
            matches!(EpochRecordDb::assess(dir.path()), Ok(Some(_))),
            "an empty log must assess as one the open initialises"
        );
        let db = EpochRecordDb::open(dir.path()).expect("the open initialises the empty log");
        drop(db);
    }

    /// An index-save failure after the data append must roll the append back (no orphan), and a
    /// retry must re-append cleanly at the same offset (no duplicate). Without the rollback the
    /// state-sync 5 s re-save would append a second copy, corrupting the by-number/by-epoch
    /// routing.
    #[test]
    fn test_save_record_atomic_rollback_and_retry() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_f3_atomic").expect("temp dir");
        let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");

        // Save epochs 0,1,2 cleanly.
        let mut parent = EpochDigest::default();
        for epoch in 0..3u32 {
            let (record, _cert) = make_test_pair(epoch, &signers, parent);
            parent = record.digest();
            inner.save_record(record).expect("save 0..3");
        }
        let len_before = inner.records.file_len();
        assert_eq!(inner.epoch_idx.len(), 3);

        // Arm the injected post-append index failure and attempt epoch 3.
        let (record3, _c3) = make_test_pair(3, &signers, parent);
        inner.fail_index_save_after_append = true;
        let err = inner.save_record(record3.clone()).expect_err("index save must fail");
        assert!(matches!(err, EpochDbError::IndexAppend(_)), "unexpected error: {err:?}");
        // Rolled back: no orphan bytes in the log, no phantom position slot.
        assert_eq!(inner.records.file_len(), len_before, "data log must be rewound (no orphan)");
        assert_eq!(inner.epoch_idx.len(), 3, "no phantom position slot");

        // Retry (the flag auto-cleared) re-appends at the same offset and succeeds.
        inner.save_record(record3.clone()).expect("retry save 3");
        assert_eq!(inner.epoch_idx.len(), 4);
        assert_eq!(inner.record_by_epoch(3).expect("record 3").digest(), record3.digest());
        // The failed save's invalidation holds until a reopen rebuilds the index: the retry must
        // not make it look trusted again.
        assert_eq!(inner.record_digests.data_file_length(), 0, "the retry re-stamped the marker");
        inner.persist().expect("persist");
        drop(inner); // clean close (seals)
        let what = EpochRecordDb::assess(dir.path()).expect("assess").expect("a rebuild");
        assert!(what.contains("record-digest"), "{what}");

        // Exactly four records — the failed attempt left no orphan and the retry no duplicate.
        let records = EpochRecordDb::read_records_from_pack(dir.path().join(RECORDS_NAME))
            .expect("read records");
        assert_eq!(records.len(), 4, "no orphan/duplicate accumulated in the log");
        let db = EpochRecordDb::open(dir.path()).expect("reopen");
        // finals: epoch e -> (e+1)*10 => [10,20,30,40]; number 35 falls in epoch 3.
        assert_eq!(db.number_to_epoch(35), 3, "by-number routing not shifted");
    }

    /// A duplicate record left in the log (the pre-fix orphan+duplicate shape) must
    /// be skipped by an index rebuild keyed on the record's epoch (not a running ordinal), and
    /// `final_numbers` must be keyed by epoch so `number_to_epoch` is not shifted.
    #[test]
    fn test_rebuild_skips_duplicate_record_keeps_numbering() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_f3_rebuild_dup").expect("temp dir");
        {
            let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
            let mut parent = EpochDigest::default();
            let mut record3 = None;
            for epoch in 0..4u32 {
                let (record, _cert) = make_test_pair(epoch, &signers, parent);
                parent = record.digest();
                inner.save_record(record.clone()).expect("save");
                if epoch == 3 {
                    record3 = Some(record);
                }
            }
            // Append a raw DUPLICATE of epoch 3 straight to the log (bypassing the idempotency
            // guard), modeling the orphan+duplicate a pre-fix failed index save would
            // have left.
            inner.records.append(&record3.unwrap()).expect("raw duplicate append");
            inner.persist().expect("persist");
            std::mem::forget(inner); // crash: unclean -> reopen rebuilds
        }
        let db = EpochRecordDb::open(dir.path()).expect("reopen rebuilds");
        // The rebuild keyed epoch_idx by epoch (dup skipped) and final_numbers by epoch, so routing
        // is not shifted (the old ordinal rebuild + push-based final_numbers gave 4 and 5
        // here).
        assert_eq!(db.number_to_epoch(35), 3, "numbering not shifted by the duplicate");
        assert_eq!(db.number_to_epoch(45), 4, "past-end epoch correct");
    }

    /// A duplicate that DIFFERS from the record first stored for its epoch must not change what
    /// the database serves: the index keeps the first copy, and by-number routing must follow that
    /// same copy rather than whichever came last in the log.
    #[tokio::test]
    async fn test_differing_duplicate_keeps_the_first_record_everywhere() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_differing_dup").expect("temp dir");
        {
            let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
            let mut parent = EpochDigest::default();
            let mut epoch1_parent = parent;
            for epoch in 0..4u32 {
                let (record, _cert) = make_test_pair(epoch, &signers, parent);
                if epoch == 0 {
                    epoch1_parent = record.digest();
                }
                parent = record.digest();
                inner.save_record(record).expect("save");
            }
            // A second, different record for epoch 1 (final number 25, not 20) past the end.
            let (mut different, _) = make_test_pair(1, &signers, epoch1_parent);
            different.final_consensus = ConsensusNumHash::new(25, ConsensusHeaderDigest::default());
            inner.records.append(&different).expect("raw append");
            inner.persist().expect("persist");
            std::mem::forget(inner); // crash: unclean -> reopen rebuilds
        }
        let db = EpochRecordDb::open(dir.path()).expect("reopen");
        let first = db.record_by_epoch(1).await.expect("epoch 1");
        assert_eq!(first.final_consensus.number, 20, "the first copy is the one served");
        // finals [10, 20, 30, 40]: number 22 is in epoch 2 (the later copy would say epoch 1).
        assert_eq!(db.number_to_epoch(22), 2, "routing follows the served record");
        db.close().await;
    }

    /// Epoch records are identical on every node, so a different record offered for an epoch
    /// already stored is divergence: refused (`ConflictingRecord`), leaving the stored record, its
    /// certificate and the by-number routing as they were. The identical record stays idempotent.
    #[tokio::test]
    async fn test_conflicting_record_for_a_stored_epoch_is_refused() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_conflicting_record").expect("temp dir");
        let db = EpochRecordDb::open(dir.path()).expect("open db");
        let mut parent = EpochDigest::default();
        let mut epoch1 = None;
        for epoch in 0..3u32 {
            let (record, cert) = make_test_pair(epoch, &signers, parent);
            if epoch == 1 {
                epoch1 = Some((record.clone(), cert.clone(), parent));
            }
            parent = record.digest();
            db.save(record, cert).await.expect("save");
        }
        let (stored, stored_cert, epoch1_parent) = epoch1.expect("epoch 1 saved");
        let (mut different, _) = make_test_pair(1, &signers, epoch1_parent);
        different.final_consensus = ConsensusNumHash::new(25, ConsensusHeaderDigest::default());

        let err = db.save_record(different.clone()).await.expect_err("a conflicting record");
        assert!(matches!(err, EpochDbError::ConflictingRecord { epoch: 1, .. }), "got {err:?}");
        assert_eq!(db.record_by_epoch(1).await.map(|r| r.digest()), Some(stored.digest()));
        // finals [10, 20, 30]: number 22 is in epoch 2 (the refused record would make it epoch 1).
        assert_eq!(db.number_to_epoch(22), 2, "routing follows the stored record");
        // With its own certificate, through `save`: refused before the certificate is filed.
        let different_cert = EpochCertificate { epoch_hash: different.digest(), ..stored_cert };
        let err = db.save(different.clone(), different_cert).await.expect_err("conflicting");
        assert!(matches!(err, EpochDbError::ConflictingRecord { epoch: 1, .. }), "got {err:?}");
        assert!(db.cert_by_digest(different.digest()).await.is_none(), "no certificate filed");
        assert_eq!(db.number_to_epoch(22), 2);

        db.save_record(stored).await.expect("re-saving the stored record is idempotent");
        db.close().await;
    }

    /// A write the actor refuses must not move the by-number routing either.
    #[tokio::test]
    async fn test_refused_write_leaves_routing_unchanged() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_refused_routing").expect("temp dir");
        let db = EpochRecordDb::open(dir.path()).expect("open db");
        let mut parent = EpochDigest::default();
        let mut pairs = Vec::new();
        for epoch in 0..4u32 {
            let pair = make_test_pair(epoch, &signers, parent);
            parent = pair.0.digest();
            pairs.push(pair);
        }
        for (record, cert) in pairs[..3].iter().cloned() {
            db.save(record, cert).await.expect("save");
        }
        // Epoch 3's record with epoch 2's certificate: refused before anything is written.
        let err = db
            .save(pairs[3].0.clone(), pairs[2].1.clone())
            .await
            .expect_err("a certificate for another record");
        assert!(matches!(err, EpochDbError::CertificateMismatch { .. }), "got {err:?}");
        // finals [10, 20, 30]: number 45 routes past the last stored epoch, to 3 (a leftover entry
        // for the refused epoch 3, final 40, would route it to 4).
        assert_eq!(db.number_to_epoch(45), 3, "the refused write left no routing entry");

        let (record, cert) = pairs[3].clone();
        db.save(record, cert).await.expect("the matching pair still saves");
        assert_eq!(db.number_to_epoch(45), 4);
        db.close().await;
    }

    /// A certificate is stored keyed by the digest of the record it certifies; one that certifies
    /// a different record must be refused rather than filed under the wrong key.
    #[test]
    fn test_certificate_for_another_record_is_refused() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_cert_mismatch").expect("temp dir");
        let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
        let (record0, cert0) = make_test_pair(0, &signers, EpochDigest::default());
        let (record1, cert1) = make_test_pair(1, &signers, record0.digest());
        let certs_len = inner.certs.file_len();

        let err = inner.save(record0.clone(), cert1).expect_err("a mismatched pair is refused");
        assert!(matches!(err, EpochDbError::CertificateMismatch { .. }), "got {err:?}");
        let err = inner
            .save_certificate(record1.digest(), cert0.clone())
            .expect_err("a cert for another record is refused");
        assert!(matches!(err, EpochDbError::CertificateMismatch { .. }), "got {err:?}");
        assert_eq!(inner.certs.file_len(), certs_len, "nothing was appended");
        assert!(inner.epoch_idx.is_empty(), "the mismatched pair saved no record either");

        inner.save(record0, cert0).expect("the matching pair saves");
    }

    /// Reading a damaged bundle pack reports why, not just that the database is corrupt.
    #[test]
    fn test_reading_a_damaged_pack_reports_the_cause() {
        let dir = TempDir::with_prefix("epoch_read_cause").expect("temp dir");
        let path = dir.path().join("epoch_records");
        let records: Vec<EpochRecord> =
            (0..3).map(|epoch| EpochRecord { epoch, ..Default::default() }).collect();
        super::write_bounded_pack(&path, Inner::PACK_EPOCH, &records).expect("write pack");
        let mut bytes = std::fs::read(&path).expect("read pack");
        bytes[DATA_HEADER_BYTES + 8] ^= 0xFF; // inside the first record's payload
        std::fs::write(&path, &bytes).expect("write pack");

        let err = EpochRecordDb::read_records_from_pack(&path).expect_err("damaged pack");
        assert!(err.to_string().contains("crc32 mismatch"), "the cause is reported: {err}");
    }

    /// If a position-index slot is ever mis-keyed (points at another epoch's record), the
    /// by-epoch read must fail loud (`CorruptIndex`) instead of returning the wrong epoch's record
    /// to the certified path.
    #[test]
    fn test_try_record_by_epoch_detects_mis_keyed_slot() {
        use crate::archive::{error::fetch::FetchError, index::Index as _};
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_f3_miskey").expect("temp dir");
        let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
        let mut parent = EpochDigest::default();
        for epoch in 0..3u32 {
            let (record, _cert) = make_test_pair(epoch, &signers, parent);
            parent = record.digest();
            inner.save_record(record).expect("save");
        }
        // Point epoch 2's slot at epoch 0's record (rewind the last slot, then re-append it
        // mis-keyed).
        let pos_of_0 = inner.epoch_idx.load(0).expect("load slot 0");
        inner.epoch_idx.rewind_to_len(2);
        inner.epoch_idx.save(2, pos_of_0).expect("overwrite slot 2");
        let err = inner.try_record_by_epoch(2).expect_err("mis-keyed slot must error");
        assert!(matches!(err, FetchError::CorruptIndex(_)), "unexpected error: {err:?}");
    }

    /// If a cert-digest index slot is mis-keyed (points at another epoch's certificate — e.g.
    /// at-rest damage to the stored offset), the by-digest read must fail loud (`CorruptIndex`)
    /// instead of returning a certificate for the wrong digest.
    #[test]
    fn test_try_cert_by_digest_detects_wrong_digest() {
        use crate::archive::{error::fetch::FetchError, index::Index as _};
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_cert_miskey").expect("temp dir");
        let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
        let (rec0, cert0) = make_test_pair(0, &signers, EpochDigest::default());
        let (_rec1, cert1) = make_test_pair(1, &signers, rec0.digest());
        inner.save_certificate(cert0.epoch_hash, cert0.clone()).expect("save cert0");
        inner.save_certificate(cert1.epoch_hash, cert1.clone()).expect("save cert1");
        // Point cert0's digest slot at cert1's stored offset (a mis-keyed/damaged index entry).
        let pos_of_cert1 =
            inner.cert_digests.load(cert1.epoch_hash.into()).expect("load cert1 slot");
        inner
            .cert_digests
            .save(cert0.epoch_hash.into(), pos_of_cert1)
            .expect("overwrite cert0 slot");
        let err =
            inner.try_cert_by_digest(cert0.epoch_hash).expect_err("mis-keyed cert slot must error");
        assert!(matches!(err, FetchError::CorruptIndex(_)), "unexpected error: {err:?}");
    }

    /// A stored certificate that no longer reads back (a payload byte flipped at rest in the sealed
    /// certificates log, which a clean open never decodes) is not certified and not "already
    /// stored": the certified prefix stops at it, a re-save reports the cause instead of a no-op
    /// `Ok` and appends nothing, and the reads report it as designed (absent through the raw
    /// reads, a storage error through the certified one).
    #[tokio::test]
    async fn test_unreadable_stored_certificate_is_reported_not_skipped() {
        use crate::archive::index::Index as _;
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_unreadable_cert").expect("temp dir");
        let chain = make_chain4(&signers);
        let (damaged_at, certs_len) = {
            let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
            for (record, cert) in chain.iter().cloned() {
                inner.save(record, cert).expect("save");
            }
            inner.persist().expect("persist");
            let at = inner.cert_digests.load(chain[1].0.digest().into()).expect("cert 1 offset");
            let len = inner.certs.file_len();
            drop(inner); // clean close: sealed logs and indexes
            (at, len)
        };
        let path = dir.path().join(CERTS_NAME);
        let mut bytes = std::fs::read(&path).expect("read certs log");
        bytes[damaged_at as usize + 8] ^= 0xFF;
        std::fs::write(&path, &bytes).expect("write certs log");

        let db = EpochRecordDb::open(dir.path()).expect("a clean open decodes no certificate");
        let (record1, cert1) = chain[1].clone();
        let digest1 = record1.digest();
        assert_eq!(db.first_missing_historical_cert(4).await, Some(1), "not certified");

        let err = db.save(record1.clone(), cert1.clone()).await.expect_err("re-save with record");
        assert!(matches!(err, EpochDbError::Unreadable { .. }), "got {err:?}");
        assert!(err.to_string().contains("crc32 mismatch"), "the cause is reported: {err}");
        let err = db.save_certificate(digest1, cert1).await.expect_err("re-save alone");
        assert!(matches!(err, EpochDbError::Unreadable { .. }), "got {err:?}");

        assert!(db.cert_by_digest(digest1).await.is_none());
        let (record, cert) = db.get_epoch_by_number(1).await.expect("epoch 1's record");
        assert_eq!(record.digest(), digest1);
        assert!(cert.is_none(), "the raw read reports the certificate absent");
        assert!(matches!(db.get_epoch_by_hash(digest1).await, Some((_, None))));
        let err = db.certified_record_by_epoch(1).await.expect_err("the certified read refuses");
        assert_eq!(err, CertifiedRecordError::Storage(1));
        assert!(db.cert_by_digest(chain[2].0.digest()).await.is_some(), "its neighbour reads");
        db.close().await;

        let inner = Inner::open_append(dir.path(), 0).expect("reopen");
        assert_eq!(inner.certs.file_len(), certs_len, "no replacement was appended");
    }

    /// A certificate that no longer reads back is reported once, not on every read: a caller that
    /// polls for one (the epoch-close export waits up to 90 s, every 200 ms) would otherwise log
    /// the same failure hundreds of times, and waiting never makes it readable.
    #[test]
    fn test_unreadable_certificate_is_logged_once() {
        use crate::archive::index::Index as _;
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_unreadable_cert_once").expect("temp dir");
        let chain = make_chain4(&signers);
        let damaged_at = {
            let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
            for (record, cert) in chain.iter().cloned() {
                inner.save(record, cert).expect("save");
            }
            inner.persist().expect("persist");
            inner.cert_digests.load(chain[1].0.digest().into()).expect("cert 1 offset")
        };
        let path = dir.path().join(CERTS_NAME);
        let mut bytes = std::fs::read(&path).expect("read certs log");
        bytes[damaged_at as usize + 8] ^= 0xFF;
        std::fs::write(&path, &bytes).expect("write certs log");

        let digest1 = chain[1].0.digest();
        let ((), levels) = crate::consensus_pack::test::warnings_and_errors(|| {
            // The open reads the certificates too (the certified watermark).
            let mut inner = Inner::open_append(dir.path(), 0).expect("reopen");
            for _ in 0..5 {
                assert!(inner.cert_by_digest(digest1).is_none(), "reported absent");
            }
        });
        let errors = levels.iter().filter(|level| **level == tracing::Level::ERROR).count();
        assert_eq!(errors, 1, "one error for the open and five reads: {levels:?}");
    }

    /// A save that fails after indexing its record's digest and before its epoch slot leaves that
    /// digest entry behind (the index has no removal, and the next successful save makes it
    /// durable). The record was never stored, so `contains_record_digest` must say so once
    /// another record holds the failed save's offset, and after a reopen.
    #[test]
    fn test_failed_save_leaves_no_false_record_digest() {
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_stale_digest").expect("temp dir");
        let [(r0, _), (r1, _), (r2, _), (r3, _)] = make_chain4(&signers);
        let failed = sentinel_copy(&r3, 999);
        {
            let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
            for record in [r0, r1, r2] {
                inner.save_record(record).expect("save");
            }
            inner.fail_epoch_slot_save_after_digest = true;
            inner.save_record(failed.clone()).expect_err("the epoch slot save fails");
            inner.save_record(r3.clone()).expect("epoch 3, at the failed save's offset");
            assert!(inner.contains_record_digest(r3.digest()));
            assert!(!inner.contains_record_digest(failed.digest()), "never stored");
            inner.persist().expect("persist");
        }
        let mut inner = Inner::open_append(dir.path(), 0).expect("reopen");
        assert!(!inner.contains_record_digest(failed.digest()), "nor after a reopen");
        assert!(inner.contains_record_digest(r3.digest()));
    }

    /// A clean open checks only that the last record decodes, so a record damaged at rest before it
    /// is first met building the by-number routing: the open refuses, naming the epoch and the
    /// cause.
    #[test]
    fn test_open_names_the_epoch_whose_record_does_not_read_back() {
        use crate::archive::index::Index as _;
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_open_names_epoch").expect("temp dir");
        let damaged_at = {
            let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
            for (record, cert) in make_chain4(&signers) {
                inner.save(record, cert).expect("save");
            }
            inner.persist().expect("persist");
            let pos = inner.epoch_idx.load(1).expect("epoch 1 offset");
            drop(inner); // clean close: sealed logs and indexes
            pos
        };
        damage_record(dir.path(), damaged_at);
        let err = EpochRecordDb::open(dir.path()).expect_err("an unreadable record fails the open");
        let msg = err.to_string();
        assert!(msg.contains("epoch 1") && msg.contains("crc32 mismatch"), "got: {msg}");
    }

    /// The open builds the by-number routing with the same checked read as `sync_routing`: a
    /// position-index slot that resolves to another epoch's record is refused, naming the epoch,
    /// rather than leaving that epoch unrouted.
    #[test]
    fn test_open_refuses_a_mis_keyed_epoch_slot() {
        use crate::archive::index::Index as _;
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let dir = TempDir::with_prefix("epoch_open_miskey").expect("temp dir");
        {
            let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
            let [(r0, _), (r1, _), (r2, _), _] = make_chain4(&signers);
            for record in [r0, r1, r2] {
                inner.save_record(record).expect("save");
            }
            // Point epoch 2's slot at epoch 0's record.
            let pos_of_0 = inner.epoch_idx.load(0).expect("load slot 0");
            inner.epoch_idx.rewind_to_len(2);
            inner.epoch_idx.save(2, pos_of_0).expect("overwrite slot 2");
            inner.persist().expect("persist");
        }
        let err = EpochRecordDb::open(dir.path()).expect_err("a mis-keyed slot fails the open");
        assert!(err.to_string().contains("epoch 2"), "names the epoch: {err}");
    }

    /// After an unclean reopen of a DB that has records but no certs, the header-only
    /// padded `epoch_certs.pack` must be trimmed so a later cert append does not seal a 1 MiB zero
    /// gap that breaks every sequential walk (`read_certs_from_pack`, `db load-state` ->
    /// `CorruptDb`). Subsumed by the #8 unclean-reopen rebuild, which replays the certs log (0
    /// certs -> trim to the header) instead of the old `heal_certs`; this locks in the specific
    /// symptom.
    #[test]
    fn test_unclean_reopen_records_no_certs_keeps_cert_log_readable() {
        let dir = TempDir::with_prefix("test_records_no_certs_unclean").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        // Save records ONLY (no certs), persist them (durable), then skip the clean close: models a
        // crash that leaves `epoch_certs.pack` header-only + mmap-padded and unclean.
        let mut pairs = Vec::new();
        {
            let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
            let mut parent = EpochDigest::default();
            for epoch in 0..5u32 {
                let (record, cert) = make_test_pair(epoch, &signers, parent);
                parent = record.digest();
                inner.save_record(record.clone()).expect("save record");
                pairs.push((record, cert));
            }
            inner.persist().expect("persist");
            std::mem::forget(inner);
        }

        // Reopen writable: the unclean certs log is rebuilt -> trimmed to the header (no 1 MiB
        // gap). Append one cert now; it must land right after the header, not after the
        // padding.
        {
            let mut inner = Inner::open_append(dir.path(), 0).expect("reopen after unclean exit");
            let (record, cert) = pairs[0].clone();
            inner.save(record, cert).expect("save cert after reopen");
            inner.persist().expect("persist");
            // clean close on drop seals the gap-free cert log
        }

        // The sequential walk the finding broke must succeed and see exactly the one cert.
        let certs = EpochRecordDb::read_certs_from_pack(dir.path().join(CERTS_NAME))
            .expect("read_certs_from_pack must not be CorruptDb");
        assert_eq!(certs.len(), 1, "exactly the one appended cert, no padding gap");
        assert_eq!(certs[0].epoch_hash, pairs[0].0.digest());

        // Records survived the unclean reopen too.
        let records = EpochRecordDb::read_records_from_pack(dir.path().join(RECORDS_NAME))
            .expect("read_records_from_pack");
        assert_eq!(records.len(), pairs.len());
    }

    /// Generate a deterministic test BLS public key from a seed.
    fn test_bls_key(seed: u8) -> BlsPublicKey {
        let mut rng = StdRng::from_seed([seed; 32]);
        *BlsKeypair::generate(&mut rng).public()
    }

    /// Create a test [`EpochRecord`] carrying the given committee.
    fn test_epoch_record(committee: Vec<BlsPublicKey>) -> EpochRecord {
        EpochRecord { epoch: 1, committee, ..Default::default() }
    }

    #[test]
    fn test_epoch_committee_valid_equal_committees() {
        // When committees are equal in size, they must be exactly equal
        let keys: Vec<_> = (0..4).map(test_bls_key).collect();
        let epoch_rec = test_epoch_record(keys.clone());
        let committee: BTreeSet<_> = keys.into_iter().collect();

        assert!(epoch_committee_valid(&epoch_rec, &committee));
    }

    #[test]
    fn test_epoch_committee_valid_equal_but_different() {
        // Same size but different members should fail
        let epoch_keys: Vec<_> = (0..4).map(test_bls_key).collect();
        let other_keys: Vec<_> = (10..14).map(test_bls_key).collect();

        let epoch_rec = test_epoch_record(epoch_keys);
        let committee: BTreeSet<_> = other_keys.into_iter().collect();

        assert!(!epoch_committee_valid(&epoch_rec, &committee));
    }

    #[test]
    fn test_epoch_committee_valid_committee_smaller_than_epoch() {
        // If committee is smaller than epoch_rec.committee, always invalid
        let epoch_keys: Vec<_> = (0..4).map(test_bls_key).collect();
        let smaller_keys: Vec<_> = (0..3).map(test_bls_key).collect();

        let epoch_rec = test_epoch_record(epoch_keys);
        let committee: BTreeSet<_> = smaller_keys.into_iter().collect();

        assert!(!epoch_committee_valid(&epoch_rec, &committee));
    }

    #[test]
    fn test_epoch_committee_valid_committee_larger_valid() {
        // Committee larger but all epoch members present and epoch >= 4 and >= 2/3
        let epoch_keys: Vec<_> = (0..4).map(test_bls_key).collect();
        let mut larger_keys = epoch_keys.clone();
        larger_keys.push(test_bls_key(10)); // Add one more

        let epoch_rec = test_epoch_record(epoch_keys);
        let committee: BTreeSet<_> = larger_keys.into_iter().collect();

        // epoch_len=4, committee_len=5, 2/3 of 5 = 3, 4 >= 3 so valid
        assert!(epoch_committee_valid(&epoch_rec, &committee));
    }

    #[test]
    fn test_epoch_committee_valid_epoch_too_small() {
        // Epoch committee smaller than 4 is invalid (even if all present)
        let epoch_keys: Vec<_> = (0..3).map(test_bls_key).collect();
        let mut larger_keys = epoch_keys.clone();
        larger_keys.push(test_bls_key(10));
        larger_keys.push(test_bls_key(11));

        let epoch_rec = test_epoch_record(epoch_keys);
        let committee: BTreeSet<_> = larger_keys.into_iter().collect();

        // epoch_len=3 < 4, so invalid
        assert!(!epoch_committee_valid(&epoch_rec, &committee));
    }

    #[test]
    fn test_epoch_committee_valid_epoch_less_than_two_thirds() {
        // Epoch committee less than 2/3 of committee is invalid
        let epoch_keys: Vec<_> = (0..4).map(test_bls_key).collect();
        // Add many more keys to committee so epoch is < 2/3
        let mut larger_keys = epoch_keys.clone();
        for i in 10..20 {
            larger_keys.push(test_bls_key(i));
        }

        let epoch_rec = test_epoch_record(epoch_keys);
        let committee: BTreeSet<_> = larger_keys.into_iter().collect();

        // epoch_len=4, committee_len=14, 2/3 of 14 = 9, 4 < 9 so invalid
        assert!(!epoch_committee_valid(&epoch_rec, &committee));
    }

    #[test]
    fn test_epoch_committee_valid_member_not_in_committee() {
        // Epoch has a member not in committee - invalid
        let epoch_keys: Vec<_> = (0..4).map(test_bls_key).collect();
        let mut committee_keys: Vec<_> = (0..3).map(test_bls_key).collect();
        committee_keys.push(test_bls_key(10)); // Different key
        committee_keys.push(test_bls_key(11)); // Extra to make it larger

        let epoch_rec = test_epoch_record(epoch_keys);
        let committee: BTreeSet<_> = committee_keys.into_iter().collect();

        // epoch key 3 is not in committee
        assert!(!epoch_committee_valid(&epoch_rec, &committee));
    }

    #[test]
    fn test_epoch_committee_valid_boundary_two_thirds() {
        // Test exactly at 2/3 boundary
        let epoch_keys: Vec<_> = (0..6).map(test_bls_key).collect();
        let mut larger_keys = epoch_keys.clone();
        for i in 10..13 {
            larger_keys.push(test_bls_key(i));
        }

        let epoch_rec = test_epoch_record(epoch_keys);
        let committee: BTreeSet<_> = larger_keys.into_iter().collect();

        // epoch_len=6, committee_len=9, 2/3 of 9 = 6, 6 >= 6 so valid
        assert!(epoch_committee_valid(&epoch_rec, &committee));
    }

    #[tokio::test]
    async fn test_validate_downloaded_record_accepts_anchored_committee() {
        // A downloaded record whose committee matches the previous epoch's next_committee, with
        // the expected parent hash and a super-quorum cert, is accepted.
        let temp_dir = TempDir::with_prefix("validate_accept").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let committee: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (rec0, cert0) = make_test_pair(0, &committee, EpochDigest::default());
        db.save(rec0.clone(), cert0).await.expect("save epoch 0");

        let (rec1, cert1) = make_test_pair(1, &committee, rec0.digest());
        let validation = db.validate_downloaded_record(1, &rec1, &cert1).await;
        assert_eq!(validation, EpochRecordValidation::Valid);
        assert!(validation.is_valid());
    }

    #[tokio::test]
    async fn test_validate_downloaded_record_rejects_unanchored_committee() {
        // Regression for the failed-quorum recovery path: an attacker-committee record with a
        // certificate self-signed by that same attacker committee is self-consistent (passes
        // verify_with_cert alone) but must be rejected because its committee is not anchored to
        // the locally-trusted committee from the previous epoch's next_committee.
        let temp_dir = TempDir::with_prefix("validate_reject").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let honest: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let attacker: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (rec0, cert0) = make_test_pair(0, &honest, EpochDigest::default());
        db.save(rec0.clone(), cert0).await.expect("save epoch 0");

        let (attacker_rec, attacker_cert) = make_test_pair(1, &attacker, rec0.digest());
        // The record is self-consistent, so the weak check the recovery path used to rely on
        // accepts it.
        assert!(attacker_rec.verify_with_cert(&attacker_cert));

        // The shared anchor rejects it: the committee is not the honest next_committee.
        let validation = db.validate_downloaded_record(1, &attacker_rec, &attacker_cert).await;
        assert!(!validation.is_valid());
        assert_eq!(
            validation,
            EpochRecordValidation::Invalid {
                epoch_matches: true,
                parents_match: true,
                committee_valid: false,
                cert_valid: true,
                anchor_certain: true,
            }
        );
    }

    #[tokio::test]
    async fn test_validate_downloaded_record_no_anchor_when_prev_missing() {
        // With no previous epoch record stored, there is no locally-trusted committee to anchor
        // against, so even a self-consistent record is not accepted.
        let temp_dir = TempDir::with_prefix("validate_no_anchor").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let committee: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (rec1, cert1) = make_test_pair(1, &committee, EpochDigest::default());
        let validation = db.validate_downloaded_record(1, &rec1, &cert1).await;
        assert_eq!(
            validation,
            EpochRecordValidation::NoAnchor { epoch_matches: true, cert_valid: true }
        );
        assert!(!validation.is_valid() && !validation.is_sender_fault());

        // The epoch and the certificate need no anchor, so an answer that fails either is false
        // all the same.
        let validation = db.validate_downloaded_record(2, &rec1, &cert1).await;
        assert_eq!(
            validation,
            EpochRecordValidation::NoAnchor { epoch_matches: false, cert_valid: true }
        );
        assert!(!validation.is_valid() && validation.is_sender_fault());
        let (_, other_cert) = make_test_pair(2, &committee, rec1.digest());
        let validation = db.validate_downloaded_record(1, &rec1, &other_cert).await;
        assert_eq!(
            validation,
            EpochRecordValidation::NoAnchor { epoch_matches: true, cert_valid: false }
        );
        assert!(!validation.is_valid() && validation.is_sender_fault());
    }

    #[tokio::test]
    async fn test_validate_downloaded_record_rejects_wrong_parent_hash() {
        // A record with the correct anchored committee and a valid self-cert but the wrong parent
        // hash is rejected: parent-hash chaining is a required part of the anchor, independent of
        // the committee check.
        let temp_dir = TempDir::with_prefix("validate_parent").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let committee: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (rec0, cert0) = make_test_pair(0, &committee, EpochDigest::default());
        db.save(rec0.clone(), cert0).await.expect("save epoch 0");

        // Correct committee and a valid cert, but the parent hash is the default digest rather
        // than epoch 0's digest, so only parents_match should fail.
        let (rec1, cert1) = make_test_pair(1, &committee, EpochDigest::default());
        let validation = db.validate_downloaded_record(1, &rec1, &cert1).await;
        assert!(!validation.is_valid());
        assert_eq!(
            validation,
            EpochRecordValidation::Invalid {
                epoch_matches: true,
                parents_match: false,
                committee_valid: true,
                cert_valid: true,
                anchor_certain: true,
            }
        );
    }

    #[tokio::test]
    async fn test_validate_downloaded_record_accepts_genesis_epoch() {
        // The epoch-0 branch anchors against the genesis committee (get_committee_keys(0)) with a
        // default parent hash. A genesis record whose committee is the stored genesis committee is
        // accepted.
        let temp_dir = TempDir::with_prefix("validate_genesis").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let committee: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        // Store the genesis record so get_committee_keys(0) resolves the genesis committee.
        let (rec0, cert0) = make_test_pair(0, &committee, EpochDigest::default());
        db.save(rec0.clone(), cert0.clone()).await.expect("save epoch 0");

        let validation = db.validate_downloaded_record(0, &rec0, &cert0).await;
        assert_eq!(validation, EpochRecordValidation::Valid);
        assert!(validation.is_valid());
    }

    #[tokio::test]
    async fn validate_chain_against_seeded_genesis_dummy() {
        // Mirrors `db load-state`'s verification: seed a dummy epoch-0 carrying the genesis
        // committee, verify the real epoch-0 record against it *before* saving (so the dummy — not
        // the record itself — is the trust anchor), then verify epoch 1 against the saved epoch-0's
        // `next_committee`.
        let temp_dir = TempDir::with_prefix("validate_seeded_dummy").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let committee: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let genesis_keys: Vec<BlsPublicKey> = committee.iter().map(|s| s.public_key()).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        db.save_dummy_epoch0(EpochRecord {
            epoch: 0,
            committee: genesis_keys.clone(),
            next_committee: genesis_keys,
            ..Default::default()
        })
        .await
        .expect("seed dummy");

        // Epoch 0 verifies against the seeded dummy (record index still empty), then is saved.
        let (rec0, cert0) = make_test_pair(0, &committee, EpochDigest::default());
        assert_eq!(
            db.validate_downloaded_record(0, &rec0, &cert0).await,
            EpochRecordValidation::Valid,
            "epoch 0 should verify against the seeded genesis committee"
        );
        db.save(rec0.clone(), cert0.clone()).await.expect("save epoch 0");

        // Epoch 1 chains from the saved epoch-0 record and verifies against its `next_committee`.
        let (rec1, cert1) = make_test_pair(1, &committee, rec0.digest());
        assert_eq!(
            db.validate_downloaded_record(1, &rec1, &cert1).await,
            EpochRecordValidation::Valid,
            "epoch 1 should verify against the saved epoch-0 next_committee"
        );

        // A record whose committee is unrelated to the trusted chain is rejected.
        let attacker: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let (bad1, bad_cert1) = make_test_pair(1, &attacker, rec0.digest());
        assert_ne!(
            db.validate_downloaded_record(1, &bad1, &bad_cert1).await,
            EpochRecordValidation::Valid,
            "a record signed by an unanchored committee must be rejected"
        );
    }

    /// The refusals that charge nobody, spelled out; every other combination of the failed checks
    /// is the sender's fault.
    #[test]
    fn test_is_sender_fault_needs_proof() {
        // parents_match, committee_valid, anchor_certain: the right epoch and a certificate that
        // verifies in all of them
        let innocent = [
            // only another parent: a super-quorum of the expected committee signed the record
            (false, true, true),
            (false, true, false),
            // another committee than this node expects from a record of its own that may be wrong
            (false, false, false),
            // the same for epoch 0, which names no parent
            (true, false, false),
            // nothing failed
            (true, true, true),
            (true, true, false),
        ];
        assert!(!EpochRecordValidation::Valid.is_sender_fault());
        for (epoch_matches, cert_valid) in
            [(true, true), (true, false), (false, true), (false, false)]
        {
            let validation = EpochRecordValidation::NoAnchor { epoch_matches, cert_valid };
            let excused = epoch_matches && cert_valid;
            assert_eq!(validation.is_sender_fault(), !excused, "{validation:?}");
        }
        let mut faults = 0;
        for bits in 0_u8..32 {
            let [epoch_matches, parents_match, committee_valid, cert_valid, anchor_certain] =
                [0, 1, 2, 3, 4].map(|bit| bits & (1 << bit) != 0);
            let validation = EpochRecordValidation::Invalid {
                epoch_matches,
                parents_match,
                committee_valid,
                cert_valid,
                anchor_certain,
            };
            let excused = epoch_matches
                && cert_valid
                && innocent.contains(&(parents_match, committee_valid, anchor_certain));
            assert_eq!(validation.is_sender_fault(), !excused, "{validation:?}");
            faults += usize::from(validation.is_sender_fault());
        }
        assert_eq!(faults, 32 - innocent.len());
    }

    /// This node's own record of the epoch before is an uncertain anchor until its certificate is
    /// stored, unless the downloaded record names it as its parent.
    #[tokio::test]
    async fn test_an_own_uncertified_record_is_an_uncertain_anchor() {
        let temp_dir = TempDir::with_prefix("validate_anchor_certain").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let committee: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let strangers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (rec0, cert0) = make_test_pair(0, &committee, EpochDigest::default());
        db.save_record(rec0.clone()).await.expect("save epoch 0 without its certificate");

        let (other, other_cert) = make_test_pair(1, &strangers, EpochDigest::default());
        let validation = db.validate_downloaded_record(1, &other, &other_cert).await;
        assert!(!validation.is_valid() && !validation.is_sender_fault(), "{validation:?}");
        let (named, named_cert) = make_test_pair(1, &strangers, rec0.digest());
        let validation = db.validate_downloaded_record(1, &named, &named_cert).await;
        assert!(validation.is_sender_fault(), "{validation:?}");

        db.save_certificate(rec0.digest(), cert0).await.expect("save the certificate");
        let validation = db.validate_downloaded_record(1, &other, &other_cert).await;
        assert!(validation.is_sender_fault(), "{validation:?}");
    }

    /// Epoch 0 is checked against the genesis committee, which is certain, until this node stores
    /// its own record 0. That one may be wrong until it is certified: the network's record 0 with
    /// another committee is then refused as before, but its sender is not at fault.
    #[tokio::test]
    async fn test_epoch0_anchor_is_certain_as_genesis_or_certified() {
        let temp_dir = TempDir::with_prefix("validate_anchor_epoch0").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let committee: Vec<TestSigner> = (0..5).map(|_| TestSigner::new(&mut rng)).collect();
        let strangers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        // this node saw a validator leave that the network did not
        let (ours, our_cert) = make_test_pair(0, &committee[..4], EpochDigest::default());
        let (theirs, their_cert) = make_test_pair(0, &committee, EpochDigest::default());
        let (forged, forged_cert) = make_test_pair(0, &strangers, EpochDigest::default());

        db.save_dummy_epoch0(theirs.clone()).await.expect("seed the placeholder");
        assert!(db.validate_downloaded_record(0, &theirs, &their_cert).await.is_valid());
        let validation = db.validate_downloaded_record(0, &forged, &forged_cert).await;
        assert!(validation.is_sender_fault(), "{validation:?}");

        db.save_record(ours.clone()).await.expect("save our own record 0");
        let validation = db.validate_downloaded_record(0, &theirs, &their_cert).await;
        assert!(!validation.is_valid() && !validation.is_sender_fault(), "{validation:?}");

        db.save_certificate(ours.digest(), our_cert).await.expect("save its certificate");
        let validation = db.validate_downloaded_record(0, &forged, &forged_cert).await;
        assert!(validation.is_sender_fault(), "{validation:?}");
    }

    #[tokio::test]
    async fn test_validate_downloaded_record_rejects_wrong_epoch() {
        // A peer answering a request for epoch N must not satisfy it with a self-consistent record
        // for a different epoch. Even a genuine, correctly-anchored historical record is rejected
        // when offered for the wrong slot, because the anchor is derived from the requested epoch,
        // not the record's self-declared epoch.
        let temp_dir = TempDir::with_prefix("validate_wrong_epoch").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let committee: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        // A legitimate chain: epoch 0 and epoch 1.
        let (rec0, cert0) = make_test_pair(0, &committee, EpochDigest::default());
        db.save(rec0.clone(), cert0).await.expect("save epoch 0");
        let (rec1, cert1) = make_test_pair(1, &committee, rec0.digest());
        db.save(rec1.clone(), cert1.clone()).await.expect("save epoch 1");

        // rec1 is genuine and correctly anchored for epoch 1, but here it is offered as the answer
        // to a request for epoch 2. It must be rejected because it is not for the requested epoch.
        let validation = db.validate_downloaded_record(2, &rec1, &cert1).await;
        assert!(!validation.is_valid());
        assert_eq!(
            validation,
            EpochRecordValidation::Invalid {
                epoch_matches: false,
                parents_match: false,
                committee_valid: true,
                cert_valid: true,
                anchor_certain: true,
            }
        );
    }

    /// Committee-key lookups across an epoch whose committee shrank mid-epoch because a
    /// validator was ejected on-chain (governance `burn` / slash-to-zero). The ejection
    /// epoch's record carries the shrunken, swap-and-popped committee; the epoch after it
    /// has no record yet and must be served from the ejection record's `next_committee`.
    #[tokio::test]
    async fn test_get_committee_keys_across_ejection_epoch() {
        let temp_dir = TempDir::with_prefix("test_get_committee_keys_across_ejection_epoch")
            .expect("temp dir");
        let mut rng = StdRng::seed_from_u64(0xE1EC7);
        let signers: Vec<TestSigner> = (0..6).map(|_| TestSigner::new(&mut rng)).collect();
        let five = &signers[..5];
        // A new validator activates during epoch 1 and joins the next committee.
        let incoming = signers[5].public_key();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");

        // Epoch 0: the full five-member committee.
        let (rec0, cert0) = make_test_pair(0, five, EpochDigest::default());
        db.save(rec0.clone(), cert0).await.expect("save rec0");

        // Epoch 1: signers[2] was ejected mid-epoch. Its record carries the shrunken
        // committee in the on-chain swap-and-pop order, and a next committee that differs
        // from the serving one (survivors + the incoming validator).
        let ejected = signers[2].public_key();
        let survivors =
            vec![signers[0].clone(), signers[1].clone(), signers[4].clone(), signers[3].clone()];
        let mut next1: Vec<BlsPublicKey> = survivors.iter().map(|s| s.public_key()).collect();
        next1.push(incoming);
        let (rec1, cert1) = make_test_pair_with_next(1, &survivors, next1.clone(), rec0.digest());
        db.save(rec1, cert1).await.expect("save rec1");

        // Pre-ejection epoch reads the full committee.
        let keys0 = db.get_committee_keys(0).await.expect("keys for epoch 0");
        assert_eq!(keys0, five.iter().map(|s| s.public_key()).collect::<BTreeSet<_>>());

        // The ejection epoch reads exactly the shrunken set; the ejected key is gone.
        let keys1 = db.get_committee_keys(1).await.expect("keys for epoch 1");
        assert_eq!(keys1, survivors.iter().map(|s| s.public_key()).collect::<BTreeSet<_>>());
        assert!(!keys1.contains(&ejected));

        // Epoch 2 has no record yet: served from rec1.next_committee (not rec1.committee).
        let keys2 = db.get_committee_keys(2).await.expect("keys for epoch 2 fallback");
        assert_eq!(keys2, next1.iter().copied().collect::<BTreeSet<_>>());
        assert!(keys2.contains(&incoming));
        assert!(!keys2.contains(&ejected));

        // Beyond the one-epoch fallback horizon there is nothing to serve.
        assert!(db.get_committee_keys(3).await.is_none());
    }

    /// The dummy epoch-0 record is memory-only: `persist` never writes it, so a reopen loses
    /// it entirely — no record 0, no committee anchor for validating downloaded records. This
    /// is why every epoch-close path must overwrite the dummy with a real, persisted record
    /// before a restart can be survived: a real record saved and persisted comes back from
    /// reopen with its digest and committee anchor intact.
    #[tokio::test]
    async fn test_dummy_epoch0_lost_on_reopen_but_persisted_record_survives() {
        let temp_dir = TempDir::with_prefix("test_dummy_epoch0_lost_on_reopen").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let committee: Vec<BlsPublicKey> = signers.iter().map(|s| s.public_key()).collect();

        // Save the dummy record 0 and persist: the dummy lives only in memory, so even an
        // explicit persist leaves nothing durable behind.
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let dummy = EpochRecord {
            epoch: 0,
            committee: committee.clone(),
            next_committee: committee.clone(),
            ..Default::default()
        };
        db.save_dummy_epoch0(dummy).await.expect("save dummy epoch 0");
        db.persist().await.expect("persist dummy");
        // The dummy serves reads while this handle is open.
        assert!(db.contains_epoch(0).await);
        drop(db);

        // Reopen: the dummy is gone — no record and no committee anchor.
        let db = EpochRecordDb::open(temp_dir.path()).expect("reopen after dummy");
        assert!(!db.contains_epoch(0).await, "dummy epoch 0 must not survive reopen");
        assert!(db.record_by_epoch(0).await.is_none(), "no durable record 0 after reopen");
        assert!(db.get_committee_keys(0).await.is_none(), "no committee anchor after reopen");

        // A real record 0, saved and persisted, survives the same reopen cycle.
        let (real0, _cert0) = make_test_pair(0, &signers, EpochDigest::default());
        db.save_record(real0.clone()).await.expect("save real record 0");
        db.persist().await.expect("persist real record 0");
        drop(db);

        let db = EpochRecordDb::open(temp_dir.path()).expect("reopen after real record");
        assert!(db.contains_epoch(0).await, "persisted record 0 must survive reopen");
        let survived = db.record_by_epoch(0).await.expect("record 0 after reopen");
        assert_eq!(survived.digest(), real0.digest(), "record survives with equal digest");
        let anchor = db.get_committee_keys(0).await.expect("committee anchor restored");
        assert_eq!(anchor, committee.iter().copied().collect::<BTreeSet<_>>());
    }

    /// The in-memory epoch-0 dummy and the real epoch-0 record are different records with
    /// different digests, and the dummy answers `record_by_epoch(0)` for as long as the index
    /// stays empty — which is exactly the window in which epoch 1 opens.
    ///
    /// #1032's `certified_prior_epoch_anchor` originally cross-checked the certified epoch-0
    /// digest against whatever this read returned and aborted the node on a mismatch. Both
    /// reads are legitimate; they simply do not agree until epoch 0's real record is
    /// persisted, so the mismatch was an ordinary startup race rather than the corruption the
    /// check assumed. Anything that needs an epoch-0 digest must take the certified record,
    /// never this one.
    #[tokio::test]
    async fn test_dummy_epoch0_digest_diverges_from_the_real_record() {
        let temp_dir = TempDir::with_prefix("test_dummy_epoch0_digest_diverges").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let committee: Vec<BlsPublicKey> = signers.iter().map(|s| s.public_key()).collect();

        // The genesis dummy `run_epoch.rs` installs at startup: real committee, everything
        // else defaulted.
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let dummy = EpochRecord {
            epoch: 0,
            committee: committee.clone(),
            next_committee: committee.clone(),
            ..Default::default()
        };
        db.save_dummy_epoch0(dummy.clone()).await.expect("save dummy epoch 0");

        // While the index is empty, the dummy IS the answer for epoch 0.
        let served = db.record_by_epoch(0).await.expect("dummy must serve epoch-0 reads");
        assert_eq!(served.digest(), dummy.digest(), "the dummy is what an epoch-0 read returns");

        // But it is not the record the network certifies. Same epoch and same committee, and
        // still a different digest — the real record seals a final consensus block, the dummy
        // seals nothing.
        let (real0, cert0) = make_test_pair(0, &signers, EpochDigest::default());
        assert_eq!(real0.epoch, dummy.epoch, "same epoch");
        assert_eq!(real0.committee, dummy.committee, "same committee");
        assert_ne!(
            real0.digest(),
            dummy.digest(),
            "dummy and real epoch-0 record must be assumed to differ: a digest equality check \
             between them is a false invariant, not a corruption detector",
        );

        // Once the real record lands the read flips, with no signal to anyone still holding
        // the dummy's digest. That is what makes the window a race rather than a stable state.
        db.save(real0.clone(), cert0).await.expect("save real record 0 + cert");
        let after = db.record_by_epoch(0).await.expect("real record must now serve reads");
        assert_eq!(after.digest(), real0.digest(), "the epoch-0 read changed answer mid-flight");
    }

    #[tokio::test]
    async fn test_certified_record_by_epoch_accepts_certified_record() {
        // Positive control: a record saved with its quorum certificate is released, and the
        // released record is byte-identical (equal digest) to the raw fetch.
        let temp_dir = TempDir::with_prefix("certified_accept").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (rec0, cert0) = make_test_pair(0, &signers, EpochDigest::default());
        db.save(rec0.clone(), cert0).await.expect("save epoch 0");

        let certified =
            db.certified_record_by_epoch(0).await.expect("certified record 0 must be released");
        assert_eq!(certified.digest(), rec0.digest());

        // The timeout variant takes the same fast path with no waiting.
        let start = tokio::time::Instant::now();
        let certified = db
            .certified_record_by_epoch_with_timeout(0, std::time::Duration::from_secs(30))
            .await
            .expect("certified record 0 must be released without waiting");
        assert_eq!(certified.digest(), rec0.digest());
        assert!(
            start.elapsed() < std::time::Duration::from_secs(5),
            "an already-certified record must not wait on the timeout"
        );
    }

    #[tokio::test]
    async fn test_certified_record_by_epoch_refuses_uncertified_record() {
        // The core seed-anchor defect: a record saved without any certificate is served by the
        // raw record_by_epoch fetch but must be refused by the certified fetch.
        let temp_dir = TempDir::with_prefix("certified_missing_cert").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (rec0, _cert0) = make_test_pair(0, &signers, EpochDigest::default());
        db.save_record(rec0.clone()).await.expect("save record without cert");

        // Raw fetch serves the uncertified record — this is the gap being closed.
        assert!(db.record_by_epoch(0).await.is_some());
        let err = db
            .certified_record_by_epoch(0)
            .await
            .expect_err("an uncertified record must be refused");
        assert_eq!(err, CertifiedRecordError::MissingCertificate(0, rec0.digest()));
        assert!(err.is_retryable(), "a missing cert can still arrive and is retryable");
    }

    #[tokio::test]
    async fn test_certified_record_by_epoch_missing_record() {
        // No record stored at all: MissingRecord, retryable (the collector can still fetch it).
        let temp_dir = TempDir::with_prefix("certified_missing_rec").expect("temp dir");
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let err =
            db.certified_record_by_epoch(3).await.expect_err("a missing record must be refused");
        assert_eq!(err, CertifiedRecordError::MissingRecord(3));
        assert!(err.is_retryable());
    }

    #[tokio::test]
    async fn test_certified_record_by_epoch_refuses_invalid_certificate() {
        // A certificate stored under the record's digest that does not verify against the
        // record (here: a valid cert for a DIFFERENT record, filed under this record's digest)
        // must be refused, and the failure is terminal — cert writes are append-once per
        // digest, so the timeout variant must fail fast instead of polling out the clock.
        let temp_dir = TempDir::with_prefix("certified_invalid_cert").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let others: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (rec0, _cert0) = make_test_pair(0, &signers, EpochDigest::default());
        db.save_record(rec0.clone()).await.expect("save record without cert");
        // A cert correctly keyed to rec0 (so the by-digest lookup returns it) but signed by a
        // DIFFERENT committee, so it fails cryptographic verification against rec0's committee.
        let foreign_cert = make_cert_signed_by(&rec0, &others);
        db.save_certificate(rec0.digest(), foreign_cert).await.expect("file foreign cert");

        let err = db
            .certified_record_by_epoch(0)
            .await
            .expect_err("a non-verifying certificate must be refused");
        assert_eq!(err, CertifiedRecordError::InvalidCertificate(0, rec0.digest()));
        assert!(!err.is_retryable(), "an invalid stored cert can never be replaced");

        let start = tokio::time::Instant::now();
        let err = db
            .certified_record_by_epoch_with_timeout(0, std::time::Duration::from_secs(30))
            .await
            .expect_err("the timeout variant must also refuse the invalid certificate");
        assert_eq!(err, CertifiedRecordError::InvalidCertificate(0, rec0.digest()));
        assert!(
            start.elapsed() < std::time::Duration::from_secs(5),
            "an invalid certificate is terminal and must fail fast, not poll out the timeout"
        );
    }

    #[tokio::test]
    async fn test_certified_record_with_timeout_heals_when_cert_arrives() {
        // The wait path: the record is stored but its certificate arrives asynchronously
        // (mirroring vote aggregation finishing after the next epoch opens). The poll must
        // pick the certificate up and release the record within the timeout.
        let temp_dir = TempDir::with_prefix("certified_heal").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (rec0, cert0) = make_test_pair(0, &signers, EpochDigest::default());
        db.save_record(rec0.clone()).await.expect("save record without cert");

        let db_writer = db.clone();
        let digest = rec0.digest();
        let writer = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            db_writer.save_certificate(digest, cert0).await.expect("late cert save");
        });

        let certified = db
            .certified_record_by_epoch_with_timeout(0, std::time::Duration::from_secs(10))
            .await
            .expect("the record must be released once its certificate arrives");
        assert_eq!(certified.digest(), rec0.digest());
        writer.await.expect("cert writer task");

        // The short-timeout counterpart: with no writer, the retryable wait expires and the
        // final retryable error is surfaced rather than swallowed.
        let temp_dir2 = TempDir::with_prefix("certified_timeout").expect("temp dir");
        let db2 = EpochRecordDb::open(temp_dir2.path()).expect("open db2");
        let (rec, _cert) = make_test_pair(0, &signers, EpochDigest::default());
        db2.save_record(rec.clone()).await.expect("save record without cert");
        let err = db2
            .certified_record_by_epoch_with_timeout(0, std::time::Duration::from_millis(500))
            .await
            .expect_err("with no certificate ever arriving, the wait must expire");
        assert_eq!(err, CertifiedRecordError::MissingCertificate(0, rec.digest()));
    }

    /// The de-recursed poll retries across a `MissingRecord` (not just `MissingCertificate`): the
    /// record and its certificate both arrive mid-poll (e.g. re-derived or collected after a
    /// restart), and the certified read is released within the timeout.
    #[tokio::test(start_paused = true)]
    async fn certified_record_poll_heals_from_missing_record() {
        let temp_dir = TempDir::with_prefix("certified_heal_missing_record").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (rec0, cert0) = make_test_pair(0, &signers, EpochDigest::default());
        let expected = rec0.digest();

        // Nothing is stored yet, so the first poll sees the retryable MissingRecord; the full
        // record+cert land at 300ms, well inside the 10s budget.
        let db_writer = db.clone();
        let writer = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            db_writer.save(rec0, cert0).await.expect("late record+cert save");
        });

        let certified = db
            .certified_record_by_epoch_with_timeout(0, std::time::Duration::from_secs(10))
            .await
            .expect("the record must be released once it and its certificate arrive");
        assert_eq!(certified.digest(), expected);
        writer.await.expect("record+cert writer task");
    }

    /// Deadline-boundary coverage for the de-recursed `certified_record_poll`: a certificate saved
    /// during the last poll interval before the deadline is still picked up and the record
    /// released. Restores (for the certified poll) the coverage lost when the
    /// `record_by_epoch_with_timeout` test was removed. Virtual time makes the interval math
    /// exact.
    #[tokio::test(start_paused = true)]
    async fn certified_record_with_timeout_sees_cert_saved_in_final_poll_interval() {
        let temp_dir = TempDir::with_prefix("certified_final_interval").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (rec0, cert0) = make_test_pair(0, &signers, EpochDigest::default());
        let expected = rec0.digest();
        db.save_record(rec0).await.expect("save record without cert");

        // Poll interval is 200ms; save the cert at 900ms - inside the final interval before the 1s
        // deadline - so it is only visible to the poll's last lookup.
        let db_writer = db.clone();
        let writer = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(900)).await;
            db_writer.save_certificate(expected, cert0).await.expect("final-interval cert save");
        });

        let certified = db
            .certified_record_by_epoch_with_timeout(0, std::time::Duration::from_secs(1))
            .await
            .expect(
                "a cert saved in the final poll interval must be picked up before the deadline",
            );
        assert_eq!(certified.digest(), expected);
        writer.await.expect("cert writer task");
    }

    /// On-disk corruption under the certified read path must classify as the non-retryable
    /// [`CertifiedRecordError::Storage`] — never as a retryable "missing" outcome that the
    /// timeout variant would poll for the full budget before mislabeling the corruption.
    /// Modeled on `test_latest_consensus_recovers_from_corrupt_slot` in `consensus.rs`: write
    /// real data, flip one payload byte on disk to break the record's CRC, then read.
    #[tokio::test]
    async fn test_certified_record_by_epoch_reports_storage_corruption() {
        use std::io::{Read as _, Write as _};

        let temp_dir = TempDir::with_prefix("certified_storage_error").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (rec0, cert0) = make_test_pair(0, &signers, EpochDigest::default());
        let (rec1, cert1) = make_test_pair(1, &signers, rec0.digest());
        db.save(rec0.clone(), cert0).await.expect("save epoch 0");
        db.save(rec1.clone(), cert1).await.expect("save epoch 1");
        db.persist().await.expect("persist");

        // Flip the first payload byte of the first stored record (epoch 0). The pack layout
        // is the fixed data header, then per record a 4-byte size prefix followed by the
        // payload the crc32 covers, so this breaks exactly that record's CRC while leaving
        // its neighbor intact. The db handle stays open: nothing was read through it yet, so
        // the next fetch hits the corrupted bytes on disk.
        let corrupt_at = (DATA_HEADER_BYTES + 4) as u64;
        let records_path = temp_dir.path().join(RECORDS_NAME);
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&records_path)
            .expect("open records file");
        f.seek(SeekFrom::Start(corrupt_at)).expect("seek to payload");
        let mut byte = [0_u8; 1];
        f.read_exact(&mut byte).expect("read payload byte");
        f.seek(SeekFrom::Start(corrupt_at)).expect("seek back");
        f.write_all(&[!byte[0]]).expect("flip payload byte");
        f.sync_all().expect("sync corruption");
        drop(f);

        // The corrupt record must surface as Storage, and Storage must not be polled.
        let err =
            db.certified_record_by_epoch(0).await.expect_err("corrupt record must be refused");
        assert_eq!(err, CertifiedRecordError::Storage(0));
        assert!(!err.is_retryable(), "storage corruption cannot heal by re-reading");

        // The timeout variant must return the same error immediately, not after its budget.
        let start = tokio::time::Instant::now();
        let err = db
            .certified_record_by_epoch_with_timeout(0, std::time::Duration::from_secs(30))
            .await
            .expect_err("the timeout variant must also refuse the corrupt record");
        assert_eq!(err, CertifiedRecordError::Storage(0));
        assert!(
            start.elapsed() < std::time::Duration::from_secs(5),
            "a storage error is terminal and must fail fast, not poll out the timeout"
        );

        // Positive control: the undamaged neighbor still resolves through the very same path,
        // so the Storage classification above is not a vacuous artifact of a broken db.
        let good = db.certified_record_by_epoch(1).await.expect("undamaged record must resolve");
        assert_eq!(good.digest(), rec1.digest());
    }

    #[tokio::test]
    async fn cert_by_digest_with_timeout_returns_saved_cert() {
        // A cert that is already stored is returned without hitting the deadline.
        let temp_dir = TempDir::with_prefix("cert_timeout_present").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (record, cert) = make_test_pair(0, &signers, EpochDigest::default());
        db.save(record.clone(), cert.clone()).await.expect("save record + cert");

        let got = db
            .cert_by_digest_with_timeout(record.digest(), std::time::Duration::from_secs(5))
            .await
            .expect("cert present within timeout");
        assert_eq!(got.epoch_hash, cert.epoch_hash);
    }

    #[tokio::test]
    async fn cert_by_digest_with_timeout_times_out_when_absent() {
        // With no cert stored for the digest, the poll loop returns None after the deadline rather
        // than hanging. A short timeout keeps the test fast.
        let temp_dir = TempDir::with_prefix("cert_timeout_absent").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        // Save the record only (no cert), so cert_by_digest never resolves.
        let (record, _cert) = make_test_pair(0, &signers, EpochDigest::default());
        db.save_record(record.clone()).await.expect("save record");

        let start = std::time::Instant::now();
        let got = db
            .cert_by_digest_with_timeout(record.digest(), std::time::Duration::from_millis(300))
            .await;
        assert!(got.is_none(), "expected a timeout with no cert stored");
        // Poll interval is 200ms, so the loop must have waited at least one interval.
        assert!(start.elapsed() >= std::time::Duration::from_millis(200));
    }

    #[tokio::test(start_paused = true)]
    async fn cert_by_digest_with_timeout_sees_cert_saved_in_final_poll_interval() {
        // The wait must end with a lookup at the deadline, not with a sleep. The certificate is
        // saved 900ms in: after the last lookup a sleep-then-test loop would make (800ms) and
        // before the 1s deadline, so only a loop that checks once more at the deadline returns it.
        //
        // Virtual time makes that ordering exact rather than merely likely. The db thread is a
        // real thread, but a paused clock only advances to the next timer while the runtime is
        // idle, so the save fires between the 800ms lookup and the deadline however slow the
        // machine is, and the assertion below never turns into a timing race.
        let temp_dir = TempDir::with_prefix("cert_timeout_final_interval").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        // The record is stored up front, so only the delayed save below can satisfy the wait.
        let (record, cert) = make_test_pair(0, &signers, EpochDigest::default());
        db.save_record(record.clone()).await.expect("save record");

        let saver = {
            let db = db.clone();
            let cert = cert.clone();
            let digest = record.digest();
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(900)).await;
                db.save_certificate(digest, cert).await.expect("save cert");
            })
        };

        let got = db
            .cert_by_digest_with_timeout(record.digest(), std::time::Duration::from_secs(1))
            .await;
        saver.await.expect("saver task");
        let got = got.expect("a cert saved before the deadline must be returned");
        assert_eq!(got.epoch_hash, cert.epoch_hash);
    }

    #[tokio::test(start_paused = true)]
    async fn cert_by_digest_with_timeout_ends_at_a_deadline_inside_one_poll_interval() {
        // A timeout shorter than the 200ms poll interval is not rounded up to a full interval: the
        // sleep is clamped to the deadline, so the wait ends there. A loop that sleeps first
        // always spends a whole interval no matter how short the timeout is.
        let temp_dir = TempDir::with_prefix("cert_timeout_short").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (record, _cert) = make_test_pair(0, &signers, EpochDigest::default());
        db.save_record(record.clone()).await.expect("save record");

        let start = tokio::time::Instant::now();
        let got = db
            .cert_by_digest_with_timeout(record.digest(), std::time::Duration::from_millis(50))
            .await;
        let waited = start.elapsed();
        assert!(got.is_none(), "expected a timeout with no cert stored");
        assert!(
            waited < std::time::Duration::from_millis(200),
            "a 50ms timeout must not sleep a full poll interval, waited {waited:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn certified_record_with_timeout_ends_at_a_deadline_inside_one_poll_interval() {
        // The certified poll clamps its sleep to the deadline too, so a timeout shorter than the
        // 200ms poll interval ends with a lookup at the deadline, not a full interval later.
        let temp_dir = TempDir::with_prefix("certified_timeout_short").expect("temp dir");
        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");

        let start = tokio::time::Instant::now();
        let err = db
            .certified_record_by_epoch_with_timeout(0, std::time::Duration::from_millis(50))
            .await
            .expect_err("nothing is stored");
        let waited = start.elapsed();
        assert_eq!(err, CertifiedRecordError::MissingRecord(0));
        assert!(
            waited < std::time::Duration::from_millis(200),
            "a 50ms timeout must not sleep a full poll interval, waited {waited:?}"
        );
        db.close().await;
    }

    #[tokio::test]
    async fn export_bounded_bundle_writes_exactly_through_epoch() {
        // The bundle must hold records + certs for exactly 0..=N and round-trip through the bare
        // pack readers, even though the live db holds more epochs than N.
        let temp_dir = TempDir::with_prefix("export_bundle").expect("temp dir");
        let bundle_dir = TempDir::with_prefix("export_bundle_out").expect("bundle dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let mut records = Vec::new();
        let mut parent = EpochDigest::default();
        for epoch in 0..6u32 {
            let (record, cert) = make_test_pair(epoch, &signers, parent);
            parent = record.digest();
            db.save(record.clone(), cert).await.expect("save record + cert");
            records.push(record);
        }

        // Export only through epoch 3 while the db holds through epoch 5.
        let records_path = bundle_dir.path().join("epoch_records");
        let certs_path = bundle_dir.path().join("epoch_certs");
        db.export_bounded_bundle(3, &records_path, &certs_path).await.expect("export bundle");

        let got_records =
            EpochRecordDb::read_records_from_pack(&records_path).expect("read records");
        assert_eq!(got_records.len(), 4, "bundle must hold exactly records 0..=3");
        for (got, want) in got_records.iter().zip(records.iter().take(4)) {
            assert_eq!(got.epoch, want.epoch);
            assert_eq!(got.digest(), want.digest());
        }

        let got_certs = EpochRecordDb::read_certs_from_pack(&certs_path).expect("read certs");
        assert_eq!(got_certs.len(), 4, "bundle must hold a cert for every record 0..=3");
        for (got, want) in got_certs.iter().zip(records.iter().take(4)) {
            assert_eq!(got.epoch_hash, want.digest());
        }
    }

    #[tokio::test]
    async fn export_bounded_bundle_errors_on_missing_required_cert() {
        // A record for epoch >= 1 with no cert makes the bundle unverifiable, so the export must
        // error rather than write a partial bundle.
        let temp_dir = TempDir::with_prefix("export_bundle_missing_cert").expect("temp dir");
        let bundle_dir = TempDir::with_prefix("export_bundle_missing_out").expect("bundle dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        let (rec0, cert0) = make_test_pair(0, &signers, EpochDigest::default());
        db.save(rec0.clone(), cert0).await.expect("save epoch 0");
        // Epoch 1 saved without its cert (mirrors the tip epoch before aggregation).
        let (rec1, _cert1) = make_test_pair(1, &signers, rec0.digest());
        db.save_record(rec1).await.expect("save epoch 1 record");

        let err = db
            .export_bounded_bundle(
                1,
                &bundle_dir.path().join("epoch_records"),
                &bundle_dir.path().join("epoch_certs"),
            )
            .await
            .expect_err("export must fail when a required cert is missing");
        assert!(matches!(err, EpochDbError::MissingCertificate(1)), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn export_bounded_bundle_errors_on_missing_genesis_cert() {
        // Epoch 0 must carry a cert like every other epoch, so an exporter missing epoch 0's cert
        // must error rather than write a bundle the importer would reject.
        let temp_dir = TempDir::with_prefix("export_bundle_genesis").expect("temp dir");
        let bundle_dir = TempDir::with_prefix("export_bundle_genesis_out").expect("bundle dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        // Epoch 0 record only, no cert.
        let (rec0, _cert0) = make_test_pair(0, &signers, EpochDigest::default());
        db.save_record(rec0.clone()).await.expect("save epoch 0 record");
        let (rec1, cert1) = make_test_pair(1, &signers, rec0.digest());
        db.save(rec1, cert1).await.expect("save epoch 1");

        let err = db
            .export_bounded_bundle(
                1,
                &bundle_dir.path().join("epoch_records"),
                &bundle_dir.path().join("epoch_certs"),
            )
            .await
            .expect_err("export must fail when epoch 0's cert is missing");
        assert!(matches!(err, EpochDbError::MissingCertificate(0)), "unexpected error: {err}");
    }

    /// Build the four chained, fully-signed (record, cert) pairs for epochs 0..=3.
    fn make_chain4(signers: &[TestSigner]) -> [(EpochRecord, EpochCertificate); 4] {
        let (r0, c0) = make_test_pair(0, signers, EpochDigest::default());
        let (r1, c1) = make_test_pair(1, signers, r0.digest());
        let (r2, c2) = make_test_pair(2, signers, r1.digest());
        let (r3, c3) = make_test_pair(3, signers, r2.digest());
        [(r0, c0), (r1, c1), (r2, c2), (r3, c3)]
    }

    /// A clone of `record` tagged with a sentinel consensus number the live database never
    /// stores, so bundle bytes that came from a crafted "previous bundle" are distinguishable
    /// from bytes rebuilt out of the live database.
    fn sentinel_copy(record: &EpochRecord, number: u64) -> EpochRecord {
        EpochRecord {
            final_consensus: ConsensusNumHash::new(number, ConsensusHeaderDigest::default()),
            ..record.clone()
        }
    }

    #[test]
    fn certified_watermark_resumes_and_waits_at_hole() {
        // Issue #1078 fix 1: the scan resumes from the contiguous-certified-prefix watermark
        // instead of rescanning from epoch 0, and the watermark never advances past a hole, so a
        // late-arriving cert (failed-quorum recovery / state-sync backfill) is still requested.
        let dir = TempDir::with_prefix("watermark_hole").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let mut inner = super::Inner::open_append(dir.path(), 0).expect("open inner");

        let [(r0, c0), (r1, c1), (r2, c2), _] = make_chain4(&signers);
        let r1_digest = r1.digest();
        inner.save(r0, c0).expect("save 0");
        inner.save_record(r1).expect("save 1 record only"); // cert arrives later
        inner.save(r2, c2).expect("save 2");

        // First scan: epoch 1 is the hole; the watermark parks there, NOT at the max certified
        // epoch (2), so the backfill for epoch 1 keeps being requested.
        assert_eq!(inner.first_missing_historical_cert(3), Some(1));
        assert_eq!(inner.certified_watermark, 1, "watermark must wait at the hole");

        // Backfill epoch 1's cert (the failed-quorum recovery / state-sync path) and rescan:
        // the watermark self-heals past the hole.
        inner.save_certificate(r1_digest, c1).expect("backfill cert 1");
        assert_eq!(inner.first_missing_historical_cert(3), None);
        assert_eq!(inner.certified_watermark, 3, "watermark must pass the backfilled hole");

        // A smaller tip neither regresses the watermark nor reports a phantom hole.
        assert_eq!(inner.first_missing_historical_cert(1), None);
        assert_eq!(inner.certified_watermark, 3);
    }

    #[test]
    fn certified_watermark_seeded_at_open() {
        // Issue #1078 fix 1: the watermark is recomputed per process (never persisted, because
        // the open-time heal can truncate trailing records or certs). Reopening seeds it from
        // the on-disk records and certs, so the first boundary scan after a restart resumes
        // instead of walking from epoch 0.
        let dir = TempDir::with_prefix("watermark_seed").expect("temp dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        {
            let mut inner = super::Inner::open_append(dir.path(), 0).expect("open inner");
            let [(r0, c0), (r1, c1), (r2, _), _] = make_chain4(&signers);
            inner.save(r0, c0).expect("save 0");
            inner.save(r1, c1).expect("save 1");
            inner.save_record(r2).expect("save 2 record only");
            inner.persist().expect("persist");
        }
        let reopened = super::Inner::open_append(dir.path(), 0).expect("reopen inner");
        assert_eq!(
            reopened.certified_watermark, 2,
            "seed must stop at the first uncertified epoch"
        );
    }

    #[tokio::test]
    async fn export_incremental_bundle_appends_to_previous_bundle() {
        // Issue #1078 fix 2: the incremental path must actually REUSE the previous bundle's
        // bytes (copy + append), not silently rebuild from the live database. The crafted
        // previous bundle's historical records carry sentinel consensus numbers the live
        // database does not have, so sentinels surviving into the new bundle prove the
        // copy-and-append path ran.
        let temp_dir = TempDir::with_prefix("incr_append_db").expect("temp dir");
        let bundle_dir = TempDir::with_prefix("incr_append_out").expect("bundle dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let [(r0, c0), (r1, c1), (r2, c2), (r3, c3)] = make_chain4(&signers);

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        db.save(r0.clone(), c0.clone()).await.expect("save 0");
        db.save(r1.clone(), c1.clone()).await.expect("save 1");
        db.save(r2.clone(), c2.clone()).await.expect("save 2");
        db.save(r3.clone(), c3.clone()).await.expect("save 3");

        // Craft the "previous" 0..=2 bundle: sentinel copies for epochs 0..=1, but the REAL
        // record 2 (the validation anchor: its digest is record 3's parent_hash).
        let sentinel0 = sentinel_copy(&r0, 9_990);
        let sentinel1 = sentinel_copy(&r1, 9_991);
        let prev_records = bundle_dir.path().join("prev_records");
        let prev_certs = bundle_dir.path().join("prev_certs");
        super::write_bounded_pack(
            &prev_records,
            super::Inner::PACK_EPOCH,
            &[sentinel0.clone(), sentinel1.clone(), r2.clone()],
        )
        .expect("write prev records");
        super::write_bounded_pack(
            &prev_certs,
            super::Inner::CERT_PACK_EPOCH,
            &[c0.clone(), c1.clone(), c2.clone()],
        )
        .expect("write prev certs");

        let out_records = bundle_dir.path().join("epoch_records");
        let out_certs = bundle_dir.path().join("epoch_certs");
        db.export_incremental_bundle(3, Some((prev_records, prev_certs)), &out_records, &out_certs)
            .await
            .expect("incremental export");

        let got_records =
            EpochRecordDb::read_records_from_pack(&out_records).expect("read records");
        let [g0, g1, g2, g3]: [EpochRecord; 4] =
            got_records.try_into().expect("exactly four records");
        // Sentinels survived: the bundle was extended from the previous bundle's bytes.
        assert_eq!(g0.digest(), sentinel0.digest(), "epoch 0 must come from the copied bundle");
        assert_eq!(g1.digest(), sentinel1.digest(), "epoch 1 must come from the copied bundle");
        assert_eq!(g2.digest(), r2.digest());
        assert_eq!(g3.digest(), r3.digest(), "epoch 3 must be the appended new record");

        let got_certs = EpochRecordDb::read_certs_from_pack(&out_certs).expect("read certs");
        let [gc0, gc1, gc2, gc3]: [EpochCertificate; 4] =
            got_certs.try_into().expect("exactly four certs");
        assert_eq!(gc0.epoch_hash, c0.epoch_hash);
        assert_eq!(gc1.epoch_hash, c1.epoch_hash);
        assert_eq!(gc2.epoch_hash, r2.digest());
        assert_eq!(gc3.epoch_hash, r3.digest(), "epoch 3's cert must be the appended one");
    }

    #[tokio::test]
    async fn export_incremental_bundle_falls_back_without_previous_bundle() {
        // No previous bundle (first exported epoch, a skipped prior export, operator pruning):
        // the export must transparently rebuild the full 0..=N bundle from the live database,
        // whether the caller passes None or paths that do not exist.
        let temp_dir = TempDir::with_prefix("incr_fallback_db").expect("temp dir");
        let bundle_dir = TempDir::with_prefix("incr_fallback_out").expect("bundle dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let [(r0, c0), (r1, c1), (r2, c2), _] = make_chain4(&signers);

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        db.save(r0.clone(), c0).await.expect("save 0");
        db.save(r1.clone(), c1).await.expect("save 1");
        db.save(r2.clone(), c2).await.expect("save 2");

        let assert_full = |records_path: std::path::PathBuf, want: Vec<EpochDigest>| {
            let got = EpochRecordDb::read_records_from_pack(&records_path)
                .expect("read records")
                .iter()
                .map(|record| record.digest())
                .collect::<Vec<_>>();
            assert_eq!(got, want, "bundle must hold the full live-database record chain");
        };

        let none_records = bundle_dir.path().join("none_records");
        db.export_incremental_bundle(2, None, &none_records, &bundle_dir.path().join("none_certs"))
            .await
            .expect("export without previous bundle");
        assert_full(none_records, vec![r0.digest(), r1.digest(), r2.digest()]);

        let missing_records = bundle_dir.path().join("missing_records");
        db.export_incremental_bundle(
            2,
            Some((
                bundle_dir.path().join("no_such_records"),
                bundle_dir.path().join("no_such_certs"),
            )),
            &missing_records,
            &bundle_dir.path().join("missing_certs"),
        )
        .await
        .expect("export with absent previous bundle");
        assert_full(missing_records, vec![r0.digest(), r1.digest(), r2.digest()]);
    }

    #[tokio::test]
    async fn export_incremental_bundle_rejects_stale_or_padded_previous() {
        // A previous bundle that fails validation must be rejected in favor of the full rebuild,
        // and the rejected copy's sentinel bytes must never leak into the produced bundle. Three
        // rows, one per validation clause: stale (ends at N-2), padded (right final record,
        // wrong entry count), and a certs pack whose final cert does not certify epoch N-1.
        let temp_dir = TempDir::with_prefix("incr_reject_db").expect("temp dir");
        let bundle_dir = TempDir::with_prefix("incr_reject_out").expect("bundle dir");
        let mut rng = StdRng::from_os_rng();
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let [(r0, c0), (r1, c1), (r2, c2), (r3, c3)] = make_chain4(&signers);

        let db = EpochRecordDb::open(temp_dir.path()).expect("open db");
        db.save(r0.clone(), c0.clone()).await.expect("save 0");
        db.save(r1.clone(), c1.clone()).await.expect("save 1");
        db.save(r2.clone(), c2.clone()).await.expect("save 2");
        db.save(r3.clone(), c3.clone()).await.expect("save 3");

        let sentinel0 = sentinel_copy(&r0, 9_990);
        let sentinel1 = sentinel_copy(&r1, 9_991);
        let real_chain = vec![r0.digest(), r1.digest(), r2.digest(), r3.digest()];
        let run_row = |name: &str,
                       prev_recs: Vec<EpochRecord>,
                       prev_certs_v: Vec<EpochCertificate>| {
            let prev_records = bundle_dir.path().join(format!("{name}_prev_records"));
            let prev_certs = bundle_dir.path().join(format!("{name}_prev_certs"));
            super::write_bounded_pack(&prev_records, super::Inner::PACK_EPOCH, &prev_recs)
                .expect("write prev records");
            super::write_bounded_pack(&prev_certs, super::Inner::CERT_PACK_EPOCH, &prev_certs_v)
                .expect("write prev certs");
            (prev_records, prev_certs)
        };

        // Row 1, stale: previous bundle ends at epoch 1 (N-2); the final-record check rejects it.
        let (stale_records, stale_certs) =
            run_row("stale", vec![sentinel0.clone(), r1.clone()], vec![c0.clone(), c1.clone()]);
        // Row 2, padded: four entries ending with the REAL record 2, so the final-record check
        // passes and only the entry-count check can reject it.
        let (padded_records, padded_certs) = run_row(
            "padded",
            vec![sentinel0.clone(), sentinel0.clone(), sentinel1.clone(), r2.clone()],
            vec![c0.clone(), c0.clone(), c1.clone(), c2.clone()],
        );
        // Row 3, bad certs: records pack valid, but the final cert certifies epoch 1, not 2.
        let (badcert_records, badcert_certs) = run_row(
            "badcert",
            vec![sentinel0.clone(), sentinel1.clone(), r2.clone()],
            vec![c0.clone(), c1.clone(), c1.clone()],
        );
        // Row 4, wrong final record with the RIGHT entry count and a VALID certs pack, so only
        // the final-record epoch/digest check can reject it.
        let (wronglast_records, wronglast_certs) = run_row(
            "wronglast",
            vec![sentinel0.clone(), sentinel1.clone(), r1.clone()],
            vec![c0.clone(), c1.clone(), c2.clone()],
        );

        /// Export with the given crafted previous bundle and assert the produced bundle is the
        /// real live-database chain (the fallback ran and no sentinel bytes leaked).
        async fn assert_falls_back(
            db: &EpochRecordDb,
            prev: (std::path::PathBuf, std::path::PathBuf),
            out_dir: &Path,
            real_chain: &[EpochDigest],
            name: &str,
        ) {
            let out_records = out_dir.join(format!("{name}_records"));
            let out_certs = out_dir.join(format!("{name}_certs"));
            db.export_incremental_bundle(3, Some(prev), &out_records, &out_certs)
                .await
                .expect("export must fall back, not error");
            let got = EpochRecordDb::read_records_from_pack(&out_records)
                .expect("read records")
                .iter()
                .map(|record| record.digest())
                .collect::<Vec<_>>();
            assert_eq!(got, real_chain, "{name}: fallback must rebuild the real chain");
            let got_certs = EpochRecordDb::read_certs_from_pack(&out_certs)
                .expect("read certs")
                .iter()
                .map(|cert| cert.epoch_hash)
                .collect::<Vec<_>>();
            assert_eq!(got_certs, real_chain, "{name}: fallback must rebuild the real cert chain");
        }

        let out_dir = bundle_dir.path();
        assert_falls_back(&db, (stale_records, stale_certs), out_dir, &real_chain, "stale").await;
        assert_falls_back(&db, (padded_records, padded_certs), out_dir, &real_chain, "padded")
            .await;
        assert_falls_back(&db, (badcert_records, badcert_certs), out_dir, &real_chain, "badcert")
            .await;
        assert_falls_back(
            &db,
            (wronglast_records, wronglast_certs),
            out_dir,
            &real_chain,
            "wronglast",
        )
        .await;
    }

    /// A chain of `count` record and certificate pairs from epoch 0.
    fn make_chain(count: u32, signers: &[TestSigner]) -> Vec<(EpochRecord, EpochCertificate)> {
        let mut parent = EpochDigest::default();
        (0..count)
            .map(|epoch| {
                let pair = make_test_pair(epoch, signers, parent);
                parent = pair.0.digest();
                pair
            })
            .collect()
    }

    /// Open the digest index directory `index` under `dir` read-only, beside the log tagged
    /// `uid_idx`.
    fn open_digest_index(dir: &Path, index: &str, uid_idx: u64) -> HdxIndex {
        HdxIndex::open_hdx_file(
            dir.join(index),
            &DataHeader::new(uid_idx, PackCompression::ZStd, EPOCH_PACK_VERSION),
            BuildHasherDefault::<FxHasher>::default(),
            true,
        )
        .expect("open the digest index read-only")
    }

    /// Toggle one payload byte in every main bucket but the first (the one the open CRC-checks)
    /// of the digest index `index` under `dir`, leaving the buckets' CRCs stale; a second call
    /// restores them. It writes through the file, so a handle with the index mapped sees it too.
    fn toggle_digest_buckets(dir: &Path, index: &str) {
        // An `index.hdx` is a 68-byte header, the bloom, then the main buckets: 1,000 at
        // creation, `16 + (32 + 8) * 32` bytes each for 32-byte keys.
        const HEADER: u64 = 68;
        const BUCKET: u64 = 16 + (32 + 8) * 32;
        let first = HEADER + crate::archive::digest_index::bloom::BLOOM_SIZE_BYTES as u64;
        let path = dir.join(index).join("index.hdx");
        for bucket in 1..1_000 {
            toggle_byte(&path, first + bucket * BUCKET + 12);
        }
    }

    /// Flip every bit of the byte at `at` in the file at `path`.
    fn toggle_byte(path: &Path, at: u64) {
        let file = OpenOptions::new().read(true).write(true).open(path).expect("open");
        let mut byte = [0_u8];
        file.read_exact_at(&mut byte, at).expect("read a byte");
        file.write_all_at(&[byte[0] ^ 0xFF], at).expect("write a byte");
    }

    /// A digest-index bucket damaged at rest, past the first bucket the open checks, must not be
    /// trusted by a clean open: the keys in it would not read back, and a save into it would be
    /// refused in every session. The dry run predicts the rebuild, and the open rebuilds the
    /// indexes from the logs.
    #[tokio::test]
    async fn test_damaged_digest_bucket_rebuilds_the_index() {
        let mut rng = StdRng::seed_from_u64(11);
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let pairs = make_chain(4, &signers);
        for (index, uid_idx) in [
            (Inner::RECORD_HASH_NAME, Inner::PACK_EPOCH),
            (Inner::CERT_HASH_NAME, Inner::CERT_PACK_EPOCH),
        ] {
            let dir = TempDir::with_prefix("epoch_damaged_bucket").expect("temp dir");
            {
                let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
                for (record, cert) in &pairs {
                    inner.save(record.clone(), cert.clone()).expect("save");
                }
                inner.persist().expect("persist");
            }
            toggle_digest_buckets(dir.path(), index);
            assert_eq!(
                open_digest_index(dir.path(), index, uid_idx).bucket_crc_scan().corrupt,
                999,
                "{index}: every bucket but the first is damaged"
            );

            let what = EpochRecordDb::assess(dir.path()).expect("assess").expect("a rebuild");
            assert!(what.contains("fails its CRC"), "{index}: {what}");
            let db = EpochRecordDb::open(dir.path()).expect("the open rebuilds the index");
            for (record, _) in &pairs {
                let epoch = record.epoch;
                assert!(
                    db.contains_record_digest(record.digest()).await,
                    "{index}: record {epoch}"
                );
                assert!(
                    db.cert_by_digest(record.digest()).await.is_some(),
                    "{index}: cert {epoch}"
                );
            }
            db.close().await;
            assert_eq!(EpochRecordDb::assess(dir.path()).expect("assess"), None, "{index}: healed");
        }
    }

    /// A certificate save that a damaged digest-index bucket refuses invalidates that index until
    /// a reopen rebuilds it. A later successful save must not re-stamp its marker: the close
    /// would then seal the damaged index as trusted, and the refused certificate could never be
    /// stored.
    #[test]
    fn test_failed_cert_save_keeps_the_index_invalidated_until_reopen() {
        let mut rng = StdRng::seed_from_u64(12);
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let pairs = make_chain(6, &signers);
        let dir = TempDir::with_prefix("epoch_cert_invalidated").expect("temp dir");
        {
            let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
            for (record, cert) in &pairs[..4] {
                inner.save(record.clone(), cert.clone()).expect("save");
            }
            inner.persist().expect("persist");
        }
        let mut inner = Inner::open_append(dir.path(), 0).expect("clean reopen");
        // Damage the buckets under the open handle (its mapping shares the file's pages).
        toggle_digest_buckets(dir.path(), Inner::CERT_HASH_NAME);
        let (record4, cert4) = pairs[4].clone();
        let err = inner.save(record4.clone(), cert4.clone()).expect_err("a damaged bucket refuses");
        assert!(matches!(err, EpochDbError::IndexAppend(_)), "{err:?}");
        toggle_digest_buckets(dir.path(), Inner::CERT_HASH_NAME);
        let (record5, cert5) = pairs[5].clone();
        inner.save(record5, cert5).expect("a later save succeeds");
        assert_eq!(inner.cert_digests.data_file_length(), 0, "a later save re-stamped the marker");
        inner.persist().expect("persist");
        drop(inner); // clean close: seals the index with its marker

        let index = open_digest_index(dir.path(), Inner::CERT_HASH_NAME, Inner::CERT_PACK_EPOCH);
        assert_eq!(index.data_file_length(), 0, "the close sealed a trusted marker");
        drop(index);
        let what = EpochRecordDb::assess(dir.path()).expect("assess").expect("a rebuild");
        assert!(what.contains("cert-digest"), "{what}");
        let mut inner = Inner::open_append(dir.path(), 0).expect("the reopen rebuilds");
        inner.save_certificate(record4.digest(), cert4).expect("the refused certificate is stored");
        assert!(inner.epoch_certified(4), "epoch 4 is certified");
    }

    /// A data log that is gone while its digest index attests acked entries was lost, not new:
    /// recreating it empty and rebuilding the indexes to match would drop every record or
    /// certificate silently. The open and the dry run refuse, whatever the index's seal state,
    /// and a retry refuses again although the first attempt left a fresh log behind.
    #[test]
    fn test_missing_log_beside_an_attesting_index_is_refused() {
        let mut rng = StdRng::seed_from_u64(13);
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let pairs = make_chain(3, &signers);
        for log in [CERTS_NAME, RECORDS_NAME] {
            for clean in [true, false] {
                let dir = TempDir::with_prefix("epoch_lost_log").expect("temp dir");
                let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
                for (record, cert) in &pairs {
                    inner.save(record.clone(), cert.clone()).expect("save");
                }
                inner.persist().expect("persist");
                if clean {
                    drop(inner);
                } else {
                    std::mem::forget(inner); // crash: the indexes are left unsealed
                }
                std::fs::remove_file(dir.path().join(log)).expect("remove the log");
                for attempt in 1..=2 {
                    assert!(
                        matches!(
                            EpochRecordDb::assess(dir.path()),
                            Err(EpochDbError::CorruptLog(_))
                        ),
                        "{log} (clean: {clean}): dry run {attempt} must predict the refusal"
                    );
                    let err = EpochRecordDb::open(dir.path())
                        .err()
                        .unwrap_or_else(|| panic!("{log} (clean: {clean}): open {attempt}"));
                    assert!(
                        matches!(err, EpochDbError::CorruptLog(_)),
                        "{log} (clean: {clean}): open {attempt}: {err:?}"
                    );
                }
            }
        }
    }

    /// The lost-log refusal leaves a new database alone: a fresh directory opens, and so do logs
    /// gone beside indexes that attest nothing (no record or certificate was ever saved).
    #[test]
    fn test_logs_missing_beside_indexes_that_attest_nothing_open() {
        let dir = TempDir::with_prefix("epoch_index_only").expect("temp dir");
        assert!(matches!(EpochRecordDb::assess(dir.path()), Ok(Some(_))), "would be created");
        drop(EpochRecordDb::open(dir.path()).expect("a fresh directory opens"));
        for log in [RECORDS_NAME, CERTS_NAME] {
            std::fs::remove_file(dir.path().join(log)).expect("remove the log");
        }
        assert!(matches!(EpochRecordDb::assess(dir.path()), Ok(Some(_))), "would be created");
        drop(EpochRecordDb::open(dir.path()).expect("indexes that attest nothing open"));
    }

    /// Recovery that cuts an unclean log's torn tail flushes the zeros it writes there. The
    /// unclean open's sync made the old tail durable (here a damaged record and a whole one after
    /// it), and zeros only in the mapping would leave it on disk past the cut after a power loss,
    /// for a later replay to reach behind newer records.
    #[test]
    fn test_recovery_flushes_the_tail_it_cuts() {
        use crate::archive::data_file::disk_model;
        let mut rng = StdRng::seed_from_u64(14);
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let pairs = make_chain(6, &signers);
        let dir = TempDir::with_prefix("epoch_recovery_flush").expect("temp dir");
        let path = dir.path().join(RECORDS_NAME);
        let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
        for (record, _) in &pairs[..4] {
            inner.save_record(record.clone()).expect("save");
        }
        inner.persist().expect("persist");
        let cut = inner.records.file_len();
        for (record, _) in &pairs[4..] {
            inner.save_record(record.clone()).expect("save, never persisted");
        }
        let stale_end = inner.records.file_len();
        std::mem::forget(inner); // crash

        // Damage the first unpersisted record: the next open keeps the log up to `cut`.
        toggle_byte(&path, cut + 8);

        disk_model::track(&path);
        let inner = Inner::open_append(dir.path(), 0).expect("the open cuts the torn tail");
        assert_eq!(inner.records.file_len(), cut, "cut at the damaged record");
        std::mem::forget(inner); // crash again, before any writeback
        disk_model::power_loss(&path);
        let mut tail = vec![0_u8; (stale_end - cut) as usize];
        std::fs::File::open(&path).expect("open").read_exact_at(&mut tail, cut).expect("read");
        assert!(tail.iter().all(|&b| b == 0), "the cut tail's zeros reached the disk");
        disk_model::untrack(&path);
    }

    /// A failed save whose bytes reached the disk before its rollback (the system's writeback)
    /// does not come back after a power loss: the rollback's zeros are flushed over it.
    #[test]
    fn test_power_loss_never_brings_back_a_rolled_back_save() {
        use crate::archive::data_file::disk_model;
        let mut rng = StdRng::seed_from_u64(15);
        let signers: Vec<TestSigner> = (0..4).map(|_| TestSigner::new(&mut rng)).collect();
        let pairs = make_chain(2, &signers);
        let dir = TempDir::with_prefix("epoch_rollback_flush").expect("temp dir");
        let path = dir.path().join(RECORDS_NAME);
        let mut inner = Inner::open_append(dir.path(), 0).expect("open_append");
        inner.save_record(pairs[0].0.clone()).expect("save");
        inner.persist().expect("persist");
        disk_model::track(&path);
        let start = inner.records.file_len();
        inner.records.append(&pairs[1].0).expect("append");
        let end = inner.records.file_len();
        inner.records.view().msync(start, end).expect("writeback before the rollback");
        super::rewind_after_failed_save(&mut inner.records, start);
        std::mem::forget(inner); // crash, before any writeback of the zeros
        disk_model::power_loss(&path);
        let mut tail = vec![0_u8; (end - start) as usize];
        std::fs::File::open(&path).expect("open").read_exact_at(&mut tail, start).expect("read");
        assert!(tail.iter().all(|&b| b == 0), "the rolled-back save stays gone");
        disk_model::untrack(&path);
    }

    /// The offset of every record in the log at `path` (tagged `uid_idx`), walked read-only.
    fn log_offsets<V>(path: &Path, uid_idx: u64) -> Vec<u64>
    where
        V: std::fmt::Debug + serde::Serialize + serde::de::DeserializeOwned,
    {
        let log = Pack::<V>::open(path, uid_idx, true, PackCompression::ZStd, EPOCH_PACK_VERSION)
            .expect("open the log read-only");
        let mut iter = log.raw_iter().expect("iterate");
        let mut offsets = Vec::new();
        loop {
            let pos = iter.logical_position();
            let Some(Ok(_)) = iter.next() else { break };
            offsets.push(pos);
        }
        offsets
    }

    /// Lose what attests a crashed log under `dir`: zero its tail commit marker (as a power loss
    /// can) and tear its digest index's header, so the rebuild's replay is the first walk of it.
    fn lose_attestation(dir: &Path, log: &str, index: &str) {
        let path = dir.join(log);
        let len = std::fs::metadata(&path).expect("log").len();
        let file = OpenOptions::new().write(true).open(&path).expect("open the log");
        file.write_all_at(&[0_u8; 16], len - 16).expect("zero the commit marker");
        OpenOptions::new()
            .write(true)
            .open(dir.join(index).join("index.hdx"))
            .expect("open the index")
            .set_len(16)
            .expect("tear the index header");
    }

    /// A read the disk fails while an unclean open walks a log is an error, never a torn tail:
    /// the open and the dry run fail with the read error and cut nothing, and once the disk reads
    /// again the next open keeps every acked entry. The acked-damage walk reads first while the
    /// commit marker attests the log; with the marker lost and the index torn, the rebuild's
    /// replay does, for either log.
    #[test]
    fn test_replay_read_error_fails_the_open() {
        use crate::archive::pack_iter::FAIL_READ_AT;
        for case in ["acked walk", "records replay", "certs replay"] {
            let (dir, at) = crashed_db_with_eight_records(if case == "acked walk" { 7 } else { 3 });
            let records = dir.path().join(RECORDS_NAME);
            let certs = dir.path().join(CERTS_NAME);
            let at = match case {
                "acked walk" => at,
                "records replay" => {
                    lose_attestation(dir.path(), RECORDS_NAME, Inner::RECORD_HASH_NAME);
                    lose_attestation(dir.path(), CERTS_NAME, Inner::CERT_HASH_NAME);
                    at
                }
                _ => {
                    lose_attestation(dir.path(), CERTS_NAME, Inner::CERT_HASH_NAME);
                    // A certificate offset no record starts at: the hook fires on whichever log
                    // reads that offset first, and the records log is walked first.
                    let taken = log_offsets::<EpochRecord>(&records, Inner::PACK_EPOCH);
                    log_offsets::<EpochCertificate>(&certs, Inner::CERT_PACK_EPOCH)
                        .into_iter()
                        .skip(1)
                        .find(|offset| !taken.contains(offset))
                        .expect("a certificate offset no record shares")
                }
            };
            let before =
                (std::fs::read(&records).expect("read"), std::fs::read(&certs).expect("read"));
            for what in ["open", "dry run"] {
                FAIL_READ_AT.with(|fail| fail.set(Some(at)));
                let failed = if what == "open" {
                    EpochRecordDb::open(dir.path()).err()
                } else {
                    EpochRecordDb::assess(dir.path()).err()
                };
                FAIL_READ_AT.with(|fail| fail.set(None));
                let err =
                    failed.unwrap_or_else(|| panic!("{case}: a read error must fail the {what}"));
                assert!(
                    matches!(err, EpochDbError::Unreadable { .. })
                        && err.to_string().contains("a read error, not a torn tail"),
                    "{case}: {what}: {err:?}"
                );
            }
            let after =
                (std::fs::read(&records).expect("read"), std::fs::read(&certs).expect("read"));
            // The records log is recovered before the certs log is replayed, so a read error in
            // the certs log comes after the records log's unacked tail (here its padding) was cut.
            let unchanged =
                if case == "certs replay" { after.1 == before.1 } else { after == before };
            assert!(unchanged, "{case}: the failed open cut the log it could not read");

            let mut inner = Inner::open_append(dir.path(), 0).expect("the disk reads again");
            assert_eq!(inner.epoch_idx.len(), 8, "{case}: every acked record is kept");
            assert!(inner.epoch_certified(7), "{case}: every acked certificate is kept");
        }
    }

    /// The position-index probe behind a damaged size prefix reads too: a read the disk fails
    /// there is an error, not "no record here", so the open reports the read error rather than
    /// judging the damage on what it could not read.
    #[test]
    fn test_read_error_behind_a_bad_size_prefix_fails_the_open() {
        use crate::archive::pack_iter::FAIL_READ_AT;
        let (dir, damaged_at) = crashed_db_with_eight_records(2);
        // Epoch 3's recorded offset, the first one past the damage.
        let probed_at = PositionIndex::<u64>::raw_entries(
            &dir.path().join(Inner::EPOCH_POS_NAME).join("index.pdx"),
            &DataHeader::new(Inner::PACK_EPOCH, PackCompression::ZStd, EPOCH_PACK_VERSION),
        )
        .expect("read the position index")[3];
        let path = dir.path().join(RECORDS_NAME);
        let mut bytes = std::fs::read(&path).expect("read records log");
        // Epoch 2's size prefix far past any valid size, so the walk stops dead; the commit
        // marker lost, so only the probe of the recorded offsets can see past it.
        bytes[damaged_at as usize..damaged_at as usize + 4].copy_from_slice(&[0xFF; 4]);
        let len = bytes.len();
        bytes[len - 16..].fill(0);
        std::fs::write(&path, &bytes).expect("write records log");

        FAIL_READ_AT.with(|fail| fail.set(Some(probed_at)));
        let failed = EpochRecordDb::open(dir.path()).err();
        FAIL_READ_AT.with(|fail| fail.set(None));
        let err = failed.expect("a read error must fail the open");
        assert!(matches!(err, EpochDbError::Unreadable { .. }), "{err:?}");
        assert_eq!(std::fs::read(&path).expect("read"), bytes, "the failed open cut nothing");
        let Err(err) = EpochRecordDb::open(dir.path()) else {
            panic!("the damage itself is refused");
        };
        assert!(matches!(err, EpochDbError::CorruptLog(_)), "{err:?}");
    }

    /// An index the disk fails to read attests something unknown, which is not "nothing
    /// attested": the open and the read-only assessment refuse with the read error before
    /// anything is cut, where reading the index as empty would let the rebuild drop the acked
    /// records past the damage. In each case the failed index is the one attestation that proves
    /// the damage acked (the commit marker is lost): the position index's recorded offsets behind
    /// a size prefix that stops the walk dead, and the digest index's acked end behind a record
    /// whose CRC fails. Once the disk reads again, the damage itself is refused.
    #[test]
    fn test_unreadable_attestation_refuses_the_cut() {
        use super::FAIL_NEXT_ATTESTED_END;
        use crate::archive::position_index::index::FAIL_NEXT_PDX_READ;
        use std::{cell::Cell, thread::LocalKey};
        for case in ["position index", "digest index"] {
            let (dir, damaged_at) = crashed_db_with_eight_records(2);
            let path = dir.path().join(RECORDS_NAME);
            let mut bytes = std::fs::read(&path).expect("read records log");
            let at = damaged_at as usize;
            if case == "position index" {
                bytes[at..at + 4].copy_from_slice(&[0xFF; 4]);
            } else {
                bytes[at + 8] ^= 0xFF;
            }
            let len = bytes.len();
            bytes[len - 16..].fill(0);
            std::fs::write(&path, &bytes).expect("write records log");
            let hook: &'static LocalKey<Cell<bool>> = if case == "position index" {
                &FAIL_NEXT_PDX_READ
            } else {
                &FAIL_NEXT_ATTESTED_END
            };

            for what in ["dry run", "open"] {
                hook.with(|fail| fail.set(true));
                let failed = if what == "open" {
                    EpochRecordDb::open(dir.path()).err()
                } else {
                    EpochRecordDb::assess(dir.path()).err()
                };
                assert!(!hook.with(|fail| fail.replace(false)), "{case}: {what}: the hook fired");
                let err = failed
                    .unwrap_or_else(|| panic!("{case}: an unreadable index must fail the {what}"));
                assert!(
                    matches!(err, EpochDbError::Unreadable { .. })
                        && err.to_string().contains("what it attests is unknown"),
                    "{case}: {what}: {err:?}"
                );
                assert_eq!(std::fs::read(&path).expect("read"), bytes, "{case}: {what}: cut");
            }
            let Err(err) = EpochRecordDb::open(dir.path()) else {
                panic!("{case}: the damage itself is refused");
            };
            assert!(matches!(err, EpochDbError::CorruptLog(_)), "{case}: {err:?}");
        }
    }
}
