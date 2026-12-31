//! Implement a Pack file to contain consensus chain data (Batches and ConsensusHeaders).
//! Stored per epoch.
//!
//! ## Where things are
//! - `Shared`: the locking model (reads under the read lock; a writer lock serializes saves,
//!   persists and the close; a save takes the write lock only to append and index).
//! - `impl ConsensusPack`: the public API: the open doors (`open_append*`, `open_static`,
//!   `stream_import`), `save_consensus_output`, the reads, `persist`, `close`, `seal_now` and
//!   `close_checked` (the seal that reports its outcome).
//! - `PreparedOutput` and `OutputEncoder`: a save's encoding, outside the write lock, its batches
//!   split across lanes.
//! - `impl Inner`, in order:
//!   - recovery (`files_consistent`, `recover_pack`, `replay_wal`);
//!   - legacy migration (`migrate_*`) and index (re)builds (`build_static_indexes`);
//!   - the opens (`open_indexes_*`, `open_append`, `open_append_exists`, `open_static`);
//!   - peer import (`stream_import`, `import_streamed_output`);
//!   - save (`check_save`, `append_prepared`, `rollback_output`);
//!   - the reads (`consensus_header_by_*`, `bytes_for_consensus`, `batch`).
//! - Output decode and verification: `bytes_to_verified_output`, `iter_to_output`.
//! - `PackError`, then `mod test` (helpers first), which is more than half the file.

use std::{
    cmp::max,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    error::Error,
    fmt::Display,
    hash::BuildHasherDefault,
    io::{self, Cursor},
    ops::Range,
    panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tn_types::{
    gas_accumulator::RewardsCounter, max_batch_size, AuthorityIdentifier, Batch, BlockHash,
    BlockNumHash, BlsPublicKey, CertifiedBatch, CommittedSubDag, Committee, ConsensusHeader,
    ConsensusHeaderDigest, ConsensusNumHash, ConsensusOutput, Epoch, EpochRecord, Round, B256,
    MAX_GC_DEPTH, MAX_HEADER_NUM_OF_BATCHES,
};
use tokio::{
    io::{AsyncRead, BufReader},
    sync::oneshot,
};
use tracing::{debug, error, info, warn};

use crate::{
    archive::{
        data_file::{create_dir_synced, fsync_directory, fsync_file},
        digest_index::HdxIndex,
        error::{
            commit::CommitError,
            fetch::FetchError,
            flush::FlushError,
            insert::AppendError,
            load_header::LoadHeaderError,
            open::OpenError::{self, DataFileOpen},
        },
        fxhasher::FxHasher,
        index::Index as _,
        pack::{DataHeader, Pack, PackCompression, RecordEncoder, DATA_HEADER_BYTES},
        pack_iter::AsyncPackIter,
        position_index::index::{PosIndexValue, PositionIndex},
    },
    pack_validate::{lost_pack_remedy, CorruptionKind},
};

/// Current version for new pack files.
///
/// v2 is byte-identical to v1 on disk (header-first record layout); the sole difference is that a
/// v2 file carries the 8-byte clean-close sentinel the data-file layer appends on a clean shutdown,
/// whereas v0 and v1 predate the sentinel and never have one. Writing new packs as v2 is what lets
/// a missing sentinel be read as a genuine "not cleanly closed" signal: a pre-sentinel pack (v0/v1)
/// is recognized by its version and trusted via the length / WAL cross-checks instead (see
/// `SENTINEL_MIN_VERSION` and `Inner::files_consistent`).
pub const PACK_VERSION: u16 = 2;

/// First pack version whose files carry the clean-close sentinel.
///
/// A file whose on-disk version is below this predates the sentinel (the buffered backend never
/// wrote one), so the *absence* of a sentinel is normal and must not be read as an unclean
/// shutdown; such packs are validated by the cross-file length checks and, on the writable door, by
/// WAL replay — exactly how pre-mmap `main` treated them. Kept distinct from [`PACK_VERSION`] so a
/// later version bump cannot silently drop the sentinel gate for v2.
pub const SENTINEL_MIN_VERSION: u16 = 2;

/// Metadata for an Epoch.  Should always be the first record in a consensus pack.
#[derive(PartialEq, Serialize, Deserialize, Clone, Debug, Default)]
pub struct EpochMeta {
    /// The epoch this record is for.
    pub epoch: Epoch,
    /// The active committee for this epoch.
    ///
    /// The full committee is stored, not just the BLS keys, so `ConsensusOutput` can be
    /// reconstructed from the pack. Only the BLS key set is authenticated (by `verify_epoch_meta`
    /// on import, and re-checked by `open_append` on reopen). In a pack imported from a peer every
    /// other field is the serving peer's copy, may differ from the local committee for the same
    /// epoch, and must not feed consensus-critical logic. An import bounds the size of its
    /// bootstrap servers (`check_imported_bootstrap_servers`); a reopen does not.
    pub committee: Committee,
    /// The first consensus block number of this epoch.
    pub start_consensus_number: u64,
    /// The block number and hash of the last execution state of the previous epoch.
    /// Basically the execution genesis for this epoch.
    pub genesis_exec_state: BlockNumHash,
    /// The hash of the last ['ConsensusHeader'] of the previous epoch.
    /// This is the "genesis" consensus ofder  this epoch.
    pub genesis_consensus: ConsensusNumHash,
}

impl EpochMeta {
    /// Compares `on_disk` with this chain-derived meta on exactly the fields
    /// [`verify_epoch_meta`] authenticates, and describes the first one that differs.
    ///
    /// The checks run in `verify_epoch_meta`'s order: the epoch, the on-disk committee's own epoch,
    /// the start consensus number, the genesis execution state, the genesis consensus header, and
    /// the committee's BLS key set. Nothing else in the committee is compared: a pack imported from
    /// a peer stores the serving peer's copy of the remaining fields, which import cannot
    /// authenticate, so comparing them would refuse a correctly imported epoch whose committee
    /// differs from the local one only where no syncing node can check it.
    ///
    /// Returns `None` when every authenticated field matches. Otherwise the message names the
    /// differing field and carries only that field's expected (chain-derived) and actual (on-disk)
    /// values; a key-set difference lists the keys missing from and added to the on-disk committee.
    pub(crate) fn authenticated_mismatch(&self, on_disk: &EpochMeta) -> Option<String> {
        if self.epoch != on_disk.epoch {
            return Some(format!("epoch: expected {}, got {}", self.epoch, on_disk.epoch));
        }
        if on_disk.committee.epoch() != on_disk.epoch {
            return Some(format!(
                "committee epoch: expected {}, got {}",
                on_disk.epoch,
                on_disk.committee.epoch()
            ));
        }
        if self.start_consensus_number != on_disk.start_consensus_number {
            return Some(format!(
                "start_consensus_number: expected {}, got {}",
                self.start_consensus_number, on_disk.start_consensus_number
            ));
        }
        if self.genesis_exec_state != on_disk.genesis_exec_state {
            return Some(format!(
                "genesis_exec_state: expected {:?}, got {:?}",
                self.genesis_exec_state, on_disk.genesis_exec_state
            ));
        }
        if self.genesis_consensus != on_disk.genesis_consensus {
            return Some(format!(
                "genesis_consensus: expected {:?}, got {:?}",
                self.genesis_consensus, on_disk.genesis_consensus
            ));
        }
        let expected_keys = self.committee.bls_keys();
        let on_disk_keys = on_disk.committee.bls_keys();
        if expected_keys != on_disk_keys {
            let missing: Vec<_> = expected_keys.difference(&on_disk_keys).collect();
            let added: Vec<_> = on_disk_keys.difference(&expected_keys).collect();
            return Some(format!("committee bls keys: missing {missing:?}, added {added:?}"));
        }
        None
    }
}

/// Descriminant type for records in a Consensus Pack file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PackRecord {
    /// The epoch metadata record; always the first record in a pack.
    EpochMeta(EpochMeta),
    /// A batch belonging to the most recently written consensus output.
    Batch(Batch),
    /// A consensus header, followed by the batch records its sub-dag owns.
    Consensus(Box<ConsensusHeader>),
}

impl PackRecord {
    fn into_consensus(self) -> Result<ConsensusHeader, PackError> {
        if let Self::Consensus(header) = self {
            Ok(*header)
        } else {
            Err(PackError::NotConsensus)
        }
    }
    fn into_batch(self) -> Result<Batch, PackError> {
        if let Self::Batch(batch) = self {
            Ok(batch)
        } else {
            Err(PackError::NotBatch)
        }
    }
    fn into_epoch(self) -> Result<EpochMeta, PackError> {
        if let Self::EpochMeta(epoch) = self {
            Ok(epoch)
        } else {
            Err(PackError::NotEpoch)
        }
    }
}

/// A pack's state, shared by every [`ConsensusPack`] handle.
///
/// Reads take the read lock, any number at once, and never wait for a save's encoding or a
/// persist's sync. A writer (a save, a persist, a flush, the close) takes the writer lock, so there
/// is one at a time. A save encodes and compresses its records under that lock alone, then takes
/// the write lock only to append them and index the output, so a reader sees an output whole or
/// not at all. Closing takes the state out under the write lock: no read touches a pack's mappings
/// while or after it is sealed, and a read after that finds no state and fails.
struct Shared {
    /// The pack's files and indexes; `None` once it is closed, or after a save panicked.
    inner: RwLock<Option<Inner>>,
    /// Serializes the writers, and holds what a save encodes its records with before it takes the
    /// write lock.
    writer: Mutex<OutputEncoder>,
    /// Test-only: how long each save's parts took, for the pack bench.
    #[cfg(test)]
    save_phases: Mutex<Vec<SavePhases>>,
    /// Test-only: the thread the last [`ConsensusPack::get_consensus_output`] decoded on.
    #[cfg(test)]
    decoded_on: Mutex<Option<std::thread::ThreadId>>,
    /// Test-only: where the next [`ConsensusPack::batches`] request pauses (see
    /// [`ConsensusPack::pause_batches_after`]).
    #[cfg(test)]
    batches_pause: Mutex<Option<BatchesPause>>,
    /// Test-only: how many batches every [`ConsensusPack::batches`] request so far has read.
    #[cfg(test)]
    batches_read: std::sync::atomic::AtomicUsize,
}

/// Test-only: after `reads` batch reads, a [`ConsensusPack::batches`] request signals `reached`,
/// then waits, holding no lock, until `resume` receives (or its sender is dropped).
#[cfg(test)]
struct BatchesPause {
    reads: usize,
    reached: oneshot::Sender<()>,
    resume: std::sync::mpsc::Receiver<()>,
}

#[cfg(test)]
impl Shared {
    /// Pause the request that has read `reads` batches here if a test asked for it.
    fn pause_batches(&self, reads: usize) {
        let pause = {
            let mut slot = self.batches_pause.lock();
            slot.as_ref().is_some_and(|pause| pause.reads == reads).then(|| slot.take()).flatten()
        };
        if let Some(pause) = pause {
            let _ = pause.reached.send(());
            let _ = pause.resume.recv();
        }
    }
}

/// Test-only: how long one save's parts took (see [`Shared::save`]).
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct SavePhases {
    /// Checking the output against the pack under the read lock (`Inner::check_save`, which
    /// gathers the output's batches by digest).
    pub(crate) check: std::time::Duration,
    /// Encoding and compressing its records (`PreparedOutput::encode`).
    pub(crate) encode: std::time::Duration,
    /// Appending and indexing them under the write lock (`Inner::append_prepared`), the wait for
    /// the lock (behind running reads) included.
    pub(crate) append: std::time::Duration,
}

impl std::fmt::Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shared").field("open", &self.inner.read().is_some()).finish_non_exhaustive()
    }
}

/// Whether a save must carry every batch its output's sub-dag declares.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeclaredBatches {
    /// Exactly the declared batches: replay expects their records after the header.
    Required,
    /// Test fixtures only: an output carrying no batches at all is saved without them (a fixture's
    /// committed sub-dag whose batches never existed). The pack can then not be replayed past it.
    #[cfg(any(test, feature = "test-utils"))]
    MayBeAbsent,
}

impl Shared {
    /// Save `consensus`: checked under the read lock ([`Inner::check_save`]), encoded under the
    /// writer lock alone, then appended and indexed under the write lock
    /// ([`Inner::append_prepared`]).
    fn save(
        &self,
        consensus: &ConsensusOutput,
        declared: DeclaredBatches,
    ) -> Result<u64, PackError> {
        let mut encoder = self.writer.lock();
        #[cfg(test)]
        let started = std::time::Instant::now();
        let check = {
            let guard = self.inner.read();
            let inner = guard.as_ref().ok_or(PackError::SendFailed)?;
            // Tests build genuine legacy (v0) packs to migrate, through the one-step save.
            #[cfg(test)]
            if inner.version() == 0 {
                drop(guard);
                return self.mutate(|inner| inner.save_consensus_output(consensus));
            }
            inner.check_save(consensus, declared)?
        };
        let (consensus_idx, batches) = match check {
            SaveCheck::Saved(bytes) => return Ok(bytes),
            SaveCheck::Next { consensus_idx, batches } => (consensus_idx, batches),
        };
        #[cfg(test)]
        let checked = std::time::Instant::now();
        let prepared = PreparedOutput::encode(consensus, consensus_idx, batches, &mut encoder);
        #[cfg(test)]
        let encoded = std::time::Instant::now();
        let saved =
            prepared.and_then(|prepared| self.mutate(|inner| inner.append_prepared(&prepared)));
        // Whether the encode, the append or neither failed.
        encoder.release();
        #[cfg(test)]
        if saved.is_ok() {
            self.save_phases.lock().push(SavePhases {
                check: checked - started,
                encode: encoded - checked,
                append: encoded.elapsed(),
            });
        }
        saved
    }

    /// Run `change` on the state under the write lock. A panic part way leaves the pack's state
    /// unknown: it is taken out and dropped while the panic unwinds (so it is not sealed as clean,
    /// and the next open recovers it from the data log), and every later use of the pack fails.
    fn mutate<R>(
        &self,
        change: impl FnOnce(&mut Inner) -> Result<R, PackError>,
    ) -> Result<R, PackError> {
        let mut guard = self.inner.write();
        let inner = guard.as_mut().ok_or(PackError::SendFailed)?;
        match catch_unwind(AssertUnwindSafe(|| change(inner))) {
            Ok(result) => result,
            Err(panic) => {
                let failed = guard.take();
                drop(guard);
                // Dropped by the unwind below, so its files skip the clean-close seal.
                let _failed = failed;
                resume_unwind(panic)
            }
        }
    }

    /// Make everything appended so far durable (see [`Inner::persist`]). The sync holds only the
    /// read lock, so reads carry on while it runs.
    ///
    /// Once a save on this pack was rolled back ([`Inner::rollback_output`]) the data is still
    /// made durable, but the persist fails: the digest indexes can't be trusted until a reopen
    /// rebuilds them, so the epoch must not end as if every save had landed. The node stops, and
    /// its restart reopens the pack.
    fn persist(&self) -> Result<(), PackError> {
        let _writer = self.writer.lock();
        let index_invalidated = {
            let guard = self.inner.read();
            let inner = guard.as_ref().ok_or(PackError::SendFailed)?;
            if inner.data.read_only() {
                return Ok(());
            }
            inner.data.commit().map_err(PackError::persist_failed)?;
            inner.index_invalidated
        };
        // The commit marker, stamped after the sync so it never points past durable data.
        self.mutate(|inner| {
            inner.data.stamp_commit_marker();
            Ok(())
        })?;
        if index_invalidated {
            return Err(PackError::PersistError(
                "a save on this pack was rolled back; its indexes are rebuilt only by a reopen"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Flush appended data to the page cache, without a sync (see [`Inner::flush_data`]).
    fn flush(&self) -> Result<(), PackError> {
        let _writer = self.writer.lock();
        self.mutate(|inner| inner.flush_data())
    }

    /// Seal the pack: take its state out, after any running writer, and drop it (dropping it
    /// commits the data, syncs the indexes and writes the clean-close sentinels). Idempotent.
    fn close(&self) {
        let _writer = self.writer.lock();
        let inner = self.inner.write().take();
        drop(inner);
    }

    /// [`Self::close`], reporting the seal's outcome ([`Inner::seal`]). A pack whose state is
    /// already gone has no seal to report and fails: it was closed before (a seal nobody
    /// checked), or a panicked save took it out of service unsealed.
    fn close_checked(&self) -> Result<(), PackError> {
        if self.close_checked_if_open()? {
            Ok(())
        } else {
            Err(PackError::PersistError(
                "the pack was already closed, or a failed save took it out of service: this \
                 close sealed nothing"
                    .to_string(),
            ))
        }
    }

    /// [`Self::close_checked`], but a pack whose state is already gone is `Ok(false)` (nothing
    /// sealed here) rather than an error, for a caller that then checks the files itself.
    fn close_checked_if_open(&self) -> Result<bool, PackError> {
        let _writer = self.writer.lock();
        let inner = self.inner.write().take();
        match inner {
            Some(inner) => inner.seal().map(|()| true),
            None => Ok(false),
        }
    }
}

impl Drop for Shared {
    /// The last handle to a pack that was never closed: seal it as dropping its state does, but
    /// never on a multi-threaded runtime's worker, which must not block on the clean-close syncs
    /// (about 60-75 ms): there the seal runs on the blocking pool. On a current-thread runtime (or
    /// none) it runs here, so a caller that drops a pack and reopens it finds it sealed.
    fn drop(&mut self) {
        let Some(inner) = self.inner.get_mut().take() else { return };
        match tokio::runtime::Handle::try_current() {
            Ok(rt) if rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                rt.spawn_blocking(move || drop(inner));
            }
            _ => drop(inner),
        }
    }
}

/// Manage a single pack file of consensus data (typically one epoch os the consensus chain).
///
/// A cheap `Clone` handle on the pack's shared state (see [`Shared`]); it runs no thread of its
/// own. Reads and writes run on tokio's blocking pool (a read may decompress and decode
/// megabytes, a save encodes and compresses an output, a persist syncs), except constant-time
/// lookups, which run on the caller.
#[derive(Debug, Clone)]
pub struct ConsensusPack {
    shared: Arc<Shared>,
    /// One strong count per handle (cloned with it): [`Self::is_sole_handle`] and [`Self::close`]
    /// count handles, not the blocking tasks that hold `shared` while they run (a read a cancelled
    /// request left running would otherwise keep the pack from sealing).
    handles: Arc<()>,
    epoch: Epoch,
    committee: Committee,
    compression: PackCompression,
    is_static: bool,
    version: u16, // Version of the underlying data pack file.
}

impl Drop for ConsensusPack {
    fn drop(&mut self) {
        // The last handle, with the pack still open: `close()` was not used. Dropping the shared
        // state seals it (see `Drop for Shared`); `close().await` is the intended path.
        if Arc::strong_count(&self.handles) == 1 && self.shared.inner.read().is_some() {
            warn!(target: "consensus_pack", epoch = self.epoch, "ConsensusPack dropped without calling close(); sealing as a fallback");
        }
    }
}

/// Outcome of [`ConsensusPack::repair_epoch`] for one epoch's consensus pack (data + indexes).
#[derive(Debug)]
pub enum EpochRepair {
    /// The epoch opened read-only cleanly; nothing was wrong and nothing was written.
    Healthy,
    /// The epoch was damaged in a repairable way and (with `apply`) was repaired and re-sealed.
    /// The string describes what was done.
    Repaired(String),
    /// The epoch is damaged in a repairable way but this was a dry run (`apply == false`); no
    /// write happened. The string describes what a repair would do.
    WouldRepair(String),
    /// The epoch is damaged in a way local repair cannot fix (a torn/corrupt epoch-meta, or
    /// mid-log data corruption): the data is lost, and only a backup or starting the node over
    /// brings it back ([`lost_pack_remedy`]). Nothing was written. The string is the
    /// operator-facing reason, with that recovery.
    Unrepairable(String),
}

impl EpochRepair {
    /// True when this outcome changed the on-disk pack (a real repair was applied).
    pub fn was_repaired(&self) -> bool {
        matches!(self, EpochRepair::Repaired(_))
    }
}

/// Outcome of [`ConsensusPack::migrate_epoch`] for one epoch's consensus pack: migrating a
/// pre-v2 (v0 batches-first / v1 header-first) pack up to the current v2 format.
#[derive(Debug)]
pub enum EpochMigrate {
    /// The pack is already v2 (or newer); nothing was done.
    AlreadyCurrent,
    /// The pack is a migratable legacy format but this was a dry run (`apply == false`); no write
    /// happened. The string describes what a migration would do.
    WouldMigrate(String),
    /// The pack was migrated to v2 (data log rewritten header-first, indexes rebuilt, re-sealed).
    /// The string describes what was done.
    Migrated(String),
    /// The legacy pack's data log is damaged and cannot be migrated without losing committed data;
    /// nothing was written. The string is the operator-facing reason, with the recovery
    /// ([`lost_pack_remedy`]).
    Corrupt(String),
}

/// A read-side heal of a sealed past epoch, built beside the live files and not yet visible. See
/// [`ConsensusPack::build_static_heal`] and [`ConsensusPack::install_static_heal`].
///
/// Owns its staging directory: a heal dropped without being installed (abandoned because the epoch
/// went live, or dropped on any other path) removes it, so a built copy is never left on disk.
#[derive(Debug)]
pub(crate) struct StaticHeal {
    /// `None` once [`ConsensusPack::install_static_heal`] has taken it.
    kind: Option<StaticHealKind>,
    /// Identity of the epoch's data log when the heal was built, so an install can tell the epoch
    /// was replaced (or appended to and re-sealed) in the meantime.
    data_identity: FileIdentity,
}

impl Drop for StaticHeal {
    fn drop(&mut self) {
        if let Some(StaticHealKind::Indexes(dir) | StaticHealKind::Migration(dir)) =
            self.kind.take()
        {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

#[derive(Debug)]
enum StaticHealKind {
    /// Derived indexes rebuilt from a cleanly sealed v2 data log, staged in this directory inside
    /// the epoch dir.
    Indexes(PathBuf),
    /// A v2 copy of a legacy (pre-v2) pack, staged in this `epoch-N.heal.migrating` directory.
    Migration(PathBuf),
}

/// A stable identity for a data log at one moment: (device, inode, length), so a replaced
/// file (a new inode renamed into place) and a file appended to and re-sealed since (same inode,
/// new length) are both told apart from the one a heal was built from.
type FileIdentity = (u64, u64, u64);

/// The [`FileIdentity`] of the file at `path`.
fn file_identity(path: &Path) -> Result<FileIdentity, PackError> {
    use std::os::unix::fs::MetadataExt as _;
    let meta = std::fs::metadata(path)?;
    Ok((meta.dev(), meta.ino(), meta.len()))
}

/// Internal outcome of a migration copy/build step: either the source pack is damaged (reported to
/// the operator, nothing changed) or an I/O/build error occurred (propagated).
enum MigrateAbort {
    /// The source pack is damaged; nothing on disk was changed.
    Corrupt(String),
    /// An I/O or build error unrelated to the source's integrity.
    Fatal(PackError),
}

impl MigrateAbort {
    /// Collapse into a [`PackError`]: a damaged source is `CorruptPack` carrying the reason.
    fn into_pack_error(self) -> PackError {
        match self {
            Self::Corrupt(why) => PackError::CorruptPack(why),
            Self::Fatal(e) => e,
        }
    }
}

impl ConsensusPack {
    /// Opens a new epoch pack for append.  Will create a new set of epoch static
    /// files to write consensus output into if they do not exist.
    pub fn open_append<P: Into<PathBuf>>(
        path: P,
        previous_epoch: EpochRecord,
        committee: Committee,
    ) -> Result<ConsensusPack, PackError> {
        Self::open_append_inner(path, previous_epoch, committee, PACK_VERSION)
    }

    /// Test-only: open an append pack forcing a specific on-disk data version so tests can
    /// construct genuine v0 (legacy, batches-first) pack files.
    #[cfg(test)]
    pub(crate) fn open_append_version<P: Into<PathBuf>>(
        path: P,
        previous_epoch: EpochRecord,
        committee: Committee,
        version: u16,
    ) -> Result<ConsensusPack, PackError> {
        Self::open_append_inner(path, previous_epoch, committee, version)
    }

    /// Shared body for [`Self::open_append`] stamping the given on-disk data `version`.
    fn open_append_inner<P: Into<PathBuf>>(
        path: P,
        previous_epoch: EpochRecord,
        committee: Committee,
        version: u16,
    ) -> Result<ConsensusPack, PackError> {
        let path: PathBuf = path.into();
        let epoch = committee.epoch();
        let inner = Inner::open_append(path.clone(), &previous_epoch, committee.clone(), version)?;
        Ok(Self::from_inner(inner, epoch, committee, false))
    }

    /// A handle on `inner`, the pack of `epoch` opened for `committee` (`is_static`: complete and
    /// read only).
    fn from_inner(inner: Inner, epoch: Epoch, committee: Committee, is_static: bool) -> Self {
        let version = inner.version();
        let compression = inner.data.header().compression();
        let encoder = OutputEncoder::new(compression, inner.data.max_record());
        let shared = Arc::new(Shared {
            inner: RwLock::new(Some(inner)),
            writer: Mutex::new(encoder),
            #[cfg(test)]
            save_phases: Mutex::default(),
            #[cfg(test)]
            decoded_on: Mutex::default(),
            #[cfg(test)]
            batches_pause: Mutex::default(),
            #[cfg(test)]
            batches_read: Default::default(),
        });
        Self { shared, handles: Arc::new(()), epoch, committee, compression, is_static, version }
    }

    /// Open up the files for previous epoch in append mode.  Will fail if files do not exist.
    ///
    /// The pack carries the committee from the on-disk meta, so after a mid-epoch restart of an
    /// imported epoch its fields outside the BLS key set are the serving peer's copy, even if an
    /// earlier [`Self::open_append`] ran with the chain-derived committee. Today they reach only
    /// telemetry; `verify_epoch_meta` is where any field becomes authenticated.
    pub fn open_append_exists<P: Into<PathBuf>>(path: P, epoch: Epoch) -> Result<Self, PackError> {
        let path: PathBuf = path.into();
        let inner = Inner::open_append_exists(path.clone(), epoch)?;
        let committee = inner.epoch_meta.committee.clone();
        Ok(Self::from_inner(inner, epoch, committee, false))
    }

    /// Open up the static files for previous epoch.  These will be read only.
    pub fn open_static<P: Into<PathBuf>>(path: P, epoch: Epoch) -> Result<Self, PackError> {
        let path: PathBuf = path.into();
        let inner = Inner::open_static(path.clone(), epoch)?;
        let committee = inner.epoch_meta.committee.clone();
        Ok(Self::from_inner(inner, epoch, committee, true))
    }

    /// Build, off to the side and without touching anything live, the read-side heal a sealed past
    /// epoch needs before [`Self::open_static`] can serve it, or `None` if it opens fine as is.
    ///
    /// - A pre-v2 (legacy) pack was indexed under the old digest-key placement, so its by-digest
    ///   lookups would silently miss present records: it is migrated to v2 in
    ///   `epoch-N.heal-{n}.migrating` (a staging dir of its own, so a writable open migrating the
    ///   same epoch in `epoch-N.migrating` never clobbers it). Migration copies the committed
    ///   outputs and refuses a log damaged below the acked frontier; it never truncates committed
    ///   data.
    /// - A cleanly sealed v2 pack whose derived index will not open, or disagrees with the log,
    ///   gets fresh indexes rebuilt from its WAL into a side directory inside the epoch dir. The
    ///   data log is only ever opened read-only: a crash mid-rebuild cannot leave it unsealed.
    /// - Anything else (no data log, or a torn/unclean v2 log) is refused with the terminal corrupt
    ///   error: a damaged past-epoch data log needs `db repair`, never a read-side heal
    ///   (INV1/INV4).
    /// - A data-log open the environment failed (descriptor or memory exhaustion, permissions) is
    ///   [`PackError::IO`], and one the disk failed a [`PackError::ReadError`]: neither is a
    ///   verdict on the pack ([`PackError::is_environmental`] tells the caller's back-off which
    ///   clears on its own).
    ///
    /// Blocking and potentially long (a full WAL replay or copy): run it on a blocking thread. It
    /// only writes to its private side directory, so it needs no lock beyond keeping two builds of
    /// the same epoch apart; [`Self::install_static_heal`] makes the result visible.
    pub(crate) fn build_static_heal(
        path: &Path,
        epoch: Epoch,
    ) -> Result<Option<StaticHeal>, PackError> {
        let base_dir = path.join(format!("epoch-{epoch}"));
        let data_file = base_dir.join(Inner::DATA_NAME);
        let data_identity = file_identity(&data_file)?;
        let sealed_version = match open_data_read_only(&data_file, epoch) {
            Ok(data) => Some((data.version(), data.opened_unclean())),
            // An environmental failure to open the data log (descriptor or memory exhaustion,
            // permissions) says nothing about the pack: surface it as I/O, which the heal
            // back-off does not remember, instead of an at-rest-corruption verdict replayed to
            // every reader.
            Err(DataFileOpen(LoadHeaderError::IO(e))) if io_error_is_environmental(&e) => {
                return Err(PackError::IO(Arc::new(e)));
            }
            // A read the disk failed is no verdict on the pack either (only a short header is
            // its contents): a read error, which the back-off remembers, so a failing disk is
            // not read again by every reader, nor reported corrupt. `UnexpectedEof` is also what
            // `MmapDataFile::open_with` returns for a file that shrank under a read-only open,
            // which is a writer still sealing it; the arm below reads that kind as an unsealed
            // log only because this runs after `get_static`'s locked retry, when the handoff's
            // seal is complete. A caller that opened unlocked would have to tell the two apart.
            Err(DataFileOpen(LoadHeaderError::IO(e)))
                if e.kind() != io::ErrorKind::UnexpectedEof =>
            {
                return Err(Inner::data_open_failed(&base_dir, &e));
            }
            Err(_) => None,
        };
        let kind = match sealed_version {
            Some((version, _)) if version < SENTINEL_MIN_VERSION => {
                warn!(
                    target: "consensus::pack",
                    epoch,
                    dir = %base_dir.display(),
                    "pre-v2 (legacy) epoch pack; migrating it to v2, which rebuilds its indexes"
                );
                let staging =
                    Inner::heal_staging_name(&format!("epoch-{epoch}.heal"), ".migrating");
                // Only a sealed past epoch is healed read-side, and a past epoch is complete:
                // nothing of it may be dropped as an unacked tail.
                let (migrate_dir, _) = Inner::build_migration(path, epoch, &staging, true)
                    .map_err(MigrateAbort::into_pack_error)?;
                StaticHealKind::Migration(migrate_dir)
            }
            Some((_, false)) => {
                match Inner::open_static(path, epoch) {
                    Ok(_) => return Ok(None),
                    // Descriptor or memory exhaustion says nothing about the indexes: rebuilding
                    // them cannot help.
                    Err(e) if e.is_environmental() => return Err(e),
                    Err(_) => {}
                }
                warn!(
                    target: "consensus::pack",
                    epoch,
                    dir = %base_dir.display(),
                    "sealed epoch has a clean data log but an unreadable or inconsistent index; \
                     rebuilding its indexes from the WAL"
                );
                StaticHealKind::Indexes(Inner::build_static_indexes(&base_dir, &data_file, epoch)?)
            }
            _ => return Err(Inner::corrupt_pack(&base_dir)),
        };
        Ok(Some(StaticHeal { kind: Some(kind), data_identity }))
    }

    /// Make a built [`StaticHeal`] visible: a few renames plus a directory fsync. The caller must
    /// hold `ConsensusChain::pack_install` and must not be installing over the live epoch.
    ///
    /// If the epoch's data log was replaced after the heal was built (an import or migration
    /// installed a new `epoch-N`), the build describes files that are gone: it is discarded (its
    /// staging removed as it drops) and nothing changes. The caller's next open sees whatever is
    /// there now.
    pub(crate) fn install_static_heal(
        path: &Path,
        epoch: Epoch,
        mut heal: StaticHeal,
    ) -> Result<(), PackError> {
        let base_dir = path.join(format!("epoch-{epoch}"));
        if file_identity(&base_dir.join(Inner::DATA_NAME)).ok() != Some(heal.data_identity) {
            return Ok(());
        }
        // Taken, so the install owns the staging from here (its own failure handling applies).
        match heal.kind.take() {
            Some(StaticHealKind::Indexes(side)) => Inner::install_static_indexes(&base_dir, &side),
            Some(StaticHealKind::Migration(migrate_dir)) => {
                Inner::install_migrated_dir(path, epoch, &migrate_dir)
            }
            None => Ok(()),
        }
    }

    /// Remove any read-side heal staging left inside `epoch_dir` by a crash mid-rebuild or
    /// mid-install. Only derived index copies live there: the data log is never staged.
    pub(crate) fn remove_stale_heal_dirs(epoch_dir: &Path) {
        let Ok(entries) = std::fs::read_dir(epoch_dir) else { return };
        for entry in entries.flatten() {
            if entry.file_name().to_str().is_some_and(|name| name.starts_with(Inner::REINDEX_DIR)) {
                let _ = std::fs::remove_dir_all(entry.path());
            }
        }
    }

    /// Read-only check: does epoch `epoch`'s on-disk consensus pack predate the v2 (sentinel-era)
    /// format (see [`Self::is_legacy`])? `false` if the pack is missing/unopenable.
    #[cfg(test)]
    pub(crate) fn epoch_is_legacy<P: AsRef<Path>>(path: P, epoch: Epoch) -> bool {
        let data_file = path.as_ref().join(format!("epoch-{epoch}")).join(Inner::DATA_NAME);
        matches!(pack_unsealed_version(&data_file, epoch), Some((v, _)) if v < SENTINEL_MIN_VERSION)
    }

    /// Enumerate the epoch numbers that have an `epoch-{N}` directory under `epochs_dir`, sorted
    /// ascending. The highest is the current/live epoch (the one a running node holds open for
    /// append).
    pub fn epoch_dirs(epochs_dir: &Path) -> io::Result<Vec<Epoch>> {
        let mut epochs = Vec::new();
        for entry in std::fs::read_dir(epochs_dir)? {
            let entry = entry?;
            // `path().is_dir()` follows symlinks, so a symlinked `epoch-N/` is enumerated (the node
            // opens epochs by path and follows them); the destructive prune paths deliberately keep
            // the non-following `file_type()` check instead.
            if !entry.path().is_dir() {
                continue;
            }
            if let Some(n) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.strip_prefix("epoch-"))
                .and_then(|num| num.parse::<Epoch>().ok())
            {
                epochs.push(n);
            }
        }
        epochs.sort_unstable();
        Ok(epochs)
    }

    /// Assess (and, when `apply`, repair) one epoch's consensus pack **at rest**.
    ///
    /// MUST run with the node stopped: with `apply` it opens the pack for append and rewrites it,
    /// which would corrupt a live node's mapping. A pack is healthy (and left untouched — a
    /// read-only open never writes) only when [`Self::open_static`] opens it cleanly AND full
    /// [`validate_pack_file`](crate::pack_validate::validate_pack_file) passes: `open_static` alone
    /// only checks the seal, cross-file lengths, the final position entry, and the FIRST
    /// digest-index bucket's CRC, so full validation (which walks the whole data stream and
    /// every bucket) is also required to catch a corrupt non-first bucket. A pack `open_static`
    /// rejects — or that validation flags — is damaged; the data file is classified with
    /// [`classify_physical_corruption`](crate::pack_validate::classify_physical_corruption) to
    /// decide whether a truncate-and-rebuild can recover it — a torn trailing record, or a
    /// physically-sound log whose sidecar indexes are missing/corrupt — or whether the damage
    /// is a lost epoch-meta / mid-log corruption no local repair can fix ([`lost_pack_remedy`]).
    ///
    /// When repairable and `apply`, [`Self::open_append_exists`] truncates any torn tail and
    /// rebuilds every index from the data log, and the clean-close drop re-seals the pack; the
    /// result is then re-checked with `open_static` to confirm the pack is consistent.
    pub async fn repair_epoch(
        epochs_dir: &Path,
        epoch: Epoch,
        apply: bool,
    ) -> Result<EpochRepair, PackError> {
        let epoch_dir = epochs_dir.join(format!("epoch-{epoch}"));
        let data_file = epoch_dir.join(Inner::DATA_NAME);
        // A pre-v2 (v0/v1) pack predates the clean-close sentinel, so the seal-based classifier
        // below would mis-read a damaged legacy tail as a truncatable torn tail and drop
        // committed data. Never truncate a legacy pack: migrate it up to v2 (which rebuilds
        // indexes and re-seals from the data log) or, if its log is genuinely damaged below
        // the acked frontier, report it unrepairable. Peek the version read-only; a
        // header/open failure falls through to the normal classifier path (a corrupt
        // 28-byte header is handled there).
        let legacy = matches!(
            Pack::<PackRecord>::open(&data_file, epoch as u64, true, PackCompression::ZStd, PACK_VERSION),
            Ok(p) if p.version() < SENTINEL_MIN_VERSION
        );
        if legacy {
            let expect_complete = has_later_epoch(epochs_dir, epoch)?;
            match Inner::migrate_pack(epochs_dir, epoch, apply, expect_complete)? {
                EpochMigrate::AlreadyCurrent => return Ok(EpochRepair::Healthy),
                EpochMigrate::WouldMigrate(what) => return Ok(EpochRepair::WouldRepair(what)),
                EpochMigrate::Corrupt(why) => return Ok(EpochRepair::Unrepairable(why)),
                EpochMigrate::Migrated(what) => {
                    // Confirm the migrated pack now opens read-only cleanly AND fully validates.
                    Self::open_static(epochs_dir, epoch)?.close().await;
                    let report = crate::pack_validate::validate_pack_file(&data_file, epoch, None)?;
                    if report.verdict != crate::pack_validate::Verdict::Valid {
                        return Ok(EpochRepair::Unrepairable(format!(
                            "epoch {epoch}: migrated to v2 but validation still reports damage; the \
                             data itself is likely corrupt. {}\n{report}",
                            lost_pack_remedy(format!("epoch-{epoch}"))
                        )));
                    }
                    return Ok(EpochRepair::Repaired(what));
                }
            }
        }
        // Healthy requires BOTH a clean read-only open AND full validation. `open_static` proves
        // the seal, cross-file lengths, final position entry, and the FIRST digest-index
        // bucket's CRC — but it does NOT scan the other buckets or the data stream, so on
        // its own it would call a corrupt non-first index bucket "healthy".
        // `validate_pack_file` (the `db validate` engine) walks the whole data stream and
        // every bucket CRC; requiring both closes that gap.
        let opens_clean = match Self::open_static(epochs_dir, epoch) {
            Ok(pack) => {
                pack.close().await;
                true
            }
            // An all-zero `data` file (a first write that sized the file but crashed before the
            // header was durable) is unwritten, not repairable: there is nothing to rebuild.
            // Report it with an actionable message rather than letting the classifier surface a
            // bare open error. A past epoch held outputs, now lost. The newest epoch's is
            // re-initialized by the writable open that creates the epoch (`Pack::init_header`),
            // but the epoch the node resumes is opened by `open_append_exists`, which needs its
            // meta, so the start refuses it there.
            Err(e) if e.is_unwritten_data_file() => {
                return Ok(EpochRepair::Unrepairable(if has_later_epoch(epochs_dir, epoch)? {
                    format!(
                        "epoch {epoch}: the data file is all zeros, and a later epoch exists, so \
                         this past epoch's outputs are lost. {}",
                        lost_pack_remedy(format!("epoch-{epoch}"))
                    )
                } else if crate::consensus::ConsensusChain::start_resumes(epochs_dir, epoch) {
                    format!(
                        "epoch {epoch}: the data file is all zeros, and this is the epoch the node \
                         resumes from: its start opens the epoch to resume it and refuses a pack \
                         with no epoch meta, and with `epoch-{epoch}/` removed it finds no pack \
                         to resume, so do not remove it. The outputs it had saved in this epoch \
                         are lost on this node. With the node stopped, restore a whole restore \
                         point or start the node over as a new one; a validator restored or \
                         started over either way stays stopped until the network has closed the \
                         last epoch it took part in."
                    )
                } else {
                    format!(
                        "epoch {epoch}: the data file is all zeros (an interrupted first write \
                         when the node created this epoch); it holds no output. It is the newest \
                         epoch, which the node has not resumed: leave it, the node re-initializes \
                         the file in place when it enters the epoch."
                    )
                }));
            }
            // A failure the environment caused (descriptor or memory exhaustion) is no verdict:
            // it must not turn a healthy pack into a repair plan.
            Err(e) if e.is_environmental() => return Err(e),
            Err(_) => false,
        };
        // A read the disk failed, an OS failure, or a failure the environment caused is no
        // verdict either (the same test as the recoverability check and the apply below). Any
        // other validation failure is judged by the classifier below.
        let validation = match crate::pack_validate::validate_pack_file(&data_file, epoch, None) {
            Ok(report) => Some(report),
            Err(e)
                if matches!(e, PackError::ReadError(_) | PackError::IO(_))
                    || e.is_environmental() =>
            {
                return Err(e)
            }
            Err(_) => None,
        };
        let validates_clean = matches!(
            &validation,
            Some(report) if report.verdict == crate::pack_validate::Verdict::Valid
        );
        if opens_clean && validates_clean {
            return Ok(EpochRepair::Healthy);
        }
        let corruption = crate::pack_validate::classify_physical_corruption(&data_file, epoch)?;
        let plan = match &corruption {
            // The data log is physically sound; open_static failed on the indexes / seal / a length
            // disagreement — all of which recover_pack + the index rebuild fix.
            None => {
                // ...UNLESS validation flagged a defect in the data log itself (chain break, bad
                // number, missing/extra/unsorted batches, empty sub-dag, epoch-meta mismatch): a
                // rebuild-from-log cannot fix that, so report it Unrepairable up front -- on BOTH
                // the dry run and the apply -- rather than letting the dry run say
                // WouldRepair and the apply wipe+rebuild the indexes only to end
                // Unrepairable (dry run must predict apply).
                if validation.as_ref().is_some_and(|r| r.has_data_logical_issue()) {
                    // ...except an unclean pack whose only "defect" is an incomplete trailing
                    // output ending on a record boundary: the unacked in-flight write recovery
                    // truncates (INV1), not corruption.
                    match crate::pack_validate::incomplete_trailing_output(&data_file, epoch)? {
                        Some(end) => format!(
                            "truncate the incomplete trailing output past offset {end} and rebuild \
                             indexes"
                        ),
                        None => {
                            return Ok(EpochRepair::Unrepairable(format!(
                                "epoch {epoch}: the data log has a logical defect a rebuild cannot \
                                 fix (a chain break, non-sequential number, missing/extra/unsorted \
                                 batches, an empty sub-dag, or an epoch-meta mismatch); the indexes \
                                 are not the problem. {}\n{}",
                                lost_pack_remedy(format!("epoch-{epoch}")),
                                validation.as_ref().map(ToString::to_string).unwrap_or_default()
                            )));
                        }
                    }
                } else {
                    "rebuild indexes and re-seal".to_string()
                }
            }
            Some(c) => match &c.kind {
                CorruptionKind::TornTrailingTail => {
                    "truncate the torn trailing record and rebuild indexes".to_string()
                }
                CorruptionKind::TornMetaEmpty => {
                    return Ok(EpochRepair::Unrepairable(if has_later_epoch(epochs_dir, epoch)? {
                        format!(
                            "epoch {epoch}: the epoch-meta record is torn with nothing behind it, \
                             and a later epoch exists, so this past epoch's outputs are lost. {}",
                            lost_pack_remedy(format!("epoch-{epoch}"))
                        )
                    } else {
                        format!(
                            "epoch {epoch}: the epoch-meta record is torn with no outputs behind \
                             it; the committee cannot be reconstructed locally. It is the newest \
                             epoch and holds no output: with the node stopped, remove \
                             `epoch-{epoch}/`, and the node creates it again when it enters the \
                             epoch."
                        )
                    }));
                }
                CorruptionKind::CorruptMetaWithData => {
                    return Ok(EpochRepair::Unrepairable(format!(
                        "epoch {epoch}: the epoch-meta is unreadable but complete outputs sit behind \
                         it (offset {}); those outputs are unreachable and truncation would lose \
                         them. {}",
                        c.offset,
                        lost_pack_remedy(format!("epoch-{epoch}"))
                    )));
                }
                CorruptionKind::MidLogCorruption => {
                    return Ok(EpochRepair::Unrepairable(format!(
                        "epoch {epoch}: mid-log corruption at offset {} with valid records past it. \
                         If this data was durably committed it cannot be recovered by truncation. \
                         (Classification is conservative: for the current/most-recent epoch an \
                         unacked partial write can look the same, and a normal node restart runs \
                         full recovery, which may heal it.) {}",
                        c.offset,
                        lost_pack_remedy(format!("epoch-{epoch}"))
                    )));
                }
                CorruptionKind::CorruptSealedRecord => {
                    return Ok(EpochRepair::Unrepairable(format!(
                        "epoch {epoch}: a committed record failed its CRC in a cleanly-sealed pack \
                         at offset {}; the clean-close sentinel proves the log was complete, so this \
                         is at-rest corruption (bit rot), not a truncatable tail. {}",
                        c.offset,
                        lost_pack_remedy(format!("epoch-{epoch}"))
                    )));
                }
            },
        };

        // Prove the repair can succeed BEFORE changing anything, with the same read-only checks the
        // apply's `recover_pack` makes in its pass 1 (the WAL replays, and no acked output lies
        // past where it stops: the tail commit marker and the position-index-attested
        // outputs). Two reasons. When `open_static` opened clean, `recover_pack` would
        // early-return on `files_consistent` and skip its own validation, so the index wipe
        // below must be proven here. And for every plan, the dry run must report the
        // verdict the apply would reach, not `WouldRepair` for a pack whose recovery then
        // refuses. A structurally unrebuildable log (a v0 batches-first pack, or a v1/v2
        // malformation the physical classifier misses) is reported `Unrepairable` with
        // nothing changed. Everything here reads only the data log and (read-only) the
        // position index, never the possibly-corrupt digest indexes.
        match Inner::check_recoverable(&epoch_dir, &data_file, epoch) {
            Ok(()) => {}
            // A read the disk failed, an OS failure ([`PackError::IO`], whatever its kind), or a
            // failure the environment caused (descriptor or memory exhaustion, a permission
            // problem) is no verdict on the pack: report it as an error to retry, not as data
            // loss.
            Err(e)
                if matches!(e, PackError::ReadError(_) | PackError::IO(_))
                    || e.is_environmental() =>
            {
                return Err(e)
            }
            Err(e) => {
                return Ok(EpochRepair::Unrepairable(format!(
                    "epoch {epoch}: the data log cannot be recovered without losing committed \
                     data ({e}); nothing was changed. {}",
                    lost_pack_remedy(format!("epoch-{epoch}"))
                )));
            }
        }

        if !apply {
            return Ok(EpochRepair::WouldRepair(plan));
        }

        // Force a rebuild when `open_static` opened clean: a length-consistent corrupt digest
        // bucket passes `files_consistent`, so the append open's `recover_pack` would
        // early-return and leave it untouched. Remove the derived digest indexes so the open must
        // rebuild them from the data-log WAL (`recover_pack` then replaces every index with one
        // rebuilt from it anyway). The WAL was proven replayable above, so this wipe is always
        // followed by a successful rebuild. After the `!apply` return above, so a dry run
        // writes nothing. Every other repairable case has `open_static` already failing, so
        // `recover_pack` runs on its own and the indexes are left in place.
        if opens_clean {
            for name in [Inner::CONSENSUS_HASH_NAME, Inner::BATCH_HASH_NAME] {
                match std::fs::remove_dir_all(epoch_dir.join(name)) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }

        // Apply: the writable open runs recover_pack (truncate torn tail) + open_indexes_for_append
        // (rebuild indexes); persist + drop re-seals. If recover_pack finds mid-log corruption the
        // best-effort classifier missed, this surfaces as an error -> Unrepairable. A read error,
        // an environmental failure (descriptor or memory exhaustion, a full disk while rebuilding)
        // or a staged rebuild or migration that did not sync or seal (`recover_pack` seals the
        // indexes it rebuilt before it cuts the log) comes back as the error it is: recovery cut
        // nothing, and only derived indexes may be gone, so a rerun once the cause is fixed
        // completes the repair.
        match Self::open_append_exists(epochs_dir, epoch) {
            Ok(pack) => {
                // Async-close (sole handle) so the seal does not block a worker on either the
                // success or the persist-error path (never `?`-drop the sole handle).
                if let Err(e) = pack.persist().await {
                    pack.close().await;
                    return Err(e);
                }
                pack.close().await;
            }
            // No verdict on the pack (recovery cut nothing), see above. A `PersistError` from
            // this open is a staged index or migration that did not sync or seal, before
            // anything was cut.
            Err(e)
                if matches!(
                    e,
                    PackError::ReadError(_) | PackError::IO(_) | PackError::PersistError(_)
                ) || e.is_environmental() =>
            {
                return Err(e)
            }
            Err(e) => {
                return Ok(EpochRepair::Unrepairable(format!(
                    "epoch {epoch}: repair aborted, the data is damaged beyond truncation ({e}). \
                     {}",
                    lost_pack_remedy(format!("epoch-{epoch}"))
                )));
            }
        }
        // Confirm the repaired pack now opens read-only cleanly AND fully validates (`open_static`
        // alone would repeat the first-bucket blind spot). Async-close the sole handle so the
        // seal does not block a worker (matching the healthy check above).
        Self::open_static(epochs_dir, epoch)?.close().await;
        let report = crate::pack_validate::validate_pack_file(&data_file, epoch, None)?;
        if report.verdict != crate::pack_validate::Verdict::Valid {
            return Ok(EpochRepair::Unrepairable(format!(
                "epoch {epoch}: rebuilt the indexes but validation still reports damage; the data \
                 itself is likely corrupt. {}\n{report}",
                lost_pack_remedy(format!("epoch-{epoch}"))
            )));
        }
        Ok(EpochRepair::Repaired(plan))
    }

    /// Migrate one epoch's pack from a pre-v2 (v0 batches-first / v1 header-first) format up to the
    /// current v2 format so it becomes a first-class, writable, sentinel-sealed pack.
    ///
    /// v2 is the only writable format: it carries the clean-close sentinel that lets recovery tell
    /// a truncatable unacked tail from at-rest corruption of committed data. A pre-v2 pack
    /// never carried a sentinel, so leaving it in place forces every recovery path to guess at
    /// "sealed" and risks truncating committed data. Migration rewrites the data log into a
    /// fresh v2 log (reordering a v0 batches-first log into the v1/v2 header-first layout),
    /// rebuilds the indexes from that log, and installs it atomically (rename-aside), so the
    /// original is untouched until the replacement is durably in place.
    ///
    /// The source is validated as it is read: any record that fails to decode, a size-prefix that
    /// desyncs the walk past a committed output, or a v0 output whose batch count disagrees with
    /// its header, yields [`EpochMigrate::Corrupt`] with nothing changed on disk (the recovery is
    /// [`lost_pack_remedy`]'s). An unacked crash tail of the newest epoch's header-first log is
    /// dropped, exactly as normal recovery would; a past epoch (a later `epoch-{M}` directory
    /// exists) was complete, so any tail its replay cannot reach is refused as damage.
    ///
    /// Runs on the blocking pool: it is synchronous file work with no live actor, and can rewrite a
    /// large log, so it must not stall an async worker.
    pub async fn migrate_epoch(
        epochs_dir: &Path,
        epoch: Epoch,
        apply: bool,
    ) -> Result<EpochMigrate, PackError> {
        let epochs_dir = epochs_dir.to_path_buf();
        tokio::task::spawn_blocking(move || {
            let expect_complete = has_later_epoch(&epochs_dir, epoch)?;
            Inner::migrate_pack(&epochs_dir, epoch, apply, expect_complete)
        })
        .await
        .map_err(|e| PackError::PersistError(format!("migrate task join error: {e}")))?
    }

    /// Create a new set of epoch static files to write consensus output into, from a peer's
    /// `stream` that must end with the certified `final_consensus`, leaving at least
    /// [`IMPORT_MIN_FREE_BYTES`] free on the filesystem.
    pub async fn stream_import<P: Into<PathBuf>, R: AsyncRead + Unpin>(
        path: P,
        stream: R,
        epoch: Epoch,
        previous_epoch: &EpochRecord,
        final_consensus: ConsensusNumHash,
        timeout: Duration,
    ) -> Result<ConsensusPack, PackError> {
        Self::stream_import_with_floor(
            path,
            stream,
            epoch,
            previous_epoch,
            final_consensus,
            timeout,
            IMPORT_MIN_FREE_BYTES,
        )
        .await
    }

    /// [`Self::stream_import`] with an explicit free-space floor: the import stops before the
    /// filesystem's free space drops below `min_free`. A restore from a local bundle the operator
    /// chose (`db load-state`) passes `0`, so a real shortage surfaces as the write error rather
    /// than a margin meant for peer-supplied bytes.
    pub async fn stream_import_with_floor<P: Into<PathBuf>, R: AsyncRead + Unpin>(
        path: P,
        stream: R,
        epoch: Epoch,
        previous_epoch: &EpochRecord,
        final_consensus: ConsensusNumHash,
        timeout: Duration,
        min_free: u64,
    ) -> Result<ConsensusPack, PackError> {
        let (pack, ()) = Self::stream_import_leased(
            path,
            stream,
            epoch,
            previous_epoch,
            final_consensus,
            timeout,
            None,
            min_free,
            (),
        )
        .await?;
        Ok(pack)
    }

    /// [`Self::stream_import_with_floor`] that holds `lease` for as long as the import's files are
    /// open: it comes back with the pack, and a failed or abandoned import drops it only after
    /// its files are discarded. `ConsensusChain::stream_import` passes its import directory's
    /// guard, so the directory is never removed (and an import of the same epoch never started in
    /// it) while this one still writes there.
    ///
    /// A `deadline` bounds the whole transfer: once that long has passed since it started, the
    /// import stops as [`PackError::ImportDeadline`], however well the stream keeps its rates. It
    /// is checked on the import's clock ([`ImportClock`]), which only a floored import has, so it
    /// needs a `min_free` above `0`, as every peer import has.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stream_import_leased<
        P: Into<PathBuf>,
        R: AsyncRead + Unpin,
        L: Send + 'static,
    >(
        path: P,
        stream: R,
        epoch: Epoch,
        previous_epoch: &EpochRecord,
        final_consensus: ConsensusNumHash,
        timeout: Duration,
        deadline: Option<Duration>,
        min_free: u64,
        lease: L,
    ) -> Result<(ConsensusPack, L), PackError> {
        debug_assert!(
            deadline.is_none() || min_free != 0,
            "a deadline is checked on a floored import's clock"
        );
        let (inner, lease) = Inner::stream_import(
            path.into(),
            stream,
            epoch,
            previous_epoch,
            final_consensus,
            timeout,
            deadline,
            min_free,
            &IMPORTS_IN_FLIGHT,
            lease,
        )
        .await?;
        let committee = inner.epoch_meta.committee.clone();
        Ok((Self::from_inner(inner, epoch, committee, true), lease))
    }

    /// Is this packfile static- i.e. complete and read only.
    pub fn is_static(&self) -> bool {
        self.is_static
    }

    /// Does this pack predate the v2 (sentinel-era) format? A legacy pack is migrated to v2 before
    /// anything reads it: its digest indexes were written under the old key-placement scheme (so
    /// by-digest lookups would silently miss present records), and a v0 pack's batches-first
    /// outputs are not decoded at all outside the migration.
    pub fn is_legacy(&self) -> bool {
        self.version < SENTINEL_MIN_VERSION
    }

    /// Return the epoch for this pack file.
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// True while the pack is open. A `false` means it was sealed, or a save panicked part way and
    /// took it out of service, after which every lookup wrapper collapses to `false`/`None`; the
    /// static-pack cache uses this to evict a dead handle so the next access re-opens the epoch
    /// fresh.
    pub fn is_alive(&self) -> bool {
        self.read_now(|_| ()).is_ok()
    }

    /// Run `read` on the pack's state on the blocking pool (a read may decompress and decode
    /// megabytes), holding the read lock: alongside any number of other reads, and never behind a
    /// save's encoding or a persist's sync. Fails once the pack is closed.
    async fn read<R: Send + 'static>(
        &self,
        read: impl FnOnce(&Inner) -> R + Send + 'static,
    ) -> Result<R, PackError> {
        let shared = Arc::clone(&self.shared);
        tokio::task::spawn_blocking(move || {
            shared.inner.read().as_ref().map(read).ok_or(PackError::SendFailed)
        })
        .await
        .map_err(|_| PackError::ReceiveFailed)?
    }

    /// [`Self::read`] for a constant-time lookup, run here.
    fn read_now<R>(&self, read: impl FnOnce(&Inner) -> R) -> Result<R, PackError> {
        self.shared.inner.read().as_ref().map(read).ok_or(PackError::SendFailed)
    }

    /// Run `write` on the blocking pool (see [`Shared`]).
    async fn write<R: Send + 'static>(
        &self,
        write: impl FnOnce(&Shared) -> Result<R, PackError> + Send + 'static,
    ) -> Result<R, PackError> {
        let shared = Arc::clone(&self.shared);
        tokio::task::spawn_blocking(move || write(&shared))
            .await
            .map_err(|_| PackError::ReceiveFailed)?
    }

    /// Test-only: the next save fails once its records are appended and indexed (see
    /// `Inner::fail_save_after_append`).
    #[cfg(test)]
    pub(crate) fn fail_next_save(&self) {
        if let Some(inner) = self.shared.inner.write().as_mut() {
            inner.fail_save_after_append = true;
        }
    }

    /// Test-only: the data log's next seal reports its final fsync as failed after it ran, so the
    /// file reads back sealed (see `MmapDataFile::fail_next_seal_sync_for_test`).
    #[cfg(test)]
    pub(crate) fn fail_next_seal_sync_for_test(&self) {
        if let Some(inner) = self.shared.inner.write().as_mut() {
            inner.data.fail_next_seal_sync_for_test();
        }
    }

    /// Test-only: poison the data log, as a failed sync does (`MmapDataFile::poison`): every later
    /// write and persist fails, and its seal is skipped (it is left unsealed). Reads still work.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn poison_data_for_test(&self) {
        if let Some(inner) = self.shared.inner.read().as_ref() {
            inner.data.poison();
        }
    }

    /// Test-only: split each save's batches across up to `max_lanes` lanes, one for each
    /// `lane_bytes` of them (see [`OutputEncoder`]).
    #[cfg(test)]
    fn set_encode_lanes(&self, max_lanes: usize, lane_bytes: usize) {
        let mut encoder = self.shared.writer.lock();
        *encoder =
            OutputEncoder::with_lanes(encoder.compression, encoder.max, max_lanes, lane_bytes);
    }

    /// Test-only: the parts of each save since the last call (see [`SavePhases`]).
    #[cfg(test)]
    pub(crate) fn take_save_phases(&self) -> Vec<SavePhases> {
        std::mem::take(&mut *self.shared.save_phases.lock())
    }

    /// Test-only: the next [`Self::batches`] request pauses once it has read `reads` batches,
    /// outside every lock. The returned receiver hears when it got there; a send on the returned
    /// sender (or dropping it) lets it go on.
    #[cfg(test)]
    fn pause_batches_after(
        &self,
        reads: usize,
    ) -> (oneshot::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (reached, reached_rx) = oneshot::channel();
        let (resume_tx, resume) = std::sync::mpsc::channel();
        *self.shared.batches_pause.lock() = Some(BatchesPause { reads, reached, resume });
        (reached_rx, resume_tx)
    }

    /// Test-only: every batch read first sleeps `delay` (a large batch's decode, made slow).
    #[cfg(test)]
    fn slow_batch_reads(&self, delay: std::time::Duration) {
        if let Some(inner) = self.shared.inner.write().as_mut() {
            inner.batch_read_delay = Some(delay);
        }
    }

    /// Test-only: the next save panics once its records are appended and indexed.
    #[cfg(test)]
    pub(crate) fn panic_next_save(&self) {
        if let Some(inner) = self.shared.inner.write().as_mut() {
            inner.panic_save_after_append = true;
        }
    }

    /// Return the epoch-START committee this epoch's consensus output is decoded and verified
    /// against.
    ///
    /// Which copy depends on the door that opened the pack. After [`Self::open_append`] it is the
    /// chain-derived committee the caller passed, whether written as the new meta or matched
    /// against the on-disk one on the authenticated fields only. After
    /// [`Self::open_append_exists`], [`Self::open_static`] or an import it is the committee in
    /// the on-disk [`EpochMeta`].
    ///
    /// For a pack imported from a peer only the committee's BLS key set is authenticated (see
    /// [`verify_epoch_meta`]); its other fields (execution addresses, network keys, hosts, stake)
    /// are as the peer sent them, so nothing consensus-critical may rely on them.
    pub(crate) fn committee(&self) -> &Committee {
        &self.committee
    }

    /// Save all the batches and consensus header from the ConsensusOutput the pack file.
    /// Returns when save is complete and provides how many bytes the output took in the pack file.
    pub async fn save_consensus_output(
        &self,
        consensus: ConsensusOutput,
    ) -> Result<u64, PackError> {
        self.write(move |shared| shared.save(&consensus, DeclaredBatches::Required)).await
    }

    /// Test fixtures only: [`Self::save_consensus_output`] for an output that carries none of the
    /// batches its sub-dag declares (see [`DeclaredBatches::MayBeAbsent`]).
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) async fn save_consensus_output_without_its_batches(
        &self,
        consensus: ConsensusOutput,
    ) -> Result<u64, PackError> {
        self.write(move |shared| shared.save(&consensus, DeclaredBatches::MayBeAbsent)).await
    }

    /// Load and return the consensus output form this epoch.
    ///
    /// Read and decoded on the blocking pool: the decode decompresses, decodes and hashes each
    /// batch, milliseconds for a large output. The read lock is held only to copy the bytes.
    pub async fn get_consensus_output(&self, number: u64) -> Result<ConsensusOutput, PackError> {
        let shared = Arc::clone(&self.shared);
        let (version, compression) = (self.version, self.compression);
        let committee = self.committee.clone();
        tokio::task::spawn_blocking(move || {
            let bytes = shared
                .inner
                .read()
                .as_ref()
                .map(|inner| inner.bytes_for_consensus(number))
                .ok_or(PackError::SendFailed)??;
            #[cfg(test)]
            shared.decoded_on.lock().replace(std::thread::current().id());
            // The bytes are in memory: the decode never waits on its reader.
            tokio::runtime::Handle::current().block_on(decode_output_bytes(
                bytes,
                version,
                compression,
                &committee,
            ))
        })
        .await
        .map_err(|_| PackError::ReceiveFailed)?
    }

    /// Test-only (`test_golden_legacy_pack_stream_imports`): decode pack-file `bytes` (as produced
    /// by [`Self::get_consensus_output_bytes`]) into a [`ConsensusOutput`] using this pack's
    /// committee and compression. The committee resolves each certificate author to an execution
    /// address, so the pack must be for the same epoch as the bytes. It checks the header against
    /// nothing, so bytes from a peer go through [`Self::output_stream_decoder`] instead, which
    /// verifies the header's digest first.
    #[cfg(all(test, feature = "adiri"))]
    pub(crate) async fn decode_output(&self, bytes: Vec<u8>) -> Result<ConsensusOutput, PackError> {
        let cursor = Cursor::new(bytes);
        let reader = BufReader::new(cursor);
        bytes_to_output(reader, self.compression, Duration::from_secs(5), &self.committee).await
    }

    /// A decoder of output streams for this pack's epoch (its committee and compression), holding
    /// no handle on the pack: a decode waits on a peer's stream, and a handle held meanwhile would
    /// keep the epoch's handoff from sealing the pack (see [`OutputStreamDecoder`]).
    pub fn output_stream_decoder(&self) -> OutputStreamDecoder {
        OutputStreamDecoder { committee: self.committee.clone(), compression: self.compression }
    }

    /// Load and return the pack file bytes for consensus output form this epoch.
    pub async fn get_consensus_output_bytes(&self, number: u64) -> Result<Vec<u8>, PackError> {
        let bytes = self.read(move |inner| inner.bytes_for_consensus(number)).await??;
        serve_output_bytes(bytes, self.version)
    }

    /// Return the byte offset in the data file just past the end of the consensus output for
    /// `number`. Streaming `[0, output_end)` of the data file yields a verifiable prefix of the
    /// pack containing every output up to and including `number` (plus the data header). Errors
    /// if `number` is outside the range this pack contains.
    pub async fn consensus_output_end(&self, number: u64) -> Result<u64, PackError> {
        self.read_now(|inner| inner.output_end_for_consensus(number))?
    }

    /// True if consensus header by digest is found by digest.
    pub async fn contains_consensus_header_number(&self, number: u64) -> Result<bool, PackError> {
        self.read_now(|inner| inner.contains_consensus_header_number(number))
    }

    /// True if consensus header by digest is found by digest.
    pub async fn contains_consensus_header(&self, digest: ConsensusHeaderDigest) -> bool {
        if let Ok(found) = self.read(move |inner| inner.contains_consensus_header(digest)).await {
            return found;
        }
        // A closed pack is not a real miss — surface it instead of a silent `false`.
        error!(target: "consensus_pack", epoch = self.epoch(), "contains_consensus_header: pack closed; reporting not-found");
        false
    }

    /// Retrieve a consensus header by digest.
    pub async fn consensus_header_by_digest(
        &self,
        digest: ConsensusHeaderDigest,
    ) -> Option<ConsensusHeader> {
        if let Ok(header) = self.read(move |inner| inner.consensus_header_by_digest(digest)).await {
            return header;
        }
        // A closed pack is not a real miss — surface it instead of a silent `None`.
        error!(target: "consensus_pack", epoch = self.epoch(), "consensus_header_by_digest: pack closed; reporting not-found");
        None
    }

    /// Retrieve a consensus header by number.
    pub async fn consensus_header_by_number(
        &self,
        number: u64,
    ) -> Result<ConsensusHeader, PackError> {
        self.read(move |inner| inner.consensus_header_by_number(number)).await?
    }

    /// Durably commit the data file written since the last persist (an msync; size extensions are
    /// fsynced as they grow). Indexes are not synced: recovery rebuilds them from the data log.
    pub async fn persist(&self) -> Result<(), PackError> {
        self.write(|shared| shared.persist()).await
    }

    /// Flush buffered data to the page cache (visible to readers) without the fsync durability
    /// barrier that [`Self::persist`] provides.
    pub async fn flush_data(&self) -> Result<(), PackError> {
        self.write(|shared| shared.flush()).await
    }

    /// The logical data length (`end`) of the pack: the number of real record bytes, excluding the
    /// mmap capacity padding. A raw byte copy of the `data` file should bound its read to this so
    /// it captures exactly `[0, end)` (the immutable, append-only records) and never the
    /// trailing padding — regardless of the physical file size or any concurrent append.
    pub async fn data_file_len(&self) -> Result<u64, PackError> {
        self.read_now(|inner| inner.data.file_len())
    }

    /// The (device, inode) of the data log this handle reads: a reader that opens
    /// `epoch-{N}/data` by path compares it to know the file is this handle's, not a copy an
    /// install has since put in its place.
    pub(crate) async fn data_file_id(&self) -> Result<(u64, u64), PackError> {
        use std::os::unix::fs::MetadataExt as _;
        self.read_now(|inner| {
            let meta = inner.data.dup_file()?.metadata()?;
            Ok((meta.dev(), meta.ino()))
        })?
    }

    /// Read the last committed rounds for authorities from the epoch.
    pub async fn read_last_committed(
        &self,
    ) -> Result<HashMap<AuthorityIdentifier, Round>, PackError> {
        self.read(|inner| inner.read_last_committed()).await?
    }

    /// Reads from storage the latest commit sub dag from the epoch where its
    /// ReputationScores are marked as "final". If none exists then this
    /// method returns `None`.
    pub async fn read_latest_commit_with_final_reputation_scores(
        &self,
    ) -> Result<Option<CommittedSubDag>, PackError> {
        self.read(|inner| inner.read_latest_commit_with_final_reputation_scores()).await?
    }

    /// Return the latest consensus header by reading directly from the pack index.
    /// Unlike consensus_header_latest on ConsensusChain, this does not rely on the
    /// slot files (LatestConsensus) and is always consistent with read_last_committed.
    ///
    /// Fails closed: a read or channel failure is returned, never reported as "no header". See the
    /// note on the inner reader.
    pub async fn latest_consensus_header(&self) -> Result<Option<ConsensusHeader>, PackError> {
        self.read(|inner| inner.latest_consensus_header()).await?
    }

    /// The latest stored consensus number, defined for ANY pack with a valid meta: `start + N - 1`
    /// for N outputs, or `start - 1` (the previous epoch's final consensus number) for a meta-only
    /// pack. Used at startup to clamp a `LatestConsensus` hint a power loss left ahead of the
    /// recovered pack (a meta-only pack is the deterministic epoch-boundary case, where
    /// [`Self::latest_consensus_header`] returns `None`).
    pub async fn latest_consensus_number(&self) -> Result<u64, PackError> {
        self.read_now(|inner| inner.latest_consensus_number())
    }

    /// True if the pack contains the batch for digest.
    pub async fn contains_batch(&self, digest: BlockHash) -> bool {
        if let Ok(found) = self.read(move |inner| inner.contains_batch(digest)).await {
            return found;
        }
        // A closed pack is not a real miss — surface it instead of a silent `false`.
        error!(target: "consensus_pack", epoch = self.epoch(), "contains_batch: pack closed; reporting not-found");
        false
    }

    /// Return the Batch for digest if found.
    pub async fn batch(&self, digest: BlockHash) -> Option<Batch> {
        if let Ok(batch) = self.read(move |inner| inner.batch(digest)).await {
            return batch;
        }
        // A closed pack is not a real miss — surface it instead of a silent `None`.
        error!(target: "consensus_pack", epoch = self.epoch(), "batch: pack closed; reporting not-found");
        None
    }

    /// The batch stored under `digest`, read here on the caller's thread under the read lock, as
    /// [`Self::batches`] reads each of its batches: `Ok(None)` only when the pack does not hold
    /// the digest (see [`BatchReadError`] for the rest; a legacy pack is
    /// [`BatchReadError::Legacy`], since its by-digest lookups miss). The record is re-hashed, so
    /// a batch is returned only under its own digest.
    ///
    /// A read decompresses, decodes and re-hashes up to a megabyte: call it from a blocking
    /// thread, never a tokio worker.
    pub fn batch_now(&self, digest: BlockHash) -> Result<Option<Batch>, BatchReadError> {
        if self.is_legacy() {
            return Err(BatchReadError::Legacy);
        }
        self.read_now(|inner| inner.batch_checked(digest)).map_err(|_| BatchReadError::Closed)?
    }

    /// [`Self::batch`] for each of `digests`, in order, in one blocking task. The read lock is
    /// taken once per digest, not for the whole request: a batch read decompresses, decodes and
    /// re-hashes up to a megabyte, and a peer may ask for hundreds, so one lock across them all
    /// would hold a save's append (and, while it waits, every new reader) behind the request.
    ///
    /// A request whose caller is gone (cancelled) stops at the read under way: the rest would be
    /// decoded for no one. A request the pack is sealed under (an epoch handoff seals it after a
    /// short grace) keeps the batches it read; the rest are `None`.
    pub async fn batches(&self, digests: Vec<BlockHash>) -> Vec<Option<Batch>> {
        let count = digests.len();
        let shared = Arc::clone(&self.shared);
        let (tx, rx) = oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let mut batches = Vec::with_capacity(digests.len());
            for digest in digests {
                if tx.is_closed() {
                    return;
                }
                // A closed pack ends the request with what it read.
                let Some(batch) = shared.inner.read().as_ref().map(|inner| inner.batch(digest))
                else {
                    break;
                };
                batches.push(batch);
                #[cfg(test)]
                {
                    shared.batches_read.fetch_add(1, Ordering::Relaxed);
                    shared.pause_batches(batches.len());
                }
            }
            let _ = tx.send(batches);
        });
        match rx.await {
            Ok(mut batches) => {
                if batches.len() < count {
                    // Routine at an epoch handoff, and the caller asks elsewhere for what it
                    // misses here.
                    debug!(target: "consensus_pack", epoch = self.epoch(), read = batches.len(), count, "batches: pack closed during the request; reporting the rest not-found");
                    batches.resize(count, None);
                }
                batches
            }
            Err(_) => {
                // The read task ended without an answer — surface it instead of a silent `None`.
                error!(target: "consensus_pack", epoch = self.epoch(), "batches: the read task ended without a result; reporting not-found");
                vec![None; count]
            }
        }
    }

    /// Count leaders in this pack (in rewards_counter) lower than last_executed_round.
    pub async fn count_leaders(
        &self,
        last_executed_round: Round,
        rewards_counter: RewardsCounter,
    ) -> Result<(), PackError> {
        self.read(move |inner| inner.count_leaders(last_executed_round, &rewards_counter)).await?
    }

    /// True when this is the only live handle to the pack, so [`Self::close`] will actually seal it
    /// (rather than no-op because another clone may still use it and defers the seal to a later
    /// `Drop`). A read or write still running on the blocking pool for a handle already dropped
    /// (its caller cancelled) is not a handle: the seal waits for it. Best-effort/racy — for an
    /// epoch handoff's wait, not a synchronization point.
    pub fn is_sole_handle(&self) -> bool {
        Arc::strong_count(&self.handles) == 1
    }

    /// Take ownership and close async so we Drop does not get a chance to block any threads.
    /// Note, will only close if this is the last handle to this pack (see
    /// [`Self::is_sole_handle`]). Essentially this an async drop.
    pub async fn close(self) {
        if self.is_sole_handle() {
            self.seal_now().await;
        }
    }

    /// Seal the pack now (clean-close: msync + truncate + sentinel), REGARDLESS of how many clones
    /// remain. Idempotent and drop-safe: the state is taken out under the write lock, so only the
    /// first caller actually seals and a later call — or a surviving clone's `Drop` — finds it gone
    /// and no-ops (no double-seal, no panic).
    ///
    /// Used at every epoch handoff (`ConsensusChain::new_epoch` seals the previous pack once its
    /// running requests have had a short grace to finish) and at shutdown, where a clone (e.g. a
    /// winding-down RPC connection) can outlive the sole-owner drain: sealing under that clone is
    /// strictly better than leaving the pack unsealed and forcing a WAL recovery on the next
    /// start. The sole-owner path is [`Self::close`]; a writer that must know the seal's outcome
    /// uses [`Self::close_checked`].
    ///
    /// ## Why this is memory-safe under a live clone
    /// The seal truncates the `data` file (dropping the mmap capacity padding) and unmaps it, but a
    /// surviving clone cannot dangle on the freed mapping. Every read holds the pack's read lock
    /// while it touches mapped memory, and copies or decodes what it returns before it lets go;
    /// the seal takes the state out under the write lock, so it waits for running reads and runs
    /// alone. A read after it finds no state and fails cleanly (`None`/`Err`, logged).
    /// `MmapDataFile::drop` also unmaps BEFORE it truncates, and only the read-write current pack
    /// truncates (read-only static/staging packs early-return) — and only the padding past `end`,
    /// which no valid read touches. External byte-stream readers (`get_epoch_stream`, state
    /// export) use a cloned fd + `pread` bounded to `end`, never the shared mmap.
    ///
    /// **Invariant this relies on:** never hand out a reference into a pack's mappings that
    /// outlives the read lock — copy or decode under it — or this guarantee breaks.
    pub(crate) async fn seal_now(&self) {
        let shared = Arc::clone(&self.shared);
        let _ = tokio::task::spawn_blocking(move || shared.close()).await;
    }

    /// The checked twin of [`Self::close`]: seal the pack now and return the seal's outcome
    /// ([`Inner::seal`]: the msync, truncate, sentinel write and fsync of the data log and of each
    /// index), for a writer that then installs, trusts or deletes something on the strength of
    /// that seal. Like [`Self::seal_now`] it seals whatever other handles remain, and it runs on
    /// the blocking pool. `Err` when any step failed or was refused (a poisoned log, a pack a
    /// failed write took out of service), when the pack was already closed (that seal was never
    /// checked), or when the seal did not finish ([`PackError::ReceiveFailed`]).
    pub(crate) async fn close_checked(self) -> Result<(), PackError> {
        let shared = Arc::clone(&self.shared);
        tokio::task::spawn_blocking(move || shared.close_checked())
            .await
            .map_err(|_| PackError::ReceiveFailed)?
    }

    /// [`Self::close_checked`] for a caller that reads the files back afterwards: a pack already
    /// closed (by another handle's [`Self::seal_now`], or a failed save) is `Ok(false)`, nothing
    /// sealed here, so the caller's read-back decides whether that earlier close sealed it.
    /// `Ok(true)` when this call sealed it; `Err` as for [`Self::close_checked`] otherwise.
    pub(crate) async fn close_checked_if_open(self) -> Result<bool, PackError> {
        let shared = Arc::clone(&self.shared);
        tokio::task::spawn_blocking(move || shared.close_checked_if_open())
            .await
            .map_err(|_| PackError::ReceiveFailed)?
    }
}

/// A read-only handle on one sealed past epoch's pack, for a reader that keeps its own handles
/// instead of sharing `ConsensusChain`'s static-pack cache (the live epoch is read through
/// [`crate::consensus::ConsensusChain::live_batch`]).
///
/// - It writes nothing: the files are opened read-only, and dropping it closes them.
/// - Packs take no file locks, so it can sit beside the node's own handles on the same epoch.
/// - An install of a fuller copy of the epoch (`ConsensusChain::stream_import`) renames new files
///   over the ones it holds. It keeps reading the copy it opened, which may lack batches the new
///   one holds. `ConsensusChain::install_generation` moves at every install: a reader holding
///   handles reopens them when it does.
/// - Each open copies the two digest indexes' blooms into memory (about 4 MiB) and holds six
///   descriptors.
#[derive(Debug)]
pub struct PackReader {
    pack: ConsensusPack,
}

impl PackReader {
    /// Open `epoch`'s pack under `epochs_dir` (the directory holding the `epoch-{N}` directories).
    ///
    /// - A pack that is not sealed is [`BatchReadError::Unsealed`]: the live epoch, or the epoch a
    ///   handoff is sealing (retry shortly).
    /// - A legacy (pre-v2) pack is [`BatchReadError::Legacy`].
    /// - Any other failure is [`BatchReadError::Open`]: an epoch with no pack on disk fails with
    ///   [`PackError::is_missing_static_files`], damage as `CorruptPack`.
    ///
    /// Blocking (it maps six files and reads the blooms): call it from a blocking thread.
    pub fn open(epochs_dir: &Path, epoch: Epoch) -> Result<Self, BatchReadError> {
        let pack = match ConsensusPack::open_static(epochs_dir, epoch) {
            Ok(pack) => pack,
            Err(e) if e.is_missing_static_files() || e.is_environmental() => {
                return Err(BatchReadError::Open(e));
            }
            Err(e) => {
                // The read-only open refuses an unsealed data log as `CorruptPack`, as it does a
                // damaged one; the log's seal tells them apart (a pre-v2 log never carries one, so
                // a refused legacy pack is damage). A log that reads back sealed now may have been
                // sealed after the open read it (a handoff in progress): open once more.
                let data = epochs_dir.join(format!("epoch-{epoch}")).join(DATA_NAME);
                match open_data_for_check(&data, epoch) {
                    Ok(log) if log.version() >= SENTINEL_MIN_VERSION && log.opened_unclean() => {
                        return Err(BatchReadError::Unsealed);
                    }
                    Ok(log) if log.version() >= SENTINEL_MIN_VERSION => {
                        drop(log);
                        ConsensusPack::open_static(epochs_dir, epoch)
                            .map_err(BatchReadError::Open)?
                    }
                    Ok(_) | Err(_) => return Err(BatchReadError::Open(e)),
                }
            }
        };
        let reader = Self { pack };
        if reader.pack.is_legacy() {
            return Err(BatchReadError::Legacy);
        }
        Ok(reader)
    }

    /// The epoch this reader serves.
    pub fn epoch(&self) -> Epoch {
        self.pack.epoch()
    }

    /// The batch stored under `digest` ([`ConsensusPack::batch_now`]): `Ok(None)` only when the
    /// pack does not hold it. Call it from a blocking thread.
    pub fn batch(&self, digest: BlockHash) -> Result<Option<Batch>, BatchReadError> {
        self.pack.batch_now(digest)
    }
}

impl Drop for PackReader {
    /// Close the read-only files here (unmap and close, nothing written), so the pack's last
    /// handle finds nothing to seal.
    fn drop(&mut self) {
        self.pack.shared.close();
    }
}

/// File name of a pack's data log (the append-only WAL) within its `epoch-{N}` directory.
pub const DATA_NAME: &str = Inner::DATA_NAME;
/// Sidecar directory name of the consensus-header digest index (the `hash` hdx/odx).
pub const CONSENSUS_DIGEST_NAME: &str = Inner::CONSENSUS_HASH_NAME;
/// Sidecar directory name of the batch digest index (the `bhash` hdx/odx).
pub const BATCH_DIGEST_NAME: &str = Inner::BATCH_HASH_NAME;
/// Sidecar directory name of the position index (the `idx` pdx).
pub const POSITION_INDEX_NAME: &str = Inner::CONSENSUS_POS_NAME;

/// Whether any position-index-attested output starts after byte offset `from` and still decodes
/// from its recorded boundary.
///
/// The data-log walk in [`crate::pack_validate`] (and recovery's [`Inner::output_after_tear`])
/// advances by each record's claimed 4-byte size prefix, so a corrupted size prefix desyncs it and
/// it can miss a later intact output. The position index recorded that output's exact start, so
/// `fetch` frames it from a known-good offset a corrupted prefix cannot desync (the damaged
/// record's own `fetch` simply fails, so it is never miscounted as a survivor). A missing
/// position index returns `Ok(false)`, leaving the caller's walk-based probe as the fallback. An
/// index the disk fails to read, or a data log that will not open, is an `Err`
/// ([`PackError::ReadError`] for the index): what could not be read attests nothing either way,
/// so it must not pass for "no attested output". Read-only; opens its own handles.
pub(crate) fn attested_output_survives_past(
    data_path: &Path,
    epoch: Epoch,
    from: u64,
) -> Result<bool, PackError> {
    let mut data = Pack::<PackRecord>::open(
        data_path,
        epoch as u64,
        true,
        PackCompression::ZStd,
        PACK_VERSION,
    )?;
    let Some(epoch_dir) = data_path.parent() else {
        return Ok(false);
    };
    let offsets = attested_header_offsets(epoch_dir, data.header())?;
    Ok(Inner::attested_record_survives(&mut data, &offsets, from))
}

/// The output-header offsets the position index of the pack in `epoch_dir` records, read straight
/// from the index file (see [`PositionIndex::raw_entries`]) so the read-only checks attest what
/// [`Inner::recover_pack`] attests from its writable open. A read-only index open would refuse an
/// index a crash left unsealed (still capacity-padded, so not a whole number of entries), and the
/// checks would then attest nothing where recovery refuses. Empty when there is no index, or none
/// for this data file. A read of the index the disk fails is a [`PackError::ReadError`], never an
/// empty attestation: an unreadable index may attest the very output a cut would drop.
fn attested_header_offsets(
    epoch_dir: &Path,
    data_header: &DataHeader,
) -> Result<Vec<u64>, PackError> {
    let path = epoch_dir.join(Inner::CONSENSUS_POS_NAME).join(Inner::CONSENSUS_POS_FILE);
    let entries = PositionIndex::<IndexPositions>::raw_entries(&path, data_header)
        .map_err(|e| Inner::index_read_failed(epoch_dir, &path, &e))?;
    Ok(entries.into_iter().map(|position| position.consensus_header).collect())
}

/// The offsets one position-index entry records for an output: `(consensus_header, output_start,
/// output_end)`.
pub(crate) type PositionEntry = (u64, u64, u64);

/// Read-only: decode every entry of the position index (`idx/index_pos.pdx`) beside `data_path`, in
/// order. An entry that fails its CRC/length check is an `Err` in place (the rest still decode).
/// `Ok(None)` when the pack has no position-index directory (a bare data file); `Err` when one
/// exists but will not open. Used by the offline validator to cross-check the index against the
/// data log, since opening a pack only checks the index's LAST entry.
pub(crate) fn read_position_entries(
    data_path: &Path,
    data_header: &DataHeader,
) -> Result<Option<Vec<Result<PositionEntry, FetchError>>>, PackError> {
    let Some(epoch_dir) = data_path.parent() else { return Ok(None) };
    if !epoch_dir.join(Inner::CONSENSUS_POS_NAME).is_dir() {
        return Ok(None);
    }
    let mut idx = Inner::open_pdx_file::<_, IndexPositions>(epoch_dir, data_header, true)?;
    Ok(Some(
        (0..idx.len() as u64)
            .map(|i| idx.load(i).map(|p| (p.consensus_header, p.output_start, p.output_end)))
            .collect(),
    ))
}

/// Read-only: would recovery of the pack whose data log is `data_path` refuse to truncate its
/// tail? `Err` is exactly what a writable open (or `db repair`) would refuse with; `Ok` means the
/// WAL replays and no acked output lies past where it stops (see `Inner::check_recoverable`).
pub(crate) fn check_recoverable(data_path: &Path, epoch: Epoch) -> Result<(), PackError> {
    let epoch_dir = data_path.parent().ok_or_else(|| {
        PackError::ReadError(format!("data path {} has no parent dir", data_path.display()))
    })?;
    Inner::check_recoverable(epoch_dir, data_path, epoch)
}

/// Read-only: why migrating the legacy (pre-v2) pack whose data log is `data_path` to v2 would
/// refuse, or `None` when it would succeed. See [`legacy_migration_dry_run`]. A legacy pack has no
/// clean-close sentinel, so this, not the v2 recovery check, is what decides whether its tail is
/// truncatable.
pub(crate) fn legacy_migration_refusal(data_path: &Path, epoch: Epoch) -> Option<String> {
    legacy_migration_dry_run(data_path, epoch).err()
}

/// Read-only: a dry run of migrating the legacy (pre-v2) pack whose data log is `data_path` to v2
/// (`db migrate` without `--force`). `Ok` with the number of outputs the migration would copy, or
/// why it refuses: an unacked torn tail of the newest epoch is dropped by the migration, while
/// damage below the acked frontier, or anywhere in a past epoch (see [`has_later_epoch`]), is
/// refused. This is the only check a legacy v0 pack gets, since it is only ever read by its
/// migration.
pub fn legacy_migration_dry_run(data_path: &Path, epoch: Epoch) -> Result<u64, String> {
    legacy_migration_dry_run_last(data_path, epoch).map(|(outputs, _)| outputs)
}

/// [`legacy_migration_dry_run`], also returning the number and digest of the last output the
/// migration would copy (`None` for a pack with no output), so a caller can compare it with the
/// epoch's certified final output.
pub fn legacy_migration_dry_run_last(
    data_path: &Path,
    epoch: Epoch,
) -> Result<(u64, Option<ConsensusNumHash>), String> {
    let base_dir = data_path
        .parent()
        .ok_or_else(|| format!("{} has no parent directory", data_path.display()))?;
    let expect_complete = match base_dir.parent() {
        Some(epochs_dir) => has_later_epoch(epochs_dir, epoch).map_err(|e| e.to_string())?,
        None => false,
    };
    let src = Pack::<PackRecord>::open(
        data_path,
        epoch as u64,
        true,
        PackCompression::ZStd,
        PACK_VERSION,
    )
    .map_err(|e| PackError::from(e).to_string())?;
    Inner::migrate_copy(&src, None, src.version(), base_dir, data_path, epoch, expect_complete)
        .map_err(|e| match e {
            MigrateAbort::Corrupt(why) => why,
            MigrateAbort::Fatal(e) => e.to_string(),
        })
}

/// Whether `epoch` is a past epoch of the pack tree in `epochs_dir`: an `epoch-{M}` directory with
/// `M > epoch` exists there, or an interrupted install of such an `M` (`epoch-{M}.replaced` with no
/// `epoch-{M}`: [`interrupted_installs`](crate::consensus::ConsensusChain::interrupted_installs)),
/// which the node's next start puts back (the same "newest is current" rule `db repair` skips
/// by). A past epoch's pack was complete when the next one began, so its legacy migration expects
/// the whole log (see `Inner::migrate_consistent_end`); only the newest epoch can carry an unacked
/// tail.
fn has_later_epoch(epochs_dir: &Path, epoch: Epoch) -> io::Result<bool> {
    let epochs_dir = if epochs_dir.as_os_str().is_empty() { Path::new(".") } else { epochs_dir };
    let later = |epochs: Vec<Epoch>| epochs.last().is_some_and(|&newest| newest > epoch);
    Ok(later(ConsensusPack::epoch_dirs(epochs_dir)?)
        || later(crate::consensus::ConsensusChain::interrupted_installs(epochs_dir)?))
}

/// The byte offset just past the last COMPLETE consensus output in a pack's data log, computed by a
/// read-only WAL replay (no index is read or written). This is the safe point an unclean pack's
/// torn tail truncates back to; `db validate` bounds its logical prefix walk here so an in-flight
/// output's unwritten batches are not misreported as absent. Read-only; opens its own handle.
pub fn wal_consistent_end(data_path: &Path, epoch: Epoch) -> Result<u64, PackError> {
    let data = Pack::<PackRecord>::open(
        data_path,
        epoch as u64,
        true,
        PackCompression::ZStd,
        PACK_VERSION,
    )?;
    let base_dir = data_path.parent().ok_or_else(|| {
        PackError::ReadError(format!("data path {} has no parent dir", data_path.display()))
    })?;
    Inner::replay_wal(&data, base_dir, None)
}

/// Read-only peek of a pack's on-disk format `version` and whether it was NOT cleanly sealed
/// (`opened_unclean` — no clean-close sentinel). `None` if the data file cannot be opened. Used by
/// the `db validate` current-epoch warning to flag any pack a live writer may still be finishing
/// (the live current epoch, or a padded-unsealed previous epoch mid-handoff), whatever its epoch
/// number.
pub fn pack_unsealed_version(data_path: &Path, epoch: Epoch) -> Option<(u16, bool)> {
    let data = open_data_for_check(data_path, epoch).ok()?;
    Some((data.version(), data.opened_unclean()))
}

/// Whether the data log at `data_path` reads back sealed (it carries the clean-close sentinel),
/// for a writer that has just closed it, as a second check after
/// [`ConsensusPack::close_checked`]. Unlike [`pack_unsealed_version`], an open failure comes back
/// as an error: a failure the environment caused (descriptor or memory exhaustion,
/// [`PackError::is_environmental`]) says nothing about the file, so the caller must not report it
/// as an unsealed epoch. Read-only, and like [`check_installed_pack_sealed`] it reads through the
/// page cache, so it cannot see a failed final fsync (the checked close reports that).
pub(crate) fn pack_is_sealed(data_path: &Path, epoch: Epoch) -> Result<bool, PackError> {
    #[cfg(test)]
    if ENVIRONMENTAL_NEXT_SEAL_CHECK.with(|fail| fail.replace(false)) {
        return Err(PackError::IO(Arc::new(io::Error::from_raw_os_error(libc::EMFILE))));
    }
    Ok(!open_data_for_check(data_path, epoch)?.opened_unclean())
}

/// Open the data log at `data_path` read-only for a seal check: an environmental open failure
/// becomes [`PackError::IO`] (see [`PackError::is_environmental`]), any other comes as it came.
fn open_data_for_check(data_path: &Path, epoch: Epoch) -> Result<Pack<PackRecord>, PackError> {
    match Pack::<PackRecord>::open(
        data_path,
        epoch as u64,
        true,
        PackCompression::ZStd,
        PACK_VERSION,
    ) {
        Ok(data) => Ok(data),
        Err(DataFileOpen(LoadHeaderError::IO(e))) if io_error_is_environmental(&e) => {
            Err(PackError::IO(Arc::new(e)))
        }
        Err(e) => Err(e.into()),
    }
}

/// Open the data log at `data_path` read-only, as a read-side heal, a migration and a
/// recoverability check read it (see [`ConsensusPack::build_static_heal`]).
fn open_data_read_only(data_path: &Path, epoch: Epoch) -> Result<Pack<PackRecord>, OpenError> {
    #[cfg(test)]
    if let Some(errno) = FAIL_HEAL_DATA_OPEN.with(|fault| match fault.get() {
        Some((0, errno)) => {
            fault.set(None);
            Some(errno)
        }
        Some((skip, errno)) => {
            fault.set(Some((skip - 1, errno)));
            None
        }
        None => None,
    }) {
        return Err(DataFileOpen(LoadHeaderError::IO(io::Error::from_raw_os_error(errno))));
    }
    Pack::<PackRecord>::open(data_path, epoch as u64, true, PackCompression::ZStd, PACK_VERSION)
}

/// Check that the pack in `dir` (an `epoch-{N}` directory, live or staged) reads back sealed the
/// way [`ConsensusPack::open_static`] will read it: its data log and its three indexes, opened
/// read-only, each carry the clean-close sentinel and agree in length (`Inner::files_consistent`).
///
/// A second check for a writer that closes a pack with a checked seal
/// ([`ConsensusPack::close_checked`], `Inner::seal`, which report every seal step, a failed final
/// fsync included) and then installs or trusts its files. It reads the files back through the
/// page cache, so it sees a file that is not sealed or whose lengths disagree, but not a failed
/// final fsync: the sentinel it reads may then be only in memory, which is why it never replaces
/// the seal's own result. `Err` means the files must not be installed:
/// [`PackError::PersistError`] for files that are not sealed and consistent (an index that will
/// not open counts), else the data log's open failure as it came. A failure the environment
/// caused (descriptor or memory exhaustion: [`PackError::IO`] for the data log, an environmental
/// index-open error) says nothing about the files, so callers pass it through unwrapped
/// ([`PackError::is_environmental`]). Read-only: nothing is changed.
pub(crate) fn check_installed_pack_sealed(dir: &Path, epoch: Epoch) -> Result<(), PackError> {
    #[cfg(test)]
    if ENVIRONMENTAL_NEXT_SEAL_CHECK.with(|fail| fail.replace(false)) {
        return Err(PackError::Open(Arc::new(OpenError::IndexFileOpen(LoadHeaderError::IO(
            io::Error::from_raw_os_error(libc::EMFILE),
        )))));
    }
    let data = open_data_for_check(&dir.join(Inner::DATA_NAME), epoch)?;
    Inner::check_sealed(&data, dir, dir)
}

/// Replace directory `live` (inside `parent`) with `staged` via rename-aside: the current `live`
/// is moved to `aside` and removed only after `staged` is renamed into place and `parent` is
/// fsync'd. If that rename fails the previous directory is restored (same inode), so a live pack
/// is never left on an absent path. A crash mid-swap leaves `aside` for
/// `ConsensusChain::recover_incomplete_installs` to restore or remove on the next start.
///
/// A leftover `aside` from an earlier interrupted install is deleted only when `live` exists (a
/// stale backup of a completed install). With `live` missing the aside is the last good copy, so
/// it is restored first rather than deleted.
pub(crate) fn install_dir_rename_aside(
    parent: &Path,
    live: &Path,
    aside: &Path,
    staged: &Path,
) -> io::Result<()> {
    if aside.exists() {
        if live.exists() {
            let _ = std::fs::remove_dir_all(aside);
        } else {
            std::fs::rename(aside, live)?;
        }
    }
    let had_old = live.exists();
    if had_old {
        std::fs::rename(live, aside)?;
    }
    let installed = install_rename(staged, live);
    if installed.is_err() && had_old {
        if let Err(restore_err) = std::fs::rename(aside, live) {
            error!(
                target: "consensus::store",
                %restore_err,
                live = %live.display(),
                aside = %aside.display(),
                "install rename failed AND the restore rename failed; the previous copy is only at \
                 the aside path and will be rolled back on the next startup"
            );
        }
    }
    installed?;
    fsync_install_dir(parent)?;
    // The rename also removed `staged` from its own directory, which can differ from `parent` (an
    // import staged under `import-N/`): sync that directory too, so the move is durable in both.
    if let Some(staged_parent) = staged.parent().filter(|dir| *dir != parent) {
        fsync_install_dir(staged_parent)?;
    }
    if had_old {
        // Best-effort: a crash before this leaves the aside for startup cleanup to remove.
        let _ = std::fs::remove_dir_all(aside);
    }
    Ok(())
}

/// `fsync_directory` for [`install_dir_rename_aside`]; tests record which directories it syncs.
fn fsync_install_dir(dir: &Path) -> io::Result<()> {
    #[cfg(test)]
    INSTALL_DIR_SYNCS.with(|syncs| syncs.borrow_mut().push(dir.to_path_buf()));
    fsync_directory(dir)
}

#[cfg(test)]
thread_local! {
    /// Test-only: the next `Inner::migrate_legacy_if_needed` on this thread skips its read-only
    /// check, as if that open had failed, so a legacy pack reaches the writable open.
    static SKIP_NEXT_LEGACY_CHECK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Test-only: the next [`install_rename`] on this thread fails.
    pub(crate) static FAIL_NEXT_INSTALL: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Test-only: the next `Inner::build_migrated_pack` on this thread breaks the seal of its
    /// staged data log (see [`SealFault`]).
    static FAIL_NEXT_MIGRATION_SEAL: std::cell::Cell<Option<SealFault>> =
        const { std::cell::Cell::new(None) };
    /// Test-only: the next `Inner::rebuild_indexes_into` on this thread breaks the seal of its
    /// rebuilt position index (see [`SealFault`]).
    static FAIL_NEXT_HEAL_SEAL: std::cell::Cell<Option<SealFault>> =
        const { std::cell::Cell::new(None) };
    /// Test-only: the next seal check on this thread fails as descriptor exhaustion does:
    /// [`check_installed_pack_sealed`] with an environmental index-open error, [`pack_is_sealed`]
    /// with an environmental data-log open error.
    pub(crate) static ENVIRONMENTAL_NEXT_SEAL_CHECK: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Test-only: the next `Inner::check_recoverable` on this thread fails as descriptor
    /// exhaustion opening its data log does.
    static ENVIRONMENTAL_NEXT_RECOVERY_CHECK: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Test-only: the next `Inner::open_index_for_append` on this thread fails as descriptor
    /// exhaustion does (an environmental index-open error).
    static ENVIRONMENTAL_NEXT_INDEX_OPEN: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Test-only: the next `Inner::rebuild_recovered_indexes` on this thread seals its rebuilt
    /// position index with a failed final fsync (see `SealFault::Sync`).
    static FAIL_NEXT_RECOVERY_SEAL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Test-only: `Some((skip, errno))` makes the read-only data-log open of a read-side heal, a
    /// migration or `Inner::check_recoverable` (`open_data_read_only`) on this thread fail with OS
    /// error `errno`, as the disk or the descriptor table fails it, after `skip` such opens
    /// succeed; then it clears.
    static FAIL_HEAL_DATA_OPEN: std::cell::Cell<Option<(u32, i32)>> =
        const { std::cell::Cell::new(None) };
    /// Test-only: the next import on this thread (carried onto its blocking thread) finds a file
    /// where its batch digest index goes, so that index, the last it opens, fails to open.
    pub(crate) static FAIL_NEXT_IMPORT_INDEX_OPEN: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Test-only: the directories [`install_dir_rename_aside`] synced on this thread.
    static INSTALL_DIR_SYNCS: std::cell::RefCell<Vec<PathBuf>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Test-only: how a seal hook (`FAIL_NEXT_MIGRATION_SEAL`, `FAIL_NEXT_HEAL_SEAL`,
/// `consensus::FAIL_NEXT_IMPORT_SEAL`) breaks a seal.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SealFault {
    /// The file is left unsealed: its log poisoned (as a failed sync before the close leaves it,
    /// so the seal refuses it), or, for the heal's index, never sealed at all (only the read-back
    /// can see that).
    Unsealed,
    /// The seal's final fsync fails after the sentinel was written: the file reads back sealed,
    /// so only the seal's own result shows the failure.
    Sync,
}

/// The rename that makes staged files live in an install (`install_dir_rename_aside`,
/// `Inner::install_static_indexes`). Tests inject its failure.
fn install_rename(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(test)]
    if FAIL_NEXT_INSTALL.with(|fail| fail.replace(false)) {
        return Err(io::Error::other("injected install failure"));
    }
    std::fs::rename(from, to)
}

#[derive(Debug)]
/// What [`Inner::check_save`] found for an output.
enum SaveCheck {
    /// Already in the pack: its encoded size there.
    Saved(u64),
    /// The next output: its index in this pack, and its batches by digest (the order they are
    /// stored in).
    Next { consensus_idx: u64, batches: BTreeMap<BlockHash, Batch> },
}

/// One output's records as the pack stores them (see [`RecordEncoder`]), made in the
/// [`OutputEncoder`]'s buffers before the save takes the write lock, so readers never wait for
/// its encoding and compression.
struct PreparedOutput<'a> {
    consensus_idx: u64,
    digest: ConsensusHeaderDigest,
    header: &'a [u8],
    /// The batch records, in the order they are appended.
    batches: Vec<(BlockHash, &'a [u8])>,
}

impl<'a> PreparedOutput<'a> {
    /// Encode `consensus`, the output at `consensus_idx` in its pack with `batches` (see
    /// [`Inner::check_save`]), the way the header-first layout stores it: its header, then its
    /// batches in digest order. Each record is compressed on its own, so splitting the batches
    /// across lanes yields the same bytes as encoding them one after another.
    fn encode(
        consensus: &ConsensusOutput,
        consensus_idx: u64,
        batches: BTreeMap<BlockHash, Batch>,
        encoder: &'a mut OutputEncoder,
    ) -> Result<Self, PackError> {
        // Each run stays in its slot until its lane's thread takes it: a lane whose thread fails
        // to start (the system out of threads for a moment) still has its run afterwards, and
        // encodes it on this thread. The bytes are the same either way.
        let mut runs: Vec<Option<_>> =
            encoder.split(batches.into_iter().collect()).into_iter().map(Some).collect();
        #[cfg(test)]
        let fail_spawns = encoder.fail_spawns;
        let lanes = encoder.lanes_for(runs.len());
        let (first, others) = lanes.split_first_mut().expect("an encoder has a lane");
        let (first_run, other_runs) = runs.split_first_mut().expect("a split has a run");
        let header = PackRecord::Consensus(Box::new(consensus.consensus_header()));
        let (header, mut encoded) = std::thread::scope(|scope| {
            let started: Vec<_> = others
                .iter_mut()
                .zip(other_runs.iter_mut())
                .map(|(lane, run)| {
                    #[cfg(test)]
                    if fail_spawns {
                        return Err(io::Error::other("injected thread start failure"));
                    }
                    std::thread::Builder::new()
                        .name("pack-encode".to_string())
                        .spawn_scoped(scope, move || {
                            lane.encode_batches(run.take().unwrap_or_default())
                        })
                })
                .collect();
            let header = first.encode(&header);
            let mut encoded =
                vec![Some(first.encode_batches(first_run.take().unwrap_or_default()))];
            for lane in started {
                encoded.push(match lane {
                    Ok(thread) => Some(thread.join().unwrap_or_else(|panic| resume_unwind(panic))),
                    Err(e) => {
                        warn!(target: "consensus_pack", "encoding on the saving thread: start a pack encode thread: {e}");
                        None
                    }
                });
            }
            (header, encoded)
        });
        // The runs whose thread never started.
        for ((done, lane), run) in encoded.iter_mut().skip(1).zip(others).zip(other_runs) {
            if done.is_none() {
                *done = Some(lane.encode_batches(run.take().unwrap_or_default()));
            }
        }
        let header = header?;
        let encoded = encoded
            .into_iter()
            .map(|done| done.expect("every run encoded"))
            .collect::<Result<Vec<_>, _>>()?;
        let encoder: &'a OutputEncoder = encoder;
        let batches = encoded
            .into_iter()
            .zip(&encoder.lanes)
            .flat_map(|(records, lane)| {
                records.into_iter().map(|(digest, range)| (digest, &lane.bytes[range]))
            })
            .collect();
        Ok(Self {
            consensus_idx,
            digest: consensus.consensus_header_hash(),
            header: &encoder.lanes[0].bytes[header],
            batches,
        })
    }
}

/// What a save encodes its records with before it takes the write lock (see [`PreparedOutput`]),
/// kept by the writer from save to save so a warm save allocates nothing.
///
/// Compression is most of a save (40-74% of it on Linux), and an output's batch records are
/// independent, so a large output's batches are split, in order, across lanes that compress at
/// once, one thread each: the saving thread takes the header and the first share.
#[derive(Debug)]
struct OutputEncoder {
    compression: PackCompression,
    /// The pack's largest record.
    max: u32,
    /// The most lanes one save uses.
    max_lanes: usize,
    /// Batch bytes per lane: an output gets a lane for each this much of its batches, up to
    /// `max_lanes`, so a small output is not split at all.
    lane_bytes: usize,
    lanes: Vec<Lane>,
    /// Test-only: every lane thread fails to start.
    #[cfg(test)]
    fail_spawns: bool,
}

/// One compression lane: an encoder, and the buffer it encodes records into.
#[derive(Debug)]
struct Lane {
    encoder: RecordEncoder,
    bytes: Vec<u8>,
}

impl Lane {
    /// Encode `record` to the end of this lane's buffer, returning where it is.
    fn encode(&mut self, record: &PackRecord) -> Result<Range<usize>, PackError> {
        self.encoder
            .encode_into(record, &mut self.bytes)
            .map_err(|e| PackError::Append(e.to_string()))
    }

    /// Encode `batches` in order, returning where each one is.
    fn encode_batches(
        &mut self,
        batches: Vec<(BlockHash, Batch)>,
    ) -> Result<Vec<(BlockHash, Range<usize>)>, PackError> {
        batches
            .into_iter()
            .map(|(digest, batch)| Ok((digest, self.encode(&PackRecord::Batch(batch))?)))
            .collect()
    }
}

impl OutputEncoder {
    /// Batch data worth a lane of its own: most of a millisecond of zstd, against tens of
    /// microseconds to start a thread.
    const LANE_BYTES: usize = 256 * 1024;
    /// The most lanes on any machine. A save runs beside execution, so it uses at most half the
    /// cores.
    const MAX_LANES: usize = 8;
    /// The most buffer the lanes keep between saves, together, each lane's encoder stage counted
    /// with its buffer; a rare larger output's is freed after it. Each lane also keeps its zstd
    /// context, about 3.5 MiB whatever the outputs (the compression level sets it), so an encoder
    /// whose every lane has run holds up to [`Self::MAX_LANES`] of them beside this.
    const RETAIN_BYTES: usize = 16 * 1024 * 1024;

    /// The encoder for a pack of `compression` whose records are at most `max` bytes.
    fn new(compression: PackCompression, max: u32) -> Self {
        // Every pack open builds an encoder; the core count (which reads cgroup files on Linux)
        // is looked up once.
        static CORES: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        let cores = *CORES
            .get_or_init(|| std::thread::available_parallelism().map_or(1, |cores| cores.get()));
        let max_lanes = (cores / 2).clamp(1, Self::MAX_LANES);
        Self::with_lanes(compression, max, max_lanes, Self::LANE_BYTES)
    }

    /// An encoder splitting an output across up to `max_lanes` lanes, one for each `lane_bytes`
    /// of its batches.
    fn with_lanes(
        compression: PackCompression,
        max: u32,
        max_lanes: usize,
        lane_bytes: usize,
    ) -> Self {
        Self {
            compression,
            max,
            max_lanes: max_lanes.max(1),
            lane_bytes,
            lanes: Vec::new(),
            #[cfg(test)]
            fail_spawns: false,
        }
    }

    /// Split `batches` (in order) into one run per lane, each holding about an equal share of
    /// their bytes. There is always a run; it is empty only when `batches` is.
    fn split(&self, batches: Vec<(BlockHash, Batch)>) -> Vec<Vec<(BlockHash, Batch)>> {
        let size = |batch: &Batch| batch.transactions.iter().map(Vec::len).sum::<usize>();
        let total: usize = batches.iter().map(|(_, batch)| size(batch)).sum();
        let lanes =
            (total / self.lane_bytes.max(1)).clamp(1, self.max_lanes).min(batches.len().max(1));
        if lanes == 1 {
            return vec![batches];
        }
        let mut runs = Vec::with_capacity(lanes);
        let mut run = Vec::new();
        let mut filled = 0;
        for (digest, batch) in batches {
            filled += size(&batch);
            run.push((digest, batch));
            // Close a run once the runs so far hold their share of the bytes; the last takes
            // the rest.
            if runs.len() + 1 < lanes && filled * lanes >= total * (runs.len() + 1) {
                runs.push(std::mem::take(&mut run));
            }
        }
        if !run.is_empty() {
            runs.push(run);
        }
        runs
    }

    /// The first `count` lanes, made as needed, with their buffers emptied.
    fn lanes_for(&mut self, count: usize) -> &mut [Lane] {
        while self.lanes.len() < count {
            let encoder = RecordEncoder::new(self.compression, self.max);
            self.lanes.push(Lane { encoder, bytes: Vec::new() });
        }
        let lanes = &mut self.lanes[..count.max(1)];
        lanes.iter_mut().for_each(|lane| lane.bytes.clear());
        lanes
    }

    /// Done with a save's records: empty the buffers, keeping them for the next save while they
    /// fit [`Self::RETAIN_BYTES`] together (the first lanes first), each lane's encoder stage
    /// counted with its buffer; an unusually large output's are freed.
    fn release(&mut self) {
        let mut budget = Self::RETAIN_BYTES;
        for lane in &mut self.lanes {
            lane.bytes.clear();
            match budget.checked_sub(lane.bytes.capacity() + lane.encoder.stage_capacity()) {
                Some(left) => budget = left,
                None => {
                    lane.bytes = Vec::new();
                    lane.encoder.free_stage();
                }
            }
        }
    }
}

struct Inner {
    data: Pack<PackRecord>,
    /// Positional index pointing to the first byte of ConsensusHeader, the first byte of the first
    /// Batch and the byte past the end of the ConsensusHeader at a position. In short the first
    /// and last (exclusive) bytes of the encoded data for a ConsensusOutput as well as just
    /// the ConsensusHeader.
    consensus_pos_idx: PositionIndex<IndexPositions>,
    consensus_digests: HdxIndex,
    batch_digests: HdxIndex,
    epoch_meta: EpochMeta,
    /// Set by a rolled-back save ([`Self::rollback_output`]), which invalidated the digest
    /// indexes' data-length markers. No later save stamps them again, so they stay invalid
    /// (and the indexes untrusted) until a reopen rebuilds every index from the log, and every
    /// later persist of the handle fails ([`Shared::persist`]).
    index_invalidated: bool,
    /// Test-only: when set, the next `save_consensus_output` appends and indexes the output fully,
    /// then returns an error before `Ok`, so the atomic-rollback path can be exercised at its
    /// worst case (data appended, indexes advanced).
    #[cfg(test)]
    fail_save_after_append: bool,
    /// Test-only: when set, the next save panics once its records are appended and indexed.
    #[cfg(test)]
    panic_save_after_append: bool,
    /// Test-only: each batch read sleeps this long first, standing in for a large batch's decode.
    #[cfg(test)]
    batch_read_delay: Option<std::time::Duration>,
}

impl Inner {
    const DATA_NAME: &str = "data";
    const CONSENSUS_POS_NAME: &str = "idx";
    /// The position index file inside [`Self::CONSENSUS_POS_NAME`].
    const CONSENSUS_POS_FILE: &str = "index_pos.pdx";
    const CONSENSUS_HASH_NAME: &str = "hash";
    const BATCH_HASH_NAME: &str = "bhash";

    /// Determine if the pack and indexes appear to have been closed cleanly.
    ///
    /// The primary, definitive test is the clean-close sentinel: every backing file (the data log,
    /// the position index, and both digest indexes) must have been sealed by a clean shutdown
    /// (`!opened_unclean()`). A missing sentinel on any of them means that file was not cleanly
    /// closed (most likely padded/torn after a crash) and the pack must be recovered. This catches
    /// cases the length checks alone miss — e.g. a crash that left a file exactly at capacity,
    /// where physical == logical == the index markers yet the tail record may be torn.
    ///
    /// The sentinel is a v2-format feature. Pre-sentinel packs (v0/v1, below
    /// [`SENTINEL_MIN_VERSION`]) never carried one — the buffered backend wrote physical == logical
    /// with no trailing sentinel — so for them a missing sentinel is expected and must not force
    /// recovery. The gate below is therefore applied only to v2+ files; a legacy pack falls through
    /// to the length cross-checks alone, which is exactly the length-only test pre-mmap `main`
    /// used, so an existing datadir opens as it did before the sentinel existed. Real damage in
    /// a legacy pack still trips the length checks here (and, on the writable door, WAL
    /// replay).
    ///
    /// The length comparisons below remain as a secondary cross-file integrity check: even a sealed
    /// pack is only consistent if the data length agrees with what both digest indexes and the
    /// position index attest.
    fn files_consistent(
        data: &Pack<PackRecord>,
        consensus_pos_idx: &mut PositionIndex<IndexPositions>,
        consensus_digests: &HdxIndex,
        batch_digests: &HdxIndex,
    ) -> bool {
        // Primary gate: any *sentinel-era* (v2+) file that was not cleanly sealed forces recovery.
        // Pre-sentinel packs (v0/v1) never wrote a sentinel, so a missing one is not an unclean
        // signal for them — they rely on the length cross-checks below instead.
        if data.version() >= SENTINEL_MIN_VERSION
            && (data.opened_unclean()
                || consensus_pos_idx.opened_unclean()
                || consensus_digests.opened_unclean()
                || batch_digests.opened_unclean())
        {
            return false;
        }
        let pack_len = data.file_len();
        let consensus_final = consensus_digests.data_file_length();
        let batch_final = batch_digests.data_file_length();
        if pack_len != consensus_final || pack_len != batch_final {
            return false;
        }
        if !consensus_pos_idx.is_empty() {
            let last_record_end = match consensus_pos_idx.load(consensus_pos_idx.len() as u64 - 1) {
                Ok(p) => p.output_end,
                Err(_) => return false,
            };
            pack_len == last_record_end
        } else {
            // No output is positioned. That is consistent only for a log that holds none: a
            // digest index with entries beside an empty position index means the position index
            // was lost (its directory removed and recreated empty), and every by-number read would
            // miss while the digest markers still vouch for the whole log.
            consensus_digests.is_empty()
        }
    }

    /// Rebuild the position and digest indexes from the data-log WAL and, if the log's final record
    /// is torn, truncate it so the pack is self-consistent again.
    ///
    /// Runs on open when [`Self::files_consistent`] fails — either the indexes were not synced (so
    /// they lag the durable data log) or an unclean shutdown left a torn record at the tail. The
    /// data log is the source of truth: the indexes are replaced by ones rebuilt by replaying every
    /// complete consensus output in insert order (`EpochMeta`, then a `Consensus` header followed
    /// by its `Batch` records). The first replay only validates the log; the second builds the new
    /// indexes in a side directory, and they are swapped in for the live ones
    /// ([`Self::install_recovered_indexes`]) only once it ends where the first did, so a failed
    /// recovery leaves the live indexes as they were. Each output is finalized only once all of its
    /// records have been read (the header's sub-dag names exactly how many batches it owns), so
    /// a torn *next* header keeps the last complete output while a torn *batch* drops just its
    /// own (incomplete) output. Damage anywhere but the final record cannot be a clean tail and
    /// is reported as [`PackError::CorruptPack`].
    ///
    /// Header-first (v1/v2) format only. `open_static` rejects an inconsistent read-only pack
    /// rather than healing, so recovery only runs on the writable append opens. Those may open
    /// a legacy v1 pack (the in-flight epoch at upgrade) as well as current v2 packs; both
    /// replay identically. An inconsistent v0 (batches-first) pack cannot be replayed and is
    /// rejected up front as corrupt — see the guard below.
    fn recover_pack<P: AsRef<Path>>(
        data: &mut Pack<PackRecord>,
        base_dir: P,
        mut consensus_pos_idx: PositionIndex<IndexPositions>,
        mut consensus_digests: HdxIndex,
        mut batch_digests: HdxIndex,
    ) -> Result<(PositionIndex<IndexPositions>, HdxIndex, HdxIndex), PackError> {
        let base_dir = base_dir.as_ref();
        Self::remove_stale_recovery_dirs(base_dir)?;
        if Self::files_consistent(data, &mut consensus_pos_idx, &consensus_digests, &batch_digests)
        {
            // Already consistent: nothing to rebuild. Mark every handle consistent so a clean
            // `Drop` (re-)seals it. For a v2 pack reaching here all four are already
            // clean (no-op); for a consistent legacy v1 pack (its length cross-checks
            // pass without a sentinel) this preserves the previous always-seal-on-close
            // behaviour.
            data.mark_consistent();
            consensus_pos_idx.mark_consistent();
            consensus_digests.mark_consistent();
            batch_digests.mark_consistent();
            return Ok((consensus_pos_idx, consensus_digests, batch_digests));
        }
        // `replay_wal` below understands only the v1/v2 header-first layout. A *consistent* v0 pack
        // never reaches here — the length cross-checks in `files_consistent` pass for it without a
        // sentinel — so the only way to arrive holding a v0 pack is an inconsistent one: a v0 log
        // the mmap backend appended to and then crashed, leaving padding or a torn tail. Replaying
        // its batches-first records as v1 would misread them as mid-log corruption, so surface an
        // honest error instead. Unreachable in practice: the current (appendable) epoch after an
        // upgrade is v1, and every v0 pack on disk is a sealed static epoch opened read-only via
        // `open_static` (which never calls this).
        if data.version() == 0 {
            return Err(PackError::CorruptPack(format!(
                "epoch pack {} is a pre-mmap v0 (batches-first) log left inconsistent after an \
                 unclean shutdown; it cannot be rebuilt by replay. {}",
                base_dir.display(),
                lost_pack_remedy(base_dir.display()),
            )));
        }
        // Recovery replays the whole data-file WAL, so it can take time proportional to pack size.
        // Log the start (and the completion below) so a slow recovery is observable rather than a
        // silent stall at startup.
        let recover_start = std::time::Instant::now();
        info!(
            target: "consensus_pack",
            dir = %base_dir.display(),
            "pack opened unclean or inconsistent; replaying data-file WAL to recover"
        );
        // Capture the position index's attested output-start offsets before any reset below (pass 1
        // reads no index, so they are still intact). The WAL walk in
        // `replay_wal`/`output_after_tear` advances by each record's claimed size, so a
        // corrupted size prefix desyncs it and it can stop early, missing a later intact
        // output; these recorded boundaries let the post-replay check re-frame such an
        // output from a known-good offset (see `attested_record_survives`). Empty when the
        // index was itself discarded (`open_index_for_append`) -> falls back to the walk.
        let attested_headers: Vec<u64> = (0..consensus_pos_idx.len() as u64)
            .filter_map(|i| consensus_pos_idx.load(i).ok().map(|p| p.consensus_header))
            .collect();
        // Pass 1 -- validate the data-log WAL ALONE (no index is read or written). A detected
        // corruption returns `CorruptPack` without mutating on-disk state, so a retry re-derives
        // the same verdict from the unchanged log. `replay_wal` returns the end of the last
        // complete output and rejects a tear that has a later *complete output* after it:
        // an output written past the tear can only exist if the earlier one was durably
        // committed first, so the damage is corruption, not the single unacked in-flight
        // tail. (Production persists after every output, so at most one output is ever
        // unacked at the physical tail -- see `persist`.)
        let consistent_end = Self::replay_wal(data, base_dir, None)?;

        // Close the one gap the probe cannot see from structure alone: at-rest corruption of the
        // LAST committed output with nothing decodable after it. `persist()` writes a best-effort
        // tail commit marker recording the durable acked end, index-free; because it is stamped
        // AFTER the data msync it can never sit ahead of durable data, so a replay that stops below
        // it means acked data was damaged. A missing/stale marker just falls back to the probe.
        if let Some(committed_end) = data.committed_end() {
            if consistent_end < committed_end {
                return Err(Self::corrupt_pack(base_dir));
            }
        }

        // A position-index-attested output surviving past the replay's stopping point means
        // committed data below the acked frontier was damaged -- e.g. a corrupted 4-byte
        // size prefix desynced the WAL walk so `replay_wal` stopped early and
        // `output_after_tear` could not re-sync to the later output. Re-framing from the
        // recorded boundary is immune to that desync, closing the size-prefix gap the walk
        // cannot (INV1/INV4: a hard `CorruptPack` below acked data, never a
        // silent truncate). No-op when the index was discarded (empty `attested_headers`).
        if Self::attested_record_survives(data, &attested_headers, consistent_end) {
            return Err(Self::corrupt_pack(base_dir));
        }

        // Validation passed: the data log is authoritative, so the (stale/damaged) indexes are
        // replaced by ones rebuilt from it. Pass 2 replays again into fresh indexes in a side
        // directory, and the live ones are swapped out only once it has ended where pass 1 did (the
        // guards above judged pass 1's end). A pass 2 that fails, by a read error or by stopping
        // elsewhere (it read the same bytes differently, so nothing proves its end safe to cut to),
        // changes nothing: the log is untouched and still unclean, so the next open replays it
        // again, and the live position index still holds the attestation that replay checks its
        // cut against.
        let side = base_dir.join(Self::heal_staging_name(Self::REINDEX_DIR, Self::RECOVER_SUFFIX));
        create_dir_synced(&side)?;
        let installed = Self::rebuild_recovered_indexes(data, base_dir, &side, consistent_end)
            .and_then(|()| {
                drop((consensus_pos_idx, consensus_digests, batch_digests));
                Self::install_recovered_indexes(base_dir, &side)
            });
        let _ = std::fs::remove_dir_all(&side);
        installed?;
        let (mut consensus_pos_idx, mut consensus_digests, mut batch_digests) =
            Self::try_open_indexes(base_dir, data.header(), false)?;

        // Drop any incomplete/torn tail so the log ends exactly at the last complete output.
        // `rewind_to` (not `truncate`) keeps the mmap capacity and opens no read-only-mmap SIGBUS
        // window -- the same primitive `rollback_output` uses to undo a partial append below.
        if consistent_end < data.file_len() {
            if let Some(cut) = data.rewind_to(consistent_end) {
                // The unclean open's sync made the old tail durable, and its zeros are only in
                // memory: flush them now, or a power loss before writeback could bring the cut
                // records back behind the outputs written next.
                data.view().msync(cut.start, cut.end)?;
            }
        }
        // Reconcile the digest indexes' tracked data length with the (possibly truncated) log so
        // `files_consistent` holds on the next open even if no save follows this recovery.
        let len = data.file_len();
        consensus_digests.set_data_file_length(len);
        batch_digests.set_data_file_length(len);
        info!(
            target: "consensus_pack",
            dir = %base_dir.display(),
            records = consensus_pos_idx.len(),
            recovered_end = consistent_end,
            elapsed_ms = recover_start.elapsed().as_millis() as u64,
            "pack WAL recovery complete"
        );
        // Recovery rewound the log to its last complete output and rebuilt the indexes from it, so
        // all four handles are now self-consistent. Clear their unclean flags so the clean `Drop`
        // re-seals them and the next open skips this replay (rather than rebuilding on every
        // restart). A `write_failed` durability failure still independently blocks the seal, so
        // this can never seal a tail that did not reach disk.
        data.mark_consistent();
        consensus_pos_idx.mark_consistent();
        consensus_digests.mark_consistent();
        batch_digests.mark_consistent();
        Ok((consensus_pos_idx, consensus_digests, batch_digests))
    }

    /// Replay the data-log WAL once, returning the byte offset just past the last complete output
    /// (`consistent_end`) and rejecting mid-log corruption from the data alone (no index is read).
    ///
    /// A torn/incomplete output ends the consistent prefix. It is truncatable UNLESS a later,
    /// well-formed OUTPUT (`output_after_tear`) decodes past the tear: production persists after
    /// every output, so at most one output is ever unacked at the tail, and a *complete* output
    /// past the tear can only exist if the earlier one was durably committed first -- so its
    /// damage is at-rest corruption of committed data ([`PackError::CorruptPack`]), not the
    /// single unacked in-flight tail. (At-rest corruption of the last output with nothing after
    /// it is covered by the commit marker in [`Self::recover_pack`].)
    ///
    /// A *cleanly-sealed* log (`!opened_unclean()`) is complete by construction — the clean-close
    /// sentinel is written only after the tail is msync'd and truncated to `end` — so it can hold
    /// no torn tail: ANY tear during replay is at-rest corruption and a hard `CorruptPack`.
    ///
    /// When `sink` is `None` the log is only *validated* — no index is touched — so a detected
    /// corruption returns without mutating any on-disk state and a retry re-derives the same
    /// verdict from the unchanged log. When `sink` is `Some`, each recovered output's
    /// header/batch digests and position are written into the provided indexes (the rebuild
    /// pass), once the output is complete: a torn output writes nothing, so no entry points into
    /// the tail the caller cuts.
    ///
    /// A read the disk fails (an `IO` error other than a short read) is never a tear: it says
    /// nothing about the bytes, and acked outputs may follow it, so the replay stops with
    /// [`PackError::ReadError`] and its caller changes nothing (see [`Self::read_failed`]).
    ///
    /// Uses `logical_position` (advanced only by whole record frames), never the physical
    /// `position`, so the returned offset can never land mid-record even after a torn read.
    fn replay_wal(
        data: &Pack<PackRecord>,
        base_dir: &Path,
        mut sink: Option<(&mut PositionIndex<IndexPositions>, &mut HdxIndex, &mut HdxIndex)>,
    ) -> Result<u64, PackError> {
        let mut iter = data.raw_iter().map_err(DataFileOpen)?;
        // A cleanly-sealed log (clean-close sentinel present) is complete by construction — the
        // seal is written only after the tail is msync'd and truncated to `end`. So it can
        // hold no torn tail: ANY replay tear is at-rest corruption (bit rot), a hard
        // `CorruptPack`. Only an *unclean* (crash-interrupted) log can have a truncatable
        // tail, decided below.
        let sealed = !data.opened_unclean();
        // 0-based local index of the output within this pack (mirrors `save_consensus_output`).
        let mut idx: u64 = 0;
        // Byte offset just past the last fully-recovered record (the EpochMeta or a complete
        // output). Anything after it is an incomplete/torn tail and is truncated away by the
        // caller.
        let mut consistent_end = iter.logical_position();
        // Only the very first record may be an EpochMeta; a second one mid-log is
        // append-order-impossible (see the EpochMeta arm below).
        let mut first_record = true;
        // Throttled progress so a long unclean-restart replay (this runs synchronously in
        // `ConsensusChain::new`, and can be seconds for a multi-GB epoch) is observable between the
        // start/finish lines `recover_pack` logs — at most one line every few seconds.
        let mut last_progress = std::time::Instant::now();

        loop {
            let header_pos = iter.logical_position();
            let is_first = first_record;
            first_record = false;
            match iter.next() {
                // Clean EOF on an output boundary: every complete output has been replayed.
                None => break,
                // The leading EpochMeta carries no index data (epoch_meta is already loaded and the
                // pos index is 0-based); skip it, but keep it in the consistent prefix. A
                // *non-leading* EpochMeta is structurally impossible in append order (each pack is
                // written with exactly one, first) -- treat it as corruption, matching
                // `validate_pack_file`, rather than silently folding it into the consistent prefix
                // (which would leave the on-disk log validating as damaged after any repair).
                Some(Ok(PackRecord::EpochMeta(_))) => {
                    if !is_first {
                        return Err(Self::corrupt_pack(base_dir));
                    }
                    consistent_end = iter.logical_position();
                    continue;
                }
                Some(Ok(PackRecord::Consensus(consensus_header))) => {
                    // The header's sub-dag names exactly the batch records this output owns.
                    let expected = Self::expected_batch_count(&consensus_header);
                    // The output's batch positions, indexed only once the output is complete: a
                    // torn output is cut, and an entry saved for it would point past the cut. A
                    // digest it shares with an earlier output would then be repointed there, so
                    // that batch would read as missing.
                    let mut batch_positions = Vec::new();
                    let mut torn = false;
                    for _ in 0..expected {
                        let batch_pos = iter.logical_position();
                        match iter.next() {
                            Some(Ok(PackRecord::Batch(batch))) => {
                                if sink.is_some() {
                                    batch_positions.push((batch.digest(), batch_pos));
                                }
                            }
                            // A decodable non-batch where a batch is required is structurally
                            // impossible in append order, so it is genuine corruption, not an
                            // unacked tail -- fail regardless of where it sits.
                            Some(Ok(_)) => return Err(Self::corrupt_pack(base_dir)),
                            // A read the disk failed is not a tear: acked outputs may follow.
                            Some(Err(e)) if e.is_read_failure() => {
                                return Err(Self::read_failed(base_dir, batch_pos, &e));
                            }
                            // Torn/short/short-EOF inside the output: it is incomplete, drop it.
                            Some(Err(_)) | None => {
                                torn = true;
                                break;
                            }
                        }
                    }
                    if torn {
                        // Incomplete output ends the consistent prefix. In a sealed log any tear is
                        // corruption. In an unclean log, dropping it is safe unless a later
                        // well-formed OUTPUT decodes past the tear -- that output was written after
                        // this one was durably committed, so the damage is corruption of committed
                        // data, not the single unacked in-flight tail.
                        if sealed || Self::output_after_tear(&mut iter, base_dir)? {
                            return Err(Self::corrupt_pack(base_dir));
                        }
                        break; // consistent_end still marks the end of the last complete output
                    }
                    let output_end = iter.logical_position();
                    if let Some((consensus_pos_idx, consensus_digests, batch_digests)) =
                        sink.as_mut()
                    {
                        consensus_digests
                            .save(consensus_header.digest().into(), header_pos)
                            .map_err(|e| PackError::index_append_failed("consensus", e))?;
                        for (digest, batch_pos) in batch_positions {
                            batch_digests
                                .save(digest, batch_pos)
                                .map_err(|e| PackError::index_append_failed("batch", e))?;
                        }
                        consensus_pos_idx
                            .save(idx, IndexPositions::new(header_pos, header_pos, output_end))
                            .map_err(|e| PackError::index_append_failed("consensus number", e))?;
                    }
                    idx += 1;
                    consistent_end = output_end;
                    if last_progress.elapsed() >= std::time::Duration::from_secs(5) {
                        info!(
                            target: "consensus_pack",
                            dir = %base_dir.display(),
                            outputs = idx,
                            recovered_bytes = consistent_end,
                            "pack WAL recovery in progress"
                        );
                        last_progress = std::time::Instant::now();
                    }
                }
                // A torn record where the next output's header would start. The last complete
                // output is already finalized; this ends the consistent prefix. In a sealed log any
                // tear is corruption. In an unclean log it is fatal only when a later well-formed
                // OUTPUT still decodes past the tear (corruption of committed data); otherwise it
                // is the unacked in-flight tail, safe to drop. A read the disk failed is not a
                // tear.
                Some(Err(e)) if e.is_read_failure() => {
                    return Err(Self::read_failed(base_dir, header_pos, &e));
                }
                Some(Err(_)) => {
                    if sealed || Self::output_after_tear(&mut iter, base_dir)? {
                        return Err(Self::corrupt_pack(base_dir));
                    }
                    break;
                }
                // v1 is header-first, so a decodable batch where a header is expected is
                // append-order-impossible -- genuine corruption, not a tail. (A stray second
                // EpochMeta is rejected above in the EpochMeta arm.)
                Some(Ok(_)) => return Err(Self::corrupt_pack(base_dir)),
            }
        }
        Ok(consistent_end)
    }

    /// Read-only form of [`Self::recover_pack`]'s pass-1 checks for the pack in `epoch_dir`: the
    /// data-log WAL replays, and no acked output survives past where it stops (the tail commit
    /// marker, or a position-index-attested output that still decodes). `Err` is exactly what
    /// recovery would refuse with. Nothing is written.
    fn check_recoverable(
        epoch_dir: &Path,
        data_file: &Path,
        epoch: Epoch,
    ) -> Result<(), PackError> {
        #[cfg(test)]
        if ENVIRONMENTAL_NEXT_RECOVERY_CHECK.with(|fail| fail.replace(false)) {
            return Err(PackError::Open(Arc::new(DataFileOpen(LoadHeaderError::IO(
                io::Error::from_raw_os_error(libc::EMFILE),
            )))));
        }
        let mut data = match open_data_read_only(data_file, epoch) {
            Ok(data) => data,
            // A read the disk failed is no verdict on the pack (an absent file or a short header
            // is its contents, and a failure the environment caused passes as it is): an error
            // to rerun, never data loss.
            Err(DataFileOpen(LoadHeaderError::IO(e)))
                if !io_error_is_environmental(&e)
                    && !matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof
                    ) =>
            {
                return Err(Self::data_open_failed(epoch_dir, &e));
            }
            Err(e) => return Err(e.into()),
        };
        let attested_headers = attested_header_offsets(epoch_dir, data.header())?;
        let consistent_end = Self::replay_wal(&data, epoch_dir, None)?;
        if data.committed_end().is_some_and(|committed| consistent_end < committed)
            || Self::attested_record_survives(&mut data, &attested_headers, consistent_end)
        {
            return Err(Self::corrupt_pack(epoch_dir));
        }
        Ok(())
    }

    /// Number of batch records the output for `header` owns — the dedup of its sub-dag's payload
    /// digests, matching what `save_consensus_batches` writes via `collect_batches`. Zero when the
    /// output references no batches.
    fn expected_batch_count(header: &ConsensusHeader) -> usize {
        declared_batch_digests(header).len()
    }

    /// A [`PackError::CorruptPack`] carrying the pack location and operator remediation, for when
    /// recovery finds durably-committed data damaged (a tear below the acked watermark, or a
    /// structurally impossible record). Unlike an unacked torn tail this cannot be healed by
    /// truncation, so the message points the operator at `db validate` and warns off the chain-data
    /// directories.
    fn corrupt_pack(base_dir: &Path) -> PackError {
        PackError::CorruptPack(format!(
            "epoch pack {} is corrupt. Inspect it with `telcoin-network db validate {}`: if it \
             reports a truncatable torn tail or an index problem, `telcoin-network db repair` (node \
             stopped) can repair it; if it reports durably-committed data damaged, that cannot be \
             repaired by truncation. {}",
            base_dir.display(),
            base_dir.display(),
            lost_pack_remedy(base_dir.display()),
        ))
    }

    /// A [`PackError::CorruptPack`] for a *read-only* open (a sealed past epoch) whose derived
    /// index is damaged at rest -- a corrupt header, a torn/misaligned tail, or a
    /// geometry/uid/hasher mismatch. A read-only door cannot rebuild an index in place, so this
    /// is terminal; but unlike a torn data log the `data` file is the authoritative source and
    /// is likely intact, so the message steers the operator to `db validate` (to confirm the
    /// data) rather than implying data loss, and warns off deleting the data / chain-data
    /// directories. Distinct from [`Self::corrupt_pack`] so the terse `LoadHeaderError` (e.g.
    /// "invalid index bucket geometry") never reaches the operator.
    fn corrupt_static_index(base_dir: &Path, epoch: Epoch, cause: &PackError) -> PackError {
        PackError::CorruptPack(format!(
            "epoch {epoch} pack {}: a derived index is damaged and a read-only open cannot rebuild \
             it ({cause}). The `data` log is the source of truth, so run `telcoin-network db repair \
             --epoch {epoch}` (with the node stopped) to rebuild the index from the log; run \
             `telcoin-network db validate {}` first to confirm the data is intact. Do NOT delete the \
             `data` file or the chain-data directories (`db`, `static_files`, `consensus-db`)",
            base_dir.display(),
            base_dir.display(),
        ))
    }

    /// Does any position-index-attested output start after byte offset `from` and still decode as a
    /// `Consensus` record? [`Self::output_after_tear`] walks by each record's claimed 4-byte size
    /// prefix, so a corrupted prefix desyncs it and it can miss a later intact output; the position
    /// index recorded that output's exact start, so `fetch` frames it from a known-good boundary (a
    /// corrupted prefix just makes that `fetch` fail, so it is never miscounted). Empty `headers`
    /// (the index was itself discarded and is being rebuilt) makes this a no-op, leaving
    /// `output_after_tear` as the fallback.
    fn attested_record_survives(data: &mut Pack<PackRecord>, headers: &[u64], from: u64) -> bool {
        headers
            .iter()
            .filter(|&&pos| pos > from)
            .any(|&pos| matches!(data.fetch(pos), Ok(PackRecord::Consensus(_))))
    }

    /// After recovery hits a torn/incomplete output, decide whether the rest of the log is a clean
    /// unacked tail (safe to truncate) or corruption of committed data (an error). Because
    /// production persists after every output, at most one output is ever unacked at the tail,
    /// so its leftovers are only its own `Batch` records — never a new `Consensus` header. A
    /// decodable `Consensus` header past the tear therefore means a *later output* was written,
    /// which can only have happened after the earlier one was durably committed: the earlier
    /// damage is corruption.
    ///
    /// Returns `true` (corruption) iff a later output header decodes before EOF; stray batches, a
    /// stray meta, and CRC-failed frames are skipped. The `position` no-forward-progress guard
    /// (mirrors `pack_validate::probe_decodable_after`) stops a size-prefix-past-EOF from spinning.
    /// A read the disk fails is [`PackError::ReadError`]: the scan cannot see past it, so it cannot
    /// say nothing follows.
    fn output_after_tear(
        iter: &mut crate::archive::pack::RawIter<PackRecord>,
        base_dir: &Path,
    ) -> Result<bool, PackError> {
        // `logical_position` (bytes consumed to the last frame boundary) is the syscall-free
        // position — it advances by each frame's on-disk size, including a CRC-failed
        // zero-padding frame, so it gives the same monotonic forward-progress signal as the
        // physical position without an `lseek` per frame (a 128 MiB zero-padding walk on an
        // unclean open is otherwise ~5 s of lseeks).
        let mut last_pos = iter.logical_position();
        loop {
            match iter.next() {
                None => return Ok(false),
                // A later output began → an output was written past the tear → corruption.
                Some(Ok(PackRecord::Consensus(_))) => return Ok(true),
                // A stray batch/meta of the torn in-flight output: not a new output; keep scanning.
                Some(Ok(_)) => last_pos = iter.logical_position(),
                // A failed read leaves the position at the frame it could not read.
                Some(Err(e)) if e.is_read_failure() => {
                    return Err(Self::read_failed(base_dir, iter.logical_position(), &e));
                }
                Some(Err(_)) => {
                    let pos = iter.logical_position();
                    if pos <= last_pos {
                        // No forward progress (extent past EOF): nothing readable after.
                        return Ok(false);
                    }
                    last_pos = pos;
                }
            }
        }
    }

    /// The [`PackError::ReadError`] a recovery walk returns when the disk fails its read at `pos`
    /// (see [`FetchError::is_read_failure`]). Not [`PackError::CorruptPack`]: the bytes may be
    /// intact, and the walk changed nothing, so the open can be retried once the device reads
    /// again.
    fn read_failed(base_dir: &Path, pos: u64, error: &FetchError) -> PackError {
        PackError::ReadError(format!(
            "epoch pack {}: reading its data log at offset {pos} failed ({error}); this is a disk \
             read error, not damage found in the pack, and nothing was changed. Check the device, \
             then restart",
            base_dir.display(),
        ))
    }

    /// The [`PackError::ReadError`] for a read of the index file at `path` (of the pack in
    /// `base_dir`) that the disk failed: like [`Self::read_failed`], no verdict on the files, and
    /// nothing was changed.
    fn index_read_failed(base_dir: &Path, path: &Path, error: &io::Error) -> PackError {
        PackError::ReadError(format!(
            "epoch pack {}: reading its index {} failed ({error}); this is a disk read error, not \
             damage found in the pack, and nothing was changed. Check the device, then restart",
            base_dir.display(),
            path.display(),
        ))
    }

    /// The [`PackError::ReadError`] for an open of the data log of the pack in `base_dir` that the
    /// disk failed: like [`Self::read_failed`], no verdict on the files, and nothing was changed.
    fn data_open_failed(base_dir: &Path, error: &io::Error) -> PackError {
        PackError::ReadError(format!(
            "epoch pack {}: opening its data log failed ({error}); this is a disk read error, not \
             damage found in the pack, and nothing was changed. Check the device, then retry",
            base_dir.display(),
        ))
    }

    /// Migrate an `epoch-{epoch}` pack under `epochs_dir` from a pre-v2 format to v2. See
    /// [`ConsensusPack::migrate_epoch`] for the operator-facing contract, and
    /// [`Self::migrate_consistent_end`] for `expect_complete`. Synchronous; no live actor.
    fn migrate_pack(
        epochs_dir: &Path,
        epoch: Epoch,
        apply: bool,
        expect_complete: bool,
    ) -> Result<EpochMigrate, PackError> {
        let base_dir = epochs_dir.join(format!("epoch-{epoch}"));
        let data_file = base_dir.join(Self::DATA_NAME);
        // Read-only peek of the on-disk version. A sentinel-era pack needs no migration: the same
        // gate every caller uses to call a pack legacy, so a later version bump never routes a
        // sentinel-era pack through this legacy copy.
        let src = Pack::<PackRecord>::open(
            &data_file,
            epoch as u64,
            true,
            PackCompression::ZStd,
            PACK_VERSION,
        )?;
        let version = src.version();
        if version >= SENTINEL_MIN_VERSION {
            return Ok(EpochMigrate::AlreadyCurrent);
        }

        // Dry run: validate and count without writing anything.
        if !apply {
            return Ok(
                match Self::migrate_copy(
                    &src,
                    None,
                    version,
                    &base_dir,
                    &data_file,
                    epoch,
                    expect_complete,
                ) {
                    Ok((n, _)) => EpochMigrate::WouldMigrate(format!(
                        "v{version} -> v{PACK_VERSION}, {n} output(s)"
                    )),
                    Err(MigrateAbort::Corrupt(why)) => EpochMigrate::Corrupt(why),
                    Err(MigrateAbort::Fatal(e)) => return Err(e),
                },
            );
        }

        // Apply: build a fresh v2 pack in a sibling temp dir, then install it atomically. The
        // original `epoch-{epoch}` dir is untouched until the replacement is durably in place, so a
        // crash or an error leaves the legacy pack readable and re-migratable.
        drop(src);
        let staging = format!("epoch-{epoch}.migrating");
        let (migrate_dir, n) =
            match Self::build_migration(epochs_dir, epoch, &staging, expect_complete) {
                Ok(built) => built,
                Err(MigrateAbort::Corrupt(why)) => return Ok(EpochMigrate::Corrupt(why)),
                Err(MigrateAbort::Fatal(e)) => return Err(e),
            };
        Self::install_migrated_dir(epochs_dir, epoch, &migrate_dir)?;
        Ok(EpochMigrate::Migrated(format!("v{version} -> v{PACK_VERSION}, {n} output(s)")))
    }

    /// Build a v2 copy of the legacy pack `epoch-{epoch}` under `epochs_dir` in its `staging`
    /// dir there (named `*.migrating`, so startup sweeps a leftover), not yet installed, carrying
    /// over the epoch's per-epoch certificate pack. Returns the staging directory and the
    /// number of outputs copied. On any error the staging directory is removed and the legacy
    /// pack is untouched. See [`Self::migrate_consistent_end`] for `expect_complete`.
    fn build_migration(
        epochs_dir: &Path,
        epoch: Epoch,
        staging: &str,
        expect_complete: bool,
    ) -> Result<(PathBuf, u64), MigrateAbort> {
        let base_dir = epochs_dir.join(format!("epoch-{epoch}"));
        let data_file = base_dir.join(Self::DATA_NAME);
        let src =
            open_data_read_only(&data_file, epoch).map_err(|e| MigrateAbort::Fatal(e.into()))?;
        let version = src.version();
        let migrate_dir = epochs_dir.join(staging);
        let _ = std::fs::remove_dir_all(&migrate_dir);
        create_dir_synced(&migrate_dir).map_err(|e| MigrateAbort::Fatal(e.into()))?;
        let built = Self::build_migrated_pack(
            &src,
            version,
            &base_dir,
            &data_file,
            epoch,
            &migrate_dir,
            expect_complete,
        )
        .and_then(|n| {
            Self::copy_cert_pack(&base_dir, &migrate_dir)
                .map_err(|e| MigrateAbort::Fatal(e.into()))?;
            Ok(n)
        });
        match built {
            Ok(n) => Ok((migrate_dir, n)),
            Err(e) => {
                let _ = std::fs::remove_dir_all(&migrate_dir);
                Err(e)
            }
        }
    }

    /// Copy the epoch's per-epoch certificate pack (`cert_data` and its `cert_hash/` index) from
    /// `base_dir` into a migration staging dir, so installing the migrated `epoch-N` does not drop
    /// it. The certificate pack is a separate pack with its own format; it is carried over as is.
    /// Absent files are skipped (an imported or observer epoch has none).
    fn copy_cert_pack(base_dir: &Path, migrate_dir: &Path) -> io::Result<()> {
        // Each copy is synced before the install renames the migration into place and removes the
        // original: a directory fsync alone makes the new entries durable, not their contents.
        let copy_synced = |from: &Path, to: &Path| -> io::Result<()> {
            std::fs::copy(from, to)?;
            fsync_file(&std::fs::File::open(to)?)
        };
        let data = base_dir.join(crate::certificate_pack::DATA_NAME);
        if data.is_file() {
            copy_synced(&data, &migrate_dir.join(crate::certificate_pack::DATA_NAME))?;
        }
        let hash = base_dir.join(crate::certificate_pack::HASH_NAME);
        if hash.is_dir() {
            let dst = migrate_dir.join(crate::certificate_pack::HASH_NAME);
            std::fs::create_dir_all(&dst)?;
            for entry in std::fs::read_dir(&hash)? {
                let entry = entry?;
                if entry.file_type()?.is_file() {
                    copy_synced(&entry.path(), &dst.join(entry.file_name()))?;
                }
            }
            fsync_directory(&dst)?;
        }
        fsync_directory(migrate_dir)
    }

    /// Remove a pre-v2 (legacy) pack that holds only its data header: the release before created a
    /// new epoch's files, then stopped before writing the epoch meta. It holds nothing to migrate
    /// (the migration refuses a pack with no meta) and its indexes are as empty, so `open_append`
    /// starts the epoch's pack afresh, as for a new epoch. Any byte past the header keeps it, for
    /// the migration to judge: the same proof `open_append` asks of a v2 file before initializing
    /// it. The indexes go first and the data log last, so a crash part-way repeats this check.
    /// True if it removed the pack.
    fn remove_header_only_legacy(base_dir: &Path, epoch: Epoch) -> Result<bool, PackError> {
        let data_file = base_dir.join(Self::DATA_NAME);
        let header_only = match Pack::<PackRecord>::open(
            &data_file,
            epoch as u64,
            true,
            PackCompression::ZStd,
            PACK_VERSION,
        ) {
            Ok(data) => {
                data.version() < SENTINEL_MIN_VERSION
                    && !data.record_present_at(DATA_HEADER_BYTES as u64)
                    && !data.any_content_after(DATA_HEADER_BYTES as u64)
            }
            // Whatever keeps it from opening, the migration's own check reports.
            Err(_) => false,
        };
        if !header_only {
            return Ok(false);
        }
        warn!(
            target: "consensus::pack",
            epoch,
            "epoch pack {} is pre-v2 and holds only its data header (its writer stopped before the \
             epoch meta); starting the epoch's pack afresh",
            base_dir.display(),
        );
        for name in [Self::CONSENSUS_POS_NAME, Self::CONSENSUS_HASH_NAME, Self::BATCH_HASH_NAME] {
            match std::fs::remove_dir_all(base_dir.join(name)) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        std::fs::remove_file(&data_file)?;
        fsync_directory(base_dir)?;
        Ok(true)
    }

    /// If an existing `epoch-{epoch}` pack under `epochs_dir` is a pre-v2 format, migrate it up to
    /// v2 before it is opened for write — v2 is the only writable format, so writing v2
    /// records/sentinels onto a v0/v1-versioned header would produce an inconsistent
    /// mixed-format pack. A cheap read-only no-op for a pack already at v2 (the common case). A
    /// genuinely corrupt legacy log aborts with [`PackError::CorruptPack`] (data loss) — the same
    /// failure class as an unreadable meta.
    fn migrate_legacy_if_needed(epochs_dir: &Path, epoch: Epoch) -> Result<(), PackError> {
        // Only a readable pre-v2 pack is migrated. If the data file cannot even be opened read-only
        // (an unwritten all-zero first write, or a corrupt data header), migration does not apply —
        // leave it to the normal writable open path, which reinitializes an unwritten file or
        // surfaces its own error. A pack already at v2 is likewise left untouched.
        // An environmental failure of this check (descriptor or memory exhaustion, permissions)
        // says nothing about the pack's version: surface it rather than read it as "not legacy".
        // Should the check still miss a legacy pack, the writable open refuses its version.
        #[cfg(test)]
        if SKIP_NEXT_LEGACY_CHECK.with(|skip| skip.replace(false)) {
            return Ok(());
        }
        let data_file = epochs_dir.join(format!("epoch-{epoch}")).join(Self::DATA_NAME);
        let is_legacy = match Pack::<PackRecord>::open(
            &data_file,
            epoch as u64,
            true,
            PackCompression::ZStd,
            PACK_VERSION,
        ) {
            Ok(p) => p.version() < SENTINEL_MIN_VERSION,
            Err(DataFileOpen(LoadHeaderError::IO(e))) if io_error_is_environmental(&e) => {
                return Err(PackError::IO(Arc::new(e)));
            }
            Err(_) => false,
        };
        if !is_legacy {
            return Ok(());
        }
        // The writable door opens the newest epoch, which may carry an unacked tail to drop.
        match Self::migrate_pack(epochs_dir, epoch, true, false)? {
            EpochMigrate::Migrated(what) => {
                info!(target: "consensus_pack", epoch, %what, "migrated legacy pack to v2 on open");
            }
            EpochMigrate::AlreadyCurrent => {}
            EpochMigrate::Corrupt(why) => return Err(PackError::CorruptPack(why)),
            // `apply == true` never returns a dry-run verdict.
            EpochMigrate::WouldMigrate(_) => {}
        }
        Ok(())
    }

    /// Refuse a data log the writable open found still legacy (pre-v2): the
    /// [`Self::migrate_legacy_if_needed`] check before it missed the pack (its read-only open
    /// failed). A writable open accepts the legacy header, but the pack's indexes use the old
    /// digest placement, so serving it would miss present records. Nothing has been written yet;
    /// the next open migrates it.
    fn refuse_unmigrated_legacy(data: &Pack<PackRecord>) -> Result<(), PackError> {
        if data.version() < SENTINEL_MIN_VERSION {
            return Err(PackError::InvalidVersion(PACK_VERSION, data.version()));
        }
        Ok(())
    }

    /// Build a fresh v2 pack (data log + indexes, sealed) in `migrate_dir` from the legacy `src`.
    /// Returns the number of outputs written.
    fn build_migrated_pack(
        src: &Pack<PackRecord>,
        version: u16,
        base_dir: &Path,
        data_file: &Path,
        epoch: Epoch,
        migrate_dir: &Path,
        expect_complete: bool,
    ) -> Result<u64, MigrateAbort> {
        let dst_file = migrate_dir.join(Self::DATA_NAME);
        let mut dst = Pack::<PackRecord>::open(
            &dst_file,
            epoch as u64,
            false,
            PackCompression::ZStd,
            PACK_VERSION,
        )
        .map_err(|e| MigrateAbort::Fatal(e.into()))?;
        let (copied, _) = Self::migrate_copy(
            src,
            Some(&mut dst),
            version,
            base_dir,
            data_file,
            epoch,
            expect_complete,
        )?;
        dst.commit().map_err(|e| MigrateAbort::Fatal(PackError::persist_failed(e)))?;
        // Load the freshly-written epoch meta (the first record) for the `Inner` we build to
        // rebuild the indexes and seal.
        let epoch_meta = dst
            .fetch(DATA_HEADER_BYTES as u64)
            .map_err(|e| MigrateAbort::Fatal(PackError::ReadError(e.to_string())))?
            .into_epoch()
            .map_err(MigrateAbort::Fatal)?;
        // Rebuild the indexes from the fresh v2 log via the standard recovery path (empty indexes
        // -> full replay-rebuild), then persist + drop so every backing file gets its
        // clean-close sentinel. The log we just wrote is complete and header-first, so
        // recovery finds no torn tail; it simply repopulates the indexes.
        let (pos, cd, bd) = Self::open_indexes_for_append(migrate_dir, dst.header())
            .map_err(MigrateAbort::Fatal)?;
        let (pos, cd, bd) =
            Self::recover_pack(&mut dst, migrate_dir, pos, cd, bd).map_err(MigrateAbort::Fatal)?;
        let count = pos.len() as u64;
        // The rebuilt v2 pack must index exactly the outputs copied from the source: anything else
        // means the copy and the rebuild disagree, and the result must not replace the source.
        if count != copied {
            return Err(MigrateAbort::Fatal(PackError::CorruptPack(format!(
                "epoch {epoch}: migration copied {copied} output(s) but the rebuilt v2 pack indexes \
                 {count}; nothing was installed and the legacy pack is unchanged"
            ))));
        }
        let mut inner = Inner {
            data: dst,
            consensus_pos_idx: pos,
            consensus_digests: cd,
            batch_digests: bd,
            epoch_meta,
            index_invalidated: false,
            #[cfg(test)]
            fail_save_after_append: false,
            #[cfg(test)]
            panic_save_after_append: false,
            #[cfg(test)]
            batch_read_delay: None,
        };
        inner.persist().map_err(MigrateAbort::Fatal)?;
        #[cfg(test)]
        match FAIL_NEXT_MIGRATION_SEAL.with(|fail| fail.replace(None)) {
            Some(SealFault::Unsealed) => inner.data.poison(),
            Some(SealFault::Sync) => inner.data.fail_next_seal_sync_for_test(),
            None => {}
        }
        // Seal every backing file (msync + truncate-to-`end` + clean-close sentinel + fsync) and
        // fail on any step that failed: an unsealed copy must never replace the source.
        inner.seal().map_err(|e| {
            MigrateAbort::Fatal(PackError::PersistError(format!(
                "epoch {epoch}: the migrated v2 pack failed to seal ({e}); nothing was installed \
                 and the legacy pack is unchanged"
            )))
        })?;
        // A second check: read the staged pack back as `open_static` will.
        check_installed_pack_sealed(migrate_dir, epoch).map_err(|e| {
            // Descriptor or memory exhaustion says nothing about the staged files.
            if e.is_environmental() {
                return MigrateAbort::Fatal(e);
            }
            MigrateAbort::Fatal(PackError::PersistError(format!(
                "epoch {epoch}: the migrated v2 pack failed its seal check ({e}); nothing was \
                 installed and the legacy pack is unchanged"
            )))
        })?;
        Ok(count)
    }

    /// Walk the legacy `src` data log record-by-record, validating as it reads. When `dst` is
    /// `Some`, each record is re-appended to the fresh v2 log in header-first order (reordering a
    /// v0 batches-first log). When `dst` is `None` this only validates and counts (the dry-run
    /// path). Returns the number of outputs and the number and digest of the last one. See
    /// [`Self::migrate_consistent_end`] for `expect_complete`.
    fn migrate_copy(
        src: &Pack<PackRecord>,
        mut dst: Option<&mut Pack<PackRecord>>,
        version: u16,
        base_dir: &Path,
        data_file: &Path,
        epoch: Epoch,
        expect_complete: bool,
    ) -> Result<(u64, Option<ConsensusNumHash>), MigrateAbort> {
        // For a header-first (v1) log, compute the safe consistent end with the same WAL replay +
        // committed-data guards recovery uses: an unacked crash tail past `end` is dropped, but a
        // committed output is never silently lost. A v0 (batches-first) log cannot be replayed; it
        // is validated by the reordering walk below and any decode failure is reported as
        // corruption (every v0 pack on disk is a sealed, complete historic epoch). In either walk
        // a read the disk failed is not damage: it aborts with a read error and cuts nothing.
        let end = if version >= 1 {
            Self::migrate_consistent_end(src, base_dir, data_file, epoch, expect_complete)?
        } else {
            u64::MAX
        };
        if dst.is_some() && end < src.file_len() {
            warn!(
                target: "consensus::pack",
                epoch,
                dir = %base_dir.display(),
                dropped_bytes = src.file_len() - end,
                "legacy pack migration drops an unacked tail past the last complete output"
            );
        }
        let mut iter = src.raw_iter().map_err(|e| MigrateAbort::Fatal(DataFileOpen(e).into()))?;
        // The first record must be the epoch meta, and for this epoch: `open_static` refuses a meta
        // for another epoch, so migrating one would install a pack nothing can open.
        let meta_pos = iter.logical_position();
        match iter.next() {
            Some(Ok(PackRecord::EpochMeta(m))) => {
                if m.epoch != epoch {
                    return Err(MigrateAbort::Corrupt(format!(
                        "epoch {epoch}: the epoch meta is for epoch {}",
                        m.epoch
                    )));
                }
                if let Some(d) = dst.as_deref_mut() {
                    d.append(&PackRecord::EpochMeta(m))
                        .map_err(|e| MigrateAbort::Fatal(PackError::append_failed(e)))?;
                }
            }
            Some(Ok(_)) => {
                return Err(MigrateAbort::Corrupt(format!(
                    "epoch {epoch}: first record is not the epoch meta"
                )))
            }
            // A read the disk failed is not damage: cut nothing, report it as a read error.
            Some(Err(e)) if e.is_read_failure() => {
                return Err(MigrateAbort::Fatal(Self::read_failed(base_dir, meta_pos, &e)))
            }
            Some(Err(e)) => {
                return Err(MigrateAbort::Corrupt(format!(
                    "epoch {epoch}: epoch meta unreadable: {e}"
                )))
            }
            None => {
                return Err(MigrateAbort::Corrupt(format!(
                    "epoch {epoch}: empty pack (no epoch meta)"
                )))
            }
        }
        let mut last = None;
        let count = if version == 0 {
            Self::migrate_copy_v0(&mut iter, dst, base_dir, epoch, &mut last)
        } else {
            Self::migrate_copy_v1(&mut iter, dst, base_dir, end, epoch, &mut last)
        }?;
        // one digest per migration, of the last header only
        let last = match last {
            Some(PackRecord::Consensus(header)) => {
                Some(ConsensusNumHash::new(header.number, header.digest()))
            }
            _ => None,
        };
        Ok((count, last))
    }

    /// Compute the recoverable end of a header-first legacy log and reject any damage below the
    /// acked frontier (never a silent truncate of committed data). Mirrors
    /// [`Self::recover_pack`]'s pass-1 guards, plus a length-attestation seal test that stands
    /// in for the clean-close sentinel a pre-v2 pack never carried.
    ///
    /// `expect_complete` is the caller's knowledge that the log is complete: a past epoch (only a
    /// sealed past epoch is healed read-side, and `db migrate`/`db repair` pass it for every epoch
    /// below the newest) was finished before the next one began, so it can hold no unacked tail.
    /// A replay that stops short of its end is then damage to committed data even when the length
    /// attestation cannot be read (a missing or unopenable index). Only the writable door and the
    /// newest epoch pass `false`.
    fn migrate_consistent_end(
        src: &Pack<PackRecord>,
        base_dir: &Path,
        data_file: &Path,
        epoch: Epoch,
        expect_complete: bool,
    ) -> Result<u64, MigrateAbort> {
        // A pre-v2 pack has no clean-close sentinel, so `replay_wal` (which reads "sealed" from the
        // sentinel) treats every legacy log as unclean and would truncate a damaged tail. Recover
        // the real completeness signal the pre-mmap build used: the cross-file LENGTH
        // attestation. If the source's own indexes still attest data-len == last output_end
        // == both digest lengths, the pack is COMPLETE (sealed-equivalent), so a replay
        // that stops short of that end is at-rest corruption of committed data — never a
        // truncatable tail. When the attestation does not hold (a current epoch's unacked
        // crash tail, or lagging/damaged indexes) we fall back to the tail-truncation logic
        // below, gated by the commit marker / position-index guards.
        let logically_sealed = match Self::try_open_indexes(base_dir, src.header(), true) {
            Ok((mut pos, cd, bd)) => Self::files_consistent(src, &mut pos, &cd, &bd),
            Err(_) => false,
        };
        let end = match Self::replay_wal(src, base_dir, None) {
            Ok(end) => end,
            Err(PackError::CorruptPack(m)) => return Err(MigrateAbort::Corrupt(m)),
            Err(e) => return Err(MigrateAbort::Fatal(e)),
        };
        if logically_sealed && end < src.file_len() {
            return Err(MigrateAbort::Corrupt(format!(
                "epoch {epoch}: a complete (length-consistent) legacy pack replays only to {end} of \
                 {}; committed data is damaged, not a truncatable tail. {}",
                src.file_len(),
                lost_pack_remedy(format!("epoch-{epoch}"))
            )));
        }
        if expect_complete && end < src.file_len() {
            return Err(MigrateAbort::Corrupt(format!(
                "epoch {epoch}: the legacy pack of a past epoch replays only to {end} of {}; a past \
                 epoch is complete, so committed data is damaged, not a truncatable tail. {}",
                src.file_len(),
                lost_pack_remedy(format!("epoch-{epoch}"))
            )));
        }
        if let Some(committed_end) = src.committed_end() {
            if end < committed_end {
                return Err(MigrateAbort::Corrupt(format!(
                    "epoch {epoch}: the data log replays only to {end} but a durable commit marker \
                     attests {committed_end}; committed data is damaged. {}",
                    lost_pack_remedy(format!("epoch-{epoch}"))
                )));
            }
        }
        if attested_output_survives_past(data_file, epoch, end).map_err(MigrateAbort::Fatal)? {
            return Err(MigrateAbort::Corrupt(format!(
                "epoch {epoch}: a committed output starts past the recoverable end {end}; committed \
                 data is damaged. {}",
                lost_pack_remedy(format!("epoch-{epoch}"))
            )));
        }
        Ok(end)
    }

    /// Copy a header-first (v1) log up to `end`, output by output (`Consensus` header followed by
    /// the exact number of `Batch` records its sub-dag names). Records at/after `end` are the
    /// discarded unacked tail. `last` is set to each output's header record as it is copied.
    fn migrate_copy_v1(
        iter: &mut crate::archive::pack::RawIter<PackRecord>,
        mut dst: Option<&mut Pack<PackRecord>>,
        base_dir: &Path,
        end: u64,
        epoch: Epoch,
        last: &mut Option<PackRecord>,
    ) -> Result<u64, MigrateAbort> {
        let mut count = 0u64;
        loop {
            let header_pos = iter.logical_position();
            if header_pos >= end {
                break;
            }
            match iter.next() {
                None => break,
                Some(Ok(PackRecord::Consensus(header))) => {
                    let expected = Self::expected_batch_count(&header);
                    let record = PackRecord::Consensus(header);
                    if let Some(d) = dst.as_deref_mut() {
                        d.append(&record)
                            .map_err(|e| MigrateAbort::Fatal(PackError::append_failed(e)))?;
                    }
                    *last = Some(record);
                    for _ in 0..expected {
                        let batch_pos = iter.logical_position();
                        match iter.next() {
                            Some(Ok(PackRecord::Batch(batch))) => {
                                if let Some(d) = dst.as_deref_mut() {
                                    d.append(&PackRecord::Batch(batch)).map_err(|e| {
                                        MigrateAbort::Fatal(PackError::append_failed(e))
                                    })?;
                                }
                            }
                            Some(Ok(_)) => {
                                return Err(MigrateAbort::Corrupt(format!(
                                    "epoch {epoch}: output {count} expected a batch record"
                                )))
                            }
                            Some(Err(e)) if e.is_read_failure() => {
                                return Err(MigrateAbort::Fatal(Self::read_failed(
                                    base_dir, batch_pos, &e,
                                )))
                            }
                            Some(Err(e)) => {
                                return Err(MigrateAbort::Corrupt(format!(
                                    "epoch {epoch}: output {count} batch decode failed: {e}"
                                )))
                            }
                            None => {
                                return Err(MigrateAbort::Corrupt(format!(
                                    "epoch {epoch}: output {count} truncated before its batches"
                                )))
                            }
                        }
                    }
                    count += 1;
                }
                Some(Ok(_)) => {
                    return Err(MigrateAbort::Corrupt(format!(
                        "epoch {epoch}: unexpected record where a consensus header was expected"
                    )))
                }
                Some(Err(e)) if e.is_read_failure() => {
                    return Err(MigrateAbort::Fatal(Self::read_failed(base_dir, header_pos, &e)))
                }
                Some(Err(e)) => {
                    return Err(MigrateAbort::Corrupt(format!(
                        "epoch {epoch}: record decode failed: {e}"
                    )))
                }
            }
        }
        Ok(count)
    }

    /// Copy a v0 batches-first log, reordering each output into header-first form: batches are
    /// buffered until their `Consensus` header appears, then the header and its batches are
    /// appended. Any decode failure or a batch count that disagrees with the header is
    /// corruption; a read the disk failed is a [`PackError::ReadError`] (nothing is cut). `last`
    /// is set to each output's header record as it is copied.
    fn migrate_copy_v0(
        iter: &mut crate::archive::pack::RawIter<PackRecord>,
        mut dst: Option<&mut Pack<PackRecord>>,
        base_dir: &Path,
        epoch: Epoch,
        last: &mut Option<PackRecord>,
    ) -> Result<u64, MigrateAbort> {
        let mut count = 0u64;
        let mut pending: Vec<Batch> = Vec::new();
        loop {
            let pos = iter.logical_position();
            match iter.next() {
                None => {
                    if !pending.is_empty() {
                        return Err(MigrateAbort::Corrupt(format!(
                            "epoch {epoch}: {} trailing batch record(s) with no consensus header (v0)",
                            pending.len()
                        )));
                    }
                    break;
                }
                Some(Ok(PackRecord::Batch(batch))) => pending.push(batch),
                Some(Ok(PackRecord::Consensus(header))) => {
                    let expected = Self::expected_batch_count(&header);
                    if pending.len() != expected {
                        return Err(MigrateAbort::Corrupt(format!(
                            "epoch {epoch}: v0 output {count} has {} batch record(s) but its header \
                             names {expected}",
                            pending.len()
                        )));
                    }
                    let record = PackRecord::Consensus(header);
                    if let Some(d) = dst.as_deref_mut() {
                        d.append(&record)
                            .map_err(|e| MigrateAbort::Fatal(PackError::append_failed(e)))?;
                        for batch in pending.drain(..) {
                            d.append(&PackRecord::Batch(batch))
                                .map_err(|e| MigrateAbort::Fatal(PackError::append_failed(e)))?;
                        }
                    } else {
                        pending.clear();
                    }
                    *last = Some(record);
                    count += 1;
                }
                Some(Ok(PackRecord::EpochMeta(_))) => {
                    return Err(MigrateAbort::Corrupt(format!(
                        "epoch {epoch}: a second epoch-meta record (v0)"
                    )))
                }
                Some(Err(e)) if e.is_read_failure() => {
                    return Err(MigrateAbort::Fatal(Self::read_failed(base_dir, pos, &e)))
                }
                Some(Err(e)) => {
                    return Err(MigrateAbort::Corrupt(format!(
                        "epoch {epoch}: v0 record decode failed: {e}"
                    )))
                }
            }
        }
        Ok(count)
    }

    /// Atomically install a freshly-built `epoch-{epoch}.migrating` dir at `epochs_dir`, replacing
    /// the live `epoch-{epoch}` via rename-aside: the old dir is moved to `epoch-{epoch}.replaced`
    /// and only removed after the new one is renamed in and the parent is fsync'd. On a rename
    /// failure the old dir is restored. A crash mid-swap leaves a `*.replaced` (and possibly the
    /// `*.migrating`) dir that startup cleanup sweeps. Mirrors
    /// `ConsensusStore::install_imported_epoch_dir`. A failed install removes `migrate_dir` (if it
    /// was not renamed in), so a full v2 copy of the epoch is not left behind.
    fn install_migrated_dir(
        epochs_dir: &Path,
        epoch: Epoch,
        migrate_dir: &Path,
    ) -> Result<(), PackError> {
        let base_dir = epochs_dir.join(format!("epoch-{epoch}"));
        let aside = epochs_dir.join(format!("epoch-{epoch}.replaced"));
        if let Err(e) = install_dir_rename_aside(epochs_dir, &base_dir, &aside, migrate_dir) {
            let _ = std::fs::remove_dir_all(migrate_dir);
            return Err(e.into());
        }
        Ok(())
    }

    /// Prefix of the directory, inside an epoch dir, where a read-side index rebuild is staged
    /// before it replaces the live index directories. Each build stages in its own directory
    /// ([`Self::heal_staging_name`]), so no build can touch (or remove) another build's staging.
    const REINDEX_DIR: &str = ".reindex";

    /// A staging directory name unique to one heal build: `{prefix}-{n}` from a process-wide
    /// counter (with `suffix` appended). Staging is swept at startup by prefix/suffix, so what a
    /// crash left mid-build or mid-install is removed on the next start.
    fn heal_staging_name(prefix: &str, suffix: &str) -> String {
        static HEAL_BUILD_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = HEAL_BUILD_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        format!("{prefix}-{n}{suffix}")
    }
    /// Directory, inside an epoch dir, where the replaced index directories are parked during a
    /// read-side index swap.
    const REINDEX_OLD_DIR: &str = ".reindex-old";

    /// Suffix of the side directory ([`Self::heal_staging_name`] under [`Self::REINDEX_DIR`]) where
    /// [`Self::recover_pack`] rebuilds the indexes before it swaps them in.
    const RECOVER_SUFFIX: &str = ".recover";

    /// The derived index directories of an epoch pack.
    const INDEX_DIRS: [&str; 3] =
        [Self::CONSENSUS_POS_NAME, Self::CONSENSUS_HASH_NAME, Self::BATCH_HASH_NAME];

    /// Rebuild a cleanly sealed v2 pack's derived indexes from its WAL into [`Self::REINDEX_DIR`]
    /// inside `base_dir`, opening the data log READ-ONLY, and return that directory. The live
    /// index directories are untouched until [`Self::install_static_indexes`].
    ///
    /// The WAL is validated on its own first (`replay_wal` pass 1, nothing written); a sealed log
    /// with any tear is `CorruptPack`. The fresh indexes are synced and sealed before returning.
    ///
    /// A log whose leading record is not this epoch's meta is `CorruptPack` too: `open_static`
    /// refuses it whatever its indexes, so a rebuild would "succeed" while the reopen kept failing,
    /// and every read would rebuild again instead of backing off.
    fn build_static_indexes(
        base_dir: &Path,
        data_file: &Path,
        epoch: Epoch,
    ) -> Result<PathBuf, PackError> {
        let data = open_data_read_only(data_file, epoch)?;
        if data.opened_unclean() || data.version() < SENTINEL_MIN_VERSION {
            return Err(Self::corrupt_pack(base_dir));
        }
        if !matches!(
            data.fetch(DATA_HEADER_BYTES as u64),
            Ok(PackRecord::EpochMeta(meta)) if meta.epoch == epoch
        ) {
            return Err(Self::corrupt_pack(base_dir));
        }
        let side = base_dir.join(Self::heal_staging_name(Self::REINDEX_DIR, ""));
        create_dir_synced(&side)?;
        let built = Self::rebuild_indexes_into(&data, base_dir, &side);
        if built.is_err() {
            let _ = std::fs::remove_dir_all(&side);
        }
        built.map(|()| side)
    }

    /// Replay the (read-only) `data` log of the pack in `base_dir` into fresh indexes created under
    /// `side`, then sync and seal them. See [`Self::build_static_indexes`].
    fn rebuild_indexes_into(
        data: &Pack<PackRecord>,
        base_dir: &Path,
        side: &Path,
    ) -> Result<(), PackError> {
        let end = Self::replay_wal(data, base_dir, None)?;
        if end != data.file_len() {
            return Err(Self::corrupt_pack(base_dir));
        }
        let (consensus_pos_idx, consensus_digests, batch_digests) =
            Self::replay_into(data, base_dir, side, end)?;
        #[cfg(test)]
        let mut consensus_pos_idx = consensus_pos_idx;
        // Seal the freshly created indexes (clean-close sentinel + fsync) and fail on any step
        // that failed, before the heal can be installed: an unsealed rebuild would leave the epoch
        // failing `open_static`, and a heal reported as done is not backed off, so every read
        // would rebuild it again.
        #[cfg(test)]
        match FAIL_NEXT_HEAL_SEAL.with(|fail| fail.replace(None)) {
            Some(SealFault::Unsealed) => {
                // Never sealed: skip its seal and its `Drop` (the mapping leaks; test only), so
                // only the read-back below can see it.
                std::mem::forget(consensus_pos_idx);
                drop((consensus_digests, batch_digests));
                return Self::check_sealed(data, base_dir, side);
            }
            Some(SealFault::Sync) => consensus_pos_idx.fail_next_seal_sync_for_test(),
            None => {}
        }
        Self::seal_indexes(consensus_pos_idx, consensus_digests, batch_digests)?;
        // A second check: read them back sealed as `open_static` will.
        Self::check_sealed(data, base_dir, side)?;
        Self::fsync_index_dirs(side)
    }

    /// Replay `data`, the log of the pack in `base_dir`, into fresh indexes created under `side`,
    /// and sync them with their digest markers at `end`. `end` is where the caller's validating
    /// replay (pass 1) stopped; the log is unchanged since, so a replay that stops anywhere else
    /// read the same bytes differently and is refused ([`PackError::ReadError`]). The indexes are
    /// returned open, for the caller to seal.
    fn replay_into(
        data: &Pack<PackRecord>,
        base_dir: &Path,
        side: &Path,
        end: u64,
    ) -> Result<(PositionIndex<IndexPositions>, HdxIndex, HdxIndex), PackError> {
        let mut consensus_pos_idx = Self::open_pdx_file(side, data.header(), false)?;
        let (mut consensus_digests, mut batch_digests) =
            Self::open_digest_indexes(side, data.header(), false)?;
        let rebuilt_end = Self::replay_wal(
            data,
            base_dir,
            Some((&mut consensus_pos_idx, &mut consensus_digests, &mut batch_digests)),
        )?;
        if rebuilt_end != end {
            return Err(PackError::ReadError(format!(
                "epoch pack {}: two replays of its unchanged data log disagreed (complete outputs \
                 end at {end}, then at {rebuilt_end}); nothing was cut and its indexes were left as \
                 they were. Check the device, then restart",
                base_dir.display(),
            )));
        }
        consensus_digests.set_data_file_length(end);
        batch_digests.set_data_file_length(end);
        consensus_pos_idx.sync().map_err(PackError::persist_failed)?;
        consensus_digests.sync().map_err(PackError::persist_failed)?;
        batch_digests.sync().map_err(PackError::persist_failed)?;
        Ok((consensus_pos_idx, consensus_digests, batch_digests))
    }

    /// Fsync the index directories under `side` and `side` itself, so the files rebuilt there are
    /// durable before they are renamed into place.
    fn fsync_index_dirs(side: &Path) -> Result<(), PackError> {
        for name in Self::INDEX_DIRS {
            fsync_directory(&side.join(name))?;
        }
        fsync_directory(side)?;
        Ok(())
    }

    /// Pass 2 of [`Self::recover_pack`]: rebuild the indexes of the pack in `base_dir` from its
    /// log up to `consistent_end` (where pass 1 stopped) into `side` ([`Self::replay_into`]), and
    /// seal them. The live indexes are not touched.
    fn rebuild_recovered_indexes(
        data: &Pack<PackRecord>,
        base_dir: &Path,
        side: &Path,
        consistent_end: u64,
    ) -> Result<(), PackError> {
        let (consensus_pos_idx, consensus_digests, batch_digests) =
            Self::replay_into(data, base_dir, side, consistent_end)?;
        #[cfg(test)]
        let mut consensus_pos_idx = consensus_pos_idx;
        #[cfg(test)]
        if FAIL_NEXT_RECOVERY_SEAL.with(|fail| fail.replace(false)) {
            consensus_pos_idx.fail_next_seal_sync_for_test();
        }
        Self::seal_indexes(consensus_pos_idx, consensus_digests, batch_digests)?;
        Self::fsync_index_dirs(side)
    }

    /// Swap the indexes [`Self::recover_pack`] rebuilt in `side` in for the live ones of the pack
    /// in `base_dir` (whose handles the caller has dropped). Each digest index directory goes by
    /// rename-aside: the live one is moved into `side`, the rebuilt one renamed into place. The
    /// position index file goes last, by one rename over the live file, so at every crash point
    /// `idx/` holds either the old index or the rebuilt one, never neither: the next recovery
    /// always has the attestation to check its cut against. Then the directories are fsync'd.
    ///
    /// A crash or failure mid-swap leaves a digest index directory missing, which the next open
    /// creates empty and recovery rebuilds (the data log is still unclean, as nothing was cut
    /// yet). The caller removes `side`, with whatever was moved aside into it, whatever the
    /// outcome; a leftover from a killed recovery is removed by the next recovery
    /// ([`Self::remove_stale_recovery_dirs`]) and by the startup sweep.
    fn install_recovered_indexes(base_dir: &Path, side: &Path) -> Result<(), PackError> {
        for name in [Self::CONSENSUS_HASH_NAME, Self::BATCH_HASH_NAME] {
            let live = base_dir.join(name);
            if live.exists() {
                std::fs::rename(&live, side.join(format!("{name}.old")))?;
            }
            install_rename(&side.join(name), &live)?;
        }
        fsync_directory(base_dir)?;
        let pos_dir = base_dir.join(Self::CONSENSUS_POS_NAME);
        create_dir_synced(&pos_dir)?;
        install_rename(
            &side.join(Self::CONSENSUS_POS_NAME).join(Self::CONSENSUS_POS_FILE),
            &pos_dir.join(Self::CONSENSUS_POS_FILE),
        )?;
        fsync_directory(&pos_dir)?;
        Ok(())
    }

    /// Remove what a killed [`Self::recover_pack`] left in `base_dir`: its side directories
    /// (`{REINDEX_DIR}-{n}{RECOVER_SUFFIX}`). Only a writable open recovers, and it holds the pack
    /// alone, so any such directory is a dead recovery's. A failed removal is an error: a build
    /// numbered like a leftover would otherwise find its stale files.
    fn remove_stale_recovery_dirs(base_dir: &Path) -> Result<(), PackError> {
        let entries = match std::fs::read_dir(base_dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        for entry in entries {
            let entry = entry?;
            let stale = entry.file_name().to_str().is_some_and(|name| {
                name.starts_with(Self::REINDEX_DIR) && name.ends_with(Self::RECOVER_SUFFIX)
            });
            if stale {
                match std::fs::remove_dir_all(entry.path()) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(())
    }

    /// Swap indexes rebuilt by [`Self::build_static_indexes`] (in `side`) in for the live index
    /// directories of the pack in `base_dir`: the live ones are moved into
    /// [`Self::REINDEX_OLD_DIR`], the rebuilt ones renamed into place, and the epoch dir fsync'd.
    /// Renames only: nothing is truncated in place, so a reader still mapping an old index keeps
    /// a valid (unlinked) mapping, and the data log is never touched. A crash mid-swap leaves index
    /// directories missing, which the next read rebuilds again. The position index is moved out
    /// last and back in first, so no crash point leaves it the only missing directory (a fresh,
    /// empty position index beside intact digest indexes is the one shape the writable open must
    /// recognise as lost rather than new; the digest markers are what force that rebuild).
    ///
    /// `side` and the parked directories are removed whatever the outcome: a failed swap leaves
    /// the same shape a crash mid-swap does (index directories missing, rebuilt by the next read),
    /// never a rebuilt copy left on disk until the next startup sweep.
    fn install_static_indexes(base_dir: &Path, side: &Path) -> Result<(), PackError> {
        let old = base_dir.join(Self::REINDEX_OLD_DIR);
        let swapped = (|| -> Result<(), PackError> {
            let _ = std::fs::remove_dir_all(&old);
            create_dir_synced(&old)?;
            for name in Self::INDEX_DIRS.iter().rev() {
                let live = base_dir.join(name);
                if live.exists() {
                    std::fs::rename(&live, old.join(name))?;
                }
            }
            for name in Self::INDEX_DIRS {
                install_rename(&side.join(name), &base_dir.join(name))?;
            }
            fsync_directory(base_dir)?;
            Ok(())
        })();
        let _ = std::fs::remove_dir_all(&old);
        let _ = std::fs::remove_dir_all(side);
        swapped
    }

    /// Return the version of the underlying data pack file.
    fn version(&self) -> u16 {
        self.data.version()
    }

    /// Open a PDX index file and return the open index.
    fn open_pdx_file<P: AsRef<Path>, T: PosIndexValue>(
        dir: P,
        data_header: &DataHeader,
        read_only: bool,
    ) -> Result<PositionIndex<T>, PackError> {
        let base_dir = dir.as_ref().join(Self::CONSENSUS_POS_NAME);
        let consensus_pos_idx = PositionIndex::open_pdx_file(
            &base_dir,
            data_header,
            Self::CONSENSUS_POS_FILE,
            read_only,
        )
        .map_err(OpenError::IndexFileOpen)?;
        Ok(consensus_pos_idx)
    }

    /// Open (creating if empty) both of an epoch's digest indexes, returning
    /// `(consensus_digests, batch_digests)`. The digest index is always the cache-free,
    /// memory-mapped [`HdxIndex`].
    fn open_digest_indexes(
        base_dir: &Path,
        data_header: &DataHeader,
        read_only: bool,
    ) -> Result<(HdxIndex, HdxIndex), PackError> {
        let consensus_digests =
            Self::open_hdx(base_dir, Self::CONSENSUS_HASH_NAME, data_header, read_only)?;
        let batch_digests =
            Self::open_hdx(base_dir, Self::BATCH_HASH_NAME, data_header, read_only)?;
        Ok((consensus_digests, batch_digests))
    }

    /// Open (creating if empty and writable) one digest index, in directory `name` under
    /// `base_dir`.
    fn open_hdx(
        base_dir: &Path,
        name: &str,
        data_header: &DataHeader,
        read_only: bool,
    ) -> Result<HdxIndex, PackError> {
        Ok(HdxIndex::open_hdx_file(
            base_dir.join(name),
            data_header,
            BuildHasherDefault::<FxHasher>::default(),
            read_only,
        )
        .map_err(OpenError::IndexFileOpen)?)
    }

    /// Open all three of an epoch's indexes for append, discarding (and recreating empty) any one
    /// whose contents are broken so the caller's [`Self::recover_pack`] rebuilds it from the data
    /// log.
    ///
    /// The data log is the source of truth and the indexes are always reconstructable from it, so
    /// an index that exists but will not open (a corrupt or short header, or a version/uid/
    /// geometry/hasher mismatch) must not abort the open (INV3). Only the index that failed is
    /// discarded: in particular a readable position index survives, and with it the attested
    /// output boundaries `recover_pack` uses to tell a torn tail from damage to acked data
    /// ([`Self::attested_record_survives`]). A failure that says nothing about the index's contents
    /// — the environment rather than the file, e.g. descriptor or memory exhaustion or a permission
    /// error, or a read the disk failed — is returned instead of discarding an index that may be
    /// intact.
    fn open_indexes_for_append(
        base_dir: &Path,
        data_header: &DataHeader,
    ) -> Result<(PositionIndex<IndexPositions>, HdxIndex, HdxIndex), PackError> {
        let mut discarded = false;
        let consensus_pos_idx = Self::open_index_for_append(
            base_dir,
            Self::CONSENSUS_POS_NAME,
            &mut discarded,
            || Self::open_pdx_file(base_dir, data_header, false),
        )?;
        let mut consensus_digests = Self::open_index_for_append(
            base_dir,
            Self::CONSENSUS_HASH_NAME,
            &mut discarded,
            || Self::open_hdx(base_dir, Self::CONSENSUS_HASH_NAME, data_header, false),
        )?;
        let mut batch_digests =
            Self::open_index_for_append(base_dir, Self::BATCH_HASH_NAME, &mut discarded, || {
                Self::open_hdx(base_dir, Self::BATCH_HASH_NAME, data_header, false)
            })?;
        if discarded {
            // A discarded index comes back empty while the survivors still attest the whole log,
            // which `files_consistent` could accept (e.g. an empty position index next to intact
            // digest indexes). Invalidate the digest commit markers — `0` never equals a real data
            // length — so `recover_pack` rebuilds every index from the WAL.
            consensus_digests.set_data_file_length(0);
            batch_digests.set_data_file_length(0);
        }
        Ok((consensus_pos_idx, consensus_digests, batch_digests))
    }

    /// Open one index for append via `open`; if its contents are broken, remove its directory
    /// `name` under `base_dir`, open it again empty, and set `discarded`. See
    /// [`Self::open_indexes_for_append`]. An environmental failure is returned as it is, and a
    /// read the disk failed ([`PackError::index_read_failure`]) as a [`PackError::ReadError`]:
    /// neither says anything about the index's contents, and discarding the position index would
    /// throw away the attestation `recover_pack` needs before it may cut the log.
    fn open_index_for_append<T>(
        base_dir: &Path,
        name: &str,
        discarded: &mut bool,
        open: impl Fn() -> Result<T, PackError>,
    ) -> Result<T, PackError> {
        #[cfg(test)]
        if ENVIRONMENTAL_NEXT_INDEX_OPEN.with(|fail| fail.replace(false)) {
            return Err(PackError::Open(Arc::new(OpenError::IndexFileOpen(LoadHeaderError::IO(
                io::Error::from_raw_os_error(libc::EMFILE),
            )))));
        }
        match open() {
            Ok(index) => Ok(index),
            Err(e) if e.is_environmental_index_error() => Err(e),
            Err(e) => {
                if let Some(cause) = e.index_read_failure() {
                    return Err(Self::index_read_failed(base_dir, &base_dir.join(name), cause));
                }
                *discarded = true;
                warn!(
                    target: "consensus::pack",
                    "epoch pack {} index `{name}` failed to open ({e}); discarding it to rebuild \
                     from the data log",
                    base_dir.display(),
                );
                match std::fs::remove_dir_all(base_dir.join(name)) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                open()
            }
        }
    }

    /// The check of [`check_installed_pack_sealed`] for the read-only `data` log of the pack in
    /// `base_dir`, against the indexes in `index_dir` (the same directory, or the side directory a
    /// heal rebuilt them in).
    fn check_sealed(
        data: &Pack<PackRecord>,
        base_dir: &Path,
        index_dir: &Path,
    ) -> Result<(), PackError> {
        let not_sealed = |why: &dyn Display| {
            PackError::PersistError(format!(
                "epoch pack {}: its files did not seal cleanly ({why}); a sync, truncate or \
                 sentinel write failed when they were closed",
                base_dir.display()
            ))
        };
        let (mut pos, cd, bd) = match Self::try_open_indexes(index_dir, data.header(), true) {
            Ok(indexes) => indexes,
            // Descriptor or memory exhaustion says nothing about the files.
            Err(e) if e.is_environmental_index_error() => return Err(e),
            // An unsealed index can fail to open at all (its padding is not trimmed).
            Err(e) => return Err(not_sealed(&e)),
        };
        if Self::files_consistent(data, &mut pos, &cd, &bd) {
            return Ok(());
        }
        Err(not_sealed(&"a file lacks its clean-close sentinel or the lengths disagree"))
    }

    /// Open all three indexes, creating any that are missing when writable and returning an error
    /// if an existing index will not open. The fallible counterpart to
    /// [`Self::open_indexes_for_append`]'s discard-and-rebuild fallback (also used to reopen the
    /// freshly emptied index after [`Self::open_index_for_append`] wipes it) and to
    /// [`Self::open_indexes_static`]'s read-only door.
    fn try_open_indexes(
        base_dir: &Path,
        data_header: &DataHeader,
        read_only: bool,
    ) -> Result<(PositionIndex<IndexPositions>, HdxIndex, HdxIndex), PackError> {
        let consensus_pos_idx = Self::open_pdx_file(base_dir, data_header, read_only)?;
        let (consensus_digests, batch_digests) =
            Self::open_digest_indexes(base_dir, data_header, read_only)?;
        Ok((consensus_pos_idx, consensus_digests, batch_digests))
    }

    /// Open all three of a *sealed* epoch's indexes read-only. A read-only door cannot rebuild an
    /// index (see the `open_static` contract), so a damaged one is terminal -- but it is surfaced
    /// with the actionable [`Self::corrupt_static_index`] remediation rather than a bare
    /// `LoadHeaderError`. A genuinely *absent* index file keeps its `NotFound` classification (a
    /// clean miss) so [`PackError::is_missing_static_files`] still holds for the staging-window
    /// race.
    fn open_indexes_static(
        base_dir: &Path,
        epoch: Epoch,
        data_header: &DataHeader,
    ) -> Result<(PositionIndex<IndexPositions>, HdxIndex, HdxIndex), PackError> {
        match Self::try_open_indexes(base_dir, data_header, true) {
            Ok(indexes) => Ok(indexes),
            Err(e) if e.is_missing_static_files() => Err(e),
            Err(e) => Err(Self::corrupt_static_index(base_dir, epoch, &e)),
        }
    }

    /// Opens a new epoch pack for append.  Will create a new set of epoch static
    /// files to write consensus output into if they do not exist.
    ///
    /// A data file holding record bytes must begin with a readable [`EpochMeta`] matching this
    /// epoch.  An unreadable first record fails the open (an invalid pack) rather than repairing
    /// it: the meta is committed the instant it is written (msync'd, its size extension fsync'd),
    /// so a valid pack always has a durable meta and a torn/missing meta is not a recoverable
    /// state. A header-only file (no meta yet) is initialized by writing and committing the meta.
    ///
    /// "Matching" is decided by [`EpochMeta::authenticated_mismatch`] against the meta derived from
    /// `previous_epoch` and `committee`, and covers only the six fields [`verify_epoch_meta`]
    /// authenticates on import: the record's and its committee's epoch, the start consensus number,
    /// the genesis execution and consensus states, and the committee's BLS key set. The key set is
    /// compared against `committee`'s, not against `previous_epoch.next_committee` as import does,
    /// because `new_epoch` does not guarantee the two sets are equal. The rest of the on-disk
    /// committee is the serving peer's copy when the epoch was imported, so it is not compared. A
    /// mismatch fails the open before any meta is written or index opened; on success this open
    /// carries the chain-derived meta, never the one read from disk, though a later
    /// [`Self::open_append_exists`] or [`Self::open_static`] of the epoch loads the on-disk one.
    fn open_append<P: AsRef<Path>>(
        path: P,
        previous_epoch: &EpochRecord,
        committee: Committee,
        version: u16,
    ) -> Result<Self, PackError> {
        let epoch = committee.epoch();
        let base_dir = path.as_ref().join(format!("epoch-{epoch}"));
        create_dir_synced(&base_dir)?;
        let pack_file = base_dir.join(Self::DATA_NAME);
        let mut have_pack = std::fs::exists(&pack_file).unwrap_or_default();
        // Migrate a pre-sentinel legacy pack up to v2 before we ever write to it (one holding only
        // its header is started afresh instead). Skipped when the caller explicitly requests a
        // legacy `version` (the test helper that *creates* v0/v1 packs); production always requests
        // `PACK_VERSION`.
        if have_pack && version >= SENTINEL_MIN_VERSION {
            if Self::remove_header_only_legacy(&base_dir, epoch)? {
                have_pack = false;
            } else {
                Self::migrate_legacy_if_needed(path.as_ref(), epoch)?;
            }
        }
        let mut data: Pack<PackRecord> =
            Pack::open(&pack_file, epoch as u64, false, PackCompression::ZStd, version)?;
        if version >= SENTINEL_MIN_VERSION {
            Self::refuse_unmigrated_legacy(&data)?;
        }
        let epoch_meta = EpochMeta {
            epoch,
            committee,
            start_consensus_number: epoch_start_consensus_number(epoch, previous_epoch),
            genesis_exec_state: previous_epoch.final_state,
            genesis_consensus: previous_epoch.final_consensus,
        };

        // Set by the header-only branch, which writes a fresh meta at the data header.  The pack is
        // then byte-for-byte a freshly created one, so it needs the same index initialization.
        let mut wrote_fresh_meta = false;

        // Detect a present meta by the first record's 4-byte length prefix, NOT by the file length.
        // A crash between the header write and the first meta append leaves an unclean file grown
        // to its mmap capacity and zero-padded: `file_len()` (physical) would then exceed
        // the header even though no meta was ever written, and a plain length check
        // mistakes that padding for a torn meta and fatally rejects a pack that only needs
        // its meta initialized. A real record's length prefix is non-zero and
        // `record_present_at` reads it within the logical bounds, so a cleanly-sealed
        // header-only file (end == header) reports "no meta" too.
        let pack_len = data.file_len();
        if data.record_present_at(DATA_HEADER_BYTES as u64) {
            match data.fetch(DATA_HEADER_BYTES as u64) {
                Ok(record) => {
                    let meta = record.into_epoch()?;
                    // an imported pack stores the serving peer's committee, authenticated only by
                    // its bls key set, so a full comparison would refuse a correctly imported
                    // epoch. the opened pack keeps the chain-derived `epoch_meta` either way.
                    if let Some(mismatch) = epoch_meta.authenticated_mismatch(&meta) {
                        return Err(PackError::InvalidEpoch(
                            epoch,
                            format!("open append has unexpected meta data: {mismatch}"),
                        ));
                    }
                }
                Err(e) => {
                    // A data file holding record bytes must begin with a readable meta. An
                    // unreadable first record is an invalid pack: recovery (`recover_pack`) only
                    // trims the torn tail, and any records behind the meta stay addressable through
                    // the indexes, so nothing here can safely repair it. The meta is committed the
                    // moment it is written (below and in `stream_import`), so a torn meta is not a
                    // normal state -- fail rather than rewrite it.
                    return Err(PackError::EpochLoad(format!(
                        "epoch {epoch} pack {} ({pack_len} bytes): first record (the epoch \
                         meta) is unreadable: {e}. The pack cannot be opened by any path. \
                         Inspect it with `telcoin-network db validate {}`; if it holds no \
                         output worth recovering, stop the node and remove that one \
                         `epoch-{epoch}` directory so the epoch is rebuilt on restart. Do NOT \
                         delete the chain-data directories (`db`, `static_files`, \
                         `consensus-db`)",
                        pack_file.display(),
                        base_dir.display(),
                    )));
                }
            }
        } else {
            // `record_present_at` is false: the meta's 4-byte length prefix reads as zero. That is
            // the shape of a brand-new or header-only file -- but it is ALSO the shape of an
            // occupied pack whose meta length-prefix was corrupted to zero, where the meta payload
            // and every committed output still sit past the header as non-zero bytes. Truncating to
            // the header (below) would silently erase them, so first prove the region past the
            // header is genuinely empty. Any content there means a real (if now unreadable) meta
            // over live data: reject and preserve the pack -- the same fail-closed treatment as
            // `open_append_exists` and the torn-prefix path above -- rather than re-initialize.
            if data.any_content_after(DATA_HEADER_BYTES as u64) {
                return Err(PackError::EpochLoad(format!(
                    "epoch {epoch} pack {} ({pack_len} bytes): the epoch meta's length prefix is \
                     zeroed but committed data remains past the header -- refusing to \
                     re-initialize, which would erase it. Inspect it with `telcoin-network db \
                     validate {}`. {}",
                    pack_file.display(),
                    base_dir.display(),
                    lost_pack_remedy(base_dir.display()),
                )));
            }
            // Genuinely header-only: brand new, or a crash landed between the header write and the
            // meta append.  A crash can leave the file grown to its mmap capacity and zero-padded
            // past the header, so roll the logical end back to exactly the header first -- the meta
            // must be the first record at DATA_HEADER_BYTES, never after the padding. Commit
            // immediately so the header+meta prefix is durable before we return: a valid pack
            // always has a durable meta, which is what lets the torn-meta path above
            // fail instead of repair.
            if pack_len > DATA_HEADER_BYTES as u64 {
                data.rewind_to(DATA_HEADER_BYTES as u64);
            }
            data.append(&PackRecord::EpochMeta(epoch_meta.clone()))
                .map_err(PackError::append_failed)?;
            data.commit().map_err(PackError::persist_failed)?;
            wrote_fresh_meta = true;
        }
        // The data file and its epoch meta are now established and durable -- the parts that are
        // not repairable. Only now open the indexes, rebuilding all of them from the data log if
        // any is broken, so a damaged index can never abort the open (a failed read of one does:
        // see `open_index_for_append`).
        let (consensus_pos_idx, mut consensus_digests, mut batch_digests) =
            Self::open_indexes_for_append(&base_dir, data.header())?;
        if !have_pack || wrote_fresh_meta {
            // A new DB, or a header-only file that just had its meta written, needs the index file
            // lengths initialized to the current data length. A header-only reopen counts as new:
            // the indexes may carry a stale length, and leaving that would make recovery truncate
            // the meta we just wrote back down to it -- returning a live pack with a torn meta.
            let len = data.file_len();
            consensus_digests.set_data_file_length(len);
            batch_digests.set_data_file_length(len);
        }
        // Rebuild the indexes from the data-log WAL and truncate any torn tail record.
        let (consensus_pos_idx, consensus_digests, batch_digests) = Self::recover_pack(
            &mut data,
            &base_dir,
            consensus_pos_idx,
            consensus_digests,
            batch_digests,
        )?;
        Ok(Self {
            data,
            consensus_digests,
            consensus_pos_idx,
            batch_digests,
            epoch_meta,
            index_invalidated: false,
            #[cfg(test)]
            fail_save_after_append: false,
            #[cfg(test)]
            panic_save_after_append: false,
            #[cfg(test)]
            batch_read_delay: None,
        })
    }

    /// Open up the files for previous epoch in append mode.  Will fail if files do not exist.
    fn open_append_exists<P: AsRef<Path>>(path: P, epoch: Epoch) -> Result<Self, PackError> {
        let base_dir = path.as_ref().join(format!("epoch-{epoch}"));
        let pack_file = base_dir.join(Self::DATA_NAME);

        // This door opens an epoch that must already exist; it must not create anything. A
        // read-write `Pack::open` would create the data file if it were missing (leaving a stray
        // empty file and a misleading "meta unreadable" error), so fail up front with a
        // NotFound-classified error that `PackError::is_missing_static_files` recognizes as a clean
        // miss.
        if !std::fs::exists(&pack_file).unwrap_or(false) {
            return Err(PackError::Open(Arc::new(DataFileOpen(LoadHeaderError::IO(
                io::Error::new(io::ErrorKind::NotFound, pack_file.display().to_string()),
            )))));
        }

        // v2 is the only writable format: migrate a pre-sentinel legacy pack up before opening it
        // for append (this door reopens an existing epoch, so it is the path a node takes
        // to continue writing a current epoch that was last written by a pre-mmap build).
        Self::migrate_legacy_if_needed(path.as_ref(), epoch)?;

        let mut data = Pack::<PackRecord>::open(
            &pack_file,
            epoch as u64,
            false,
            PackCompression::ZStd,
            PACK_VERSION,
        )?;
        Self::refuse_unmigrated_legacy(&data)?;
        // This door does not create the epoch directory, so the hint must not suggest removing it
        // (that would leave the node unable to start); it points at `db validate` only.
        let epoch_meta = data
            .fetch(DATA_HEADER_BYTES as u64)
            .map_err(|e| {
                PackError::EpochLoad(format!(
                    "epoch {epoch} pack {}: first record (the epoch meta) is unreadable: {e}. \
                     Inspect it with `telcoin-network db validate {}`. Do NOT delete the \
                     chain-data directories (`db`, `static_files`, `consensus-db`)",
                    pack_file.display(),
                    base_dir.display(),
                ))
            })?
            .into_epoch()?;
        // The meta's own epoch must match the directory it was loaded from. This is bound
        // implicitly by the data-header uid (`gen_uid(epoch)`, checked in `Pack::open`); assert it
        // explicitly so a future change to that derivation cannot silently let a mislabeled meta
        // drive `save_consensus_output`/range checks under the wrong epoch.
        if epoch_meta.epoch != epoch {
            return Err(PackError::InvalidEpoch(
                epoch,
                format!(
                    "on-disk epoch meta is for epoch {} but opened as {epoch}",
                    epoch_meta.epoch
                ),
            ));
        }
        // The data file and its epoch meta are established. Open the indexes, rebuilding all of
        // them from the data log if any is broken so an index problem can never abort the
        // open.
        let (consensus_pos_idx, consensus_digests, batch_digests) =
            Self::open_indexes_for_append(&base_dir, data.header())?;

        // Rebuild the indexes from the data-log WAL and truncate any torn tail record.
        let (consensus_pos_idx, consensus_digests, batch_digests) = Self::recover_pack(
            &mut data,
            &base_dir,
            consensus_pos_idx,
            consensus_digests,
            batch_digests,
        )?;
        Ok(Self {
            data,
            consensus_digests,
            consensus_pos_idx,
            batch_digests,
            epoch_meta,
            index_invalidated: false,
            #[cfg(test)]
            fail_save_after_append: false,
            #[cfg(test)]
            panic_save_after_append: false,
            #[cfg(test)]
            batch_read_delay: None,
        })
    }

    /// Open up the static files for previous epoch.  These will be read only.
    fn open_static<P: AsRef<Path>>(path: P, epoch: Epoch) -> Result<Self, PackError> {
        let base_dir = path.as_ref().join(format!("epoch-{epoch}"));
        let pack_file = base_dir.join(Self::DATA_NAME);

        let mut data = Pack::<PackRecord>::open(
            &pack_file,
            epoch as u64,
            true,
            PackCompression::ZStd,
            PACK_VERSION,
        )?;
        let epoch_meta = data
            .fetch(DATA_HEADER_BYTES as u64)
            .map_err(|e| {
                PackError::EpochLoad(format!(
                    "epoch {epoch} pack {}: first record (the epoch meta) is unreadable: {e}. \
                     Inspect it with `telcoin-network db validate {}`. Do NOT delete the \
                     chain-data directories (`db`, `static_files`, `consensus-db`)",
                    pack_file.display(),
                    base_dir.display(),
                ))
            })?
            .into_epoch()?;
        // See `open_append_exists`: the meta's epoch is bound implicitly by the data-header uid;
        // assert it explicitly here too.
        if epoch_meta.epoch != epoch {
            return Err(PackError::InvalidEpoch(
                epoch,
                format!(
                    "on-disk epoch meta is for epoch {} but opened as {epoch}",
                    epoch_meta.epoch
                ),
            ));
        }
        // Read-only: a damaged index is terminal (this door cannot rebuild it), but surface the
        // actionable remediation instead of a bare LoadHeaderError; a missing index stays a clean
        // miss.
        let (mut consensus_pos_idx, consensus_digests, batch_digests) =
            Self::open_indexes_static(&base_dir, epoch, data.header())?;

        if !Self::files_consistent(
            &data,
            &mut consensus_pos_idx,
            &consensus_digests,
            &batch_digests,
        ) {
            // Corrupt static file is bad (damaged at rest?), produce an error. Read-only opens do
            // not heal, so this is terminal. When it is the position index's own last entry that
            // fails its CRC, the index is what is damaged: give its remediation (rebuild it from
            // the log); otherwise the same remediation as the recovery path.
            if let Some(last) = consensus_pos_idx.len().checked_sub(1) {
                if let Err(e) = consensus_pos_idx.load(last as u64) {
                    return Err(Self::corrupt_static_index(&base_dir, epoch, &e.into()));
                }
            }
            return Err(Self::corrupt_pack(&base_dir));
        }
        // Clamp the read-only data handle's read bound to the index-attested committed length.
        // `files_consistent` just proved `data.file_len() == data_file_length` (a sealed pack has
        // no capacity padding), so this is a no-op today — but it makes the read bound
        // provably the attested end, so a read can never touch bytes a writer truncation
        // would remove even if a padded file ever reached here. Defense-in-depth for the
        // read-only-mmap SIGBUS window.
        let attested = consensus_digests.data_file_length();
        debug_assert_eq!(
            data.file_len(),
            attested,
            "a sealed pack's physical length must equal the index-attested length"
        );
        data.set_read_bound(attested);
        Ok(Self {
            data,
            consensus_digests,
            consensus_pos_idx,
            batch_digests,
            epoch_meta,
            index_invalidated: false,
            #[cfg(test)]
            fail_save_after_append: false,
            #[cfg(test)]
            panic_save_after_append: false,
            #[cfg(test)]
            batch_read_delay: None,
        })
    }

    /// Create a new set of epoch static files under `path` and fill them from a peer's pack
    /// `stream`, up to and including the certified `final_consensus`.
    ///
    /// The imported epoch is always written in the CURRENT format (`PACK_VERSION`): v2 is the only
    /// writable format, so an import never lands on disk as a legacy pack that a later read would
    /// have to migrate. A v1/v2 (header-first) source is streamed into the pack record by record
    /// ([`Self::import_streamed_output`]). A v0 (batches-first) source is refused
    /// (`InvalidVersion`, no penalty): v0 is only ever migrated on disk, and an upgraded peer
    /// serves its v0 epochs migrated.
    ///
    /// Of the outputs only the final is authenticated, by its digest against `final_consensus`,
    /// the moment its header is read; every earlier output is trusted only through the parent
    /// links that lead back from it. Streaming keeps the decoded memory for a hostile header that
    /// declares a huge batch fan-out bounded by a single record rather than by the
    /// (committee-scaled, multi-GB) theoretical maximum output size. Reading stops at the final:
    /// anything a peer streams past it cannot belong to this epoch's certified chain, and a
    /// stream that ends before it is the sender's (`NotConsensus`).
    ///
    /// The import stops before the filesystem's free space drops below `min_free` (see
    /// [`import_min_free`]), counted in `in_flight` among the imports whose growth each check
    /// makes room for ([`DiskFloor`]), checked as the data log grows and every
    /// [`IMPORT_FREE_CHECK_INTERVAL`]; and a floored import that writes less than
    /// [`IMPORT_MIN_PROGRESS_BYTES`] per [`IMPORT_PROGRESS_WINDOW`] stops as
    /// [`PackError::ImportStalled`] ([`ImportClock`]), and one given a `deadline` stops as
    /// [`PackError::ImportDeadline`] once that long has passed since this call started reading the
    /// stream. A stream declared uncompressed is refused.
    ///
    /// Only the stream reads run here ([`pump_import_frames`]). Each record's CPU work
    /// (decompress, decode, digest, re-encode) and every file write run on the blocking pool
    /// ([`Self::import_records`]), fed the frames one at a time: a highly compressible record
    /// costs far more to process than to send, and must not hold the caller's async worker.
    /// Any failure, and an abandoned import (this future dropped), discards the partial pack
    /// rather than sealing it ([`ImportGuard`]); `lease` comes back with the pack, and is dropped
    /// only after a failed import's files are gone.
    #[allow(clippy::too_many_arguments)]
    async fn stream_import<R: AsyncRead + Unpin, L: Send + 'static>(
        path: PathBuf,
        stream: R,
        epoch: Epoch,
        previous_epoch: &EpochRecord,
        final_consensus: ConsensusNumHash,
        timeout: Duration,
        deadline: Option<Duration>,
        min_free: u64,
        in_flight: &'static AtomicU64,
        lease: L,
    ) -> Result<(Self, L), PackError> {
        // The deadline runs from the transfer's start, the header read below. One too far away to
        // be an instant is no deadline.
        let deadline = deadline.and_then(|deadline| {
            tokio::time::Instant::now().checked_add(deadline).map(|at| (at, deadline))
        });
        // `AsyncPackIter::open` rejects a source newer than `PACK_VERSION` (its `max_version`).
        // A header that does not read (transport) or is from a newer build is no fault of the
        // sender's bytes; one that reads but is wrong (a failed CRC, another epoch's uid, a
        // foreign app number), or a stream that ends before its header is complete (see
        // `record_read_error`), is. Its frames are read raw (`pump_import_frames`) and decoded
        // by `ImportRecords::next` with `decompress_checked`, which requires every zstd record to
        // be exactly one frame and bounds its stored size (#1787).
        let mut stream_iter =
            AsyncPackIter::<PackRecord, R>::open(stream, epoch as u64, PACK_VERSION)
                .await
                .map_err(|e| match e {
                    LoadHeaderError::IO(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                        PackError::UndecodableRecord(format!("stream header truncated: {err}"))
                    }
                    LoadHeaderError::IO(_) | LoadHeaderError::InvalidVersion => {
                        PackError::ReadError(e.to_string())
                    }
                    _ => PackError::UndecodableRecord(format!("stream header: {e}")),
                })?;
        // A legacy v0 (batches-first) pack is only ever migrated on disk, never imported: an
        // upgraded peer serves its v0 epochs migrated, so refuse the source before writing
        // anything. An older build's honest bytes are no fault of the peer's (no penalty). A v1
        // source has v2's layout and imports like one.
        if stream_iter.version() == 0 {
            return Err(PackError::InvalidVersion(PACK_VERSION, 0));
        }
        // Every pack writer compresses its records with zstd, and a pack is served as the file it
        // is, so a stream declared uncompressed was not written by a pack writer: the sender's
        // bytes, refused before anything is written.
        if !matches!(stream_iter.compression(), PackCompression::ZStd) {
            return Err(PackError::UndecodableRecord(
                "stream header: the pack's records are not zstd-compressed".to_string(),
            ));
        }
        // One frame in the channel: with the one in each half's hands, the import holds at most
        // three undecoded records.
        let (frames, receiver) = tokio::sync::mpsc::channel(1);
        let records = ImportRecords {
            frames: receiver,
            compression: stream_iter.compression(),
            payload: Vec::new(),
        };
        let previous_epoch = previous_epoch.clone();
        let floor = DiskFloor::new(path.join(format!("epoch-{epoch}")), min_free, in_flight);
        let mut clock = floor.clock(deadline);
        #[cfg(test)]
        let fail_index_open = FAIL_NEXT_IMPORT_INDEX_OPEN.with(|fail| fail.replace(false));
        let mut worker = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            FAIL_NEXT_IMPORT_INDEX_OPEN.with(|fail| fail.set(fail_index_open));
            // A failed import was discarded inside `import_records`, before `lease` drops here. A
            // completed one stays guarded until this future takes it, so one abandoned at the
            // last moment is discarded too (the guard drops before the lease).
            Self::import_records(&path, epoch, &previous_epoch, final_consensus, floor, records)
                .map(|pack| (pack, lease))
        });
        // Read the stream until the blocking half finishes: it stops taking frames at the final
        // (or on a failure), and a reader still waiting on the peer then is just dropped. The
        // clock's checks run beside it; when one fails, the reader is dropped, which closes the
        // channel, so the blocking half stops at its next record and discards the import, and its
        // error is what this returns. The files are gone (and `lease` dropped) before it returns.
        use std::{future::Future as _, pin::Pin, task::Poll};
        let mut pump = Some(Box::pin(pump_import_frames(&mut stream_iter, timeout, frames)));
        let mut stopped = None;
        let joined = std::future::poll_fn(|cx| {
            if let Poll::Ready(joined) = Pin::new(&mut worker).poll(cx) {
                return Poll::Ready(joined);
            }
            if pump.as_mut().is_some_and(|pump| pump.as_mut().poll(cx).is_ready()) {
                pump = None;
            }
            if stopped.is_none() {
                if let Some(Poll::Ready(error)) = clock.as_mut().map(|clock| clock.poll_check(cx)) {
                    stopped = Some(error);
                    pump = None;
                }
            }
            Poll::Pending
        })
        .await
        .map_err(|e| PackError::PersistError(format!("stream import task join error: {e}")))?;
        let (pack, lease) = match (joined, stopped) {
            (Ok(imported), _) => imported,
            (Err(_), Some(stopped)) => return Err(stopped),
            (Err(e), None) => return Err(e),
        };
        Ok((pack.keep(), lease))
    }

    /// The import's blocking half: check the stream's meta against `previous_epoch`, create the
    /// pack under `path`, and fill it output by output from `records` up to and including the
    /// certified `final_consensus`; the filled pack comes back still guarded. Any failure discards
    /// the partial pack ([`ImportGuard`]).
    fn import_records(
        path: &Path,
        epoch: Epoch,
        previous_epoch: &EpochRecord,
        final_consensus: ConsensusNumHash,
        mut floor: DiskFloor,
        mut records: ImportRecords,
    ) -> Result<ImportGuard, PackError> {
        let base_dir = path.join(format!("epoch-{epoch}"));
        // Created here, never reused: a directory that already exists (a leftover the caller
        // failed to remove) is this node's I/O error, not files to open for the peer's stream.
        std::fs::create_dir(&base_dir)?;
        fsync_directory(path)?;
        floor.check(0)?;
        let epoch_meta = match records.next()? {
            Some(ImportRecord::Meta(meta)) => meta,
            _ => return Err(PackError::NotEpoch),
        };
        verify_epoch_meta(epoch, previous_epoch, &epoch_meta)?;
        check_imported_bootstrap_servers(&epoch_meta)?;
        let mut data = Pack::open(
            base_dir.join(Self::DATA_NAME),
            epoch as u64,
            false,
            PackCompression::ZStd,
            PACK_VERSION,
        )?;
        // Commit the meta immediately so the header+meta prefix is durable: a valid pack always
        // has a durable meta, so a crash mid-import leaves a readable meta (or a header-only
        // file that reinitializes), never a torn meta that open would reject. On a failure from
        // here on, every file already opened is marked to be removed when it drops, never sealed.
        if let Err(e) = data
            .append(&PackRecord::EpochMeta(epoch_meta.clone()))
            .map_err(PackError::append_failed)
            .and_then(|_| data.commit().map_err(PackError::persist_failed))
        {
            data.set_remove_on_drop();
            return Err(e);
        }
        let mut consensus_pos_idx = Self::open_pdx_file(&base_dir, data.header(), false)
            .inspect_err(|_| data.set_remove_on_drop())?;
        let mut consensus_digests =
            Self::open_hdx(&base_dir, Self::CONSENSUS_HASH_NAME, data.header(), false)
                .inspect_err(|_| {
                    data.set_remove_on_drop();
                    consensus_pos_idx.set_remove_on_drop();
                })?;
        #[cfg(test)]
        if FAIL_NEXT_IMPORT_INDEX_OPEN.with(|fail| fail.replace(false)) {
            std::fs::remove_dir_all(base_dir.join(Self::BATCH_HASH_NAME)).ok();
            std::fs::write(base_dir.join(Self::BATCH_HASH_NAME), b"not a directory")?;
        }
        let batch_digests = Self::open_hdx(&base_dir, Self::BATCH_HASH_NAME, data.header(), false)
            .inspect_err(|_| {
                data.set_remove_on_drop();
                consensus_pos_idx.set_remove_on_drop();
                consensus_digests.set_remove_on_drop();
            })?;
        let mut pack = ImportGuard(Some(Self {
            data,
            consensus_pos_idx,
            consensus_digests,
            batch_digests,
            epoch_meta,
            index_invalidated: false,
            #[cfg(test)]
            fail_save_after_append: false,
            #[cfg(test)]
            panic_save_after_append: false,
            #[cfg(test)]
            batch_read_delay: None,
        }));
        let mut expectation = if epoch == 0 {
            // Don't worry about consensus block 1 in epoch 0, if it is invalid other verifications
            // will fail (for instance epoch 0 final state will not verify). This can be set but
            // doing so forces fork aware code here and verification will fail with an invalid value
            // either way.
            HeaderExpectation::None
        } else {
            HeaderExpectation::Parent(previous_epoch.final_consensus.hash)
        };
        loop {
            // Each output's header is checked (parent link, number, final bound, batch fan-out,
            // and the final's digest) BEFORE any of its batches is read; the expectation then
            // advances to this output's digest for the next one.
            match pack.get().import_streamed_output(
                &mut records,
                expectation,
                final_consensus,
                &mut floor,
            )? {
                Some((_, number)) if number == final_consensus.number => return Ok(pack),
                Some((digest, _)) => expectation = HeaderExpectation::Parent(digest),
                // A clean end of stream before the certified final.
                None => return Err(PackError::NotConsensus),
            }
        }
    }

    /// Abandon this partial, never-persisted import pack: mark every backing file to be removed
    /// (not sealed) when it drops, so a failed/aborted import's drop skips the msync + truncate +
    /// clean-close sentinel + fsync of data that is about to be deleted anyway.
    fn discard_import(&mut self) {
        self.data.set_remove_on_drop();
        self.consensus_digests.set_remove_on_drop();
        self.batch_digests.set_remove_on_drop();
        self.consensus_pos_idx.set_remove_on_drop();
    }

    /// Import the next output of a v1/v2 (header-first) peer stream straight into this import pack
    /// without ever buffering the output.
    ///
    /// The header is read and checked first ([`check_header_expectation`],
    /// [`Self::check_import_header`], and for the final its digest against `final_consensus`);
    /// then each batch is verified against the header's next declared digest and the per-batch
    /// size cap and appended as it arrives. Decoded memory is therefore one record, however large
    /// a batch fan-out the (not yet authenticated) header declares. Returns the output's digest
    /// and number, or `None` at a clean end of stream. Any error leaves a partial output behind;
    /// the caller discards the whole import pack. `floor` is checked as the pack grows.
    fn import_streamed_output(
        &mut self,
        records: &mut ImportRecords,
        expectation: HeaderExpectation,
        final_consensus: ConsensusNumHash,
        floor: &mut DiskFloor,
    ) -> Result<Option<(ConsensusHeaderDigest, u64)>, PackError> {
        let header = match records.next()? {
            None => return Ok(None),
            Some(ImportRecord::Header(header)) => *header,
            Some(ImportRecord::Meta(_)) => {
                return Err(PackError::UnexpectedRecord(
                    "unexpected epoch meta data found".to_string(),
                ))
            }
            Some(ImportRecord::Batch(..)) => {
                return Err(PackError::UnexpectedRecord("unexpected batch found".to_string()))
            }
        };
        check_header_expectation(&header, expectation)?;
        let (consensus_idx, declared) =
            self.check_import_header(&header, final_consensus.number)?;
        // The final is the one output the certified record authenticates: a wrong one fails
        // here, before any of its batches is read.
        if header.number == final_consensus.number {
            let got = header.digest();
            if got != final_consensus.hash {
                return Err(PackError::UnexpectedConsensusDigest {
                    expected: final_consensus.hash,
                    got,
                });
            }
        }
        let (header_pos, digest, number) = self.append_imported_header(header)?;
        floor.check(self.data.file_len())?;
        let max_bytes = max_batch_size(self.epoch_meta.committee.epoch());
        for expected in declared {
            let (batch, got) = match records.next()? {
                Some(ImportRecord::Batch(batch, digest)) => (batch, digest),
                None => return Err(PackError::MissingBatch),
                Some(ImportRecord::Meta(_)) => {
                    return Err(PackError::UnexpectedRecord(
                        "unexpected epoch meta data found".to_string(),
                    ))
                }
                Some(ImportRecord::Header(_)) => {
                    return Err(PackError::UnexpectedRecord(
                        "unexpected consensusheader found".to_string(),
                    ))
                }
            };
            if got != expected {
                return Err(PackError::UnexpectedRecord(format!(
                    "unexpected batch found, expected {expected}, got {got}"
                )));
            }
            // Same per-batch byte cap the batch validator enforces at production/gossip.
            let batch_bytes = batch.transactions.iter().map(|tx| tx.len()).sum::<usize>();
            if batch_bytes > max_bytes {
                return Err(PackError::BatchTooLarge { size: batch_bytes, max: max_bytes });
            }
            self.append_imported_batch(got, batch)?;
            floor.check(self.data.file_len())?;
        }
        self.finish_imported_output(consensus_idx, header_pos)?;
        Ok(Some((digest, number)))
    }

    /// The strict-in-order checks for the next imported output, run on its header before any of its
    /// batches is read. Returns the output's index in this pack and its declared (dedup'd, sorted)
    /// batch digests: exactly the batch records, in order, the header-first layout stores after it.
    ///
    /// - A number that is not exactly the next one is `InvalidConsensusNumber`, which is peer
    ///   misbehavior, whatever the number. A streamed import builds a fresh pack strictly in order;
    ///   accepting a repeat (the idempotent local-replay no-op) would let a non-advancing
    ///   parent-linked chain pin the import forever.
    /// - The next number, but over the requester's final, is `ConsensusNumberTooHigh`, which
    ///   charges no penalty. `final_consensus_number` is LOCAL state (the requester's epoch
    ///   record), and the next output lying past it most likely means that record is stale (e.g. a
    ///   not-yet-repaired dummy `0`). Once the final itself is imported the caller stops reading,
    ///   so a peer cannot append past it.
    /// - An output from another epoch is `InvalidEpoch`, and a fan-out beyond what a legitimate
    ///   output can reference is `TooManyBatches`. Every certificate author of an output with
    ///   batches must be in the epoch's committee, as the output decode requires to attribute them;
    ///   one that is not is the sender's bytes (`UnexpectedRecord`), not a local committee
    ///   mismatch.
    ///
    /// `header` must already have passed [`check_header_expectation`], which rejects the empty
    /// (leaderless) sub-dag that `leader_epoch()` would panic on.
    fn check_import_header(
        &self,
        header: &ConsensusHeader,
        final_consensus_number: u64,
    ) -> Result<(u64, BTreeSet<BlockHash>), PackError> {
        let number = header.number;
        let start = self.epoch_meta.start_consensus_number;
        let expected = start + self.consensus_pos_idx.len() as u64;
        if number != expected {
            return Err(PackError::InvalidConsensusNumber(expected, number));
        }
        if number > final_consensus_number {
            return Err(PackError::ConsensusNumberTooHigh);
        }
        let epoch = header.sub_dag.leader_epoch();
        if epoch != self.epoch_meta.epoch {
            return Err(PackError::InvalidEpoch(
                epoch,
                format!(
                    "Tried to import output from epoch {epoch} into the pack file for epoch {}",
                    self.epoch_meta.epoch
                ),
            ));
        }
        let declared = declared_batch_digests(header);
        let max_batches = max_batches_per_output(&self.epoch_meta.committee);
        if declared.len() > max_batches {
            return Err(PackError::TooManyBatches(max_batches));
        }
        if !declared.is_empty() {
            if let Some(foreign) = header
                .sub_dag
                .headers()
                .iter()
                .find(|h| self.epoch_meta.committee.authority(h.author()).is_none())
            {
                return Err(PackError::UnexpectedRecord(format!(
                    "certificate author {} is not in the epoch {} committee",
                    foreign.author(),
                    self.epoch_meta.epoch
                )));
            }
        }
        Ok((number - start, declared))
    }

    /// Append an imported output's header record and index its digest. The unused `extra` field
    /// is not part of the header digest; it is normalized to its default so the stored record is
    /// exactly what a locally-built output would store (`ConsensusOutput::consensus_header`).
    fn append_imported_header(
        &mut self,
        mut header: ConsensusHeader,
    ) -> Result<(u64, ConsensusHeaderDigest, u64), PackError> {
        header.extra = B256::default();
        let digest = header.digest();
        let number = header.number;
        let position = self
            .data
            .append(&PackRecord::Consensus(Box::new(header)))
            .map_err(PackError::append_failed)?;
        self.consensus_digests
            .save(digest.into(), position)
            .map_err(|e| PackError::index_append_failed("consensus", e))?;
        Ok((position, digest, number))
    }

    /// Append one imported batch record and index its digest.
    fn append_imported_batch(&mut self, digest: BlockHash, batch: Batch) -> Result<(), PackError> {
        let position =
            self.data.append(&PackRecord::Batch(batch)).map_err(PackError::append_failed)?;
        self.batch_digests
            .save(digest, position)
            .map_err(|e| PackError::index_append_failed("batch", e))
    }

    /// Record a fully imported output in the position index and advance the digest indexes'
    /// data-length markers (the same bookkeeping as [`Self::append_prepared_records`]).
    fn finish_imported_output(
        &mut self,
        consensus_idx: u64,
        header_pos: u64,
    ) -> Result<(), PackError> {
        let len = self.data.file_len();
        self.consensus_pos_idx
            .save(consensus_idx, IndexPositions::new(header_pos, header_pos, len))
            .map_err(|e| PackError::index_append_failed("consensus number", e))?;
        self.stamp_digest_markers(len);
        Ok(())
    }

    /// Write the batches for consensus to the pack file.
    #[cfg(test)]
    fn save_consensus_batches(
        &mut self,
        batches: BTreeMap<BlockHash, Batch>,
    ) -> Result<(), PackError> {
        // Save all the required batches into the pack file.
        for (batch_digest, batch) in batches.into_iter() {
            let position = self
                .data
                .append(&PackRecord::Batch(batch))
                .map_err(|e| PackError::Append(e.to_string()))?;
            self.batch_digests
                .save(batch_digest, position)
                .map_err(|e| PackError::IndexAppend(format!("batch {e}")))?;
            self.stamp_digest_markers(self.data.file_len());
        }
        Ok(())
    }

    /// Save all the batches and consensus header from the ConsensusOutput the pack file.
    /// Returns the number of bytes the encoded ConsensusOutput takes in the pack file.
    ///
    /// Atomic: the append + index updates either all land, or the data log is rolled back to
    /// exactly its pre-save state, so a failed save never leaves an orphan record for an
    /// in-process retry to duplicate (a duplicate a later WAL rebuild would mis-sequence).
    ///
    /// Test-only, in one step on `Inner` (tests drive it directly, and build legacy v0 packs
    /// with it); a handle saves through [`Shared::save`], which runs the same steps with the
    /// encoding outside the write lock.
    #[cfg(test)]
    fn save_consensus_output(&mut self, consensus: &ConsensusOutput) -> Result<u64, PackError> {
        let (consensus_idx, batches) =
            match self.check_save(consensus, DeclaredBatches::Required)? {
                SaveCheck::Saved(bytes) => return Ok(bytes),
                SaveCheck::Next { consensus_idx, batches } => (consensus_idx, batches),
            };
        if self.version() == 0 {
            let data_start = self.data.file_len();
            let pos_idx_start = self.consensus_pos_idx.len();
            return self
                .append_output_records_v0(consensus, consensus_idx, batches)
                .inspect_err(|_| self.rollback_output(data_start, pos_idx_start));
        }
        let mut encoder =
            OutputEncoder::new(self.data.header().compression(), self.data.max_record());
        let prepared = PreparedOutput::encode(consensus, consensus_idx, batches, &mut encoder)?;
        self.append_prepared(&prepared)
    }

    /// Whether `consensus` may be saved next: already in the pack (a no-op; its encoded size), the
    /// next output (its index in this pack, and its batches by digest), or an error (the wrong
    /// epoch or number, a different output under a stored number, or a batch set that does not
    /// match its sub-dag). Writes nothing.
    fn check_save(
        &self,
        consensus: &ConsensusOutput,
        declared: DeclaredBatches,
    ) -> Result<SaveCheck, PackError> {
        let consensus_number = consensus.number();
        // Adjusted consensus index for this pack file.
        let consensus_idx = consensus_number.saturating_sub(self.epoch_meta.start_consensus_number);
        let epoch = consensus.sub_dag().leader_epoch();
        if epoch != self.epoch_meta.epoch {
            // Trying to save to the wrong epoch...
            return Err(PackError::InvalidEpoch(
                epoch,
                format!(
                    "Tried to save output from epoch {epoch} to the pack file for epoch {}",
                    self.epoch_meta.epoch
                ),
            ));
        }
        // A consensus number below this epoch's first number can't index into this pack: reject it
        // rather than letting the `saturating_sub` above fold it onto index 0, where it would
        // either masquerade as an already-saved output or overwrite output 0. Symmetric
        // with the above-range check below.
        if consensus_number < self.epoch_meta.start_consensus_number {
            return Err(PackError::InvalidConsensusNumber(
                self.epoch_meta.start_consensus_number,
                consensus_number,
            ));
        }
        // Make sure this number is valid before we write anything...
        if (consensus_idx as usize) < self.consensus_pos_idx.len() {
            // Already saved: a no-op, which matters when consensus is replayed over outputs already
            // in the pack (e.g. after a restart). But only for the SAME output: a different output
            // under a stored number must not be reported as persisted (and then executed) while
            // the pack keeps the other one. We do need to return the bytes this output requires in
            // the pack file.
            let pos = self.consensus_pos_idx.get(consensus_idx)?;
            let stored = self.data.fetch(pos.consensus_header)?.into_consensus()?.digest();
            let got = consensus.consensus_header_hash();
            if stored != got {
                return Err(PackError::ConflictingOutput { number: consensus_number, stored, got });
            }
            return Ok(SaveCheck::Saved(pos.output_end.saturating_sub(pos.output_start)));
        } else if consensus_idx as usize != self.consensus_pos_idx.len() {
            return Err(PackError::InvalidConsensusNumber(
                self.consensus_pos_idx.len() as u64 + self.epoch_meta.start_consensus_number,
                consensus_number,
            ));
        }
        // The pack stores exactly the batches the output's sub-dag declares, and recovery replays
        // each output expecting exactly those batch records: an output carrying a partial, extra
        // or missing batch set would be written fine but make the pack unrecoverable after the
        // next unclean shutdown. Refuse it before anything is written. Only a test fixture may
        // save a committed sub-dag whose batches never existed (`DeclaredBatches::MayBeAbsent`).
        let batches = collect_batches(consensus);
        let checked = match declared {
            DeclaredBatches::Required => true,
            #[cfg(any(test, feature = "test-utils"))]
            DeclaredBatches::MayBeAbsent => !batches.is_empty(),
        };
        if checked {
            let declared = sub_dag_batch_digests(consensus.sub_dag());
            if declared.iter().any(|digest| !batches.contains_key(digest)) {
                return Err(PackError::MissingBatches);
            }
            if batches.len() != declared.len() {
                return Err(PackError::ExtraBatches);
            }
        }
        Ok(SaveCheck::Next { consensus_idx, batches })
    }

    /// Append an output encoded by [`PreparedOutput::encode`] (after [`Self::check_save`] found it
    /// next, with no save since) and index it, atomically: a failure rolls the data log and the
    /// indexes back to where they started ([`Self::rollback_output`]).
    fn append_prepared(&mut self, prepared: &PreparedOutput<'_>) -> Result<u64, PackError> {
        let data_start = self.data.file_len();
        let pos_idx_start = self.consensus_pos_idx.len();
        match self.append_prepared_records(prepared) {
            Ok(bytes) => Ok(bytes),
            Err(e) => {
                self.rollback_output(data_start, pos_idx_start);
                Err(e)
            }
        }
    }

    /// Append an output already encoded, in the header-first layout: the header, then its batches
    /// in digest order, each indexed, then the output's position entry.
    fn append_prepared_records(&mut self, prepared: &PreparedOutput<'_>) -> Result<u64, PackError> {
        let position =
            self.data.append_stored(prepared.header).map_err(PackError::append_failed)?;
        for (digest, stored) in &prepared.batches {
            let batch_position =
                self.data.append_stored(stored).map_err(PackError::append_failed)?;
            self.batch_digests
                .save(*digest, batch_position)
                .map_err(|e| PackError::index_append_failed("batch", e))?;
            self.stamp_digest_markers(self.data.file_len());
        }
        self.index_appended_output(prepared.digest, prepared.consensus_idx, position, position)
    }

    /// Test-only: an output's records in the legacy v0 (batches-first) layout, the
    /// output's batches before its header, so tests can build the packs a pre-v1 build left on
    /// disk for the migration to read.
    #[cfg(test)]
    fn append_output_records_v0(
        &mut self,
        consensus: &ConsensusOutput,
        consensus_idx: u64,
        batches: BTreeMap<BlockHash, Batch>,
    ) -> Result<u64, PackError> {
        let first_batch_pos = self.data.file_len();
        let has_batches = !batches.is_empty();
        self.save_consensus_batches(batches)?;
        let consensus_digest = consensus.consensus_header_hash();
        let position = self
            .data
            .append(&PackRecord::Consensus(Box::new(consensus.consensus_header())))
            .map_err(|e| PackError::Append(e.to_string()))?;
        let output_start = if has_batches { first_batch_pos } else { position };
        self.index_appended_output(consensus_digest, consensus_idx, position, output_start)
    }

    /// Index one appended output: its header digest, and its position entry (`position` of the
    /// header, `output_start` of its first record) ending at the current data length.
    fn index_appended_output(
        &mut self,
        consensus_digest: ConsensusHeaderDigest,
        consensus_idx: u64,
        position: u64,
        output_start: u64,
    ) -> Result<u64, PackError> {
        self.consensus_digests
            .save(consensus_digest.into(), position)
            .map_err(|e| PackError::index_append_failed("consensus", e))?;
        let len = self.data.file_len();
        self.consensus_pos_idx
            .save(consensus_idx, IndexPositions::new(position, output_start, len))
            .map_err(|e| PackError::index_append_failed("consensus number", e))?;
        self.stamp_digest_markers(len);

        // Test-only: a panic at the same worst case.
        #[cfg(test)]
        if std::mem::take(&mut self.panic_save_after_append) {
            panic!("injected panic mid-save");
        }

        // Test-only: exercise the rollback at its worst case (everything appended and indexed).
        #[cfg(test)]
        if self.fail_save_after_append {
            self.fail_save_after_append = false;
            return Err(PackError::IndexAppend("injected mid-save failure".to_string()));
        }

        Ok(len.saturating_sub(output_start))
    }

    /// Roll the data log and position index back to the snapshot captured before a failed
    /// [`Self::append_prepared_records`], and mark the digest indexes for rebuild — making the save
    /// atomic.
    ///
    /// The data log's logical end is moved back with [`Pack::rewind_to`] (zeroing the abandoned
    /// region, no physical truncate/remap → no read-only-mmap SIGBUS window), so a retry or the
    /// next output appends exactly at `data_start`. The zeros are flushed at once: the abandoned
    /// bytes may already be on disk (the system's writeback), and no later persist covers a region
    /// behind the log's end, so a power loss could otherwise bring the failed save back as a
    /// complete output. A failed flush poisons the log, so it refuses later saves and is not
    /// sealed: the next open recovers it. The position index is rolled back to
    /// `pos_idx_start` (normally a no-op — index saves are atomic and there is no fallible step
    /// after the pos-index save today).
    ///
    /// The digest indexes are NOT surgically restored. A failed save may have overwritten a
    /// duplicate key in place — e.g. a batch digest already committed by an earlier output whose
    /// position is now clobbered to point into the discarded region. The `pos < file_len()`
    /// read mask cannot recover the earlier position, so rather than trust the digest indexes we
    /// invalidate their commit marker ([`HdxIndex::set_data_file_length`] to a value that can never
    /// equal the rewound data length): the next open fails [`Self::files_consistent`] and
    /// [`Self::recover_pack`] rebuilds every index from the data-log WAL, which now holds only the
    /// good pre-failure outputs. The invalidation is sticky (`index_invalidated`): no later save on
    /// this handle stamps the markers again, so even a pack that saves more and then closes cleanly
    /// reopens through that rebuild.
    ///
    /// A failed output save is fatal to the executor subscriber (a critical task), and every later
    /// persist of this handle fails ([`Shared::persist`]), so the epoch end stops the node even
    /// for a save that failed in the subscriber's shutdown drain. Until the reopen, reads stay
    /// safe without the rebuild: a digest read masks positions past the data end and re-hashes the
    /// record it fetches, so a stale entry is at worst a miss. See the storage README
    /// ("Intentional design decisions").
    fn rollback_output(&mut self, data_start: u64, pos_idx_start: usize) {
        if let Some(cut) = self.data.rewind_to(data_start) {
            if let Err(e) = self.data.view().msync(cut.start, cut.end) {
                error!(target: "consensus_pack", %e, "failed to flush a failed save's rollback; the pack refuses saves until reopened");
                self.data.poison();
            }
        }
        self.consensus_pos_idx.rewind_to_len(pos_idx_start);
        // 0 can never equal the real data length (always >= DATA_HEADER_BYTES), so
        // `files_consistent` always fails and the next open runs `recover_pack`, which rebuilds
        // every index from the (rewound) data-log WAL.
        const FORCE_INDEX_REBUILD: u64 = 0;
        self.index_invalidated = true;
        self.consensus_digests.set_data_file_length(FORCE_INDEX_REBUILD);
        self.batch_digests.set_data_file_length(FORCE_INDEX_REBUILD);
    }

    /// Advance both digest indexes' data-length markers to `len` (the data log's end after an
    /// append), unless a rolled-back save invalidated them (see [`Self::rollback_output`]).
    fn stamp_digest_markers(&mut self, len: u64) {
        if !self.index_invalidated {
            self.consensus_digests.set_data_file_length(len);
            self.batch_digests.set_data_file_length(len);
        }
    }

    /// True if consensus header by digest is found by digest.
    fn contains_consensus_header_number(&self, number: u64) -> bool {
        number >= self.epoch_meta.start_consensus_number
            && number < self.consensus_pos_idx.len() as u64 + self.epoch_meta.start_consensus_number
    }

    /// True if consensus header is found by digest.
    ///
    /// Delegates to [`Self::consensus_header_by_digest`] so membership carries the same guards as a
    /// real read: a position past the (possibly repaired) data end is masked, and the fetched
    /// record is re-hashed against `digest`. That way a stale index entry left by a rolled-back
    /// save — one that now points at an offset reused by a *different* record — can never report a
    /// spurious hit (which would wrongly suppress storing the real header).
    fn contains_consensus_header(&self, digest: ConsensusHeaderDigest) -> bool {
        self.consensus_header_by_digest(digest).is_some()
    }

    /// Retrieve a consensus header by digest.
    ///
    /// Returns `None` both for a digest that was never written here (a legitimate, quiet miss)
    /// and for a record the index claims exists but that could not be read; the latter is logged
    /// at `error!` first so a stored-but-unreadable header can never be silently mistaken for an
    /// absent one. The `Option` return shape is kept to bound the blast radius of this
    /// hardening. Under the epoch-gated seed-signature serde, pre-fork packs stay decodable and
    /// the logged arms should never fire - they are the difference between a loud signal and
    /// silent chain corruption for every future format change.
    fn consensus_header_by_digest(&self, digest: ConsensusHeaderDigest) -> Option<ConsensusHeader> {
        let epoch = self.epoch_meta.epoch;
        let pos = self
            .consensus_digests
            .get(digest.into())
            .inspect_err(|e| {
                if !fetch_error_is_absent(e) {
                    error!(target: "consensus_pack", epoch, ?digest, "consensus digest index lookup failed (not a miss): {e}");
                }
            })
            .ok()?;
        // This is not strickly needed, the fetch below will fail if
        // we try to read past the end of the file but this potentially
        // short circuits a lot of checks for a small cost.
        // Note, this could happen if a file is damaged and repaired.
        if pos >= self.data.file_len() {
            return None;
        }
        let header = self
            .data
            .fetch(pos)
            .inspect_err(|e| {
                error!(target: "consensus_pack", epoch, ?digest, pos, "indexed consensus record exists but failed to load from the pack: {e}");
            })
            .ok()?
            .into_consensus()
            .inspect_err(|e| {
                error!(target: "consensus_pack", epoch, ?digest, pos, "indexed consensus record exists but did not decode as a consensus header: {e}");
            })
            .ok()?;
        // Verify the digest.  There is an extremely unlikely edge case where
        // a repaired DB could write a new header to the same location as an
        // old header.  This makes sure the contract is always intact.
        if header.digest() != digest {
            error!(target: "consensus_pack", epoch, ?digest, number = header.number, pos, "consensus header loaded from the pack does not hash to its indexed digest");
            return None;
        }
        Some(header)
    }

    /// Retrieve a consensus header by number.
    fn consensus_header_by_number(&self, number: u64) -> Result<ConsensusHeader, PackError> {
        if number < self.epoch_meta.start_consensus_number {
            return Err(PackError::ConsensusNumberTooLow);
        }
        if number >= (self.epoch_meta.start_consensus_number + self.consensus_pos_idx.len() as u64)
        {
            return Err(PackError::ConsensusNumberTooHigh);
        }
        let pos = self
            .consensus_pos_idx
            .get(number.saturating_sub(self.epoch_meta.start_consensus_number))?
            .consensus_header;
        let header = self.data.fetch(pos)?.into_consensus()?;
        // A position index entry's CRC covers its offsets, not its slot, so an entry misplaced into
        // another slot still decodes. Bind the header to the number asked for, as
        // `consensus_header_by_digest` binds it to its digest.
        if header.number != number {
            return Err(PackError::CorruptPack(format!(
                "position index slot for consensus number {number} resolves to the header of \
                 consensus number {}",
                header.number
            )));
        }
        Ok(header)
    }

    fn persist(&mut self) -> Result<(), PackError> {
        if !self.data.read_only() {
            self.data.commit().map_err(PackError::persist_failed)?;
            // Note, we don't sync indexes.  The data file acts as a WAL we can use to clean up and
            // rebuild if we crash and it causes corruption.
            //
            // Stamp the commit marker AFTER the data msync so it can never point past durable data
            // (fail-safe). It is a plain 16-byte mmap write in the capacity padding with NO extra
            // sync — best-effort, flushed by OS writeback / the next grow — so it adds nothing to
            // the persist hot path. `recover_pack` uses it to catch at-rest corruption
            // of the last committed output that the structural WAL probe cannot see.
            self.data.stamp_commit_marker();
        }
        Ok(())
    }

    /// Seal the pack's files now and report the outcome: the clean-close seal dropping the state
    /// runs (the data log's, then each index's; see [`Pack::seal`]), with every file sealed
    /// whatever the earlier ones returned, and the first failure returned as a
    /// [`PackError::PersistError`] naming the file. For a writer that closes a pack and then
    /// installs, trusts or deletes something on the strength of its seal: a drop can only log a
    /// failed seal, and a read-back afterwards goes through the page cache, so it cannot see a
    /// failed final fsync (after a power loss the truncate and the sentinel may then be gone).
    /// A file the seal refuses (a poisoned log, a pack in the failed state, a read-only pack)
    /// fails it too, and is left as its drop leaves it.
    fn seal(self) -> Result<(), PackError> {
        let Inner { data, consensus_pos_idx, consensus_digests, batch_digests, .. } = self;
        let data = data
            .seal()
            .map_err(|e| PackError::PersistError(format!("sealing the pack's data log: {e}")));
        let indexes = Self::seal_indexes(consensus_pos_idx, consensus_digests, batch_digests);
        data.and(indexes)
    }

    /// Seal a pack's three indexes now (see [`Self::seal`]): each one whatever the others
    /// returned, the first failure returned.
    fn seal_indexes(
        consensus_pos_idx: PositionIndex<IndexPositions>,
        consensus_digests: HdxIndex,
        batch_digests: HdxIndex,
    ) -> Result<(), PackError> {
        let pos = consensus_pos_idx.seal();
        let consensus = consensus_digests.seal();
        let batches = batch_digests.seal();
        pos.and(consensus)
            .and(batches)
            .map_err(|e| PackError::PersistError(format!("sealing a pack index: {e}")))
    }

    // Inner method (sibling of Inner::persist, consensus_pack.rs:1051) — flush only, no syncs:
    fn flush_data(&mut self) -> Result<(), PackError> {
        if !self.data.read_only() {
            self.data.flush().map_err(PackError::flush_failed)?;
        }
        Ok(())
    }

    /// The position index entry for consensus `number`, range-checked and checked against its
    /// neighbour: every write path (save, import, the WAL rebuild, the legacy v0 layout) appends
    /// outputs back to back, so an entry starts where the previous one ends (slot 0 ends where
    /// slot 1 starts). The entry CRC does not bind an entry to its slot, so this catches an entry
    /// misplaced into another slot before its offsets are served. The last slot needs no
    /// neighbour: the open checks that it ends at the data length ([`Self::files_consistent`]).
    fn checked_entry(&self, number: u64) -> Result<IndexPositions, PackError> {
        // Validate the range like consensus_header_by_number; without this a number below
        // start_consensus_number would saturate to index 0 and silently return the epoch's
        // first output instead of an error.
        if number < self.epoch_meta.start_consensus_number {
            return Err(PackError::ConsensusNumberTooLow);
        }
        let len = self.consensus_pos_idx.len() as u64;
        if number >= self.epoch_meta.start_consensus_number + len {
            return Err(PackError::ConsensusNumberTooHigh);
        }
        let slot = number - self.epoch_meta.start_consensus_number;
        let get = |slot: u64| {
            self.consensus_pos_idx.get(slot).map_err(|e| PackError::ReadError(e.to_string()))
        };
        let entry = get(slot)?;
        let contiguous = if slot > 0 {
            get(slot - 1)?.output_end == entry.output_start
        } else if slot + 1 < len {
            entry.output_end == get(slot + 1)?.output_start
        } else {
            true
        };
        if !contiguous {
            return Err(PackError::CorruptPack(format!(
                "position index entry for consensus number {number} (bytes {}..{}) is not \
                 contiguous with its neighbour",
                entry.output_start, entry.output_end
            )));
        }
        Ok(entry)
    }

    /// Read and return all the bytes for consensus number (all batches and the consensus header).
    fn bytes_for_consensus(&self, number: u64) -> Result<Vec<u8>, PackError> {
        let IndexPositions { consensus_header: _, output_start, output_end } =
            self.checked_entry(number)?;
        let bytes = self
            .data
            .read_bytes(output_start, output_end)
            .map_err(|e| PackError::ReadError(e.to_string()))?;
        Ok(bytes.to_vec())
    }

    /// Return the byte offset in the data file just past the end of the consensus output for
    /// `number` (the `output_end` of its index entry). Range- and neighbour-checked like
    /// `bytes_for_consensus` ([`Self::checked_entry`]).
    fn output_end_for_consensus(&self, number: u64) -> Result<u64, PackError> {
        Ok(self.checked_entry(number)?.output_end)
    }

    /// Return the latest consensus header by reading directly from the pack index,
    /// bypassing the slot file (LatestConsensus). Used during startup recovery to
    /// get a ground-truth latest header consistent with read_last_committed.
    ///
    /// A read failure is propagated rather than reported as "no header". Recovery uses this
    /// header's sub-dag as the epoch seed chain anchor, and an absent anchor means "start a fresh
    /// chain", so collapsing an error into `None` would silently re-root the chain and fork
    /// execution permanently.
    fn latest_consensus_header(&self) -> Result<Option<ConsensusHeader>, PackError> {
        if self.consensus_pos_idx.is_empty() {
            return Ok(None);
        }
        let latest_number =
            self.epoch_meta.start_consensus_number + self.consensus_pos_idx.len() as u64 - 1;
        self.consensus_header_by_number(latest_number).map(Some)
    }

    /// The latest stored consensus number. Unlike [`Self::latest_consensus_header`], this is
    /// defined even for a meta-only pack (no outputs): `start + len - 1` is `start - 1` there —
    /// the previous epoch's final consensus number. `start_consensus_number >= 1` (epoch 0 starts
    /// at 1) so this is always well-defined; the `saturating_sub` is defense-in-depth — a malformed
    /// meta with `start == 0` and no outputs fails safe to `0` (which the startup hint-clamp then
    /// treats as "no durable tip" and clamps down to) rather than wrapping to `u64::MAX` in release
    /// and silently defeating
    /// [`ConsensusChain::clamp_latest_to_pack`](crate::consensus::ConsensusChain::clamp_latest_to_pack).
    fn latest_consensus_number(&self) -> u64 {
        (self.epoch_meta.start_consensus_number + self.consensus_pos_idx.len() as u64)
            .saturating_sub(1)
    }

    fn read_last_committed(&self) -> Result<HashMap<AuthorityIdentifier, Round>, PackError> {
        let mut res = HashMap::new();
        let iter = self.consensus_pos_idx.rev_iter_shared(50)?;
        for pos in iter {
            let pos = pos?;
            let block = self.data.fetch(pos.consensus_header)?.into_consensus()?;
            let id = block.sub_dag.leader().author().clone();
            let round = block.sub_dag.leader_round();
            let headers = block.sub_dag.headers();
            res.entry(id).and_modify(|r| *r = max(*r, round)).or_insert_with(|| round);
            for h in headers {
                res.entry(h.author().clone())
                    .and_modify(|r| *r = max(*r, h.round()))
                    .or_insert_with(|| h.round());
            }
        }
        Ok(res)
    }

    fn read_latest_commit_with_final_reputation_scores(
        &self,
    ) -> Result<Option<CommittedSubDag>, PackError> {
        let iter = self.consensus_pos_idx.rev_iter_shared(1000)?;
        for pos in iter {
            let pos = pos?;
            let commit = self.data.fetch(pos.consensus_header)?.into_consensus()?.sub_dag;
            // found a final of schedule score, so we'll return that
            if commit.reputation_scores().final_of_schedule {
                debug!(
                    "Found latest final reputation scores: {:?} from commit",
                    commit.reputation_scores(),
                );
                return Ok(Some(commit));
            }
        }
        debug!("No final reputation scores have been found");
        Ok(None)
    }

    /// True if the pack contains the batch for digest.
    ///
    /// Delegates to [`Self::batch`] so membership carries the same guards as a real read (data-end
    /// masking + digest re-verification) and can never report a spurious hit from a stale index
    /// entry that points at an offset reused by a different record. A miss short-circuits in
    /// `load` before any fetch, so only a genuine hit pays the read.
    fn contains_batch(&self, digest: BlockHash) -> bool {
        self.batch(digest).is_some()
    }

    /// Return the Batch for digest if found.
    ///
    /// [`Self::batch_checked`] with every failure collapsed to `None`. As
    /// [`Self::consensus_header_by_digest`], `None` is then both a quiet miss and an indexed
    /// record that cannot be served, which is logged: a lookup or a record that fails to load or
    /// decode at `error!`, and a record that hashes to another digest (an entry a rolled-back
    /// save left stale) at `warn!`. An entry past the data log's end (also left by a rolled-back
    /// save) stays a quiet miss.
    fn batch(&self, digest: BlockHash) -> Option<Batch> {
        let epoch = self.epoch_meta.epoch;
        match self.batch_checked(digest) {
            Ok(batch) => batch,
            Err(BatchReadError::NoRecordAt { .. }) => None,
            Err(BatchReadError::DigestMismatch { pos, found }) => {
                warn!(target: "consensus_pack", epoch, ?digest, got = ?found, pos, "batch loaded from the pack does not hash to its indexed digest (a stale index entry)");
                None
            }
            Err(e) => {
                error!(target: "consensus_pack", epoch, ?digest, "indexed batch could not be served from the pack: {e}");
                None
            }
        }
    }

    /// The batch stored under `digest`: `Ok(None)` only when the batch-digest index does not hold
    /// the digest ([`fetch_error_is_absent`]), every other failure an error (see
    /// [`BatchReadError`]). The record is re-hashed, so a batch is returned only under its own
    /// digest.
    fn batch_checked(&self, digest: BlockHash) -> Result<Option<Batch>, BatchReadError> {
        #[cfg(test)]
        if let Some(delay) = self.batch_read_delay {
            std::thread::sleep(delay);
        }
        let pos = match self.batch_digests.get(digest) {
            Ok(pos) => pos,
            Err(e) if fetch_error_is_absent(&e) => return Ok(None),
            Err(e) => return Err(BatchReadError::Read(e)),
        };
        // Not strictly needed (the fetch below fails past the end too), but it skips the fetch's
        // checks for an entry a rolled-back save left past the data log's end.
        if pos >= self.data.file_len() {
            return Err(BatchReadError::NoRecordAt { pos });
        }
        let batch = self
            .data
            .fetch(pos)
            .map_err(BatchReadError::Read)?
            .into_batch()
            .map_err(|_| BatchReadError::NotBatch { pos })?;
        // Verify the digest. A save rolled back after indexing leaves entries that a later save
        // can land another record under; this keeps every answer the batch named.
        let found = batch.digest();
        if found != digest {
            return Err(BatchReadError::DigestMismatch { pos, found });
        }
        Ok(Some(batch))
    }

    /// Count leaders in this pack (in rewards_counter) lower than last_executed_round.
    fn count_leaders(
        &self,
        last_executed_round: Round,
        rewards_counter: &RewardsCounter,
    ) -> Result<(), PackError> {
        let headers = self.consensus_pos_idx.len();
        let iter = self.consensus_pos_idx.rev_iter_shared(headers)?;
        for pos in iter {
            let pos = pos?;
            let header = self
                .data
                .fetch(pos.consensus_header)
                .map_err(|e| PackError::Fetch(e.to_string()))?
                .into_consensus()?;
            let leader_round = header.sub_dag.leader_round();

            if leader_round == 0 {
                continue;
            }
            if leader_round > last_executed_round {
                continue;
            }

            rewards_counter.inc_leader_count(header.sub_dag.leader().author());
        }
        Ok(())
    }
}

/// True when a [`FetchError`] from a digest-index lookup means the key is simply not present (a
/// legitimate miss), as opposed to a record that exists but could not be read.
///
/// The pack read paths use this to stay quiet on routine misses while logging every other
/// failure at `error!`: collapsing "exists but unreadable" into a silent `None` is exactly the
/// failure mode that let a startup resume fall back to a default consensus header at number 0
/// with no signal. `pub(crate)` so the epoch-record store
/// ([`crate::epoch_records`]) classifies absence with exactly the same rule instead of growing
/// a second, divergent classification.
pub(crate) fn fetch_error_is_absent(err: &FetchError) -> bool {
    match err {
        FetchError::NotFound => true,
        FetchError::DeserializeValue(_)
        | FetchError::IO(_)
        | FetchError::CrcFailed
        | FetchError::CorruptIndex(_)
        | FetchError::KeySize { .. }
        | FetchError::RequestedSizeTooLarge(_, _)
        | FetchError::RequestedDecompressSizeTooLarge(_) => false,
    }
}

/// The dedup'd, sorted set of batch digests `header`'s sub-dag references. This is exactly the set
/// of batch records (and their order) the header-first layout stores after the header, matching
/// what [`collect_batches`] writes for a locally-saved output.
fn declared_batch_digests(header: &ConsensusHeader) -> BTreeSet<BlockHash> {
    sub_dag_batch_digests(&header.sub_dag)
}

/// The dedup'd, sorted set of batch digests `sub_dag`'s certificates reference.
fn sub_dag_batch_digests(sub_dag: &CommittedSubDag) -> BTreeSet<BlockHash> {
    sub_dag.headers().iter().flat_map(|cert_header| cert_header.payload().keys().copied()).collect()
}

/// Gathers all the batches from consensus into an ordered Map by digest.
fn collect_batches(consensus: &ConsensusOutput) -> BTreeMap<BlockHash, Batch> {
    let mut batches = BTreeMap::new();
    // We want to make sure batches are saved to the pack in a deterministic order, so
    // collect them in a BTreeMap.
    for cert_batch in consensus.batches() {
        for batch in &cert_batch.batches {
            let digest = batch.digest();
            // Should not have duplicate batches across output.
            // They will be de-duped in the pack file by the BTreeMap if they do exist.
            batches.insert(digest, batch.clone());
        }
    }
    batches
}

/// The execution database's largest single growth step that [`IMPORT_MIN_FREE_BYTES`] makes room
/// for: tn-lmdb's default (1 GiB, `--db.growth-step` unset). A node whose execution database grows
/// by other steps gets its floor from [`import_min_free`]
/// (`ConsensusChain::with_execution_growth_step`).
pub const DEFAULT_EXECUTION_GROWTH_STEP: u64 = 1 << 30;

/// What an import's floor keeps free beside one growth step of the execution database: a growth
/// step of the live pack and one of a tndb log (one mmap step each, which may land in the same
/// moment as the execution database's), and 256 MiB for every other writer of the datadir.
const IMPORT_FREE_MARGIN: u64 = (256 << 20) + 2 * crate::archive::data_file::DEFAULT_MAX_MAP_SIZE;

/// The free-space floor of a stream import on a node whose execution database grows by at most
/// `execution_growth_step` bytes at a time: that step plus [`IMPORT_FREE_MARGIN`].
///
/// An import appends up to a whole epoch of peer-supplied bytes before its only authentication
/// (the final header against the certified epoch record), on the filesystem of the node's own
/// stores, which fail-stop the node when a write or a growth step fails. The import stops before
/// free space drops below this floor, re-checking it on a clock as well as on growth
/// ([`IMPORT_FREE_CHECK_INTERVAL`]), so a store's next growth step always fits, and an import still
/// open when the node's own writes eat into the margin stops and gives its space back within one
/// interval.
pub const fn import_min_free(execution_growth_step: u64) -> u64 {
    execution_growth_step.saturating_add(IMPORT_FREE_MARGIN)
}

/// The free-space floor of a stream import with the default execution growth step
/// ([`import_min_free`] of [`DEFAULT_EXECUTION_GROWTH_STEP`]).
pub const IMPORT_MIN_FREE_BYTES: u64 = import_min_free(DEFAULT_EXECUTION_GROWTH_STEP);

/// How far an import's data log may grow between free-space checks.
const IMPORT_FREE_CHECK_EVERY: u64 = 64 << 20;

/// How often an import re-checks the free space whatever its files did: a stream whose records
/// store to almost nothing never grows the data log by [`IMPORT_FREE_CHECK_EVERY`], while the
/// node's own stores keep growing on the same filesystem. The check is one `statvfs`.
const IMPORT_FREE_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// The window over which a floored import must write at least [`IMPORT_MIN_PROGRESS_BYTES`] to its
/// data log, or stop as [`PackError::ImportStalled`]. Progress is measured in what the import
/// writes, not in what the peer streams: the pack's records are re-encoded with zstd as they are
/// written, so the bytes a peer streams say nothing about the disk an import holds, or for how
/// long.
const IMPORT_PROGRESS_WINDOW: Duration = Duration::from_secs(300);

/// The data an import must write per [`IMPORT_PROGRESS_WINDOW`]. A requester holds a serving peer
/// to at least 1 MiB of pack per 30 s (the sync reader's throughput floor), 10 MiB per window, and
/// an honest pack's records are written as compressed as they were served (every pack writer uses
/// the same zstd encoder), so an honest import writes about ten times this, less the few records
/// still in flight.
const IMPORT_MIN_PROGRESS_BYTES: u64 = 1 << 20;

/// Free space a check needs beyond the floor for each import in flight: what one import's files
/// may still take before its next check. Mmap growth preallocates real blocks up to one growth
/// step ([`DEFAULT_MAX_MAP_SIZE`](crate::archive::data_file::DEFAULT_MAX_MAP_SIZE)) ahead of what a
/// file holds, and the data log and the batch-digest index are the files an import grows by whole
/// steps; the data log also grows by up to [`IMPORT_FREE_CHECK_EVERY`] between checks.
const IMPORT_FREE_HEADROOM: u64 =
    IMPORT_FREE_CHECK_EVERY + 2 * crate::archive::data_file::DEFAULT_MAX_MAP_SIZE;

/// The stream imports in this process that keep a free-space floor: several epochs can be fetched
/// at once, all onto the filesystem of the live stores, and each check makes room for every one of
/// them ([`DiskFloor`]).
static IMPORTS_IN_FLIGHT: AtomicU64 = AtomicU64::new(0);

/// One import counted in an imports-in-flight counter for as long as it is held.
struct ImportSlot(&'static AtomicU64);

impl ImportSlot {
    fn take(in_flight: &'static AtomicU64) -> Self {
        in_flight.fetch_add(1, Ordering::SeqCst);
        Self(in_flight)
    }

    /// The imports in flight, this one included.
    fn imports(&self) -> u64 {
        self.0.load(Ordering::SeqCst).max(1)
    }
}

impl Drop for ImportSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Stops a stream import before free space on `dir`'s filesystem drops below `min_free`. Falling
/// short is a local condition, not the sending peer's fault (an honest epoch on a nearly full disk
/// looks the same), so it is an [`io::ErrorKind::StorageFull`] I/O error that charges no penalty.
///
/// The floor holds the import's slot in an imports-in-flight counter (the process-wide
/// [`IMPORTS_IN_FLIGHT`] in production) from its creation until it drops, when the import's
/// blocking half returns, whatever its outcome. A floor of `0` takes no slot: it never checks. It
/// is `db load-state`'s restore's alone, which runs offline in its own process, where no floored
/// import runs beside it; `db load-state --verify-only`, which may run beside a node, keeps the
/// node's floor.
///
/// The import's blocking half checks the floor as its data log grows; the reader's task checks it
/// again on a clock ([`ImportClock`], from [`Self::clock`]), with the data length the blocking half
/// last reported, which is also what the clock's progress bound measures.
struct DiskFloor {
    dir: PathBuf,
    min_free: u64,
    /// The data length at the last check, `None` before the first.
    checked_at: Option<u64>,
    /// This import's place among the imports in flight; `None` for a floor of `0`.
    slot: Option<ImportSlot>,
    /// The data length at the last call of [`Self::check`], shared with the import's clock.
    written: Arc<AtomicU64>,
}

impl DiskFloor {
    /// A floor of `min_free` for an import into `dir`, counted in `in_flight` unless `min_free` is
    /// `0`.
    fn new(dir: PathBuf, min_free: u64, in_flight: &'static AtomicU64) -> Self {
        let slot = (min_free != 0).then(|| ImportSlot::take(in_flight));
        Self { dir, min_free, checked_at: None, slot, written: Arc::default() }
    }

    /// The checks on a clock that go with this floor, for the import's reader task, with the
    /// transfer's `deadline` (when it must end, and how long it was given) if it has one; `None`
    /// for a floor of `0`, which never stops an import.
    fn clock(&self, deadline: Option<(tokio::time::Instant, Duration)>) -> Option<ImportClock> {
        let in_flight = self.slot.as_ref()?.0;
        Some(ImportClock::new(
            self.dir.clone(),
            self.min_free,
            in_flight,
            self.written.clone(),
            deadline,
        ))
    }

    /// Check the free space once the import's data log has grown by [`IMPORT_FREE_CHECK_EVERY`]
    /// since the last check (and on the first call), and report `data_len` to the import's clock.
    /// A floor of `0` (an operator's own restore) never stops the import.
    fn check(&mut self, data_len: u64) -> Result<(), PackError> {
        let Some(slot) = &self.slot else { return Ok(()) };
        self.written.store(data_len, Ordering::Relaxed);
        if self.checked_at.is_some_and(|at| data_len < at.saturating_add(IMPORT_FREE_CHECK_EVERY)) {
            return Ok(());
        }
        self.checked_at = Some(data_len);
        check_free_space(&self.dir, self.min_free, slot.imports())
    }
}

/// Stop an import into `dir` unless the filesystem has `min_free` free plus
/// [`IMPORT_FREE_HEADROOM`] for each of the `imports` in flight, so what their files take before
/// their next checks cannot carry the filesystem below the floor. An unknown free space does not
/// stop it: a real shortage still surfaces as a write error.
fn check_free_space(dir: &Path, min_free: u64, imports: u64) -> Result<(), PackError> {
    let headroom = IMPORT_FREE_HEADROOM.saturating_mul(imports);
    match available_space(dir) {
        Ok(free) if free < min_free.saturating_add(headroom) => {
            Err(PackError::IO(Arc::new(io::Error::new(
                io::ErrorKind::StorageFull,
                format!(
                    "stream import into {} stopped: {free} bytes free, below the {min_free} bytes \
                     an import must leave plus the {headroom} the files of the {imports} \
                     import(s) in flight may take before their next checks",
                    dir.display(),
                ),
            ))))
        }
        _ => Ok(()),
    }
}

/// A floored import's checks on a clock, run by its reader task beside the stream every
/// [`IMPORT_FREE_CHECK_INTERVAL`], so they hold whatever the stream does:
/// - the free-space floor, as [`DiskFloor::check`] runs it (a held import gives its space back once
///   the node's own writes eat into the headroom above the floor);
/// - progress measured in what the import writes: at least [`IMPORT_MIN_PROGRESS_BYTES`] per
///   [`IMPORT_PROGRESS_WINDOW`], else [`PackError::ImportStalled`];
/// - the transfer's deadline, if the caller gave one: past it, [`PackError::ImportDeadline`].
///
/// The progress bound, like the sync reader's per-frame timeout and throughput floor, bounds how
/// fast an import must go, not how long it runs: a stream that keeps them ends only at its final
/// output or at the floor. The deadline bounds the length. The primary's epoch fetcher gives one to
/// every exchange in which the node is a public-tier requester or the serving peer is not staked,
/// and none to a committee-tier requester served by a staked peer, whose import nothing else bounds
/// in length.
struct ImportClock {
    dir: PathBuf,
    min_free: u64,
    in_flight: &'static AtomicU64,
    /// The import's data length, as its blocking half last reported it.
    written: Arc<AtomicU64>,
    ticks: tokio::time::Interval,
    /// When the current progress window started, and the data length then.
    window_start: tokio::time::Instant,
    window_written: u64,
    /// When the transfer must have ended, and how long it was given; `None` for no deadline.
    deadline: Option<(tokio::time::Instant, Duration)>,
}

impl ImportClock {
    fn new(
        dir: PathBuf,
        min_free: u64,
        in_flight: &'static AtomicU64,
        written: Arc<AtomicU64>,
        deadline: Option<(tokio::time::Instant, Duration)>,
    ) -> Self {
        let now = tokio::time::Instant::now();
        let mut ticks =
            tokio::time::interval_at(now + IMPORT_FREE_CHECK_INTERVAL, IMPORT_FREE_CHECK_INTERVAL);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let window_written = written.load(Ordering::Relaxed);
        Self {
            dir,
            min_free,
            in_flight,
            written,
            ticks,
            window_start: now,
            window_written,
            deadline,
        }
    }

    /// Run the checks at every tick that is due; `Ready` with the error of the first that fails.
    fn poll_check(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<PackError> {
        while self.ticks.poll_tick(cx).is_ready() {
            if let Err(e) = self.check(tokio::time::Instant::now()) {
                return std::task::Poll::Ready(e);
            }
        }
        std::task::Poll::Pending
    }

    fn check(&mut self, now: tokio::time::Instant) -> Result<(), PackError> {
        check_free_space(&self.dir, self.min_free, self.in_flight.load(Ordering::SeqCst).max(1))?;
        if let Some((at, deadline)) = self.deadline {
            if now >= at {
                return Err(PackError::ImportDeadline { deadline });
            }
        }
        let elapsed = now.saturating_duration_since(self.window_start);
        if elapsed >= IMPORT_PROGRESS_WINDOW {
            let written = self.written.load(Ordering::Relaxed);
            let progress = written.saturating_sub(self.window_written);
            if progress < IMPORT_MIN_PROGRESS_BYTES {
                return Err(PackError::ImportStalled { written: progress, window: elapsed });
            }
            self.window_start = now;
            self.window_written = written;
        }
        Ok(())
    }
}

/// Bytes available to an unprivileged writer on the filesystem holding `path`.
#[allow(clippy::unnecessary_cast)] // the `statvfs` field widths differ by platform
fn available_space(path: &Path) -> io::Result<u64> {
    use std::os::unix::ffi::OsStrExt as _;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    // SAFETY: `path` is a NUL-terminated string that outlives the call, and `stat` is writable
    // memory of the type `statvfs` fills in; it is read only after the call reported success (0),
    // which means every field was written.
    let stat = unsafe {
        let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
        if libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error());
        }
        stat.assume_init()
    };
    Ok((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
}

/// An import pack that is discarded when it drops ([`Inner::discard_import`]: its files are
/// removed, not sealed), unless [`Self::keep`] took it out once the import succeeded. Every way
/// an import can stop short (an error, a reader that went away) leaves through a drop of this.
struct ImportGuard(Option<Inner>);

impl ImportGuard {
    /// The pack being filled.
    fn get(&mut self) -> &mut Inner {
        self.0.as_mut().expect("an import pack is present until it is kept")
    }

    /// The completed import, taken out so that it is kept.
    fn keep(mut self) -> Inner {
        self.0.take().expect("an import pack is kept once")
    }
}

impl Drop for ImportGuard {
    fn drop(&mut self) {
        if let Some(pack) = self.0.as_mut() {
            pack.discard_import();
        }
    }
}

/// What an import's stream reader ([`pump_import_frames`]) hands its blocking half: a record's
/// frame (CRC-checked, its payload still as stored), `None` at the stream's clean end, or the
/// error that ended the stream.
type ImportFrame = Result<Option<Vec<u8>>, PackError>;

/// A record of an import stream, decoded by the import's blocking half. A batch comes with its
/// digest, hashed from the record's payload ([`batch_payload_digest`]).
enum ImportRecord {
    Meta(EpochMeta),
    Header(Box<ConsensusHeader>),
    Batch(Batch, BlockHash),
}

/// The import's blocking half of the stream: the frames its reader sends, decompressed and
/// decoded here, on the blocking pool.
struct ImportRecords {
    frames: tokio::sync::mpsc::Receiver<ImportFrame>,
    compression: PackCompression,
    /// The decompression buffer, reused from record to record.
    payload: Vec<u8>,
}

impl ImportRecords {
    /// The next record, or `None` at the stream's clean end. Bytes that do not decompress or
    /// decode are the sender's ([`record_read_error`]), and so is a zstd record that
    /// `decompress_checked` refuses: one that is not exactly one frame, or is stored in more than
    /// `stored_bound` of its content (#1787). A reader that is gone without reporting an end means
    /// the import was abandoned: its future was dropped.
    fn next(&mut self) -> Result<Option<ImportRecord>, PackError> {
        let Some(frame) = self.frames.blocking_recv() else {
            return Err(PackError::ReadError("stream import abandoned".to_string()));
        };
        let Some(frame) = frame? else { return Ok(None) };
        let payload = match self.compression {
            PackCompression::None => &frame[..],
            PackCompression::ZStd => {
                crate::archive::pack_iter::decompress_checked(&frame, &mut self.payload)
                    .map_err(record_read_error)?
            }
        };
        let record = tn_types::try_decode::<PackRecord>(payload)
            .map_err(|e| record_read_error(FetchError::DeserializeValue(e.to_string())))?;
        Ok(Some(match record {
            PackRecord::EpochMeta(meta) => ImportRecord::Meta(meta),
            PackRecord::Consensus(header) => ImportRecord::Header(header),
            PackRecord::Batch(batch) => ImportRecord::Batch(batch, batch_payload_digest(payload)),
        }))
    }
}

/// The bcs variant index of [`PackRecord::Batch`]: the first byte of a batch record's payload.
const BATCH_RECORD_TAG: u8 = 1;

/// The digest of the batch a [`PackRecord::Batch`] record holds, hashed straight from the record's
/// (decompressed) `payload` instead of from a re-encode of the decoded batch.
///
/// `Batch::digest` hashes the batch's bcs encoding, and the payload is the bcs encoding of
/// `PackRecord::Batch(batch)`: the variant index (one byte, [`BATCH_RECORD_TAG`]) and then the
/// batch's own encoding. bcs is canonical and its decoder strict (minimal ULEB128 lengths and no
/// trailing bytes), so the payload of a record that decoded into `batch` is exactly what encoding
/// it would produce, and its bytes past the variant index hash to `batch.digest()`
/// (`test_batch_payload_digest_matches_batch_digest`). Only call it on a payload that decoded as a
/// batch.
fn batch_payload_digest(payload: &[u8]) -> BlockHash {
    debug_assert_eq!(payload.first(), Some(&BATCH_RECORD_TAG), "not a batch record");
    let mut hasher = tn_types::DefaultHashFunction::new();
    hasher.update(payload.get(1..).unwrap_or_default());
    BlockHash::from_slice(hasher.finalize().as_bytes())
}

/// Verify a streamed [`EpochMeta`] record links correctly to the previous epoch's record.
///
/// Extracted from [`Inner::stream_import`] as a free function (it is stateless) so the offline pack
/// validator ([`crate::pack_validate`]) can reuse the exact same epoch-linkage checks without
/// duplicating them.
///
/// Beyond the linkage this also pins the record's two internal identities to each other: the
/// embedded [`Committee`]'s own epoch must equal the record's `epoch`. The committee's epoch is
/// what SELECTED its bcs layout on the way in —
/// [`multi_workers_fork_active`](tn_types::forks::multi_workers_fork_active) reads the epoch
/// carried inside the value being decoded, not the record's — so a record whose committee claims a
/// different epoch was parsed under a layout the record's own epoch does not select, and no later
/// reader can tell. Both halves are then used as if they agreed: `epoch_meta.epoch` decides which
/// outputs [`Inner::check_save`] accepts, while `epoch_meta.committee` is the validator
/// set every output in the pack is decoded and verified against, and
/// [`ConsensusPack::stream_import`] reports `epoch()` from the request while `committee()` comes
/// from this record. A local write cannot break the equality — [`Inner::open_append`] derives the
/// record's epoch FROM the committee — so a divergence only ever arrives over the wire (peer epoch
/// sync) or from an imported bundle, which is precisely what this function screens.
///
/// Trust boundary: of the embedded committee, only its BLS key set is authenticated (against the
/// previous record's `next_committee`). Its other fields (each member's execution address,
/// network keys, host, stake) arrive unauthenticated from the peer, and a syncing node cannot
/// check them (it has not executed the previous epoch's final state). Today they reach only
/// telemetry (`CertifiedBatch::address`; fees go to each batch's own digest-covered
/// `beneficiary`), and nothing consensus-critical may come to depend on them.
///
/// [`Inner::open_append`] re-checks the same six fields, through
/// [`EpochMeta::authenticated_mismatch`], when it reopens a pack whose meta is already on disk,
/// but compares the key set against the committee its caller passes (the chain-derived one), not
/// against `previous_epoch.next_committee`, because `new_epoch` does not guarantee the two sets
/// are equal. It must never check more: a field this function does not authenticate holds the
/// serving peer's value in an imported pack, so comparing it would refuse a correctly imported
/// epoch.
/// Tightening starts here: authenticate a new field in this function first, then extend
/// `authenticated_mismatch` to match.
pub(crate) fn verify_epoch_meta(
    epoch: Epoch,
    previous_epoch: &EpochRecord,
    epoch_meta: &EpochMeta,
) -> Result<(), PackError> {
    // The record must be the one right before `epoch` (epoch 0 has none: its callers pass a
    // stand-in for epoch 0). Another is the caller's mismatch, whatever the meta says.
    if epoch != 0 && previous_epoch.epoch.checked_add(1) != Some(epoch) {
        return Err(PackError::LocalEpochMismatch { local: previous_epoch.epoch, found: epoch });
    }
    if epoch != epoch_meta.epoch {
        return Err(PackError::InvalidEpoch(
            epoch,
            format!("meta data epoch is {}", epoch_meta.epoch),
        ));
    }
    if epoch_meta.committee.epoch() != epoch_meta.epoch {
        return Err(PackError::InvalidEpoch(
            epoch,
            format!(
                "meta data epoch is {} but its committee is for epoch {}",
                epoch_meta.epoch,
                epoch_meta.committee.epoch()
            ),
        ));
    }
    let start_consensus_number = epoch_start_consensus_number(epoch, previous_epoch);
    if start_consensus_number != epoch_meta.start_consensus_number {
        return Err(PackError::InvalidEpoch(
            epoch,
            format!(
                "expected start consensus number {start_consensus_number}, got {}",
                epoch_meta.start_consensus_number
            ),
        ));
    }
    if previous_epoch.final_state != epoch_meta.genesis_exec_state {
        return Err(PackError::InvalidEpoch(
            epoch,
            format!(
                "expected final state {:?} meta final state {:?}",
                previous_epoch.final_state, epoch_meta.genesis_exec_state
            ),
        ));
    }
    if previous_epoch.final_consensus != epoch_meta.genesis_consensus {
        return Err(PackError::InvalidEpoch(
            epoch,
            format!(
                "expected final consensus {:?} meta final consensus {:?}",
                previous_epoch.final_consensus, epoch_meta.genesis_consensus
            ),
        ));
    }
    let committee: BTreeSet<BlsPublicKey> = previous_epoch.next_committee.iter().copied().collect();
    if epoch_meta.committee.bls_keys() != committee {
        return Err(PackError::InvalidEpoch(
            epoch,
            "epoch meta has unexpected committee".to_string(),
        ));
    }
    Ok(())
}

/// The most bootstrap servers an imported [`EpochMeta`]'s committee may list.
///
/// Bootstrap servers are dial hints nothing authenticates, and the one part of a meta whose size
/// the epoch does not fix: the authorities are the authenticated key set, each of a fixed size.
/// The limits here are constants rather than multiples of `committee.size()`, because an honest
/// list need not follow the committee. Only an epoch-0 committee lists servers today, copied from
/// the genesis committee file: the built-in `chain-configs/*/committee.yaml` files list none, and
/// `telcoin-network genesis` writes one per genesis validator. A hand-edited genesis file may list
/// servers that hold no seat. Builds before #1359 also copied the genesis committee's list (5
/// servers on testnet) into every later epoch's committee, whatever that epoch's size, and packs
/// they wrote are still served.
const MAX_IMPORTED_BOOTSTRAP_SERVERS: usize = 256;

/// The most workers one bootstrap server of an imported [`EpochMeta`] may list.
///
/// An honest entry lists one node per worker of its genesis validator (exactly one under the
/// pre-multi-worker layout). `number_of_workers()` cannot bound it: in an imported meta it is the
/// serving peer's value too, and the [`EpochRecord`] the meta is checked against carries no
/// worker count.
const MAX_IMPORTED_BOOTSTRAP_WORKERS: usize = 32;

/// The most bytes the bootstrap servers of an imported [`EpochMeta`] may take, bcs-encoded.
///
/// The counts above keep the list's shape sane; this is what bounds the record, since every node
/// carries a multiaddr and an optional RPC endpoint of variable length. An honest node encodes to
/// about 90 bytes (a quic multiaddr with its `/p2p` peer id, an ed25519 key, no RPC endpoint), so
/// the counts' extreme, 256 servers of 33 nodes each, takes about 0.8 MiB; the mainnet and testnet
/// lists (one worker per server) take about 3 KiB and 1.5 KiB.
const MAX_IMPORTED_BOOTSTRAP_BYTES: usize = 1024 * 1024;

/// Refuse an imported [`EpochMeta`] whose bootstrap servers are larger than any honest pack's.
///
/// [`verify_epoch_meta`] authenticates every field of the meta but the committee's non-key
/// fields, and of those only the bootstrap servers can grow. Left unbounded, a pack responder
/// could send a meta of up to the 16 MiB record cap that imports cleanly (stored as raw zstd
/// blocks it fits `stored_bound`), counts toward its own rate budget, and is decoded again, key
/// by key, on every later open of the pack (#1798). A refusal is
/// [`PackError::UndecodableRecord`]: the sender's bytes.
///
/// Runs on import only. A pack this node already holds opens whatever its meta lists, so a pack
/// imported before the check existed still opens.
fn check_imported_bootstrap_servers(epoch_meta: &EpochMeta) -> Result<(), PackError> {
    // borrowed: a copy would add one more full copy of a hostile meta's list before the refusal
    let servers = epoch_meta.committee.bootstrap_servers_ref();
    if servers.len() > MAX_IMPORTED_BOOTSTRAP_SERVERS {
        return Err(PackError::UndecodableRecord(format!(
            "epoch meta lists {} bootstrap servers, more than the {MAX_IMPORTED_BOOTSTRAP_SERVERS} \
             an import accepts",
            servers.len()
        )));
    }
    if let Some(server) =
        servers.values().find(|server| server.workers.len() > MAX_IMPORTED_BOOTSTRAP_WORKERS)
    {
        return Err(PackError::UndecodableRecord(format!(
            "epoch meta lists a bootstrap server with {} workers, more than the \
             {MAX_IMPORTED_BOOTSTRAP_WORKERS} an import accepts",
            server.workers.len()
        )));
    }
    let bytes = tn_types::encoded_size(servers)
        .map_err(|e| PackError::UndecodableRecord(format!("epoch meta bootstrap servers: {e}")))?;
    if bytes > MAX_IMPORTED_BOOTSTRAP_BYTES {
        return Err(PackError::UndecodableRecord(format!(
            "epoch meta bootstrap servers take {bytes} bytes, more than the \
             {MAX_IMPORTED_BOOTSTRAP_BYTES} an import accepts"
        )));
    }
    Ok(())
}

/// The first consensus number of `epoch`, given the record of the epoch before it.
///
/// Shared by [`Inner::open_append`], which writes it into a local meta, and [`verify_epoch_meta`],
/// which checks an imported meta against it, so the two can never disagree on where an epoch
/// starts.
fn epoch_start_consensus_number(epoch: Epoch, previous: &EpochRecord) -> u64 {
    if epoch == 0 {
        1
    } else {
        previous.final_consensus.number + 1
    }
}

/// Upper bound on how many `Batch` records `iter_to_output` will buffer before the terminating
/// `Consensus` record, derived from the committee that produced the output.
///
/// [`MAX_GC_DEPTH`] is the garbage-collection horizon, not the depth a commit actually reaches.
/// `order_dag` descends only to `gc_round + 1` and additionally skips any round already committed
/// per authority, so in practice a sub-DAG is only a handful of rounds deep (a leader commits every
/// couple of rounds).  It serves purely as a safe ceiling: because no certificate at or below
/// `gc_round` can ever be linked into a commit, a single `CommittedSubDag` references certificates
/// from at most [`MAX_GC_DEPTH`] distinct rounds, a deliberately loose over-estimate that holds
/// regardless of commit cadence.  With at most one certificate per authority per round and at most
/// [`MAX_HEADER_NUM_OF_BATCHES`] batches per header (the proposer self-limits and
/// `Header::validate` rejects oversized inbound headers), a legitimately committed output therefore
/// references at most `committee.size() * MAX_GC_DEPTH * MAX_HEADER_NUM_OF_BATCHES` unique batches.
/// Bounding the reader at exactly that maximum keeps the writer and reader in agreement by
/// construction (every executed output can be reconstructed) while still capping an unauthenticated
/// peer flood of `Batch` records (the sub-DAG is only authenticated *after* decode, and the
/// per-record size cap does not bound their count).
fn max_batches_per_output(committee: &Committee) -> usize {
    committee.size().saturating_mul(MAX_GC_DEPTH as usize).saturating_mul(MAX_HEADER_NUM_OF_BATCHES)
}

// Test-only override for `output_buffer_budget` so the per-output decoded-memory bound can be
// exercised without GB-scale fixtures. Thread-local, so parallel tests don't interfere.
#[cfg(test)]
thread_local! {
    static TEST_OUTPUT_BUFFER_BUDGET: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

/// Aggregate budget on the DECODED footprint (`tx_count * size_of::<Vec<u8>>() + tx_bytes`) of all
/// batches buffered for a single consensus output of `epoch`. `2x` the honest byte-content ceiling
/// (`max_batches_per_output * max_batch_size`): an honest output's per-transaction `Vec` overhead
/// is a small fraction of its bytes (real transactions are >= ~65 bytes), so this never rejects a
/// legitimate output, while a crafted flood of tiny transactions — each within the per-batch byte
/// cap but carrying 24 B of `Vec` overhead apiece — is rejected before it can exhaust memory.
fn output_buffer_budget(committee: &Committee, epoch: Epoch) -> usize {
    #[cfg(test)]
    if let Some(limit) = TEST_OUTPUT_BUFFER_BUDGET.with(|c| c.get()) {
        return limit;
    }
    max_batches_per_output(committee).saturating_mul(max_batch_size(epoch)).saturating_mul(2)
}

/// What the caller already knows about the consensus header of the output being decoded, used to
/// reject a bad or forged header the instant it is read — before any `Batch` record is buffered.
///
/// The header-first (v1) pack ordering makes this early check possible: the `ConsensusHeader` is
/// the first record, so an authenticated header (or a verified parent link) bounds everything that
/// follows to the batches it declares.
#[derive(Debug, Clone, Copy)]
pub enum HeaderExpectation {
    /// Nothing is known up front (local reads / full-pack replay): no early check.
    None,
    /// The header's OWN digest is known (single-output fetch against an already-verified hash). A
    /// mismatch is [`PackError::UnexpectedConsensusDigest`].
    Digest(ConsensusHeaderDigest),
    /// The header's PARENT digest is known (epoch-pack forward chain link). A mismatch is
    /// [`PackError::InvalidConsensusChain`].
    Parent(ConsensusHeaderDigest),
}

/// Verify a freshly read `header` against what the caller already knows ([`HeaderExpectation`]).
/// Called the instant the header record is decoded — before reading batches on the v1 path — so a
/// wrong/forged header is rejected without buffering the batches it declares.
fn check_header_expectation(
    header: &ConsensusHeader,
    expectation: HeaderExpectation,
) -> Result<(), PackError> {
    // A sub-dag names its leader as its last header; an empty one has no leader, so every
    // `leader()`-derived accessor (`leader_epoch`, `nonce`, `commit_timestamp`, `Display`, ...)
    // would panic. A committed output always names a leader, so reject a peer-supplied empty
    // sub-dag here -- the decode chokepoint `iter_to_output` and the streamed import pass through
    // before any leader access -- rather than let it reach `save_consensus_output` and panic the
    // critical import task.
    if header.sub_dag.is_empty() {
        return Err(PackError::EmptySubDag);
    }
    match expectation {
        HeaderExpectation::None => Ok(()),
        HeaderExpectation::Digest(expected) => {
            let got = header.digest();
            (got == expected)
                .then_some(())
                .ok_or(PackError::UnexpectedConsensusDigest { expected, got })
        }
        HeaderExpectation::Parent(expected) => {
            (header.parent_hash == expected).then_some(()).ok_or(PackError::InvalidConsensusChain)
        }
    }
}

/// Decode raw pack-file `bytes` for one consensus output into a [`ConsensusOutput`], using the
/// pack's `compression` and `committee`. Only the header-first layout (v1, and v2 which differs
/// from it only in the data-file sentinel) is decoded: a legacy v0 pack is migrated to v2 before it
/// is ever read (`ConsensusChain::get_static`), so a v0 `version` is refused.
pub(crate) async fn decode_output_bytes(
    bytes: Vec<u8>,
    version: u16,
    compression: PackCompression,
    committee: &Committee,
) -> Result<ConsensusOutput, PackError> {
    check_header_first(version)?;
    let reader = BufReader::new(Cursor::new(bytes));
    bytes_to_output(reader, compression, Duration::from_secs(5), committee).await
}

/// The pack-record bytes served to peers for one consensus output: the raw header-first `bytes`
/// read out of the data file, as is. A legacy v0 pack is migrated before it is ever served, so a v0
/// `version` is refused.
pub(crate) fn serve_output_bytes(bytes: Vec<u8>, version: u16) -> Result<Vec<u8>, PackError> {
    check_header_first(version)?;
    Ok(bytes)
}

/// Refuse any pack data `version` other than the header-first layout (v1/v2).
fn check_header_first(version: u16) -> Result<(), PackError> {
    match version {
        1 | 2 => Ok(()),
        _ => Err(PackError::InvalidVersion(PACK_VERSION, version)),
    }
}

/// Take an async stream of bytes that in pack file representation of ConsensusOutput and return the
/// ConsensusOutput.
pub async fn bytes_to_output<R: AsyncRead + Unpin>(
    stream: R,
    compression: PackCompression,
    timeout: Duration,
    committee: &Committee,
) -> Result<ConsensusOutput, PackError> {
    let mut stream_iter =
        AsyncPackIter::<PackRecord, R>::open_partial(stream, compression, PACK_VERSION)
            .await
            .map_err(|e| PackError::ReadError(e.to_string()))?;
    iter_to_output(&mut stream_iter, timeout, committee, HeaderExpectation::None).await
}

/// Decodes output streams for one epoch: what [`ConsensusPack::output_stream_decoder`] takes from a
/// pack, without the pack.
#[derive(Clone, Debug)]
pub struct OutputStreamDecoder {
    committee: Committee,
    compression: PackCompression,
}

impl OutputStreamDecoder {
    /// Stream-decode a v1 (header-first) pack-encoded [`ConsensusOutput`] from `reader`, verifying
    /// the header's digest equals `expected_digest` the instant the header record is read — BEFORE
    /// any batch record is buffered. Used on the requested-output receive path so an unverified
    /// peer stream cannot force buffering/decoding more than a single ≤`MAX_RECORD_SIZE` header
    /// record before the known hash is checked. Uses the epoch's committee (author -> execution
    /// address) and compression, so the stream must be of the same epoch. Each record must arrive
    /// within `record_timeout`.
    pub async fn decode_output_stream<R: AsyncRead + Unpin>(
        &self,
        reader: R,
        expected_digest: ConsensusHeaderDigest,
        record_timeout: Duration,
    ) -> Result<ConsensusOutput, PackError> {
        bytes_to_verified_output(
            reader,
            self.compression,
            record_timeout,
            &self.committee,
            expected_digest,
        )
        .await
    }
}

/// Take an async (v1, header-first) stream of pack-encoded ConsensusOutput bytes and return the
/// ConsensusOutput, verifying the header's digest equals `expected_digest` the instant it is read —
/// BEFORE any batch record is buffered. Used on the requested-output receive path, where the
/// expected header hash is already known (from verified gossip / a verified descendant's parent).
/// A mismatch is [`PackError::UnexpectedConsensusDigest`] and no batch bytes are read. A zstd
/// record that `decompress_checked` refuses is [`PackError::UndecodableRecord`]: one that is not
/// exactly one frame, or is stored in more than `stored_bound` of its content (#1787).
pub async fn bytes_to_verified_output<R: AsyncRead + Unpin>(
    stream: R,
    compression: PackCompression,
    timeout: Duration,
    committee: &Committee,
    expected_digest: ConsensusHeaderDigest,
) -> Result<ConsensusOutput, PackError> {
    let mut stream_iter =
        AsyncPackIter::<PackRecord, R>::open_partial(stream, compression, PACK_VERSION)
            .await
            .map_err(|e| PackError::ReadError(e.to_string()))?;
    iter_to_output(&mut stream_iter, timeout, committee, HeaderExpectation::Digest(expected_digest))
        .await
}

/// Private helper to read the next record from a pack iterator or timeout if it takes
/// longer than timeout.
async fn next_output_record<R: AsyncRead + Unpin>(
    iter: &mut AsyncPackIter<PackRecord, R>,
    timeout: Duration,
) -> Result<Option<PackRecord>, PackError> {
    match tokio::time::timeout(timeout, iter.next()).await {
        Ok(Some(Ok(rec))) => Ok(Some(rec)),
        Ok(Some(Err(e))) => Err(record_read_error(e)),
        Ok(None) => Ok(None),
        Err(_) => Err(PackError::ReadError("timeout".to_string())),
    }
}

/// Who a failure to read a record from a consensus-output stream is charged to.
fn record_read_error(error: FetchError) -> PackError {
    match error {
        // Bytes that frame but fail their CRC, do not decompress or deserialize, or declare an
        // oversized record are a fault of whoever produced them. A transport error (including a
        // truncated stream, a throughput-floor cut or a peer abort) says nothing about those
        // bytes.
        e @ (FetchError::CrcFailed
        | FetchError::DeserializeValue(_)
        | FetchError::RequestedSizeTooLarge(..)
        | FetchError::RequestedDecompressSizeTooLarge(_)) => {
            PackError::UndecodableRecord(e.to_string())
        }
        // A stream that ENDS inside a record was cut short by whoever produced it: a peer's sync
        // reader reports a clean end only after the peer's own `End` frame (a dropped connection
        // is `ConnectionAborted`), and a local file is simply truncated.
        FetchError::IO(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            PackError::UndecodableRecord(format!("record truncated: {e}"))
        }
        e => PackError::ReadError(e.to_string()),
    }
}

/// An import's stream reader: read `stream_iter`'s record frames, each within `timeout`, and hand
/// them to the import's blocking half through `frames` ([`Inner::stream_import`]). Stops after the
/// stream's end or failure (sent as the last frame), or once the blocking half stops taking frames
/// (it has the final, or failed). Only CRCs are checked here; nothing is decompressed.
async fn pump_import_frames<R: AsyncRead + Unpin>(
    stream_iter: &mut AsyncPackIter<PackRecord, R>,
    timeout: Duration,
    frames: tokio::sync::mpsc::Sender<ImportFrame>,
) {
    loop {
        let frame = match tokio::time::timeout(timeout, stream_iter.next_frame()).await {
            Ok(Some(Ok(frame))) => Ok(Some(frame)),
            Ok(Some(Err(e))) => Err(record_read_error(e)),
            Ok(None) => Ok(None),
            Err(_) => Err(PackError::ReadError("timeout".to_string())),
        };
        let last = !matches!(frame, Ok(Some(_)));
        if frames.send(frame).await.is_err() || last {
            return;
        }
    }
}

/// Take an iter over PackRecords that represent a ConsensusOutput and return the ConsensusOutput.
async fn iter_to_output<R: AsyncRead + Unpin>(
    stream_iter: &mut AsyncPackIter<PackRecord, R>,
    timeout: Duration,
    committee: &Committee,
    expectation: HeaderExpectation,
) -> Result<ConsensusOutput, PackError> {
    let mut referenced_batches = HashSet::new();
    let consensus_header = if let Some(record) = next_output_record(stream_iter, timeout).await? {
        match record {
            PackRecord::EpochMeta(_epoch_meta) => {
                return Err(PackError::UnexpectedRecord(
                    "unexpected epoch meta data found".to_string(),
                ))
            }
            PackRecord::Batch(_batch) => {
                return Err(PackError::UnexpectedRecord("unexpected batch found".to_string()))
            }
            PackRecord::Consensus(consensus_header) => consensus_header,
        }
    } else {
        return Err(PackError::NotConsensus);
    };
    // Header-first (v1): verify what the caller already knows BEFORE reading/buffering any batches.
    // An authenticated header (Digest) or a verified parent link (Parent) bounds everything that
    // follows to the batches the header declares; a wrong/forged header is rejected here.
    check_header_expectation(&consensus_header, expectation)?;
    // The committee decodes the output: its size bounds the batches, and each certificate author's
    // execution address comes from it. A committee of another epoch, as when the caller's epoch
    // record lags the output (a node catching up walks back from the next epoch before it has that
    // epoch's record), still decodes it: an author's execution address is its registry key in
    // every epoch. The per-batch size limit is the output's own epoch's. A failure that comes from
    // the committee (an author it lacks, a bound sized for it) is then the caller's state, not the
    // sender's, so it is a local `LocalEpochMismatch`, never charged to the sender.
    let output_epoch = consensus_header.sub_dag.leader_epoch();
    let from_committee = |error: PackError| {
        if output_epoch == committee.epoch() {
            error
        } else {
            PackError::LocalEpochMismatch { local: committee.epoch(), found: output_epoch }
        }
    };
    let parent_hash = consensus_header.parent_hash;
    let deliver = consensus_header.sub_dag;
    let num_blocks = deliver.num_primary_batches();
    let num_certs = deliver.len();

    let sub_dag = deliver;
    if num_blocks == 0 {
        return Ok(ConsensusOutput::new_with_subdag(sub_dag, parent_hash, consensus_header.number));
    }

    let mut expected_batch_digests = BTreeSet::new();
    let mut batch_digests = VecDeque::with_capacity(num_certs);
    for header in sub_dag.headers() {
        for (digest, _) in header.payload().iter() {
            expected_batch_digests.insert(*digest);
            batch_digests.push_back(*digest);
        }
    }
    let expected_digest_count = expected_batch_digests.len();
    // Bound how many batch records we will read for one output before the terminating
    // condition.  The header is read first, so a hostile stream cannot flood batches ahead of
    // it, but the header's sub-dag (attacker-controlled, bounded only by MAX_RECORD_SIZE) can
    // still declare a huge number of payload digests.  Reject early — before reading/buffering
    // any batches.  A legitimate ConsensusOutput references far fewer batches than this.
    let max_batches = max_batches_per_output(committee);
    if expected_digest_count > max_batches {
        return Err(from_committee(PackError::TooManyBatches(max_batches)));
    }
    let mut expected_batch_digests = expected_batch_digests.into_iter();

    let mut available_batches = HashMap::new();
    // Aggregate per-output budget on the DECODED footprint of the buffered batches (not just their
    // transaction bytes): each `Vec<u8>` transaction costs `size_of::<Vec<u8>>()` beyond its data,
    // so a flood of tiny transactions across the allowed batch fan-out could each pass the
    // per-batch byte cap yet still exhaust memory. 2x the honest byte-content ceiling — an
    // honest output's overhead is a small fraction of its bytes (real transactions are >= ~65
    // bytes) — so this never rejects a legitimate output while bounding the
    // crafted-tiny-transaction case.
    let output_buffer_limit = output_buffer_budget(committee, output_epoch);
    let mut buffered_decoded = 0usize;
    // Load and verify batches.  Batches are matched positionally against `expected_batch_digests`
    // (sorted digest order): producers write them in `BTreeMap`/`BTreeSet` digest order (see
    // `collect_batches` / `save_consensus_batches`), so the stream MUST arrive in that same order.
    // Out-of-order input is rejected below rather than silently reordered.
    let mut digest_count = 0;
    while let Some(record) = next_output_record(stream_iter, timeout).await? {
        match record {
            PackRecord::EpochMeta(_epoch_meta) => {
                return Err(PackError::UnexpectedRecord(
                    "unexpected epoch meta data found".to_string(),
                ))
            }
            PackRecord::Batch(batch) => {
                let Some(expected_digest) = expected_batch_digests.next() else {
                    return Err(PackError::UnexpectedRecord("unexpected batch found".to_string()));
                };
                let digest = batch.digest();
                if expected_digest != digest {
                    return Err(PackError::UnexpectedRecord(format!(
                        "unexpected batch found, expected {expected_digest}, got {}",
                        digest
                    )));
                }
                // Bound per-output buffering by the same measure the batch validator enforces at
                // production/gossip (`validate_batch_size_bytes`): the raw transaction-byte sum
                // against the epoch's `max_batch_size`. A record may be up to MAX_RECORD_SIZE
                // (16 MiB), but a legitimate batch is far smaller, so without this an attacker's
                // oversized batches inflate `available_batches` ~16x, an out-of-memory risk.
                // Rejecting before the insert keeps only batches within the limit buffered.
                let batch_bytes = batch.transactions.iter().map(|tx| tx.len()).sum::<usize>();
                let max = max_batch_size(output_epoch);
                if batch_bytes > max {
                    return Err(PackError::BatchTooLarge { size: batch_bytes, max });
                }
                // Charge this batch's decoded footprint against the per-output budget before
                // buffering.
                let batch_decoded = batch
                    .transactions
                    .len()
                    .saturating_mul(std::mem::size_of::<Vec<u8>>())
                    .saturating_add(batch_bytes);
                buffered_decoded = buffered_decoded.saturating_add(batch_decoded);
                if buffered_decoded > output_buffer_limit {
                    return Err(from_committee(PackError::OutputTooLarge {
                        size: buffered_decoded,
                        max: output_buffer_limit,
                    }));
                }
                referenced_batches.insert(digest);
                available_batches.insert(digest, batch);
                digest_count += 1;
                if digest_count == expected_digest_count {
                    // We loaded all the batches, so we are done.
                    break;
                }
            }
            PackRecord::Consensus(_consensus_header) => {
                return Err(PackError::UnexpectedRecord(
                    "unexpected consensusheader found".to_string(),
                ))
            }
        }
    }

    // map all fetched batches to their respective certificates for applying block rewards
    let mut batches = Vec::with_capacity(num_certs);
    for header in sub_dag.headers() {
        // create collection of batches to execute for this certificate
        let mut cert_batches = Vec::with_capacity(header.payload().len());

        // retrieve fetched batch by digest
        for digest in header.payload().keys() {
            if let Some(batch) = available_batches.remove(digest) {
                cert_batches.push(batch);
            } else if referenced_batches.contains(digest) {
                // Handle the case with dup batches.  This should be rare to non-existant so not
                // worried about the poor efficiency here.  This allows us
                // to remove in the common case to avoid a batch clone.
                if let Some(batch) = batches
                    .iter()
                    .flat_map(|cb: &CertifiedBatch| cb.batches.iter())
                    .chain(cert_batches.iter())
                    .find(|b| b.digest() == *digest)
                {
                    #[cfg(not(feature = "adiri"))]
                    cert_batches.push(batch.clone());

                    #[cfg(feature = "adiri")]
                    if sub_dag.leader_epoch() > tn_types::forks::ADIRI_DUP_BATCH_EPOCH {
                        // ADIRI BUG
                        // Epoch 74 and possibly other early epochs of adiri testnet had a bug
                        // with duplicate batches. We have to
                        // recreate it in order to sync testnet so we skip this push
                        // on adiri with early epochs.
                        cert_batches.push(batch.clone());
                    }
                } else {
                    return Err(PackError::MissingBatch);
                }
            } else {
                return Err(PackError::MissingBatch);
            }
        }

        let address = committee.authority(header.author()).map(|a| a.execution_address());
        if let Some(address) = address {
            // main collection for execution
            batches.push(CertifiedBatch { address, batches: cert_batches });
        } else {
            return Err(from_committee(PackError::MissingAuthority));
        }
    }
    Ok(ConsensusOutput::new(
        sub_dag,
        parent_hash,
        consensus_header.number,
        false,
        batch_digests,
        batches,
    ))
}

/// Values stored in the position index.
/// Note for the header-first layout (v1/v2) consensus_header and output_start are the same value;
/// only a legacy v0 pack (read solely by its migration) differs. Dropping the field is an index
/// format change.
#[derive(Debug, Copy, Clone)]
struct IndexPositions {
    /// The first byte of the ConsensusHeader record for position.
    consensus_header: u64,
    /// The first byte of the first Batch for the output at position.
    /// Reading bytes from output_start..output_end will provide all the
    /// bytes to build the consensus output at position.
    output_start: u64,
    /// The byte after the ConsensusHeader for the output at position.
    output_end: u64,
}

impl IndexPositions {
    fn new(consensus_header: u64, output_start: u64, output_end: u64) -> Self {
        Self { consensus_header, output_start, output_end }
    }
}
impl PosIndexValue for IndexPositions {
    fn encode(&self, buffer: &mut [u8]) {
        if buffer.len() != Self::buffer_len() {
            // Internal invariant: `encode` is only ever handed our own fixed-size scratch buffer
            // (never on-disk bytes), so a wrong length is a caller coding error, not data
            // corruption -- panic. (`decode`, which IS fed on-disk bytes, returns an error
            // instead.)
            panic!("buffer not 28 bytes");
        }
        let mut crc32_hasher = crc32fast::Hasher::new();
        buffer[..8].copy_from_slice(&self.consensus_header.to_le_bytes());
        buffer[8..16].copy_from_slice(&self.output_start.to_le_bytes());
        buffer[16..24].copy_from_slice(&self.output_end.to_le_bytes());
        crc32_hasher.update(&buffer[0..24]);
        let crc32 = crc32_hasher.finalize();
        buffer[24..28].copy_from_slice(&crc32.to_le_bytes());
    }

    fn decode(bytes: &[u8]) -> Result<Self, FetchError> {
        if bytes.len() != Self::buffer_len() {
            // A wrong-length slice means the on-disk PDX entry is truncated/malformed. Surface it
            // as an error rather than panic so a corrupt position index can never panic a read
            // or a recovery (the append-only-log integrity rule: corruption is reported, not
            // crashed on).
            return Err(FetchError::IO(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "position index entry is not 28 bytes",
            )));
        }
        let mut crc32_hasher = crc32fast::Hasher::new();
        crc32_hasher.update(&bytes[0..24]);
        let crc32 = crc32_hasher.finalize();
        let mut buf32 = [0_u8; 4];
        buf32.copy_from_slice(&bytes[24..28]);
        let crc32_from_buffer = u32::from_le_bytes(buf32);
        if crc32 != crc32_from_buffer {
            return Err(FetchError::CrcFailed);
        }
        let mut buf = [0_u8; 8];
        buf.copy_from_slice(&bytes[..8]);
        let consensus_header = u64::from_le_bytes(buf);
        buf.copy_from_slice(&bytes[8..16]);
        let output_start = u64::from_le_bytes(buf);
        buf.copy_from_slice(&bytes[16..24]);
        let output_end = u64::from_le_bytes(buf);
        Ok(Self { consensus_header, output_start, output_end })
    }

    /// 28, three u64s and u32 crc.
    fn buffer_len() -> usize {
        28
    }
}

/// Errors returned by consensus pack operations.
#[derive(Debug, Clone)]
pub enum PackError {
    /// An underlying I/O error.
    IO(Arc<io::Error>),
    /// A required batch was not found.
    MissingBatch,
    /// Failed to load or decode a batch record.
    BatchLoad(String),
    /// Failed to load or decode the epoch meta record.
    EpochLoad(String),
    /// Failed to append a record to the data log.
    Append(String),
    /// Failed to append an entry to an index.
    IndexAppend(String),
    /// Failed to fetch a record from the data log.
    Fetch(String),
    /// Failed to open the pack's data file or one of its indexes.
    Open(Arc<OpenError>),
    /// The operation requires a writable pack but this one is read-only.
    ReadOnly,
    /// Expected a consensus-header record but found another kind.
    NotConsensus,
    /// Expected a batch record but found another kind.
    NotBatch,
    /// Expected the epoch-meta record but found another kind (or none).
    NotEpoch,
    /// A different output is already stored under this consensus number: saving `got` would be
    /// reported as persisted while the pack keeps `stored`.
    ConflictingOutput {
        /// The consensus number both outputs claim.
        number: u64,
        /// Digest of the output already in the pack.
        stored: ConsensusHeaderDigest,
        /// Digest of the output being saved.
        got: ConsensusHeaderDigest,
    },
    /// Error reading from a record stream: a transport failure or timeout, which says nothing
    /// about the bytes the sender produced. Also a read of a local data log that the disk failed,
    /// which says nothing about the bytes on disk: recovery refuses with it rather than cut there.
    ReadError(String),
    /// A record in a consensus-output stream (a peer's epoch pack or requested output, or a pack
    /// being decoded) is out of place or is not what its header declares: an `EpochMeta` or header
    /// where a batch belongs, a batch before any header, or a batch whose digest is not the next
    /// one the header declares.
    UnexpectedRecord(String),
    /// A record in a consensus-output stream framed but failed its CRC, did not deserialize, or
    /// declared an oversized record.
    UndecodableRecord(String),
    /// A certificate author is not present in the pack's committee.
    MissingAuthority,
    /// The local state an output or a pack was checked with belongs to another epoch: a committee
    /// of epoch `local` that cannot decode an output of epoch `found` (it lacks an author, or a
    /// bound sized for it is too small), or the record of epoch `local` given as the one before
    /// epoch `found`. The caller's state is behind or mismatched (for example an epoch record that
    /// lags the output), so this is never charged to the sender.
    LocalEpochMismatch {
        /// The epoch of the caller's committee or previous-epoch record.
        local: Epoch,
        /// The epoch of the output or pack being checked.
        found: Epoch,
    },
    /// The consensus headers do not form a valid parent-linked chain.
    InvalidConsensusChain,
    /// An output carried more batches than its sub-dag references.
    ExtraBatches,
    /// An output is missing batches that its sub-dag references.
    MissingBatches,
    /// The pack's epoch meta did not match what was expected for this epoch.
    InvalidEpoch(Epoch, String),
    /// The pack is closed: it was sealed (`close`, `seal_now`), or a save that panicked took its
    /// state out of service, so it serves no more requests.
    SendFailed,
    /// The blocking-pool task running a request ended without an answer (it panicked, or the
    /// runtime is shutting down).
    ReceiveFailed,
    /// Failed to durably persist the pack.
    PersistError(String),
    /// A consensus number did not match what the pack expected next, in the order `(expected,
    /// got)` — matching the `Display` impl and every construction site. (An out-of-range
    /// number the pack simply can't serve uses [`Self::ConsensusNumberTooLow`] /
    /// [`Self::ConsensusNumberTooHigh`].)
    InvalidConsensusNumber(u64, u64),
    /// The consensus output for this number was already written.
    ConsensusNumberAlreadyAdded,
    /// The pack holds damaged durably-committed data that recovery cannot repair by truncation.
    /// Carries an operator-facing message with the pack path and remediation guidance.
    CorruptPack(String),
    /// The requested consensus number is below this pack's range.
    ConsensusNumberTooLow,
    /// The requested consensus number is above this pack's range.
    ConsensusNumberTooHigh,
    /// A record stream declared more batches for one output than is allowed.
    TooManyBatches(usize),
    /// A data pack version this build does not read here (`.0` is the current version, `.1` the
    /// one found): newer than this build, or a legacy v0 pack outside its migration.
    InvalidVersion(u16, u16),
    /// A streamed consensus header's digest did not match the expected (already-verified) digest.
    /// Signals an unambiguous fork or peer misbehavior on the requested-output receive path.
    UnexpectedConsensusDigest {
        /// The digest that was expected (already verified out-of-band).
        expected: ConsensusHeaderDigest,
        /// The digest that was actually received in the stream.
        got: ConsensusHeaderDigest,
    },
    /// A decoded consensus header carried a sub-dag with no headers, and therefore no leader.
    /// Every `leader()`-derived accessor panics on such a value, so it is rejected at decode
    /// time; a legitimately committed output always names its leader as its last header.
    EmptySubDag,
    /// A `Batch` record in an import stream carried more transaction bytes than the epoch's
    /// `max_batch_size`. Legitimate batches are capped at production/gossip by the batch
    /// validator, so this is peer misbehavior; rejecting it bounds per-output buffering to a
    /// legitimate size.
    BatchTooLarge {
        /// The offending batch's transaction-byte total.
        size: usize,
        /// The per-epoch limit (`max_batch_size`) it exceeded.
        max: usize,
    },
    /// The batches buffered for one consensus output exceeded the per-output decoded-memory
    /// budget. Bounds the DECODED footprint (each `Vec<u8>` transaction costs
    /// `size_of::<Vec<u8>>()` beyond its bytes), so a flood of tiny transactions across the
    /// allowed batch fan-out cannot OOM the import even though each individual batch is within
    /// `max_batch_size`.
    OutputTooLarge {
        /// The decoded footprint accumulated so far.
        size: usize,
        /// The per-output budget it exceeded.
        max: usize,
    },
    /// A peer stream import wrote less than its progress bound to its data log in one window
    /// (`IMPORT_MIN_PROGRESS_BYTES` per `IMPORT_PROGRESS_WINDOW`). An honest pack's records store
    /// about as large as they were served, and a requester reads a serving peer at well above the
    /// bound, so a stream that stores far less than it sends is the sender's.
    ImportStalled {
        /// The bytes the import wrote in the window.
        written: u64,
        /// How long the window ran.
        window: Duration,
    },
    /// A peer stream import ran past the deadline its caller gave the whole transfer. The rate
    /// and progress bounds do not end a stream that keeps them, so without it a peer could hold
    /// the epoch's only import for as long as it kept sending.
    ImportDeadline {
        /// How long the transfer was given.
        deadline: Duration,
    },
}

impl PackError {
    /// True when a static-pack open failed because the epoch's files are absent on disk: the
    /// data-file or an index-file open bottomed out in io `NotFound`. `Inner::open_static`
    /// opens the data file before anything else, so a missing `epoch-{N}` directory (or a
    /// never-created epoch) always surfaces as the data file's `NotFound`; an index file can
    /// bottom out there on its own while the data file still opens, because `stream_import`
    /// removes an incomplete epoch directory entry by entry before re-importing it, and the
    /// pre-classifier lookup fell back to staging during that window.
    ///
    /// Callers use this to distinguish an epoch whose files are not (or are no longer) on disk
    /// (a normal miss, answered with `None`) from files that are present but unreadable
    /// (corrupt pack, damaged header or index, non-`NotFound` I/O failure): a storage READ
    /// error that must propagate instead of being collapsed into a miss.
    pub fn is_missing_static_files(&self) -> bool {
        matches!(
            self,
            PackError::Open(open_error)
                if matches!(
                    open_error.as_ref(),
                    OpenError::DataFileOpen(LoadHeaderError::IO(io_error))
                    | OpenError::IndexFileOpen(LoadHeaderError::IO(io_error))
                        if io_error.kind() == io::ErrorKind::NotFound
                )
        )
    }

    /// True iff this is an index-open failure caused by the environment rather than by the index's
    /// contents: descriptor or memory exhaustion, a permission problem, an interrupted or
    /// would-block call, or a full disk/quota. Discarding the index cannot fix these and would
    /// throw away an index that may be intact (and the acked-output boundaries its position index
    /// holds), so the writable open surfaces them instead of rebuilding.
    pub fn is_environmental_index_error(&self) -> bool {
        let PackError::Open(open_error) = self else { return false };
        let OpenError::IndexFileOpen(LoadHeaderError::IO(io_error)) = open_error.as_ref() else {
            return false;
        };
        io_error_is_environmental(io_error)
    }

    /// The I/O error of an index open that failed to read or write the file itself, as a disk
    /// can: `None` for an absent file and for a short one (`UnexpectedEof`, a torn header), which
    /// are the file's contents, and for any error that is not an I/O error. Says nothing about
    /// what the index holds, so the writable open refuses rather than discarding it.
    pub(crate) fn index_read_failure(&self) -> Option<&io::Error> {
        let PackError::Open(open_error) = self else { return None };
        let OpenError::IndexFileOpen(LoadHeaderError::IO(io_error)) = open_error.as_ref() else {
            return None;
        };
        (!matches!(io_error.kind(), io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof))
            .then_some(io_error)
    }

    /// True for a failure the environment caused rather than a file's contents or a failing
    /// device: an [`PackError::IO`], a data-log open or an index open whose `io::Error` is
    /// environmental (descriptor or memory exhaustion, a permission problem, an interrupted or
    /// would-block call, a full disk or quota; see `io_error_is_environmental`). Judged by the
    /// inner error, not the variant: an `EIO` from a sync, a rename or an open is a failing disk,
    /// not the environment. Says nothing about the epoch and clears on its own, so the read-side
    /// heal does not back off on it (it does back off on a failing disk, which a rerun of the
    /// heal cannot fix), a seal check passes it through, and `db repair` reports it as an error
    /// to retry rather than as damage.
    pub fn is_environmental(&self) -> bool {
        match self {
            PackError::IO(e) => io_error_is_environmental(e),
            PackError::Open(open_error) => matches!(
                open_error.as_ref(),
                OpenError::DataFileOpen(LoadHeaderError::IO(e))
                | OpenError::IndexFileOpen(LoadHeaderError::IO(e))
                    if io_error_is_environmental(e)
            ),
            _ => false,
        }
    }

    /// True iff this is the "unwritten data file" open error: the `data` file has a physical size
    /// but is all zeros — a first write that sized the file (ftruncate + fsync) but crashed before
    /// the header was durable. There is nothing to rebuild; `repair_epoch` maps this to an
    /// actionable `Unrepairable`, and read-only doors surface it so the operator can remove the
    /// pack directory (a writable open reinitializes it in place).
    pub fn is_unwritten_data_file(&self) -> bool {
        matches!(
            self,
            PackError::Open(open_error)
                if matches!(
                    open_error.as_ref(),
                    OpenError::DataFileOpen(LoadHeaderError::Unwritten)
                )
        )
    }

    /// A failed data-log append: [`Self::IO`] when the OS failed the write (see
    /// [`Self::os_failed`]), else [`Self::Append`].
    fn append_failed(error: AppendError) -> Self {
        match error {
            AppendError::WriteDataError(os) => Self::os_failed("data append", os),
            error => Self::Append(error.to_string()),
        }
    }

    /// A failed append to the `index` index: [`Self::IO`] when the OS failed the write, else
    /// [`Self::IndexAppend`].
    fn index_append_failed(index: &str, error: AppendError) -> Self {
        match error {
            AppendError::WriteDataError(os) => {
                Self::os_failed(&format!("{index} index append"), os)
            }
            error => Self::IndexAppend(format!("{index} {error}")),
        }
    }

    /// A failed persist (the data log's sync, or the write before it): [`Self::IO`] when the OS
    /// failed it, else [`Self::PersistError`].
    fn persist_failed(error: CommitError) -> Self {
        match error {
            CommitError::Flush(FlushError::WriteData(os))
            | CommitError::DataFileSync(os)
            | CommitError::IndexFileSync(os)
            | CommitError::Failed(os) => Self::os_failed("persist", os),
            error => Self::PersistError(error.to_string()),
        }
    }

    /// A failed flush of the data log: [`Self::IO`] when the OS failed the write, else
    /// [`Self::PersistError`].
    fn flush_failed(error: FlushError) -> Self {
        match error {
            FlushError::WriteData(os) => Self::os_failed("flush", os),
            error => Self::PersistError(error.to_string()),
        }
    }

    /// The OS's failure of the write `step`, as [`Self::IO`] with its `io::ErrorKind` kept (a full
    /// disk is not a failed device) and `step` in its message.
    fn os_failed(step: &str, os: io::Error) -> Self {
        Self::IO(Arc::new(io::Error::new(os.kind(), format!("{step}: {os}"))))
    }
}

/// True for an I/O failure caused by the environment rather than by a file's contents: descriptor
/// or memory exhaustion, a permission problem, an interrupted or would-block call, or a full
/// disk/quota. Discarding or condemning a file cannot fix these, and they clear on their own.
fn io_error_is_environmental(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::PermissionDenied
            | io::ErrorKind::OutOfMemory
            | io::ErrorKind::Interrupted
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::StorageFull
            | io::ErrorKind::QuotaExceeded
            | io::ErrorKind::ResourceBusy
    ) || matches!(error.raw_os_error(), Some(libc::EMFILE) | Some(libc::ENFILE))
}

impl Error for PackError {}
impl Display for PackError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PackError::IO(error) => write!(f, "IO({error})"),
            PackError::MissingBatch => write!(f, "Missing Batch"),
            PackError::BatchLoad(error) => write!(f, "Batch Load Error ({error})"),
            PackError::EpochLoad(error) => write!(f, "Epoch Load Error ({error})"),
            PackError::Append(error) => write!(f, "Data Append Error ({error})"),
            PackError::IndexAppend(error) => write!(f, "Index Append Error ({error})"),
            PackError::Fetch(error) => write!(f, "Fetch Error ({error})"),
            PackError::Open(error) => write!(f, "Open Error {error}"),
            PackError::ReadOnly => write!(f, "Read Only"),
            PackError::NotConsensus => write!(f, "Record is not a consensus header"),
            PackError::NotBatch => write!(f, "Record is not a Batch"),
            PackError::NotEpoch => write!(f, "Record is not an EpochMeta"),
            PackError::ReadError(error) => write!(f, "Read Error {error}"),
            PackError::ConflictingOutput { number, stored, got } => write!(
                f,
                "a different output is already stored for consensus number {number} (stored \
                 {stored}, saving {got})"
            ),
            PackError::UnexpectedRecord(error) => write!(f, "Unexpected record ({error})"),
            PackError::UndecodableRecord(error) => write!(f, "Undecodable record ({error})"),
            PackError::MissingAuthority => write!(f, "Missing authority"),
            PackError::LocalEpochMismatch { local, found } => {
                write!(f, "epoch {found} data checked with local state of epoch {local}")
            }
            PackError::InvalidConsensusChain => write!(f, "Broken consensus record chain"),
            PackError::ExtraBatches => write!(f, "Extra batches in pack file"),
            PackError::MissingBatches => write!(f, "Missing batches in pack file"),
            PackError::InvalidEpoch(epoch, msg) => {
                write!(f, "Epoch meta data incorrect, epoch {epoch}: {msg}")
            }
            PackError::SendFailed => write!(f, "Pack is closed"),
            PackError::ReceiveFailed => write!(f, "Pack request ended without a result"),
            PackError::PersistError(e) => write!(f, "Failed to persist: {e}"),
            PackError::InvalidConsensusNumber(expected, got) => {
                write!(f, "Consensus output MUST be added in consective order by number, expected {expected} and got {got}")
            }
            PackError::ConsensusNumberAlreadyAdded => {
                write!(
                    f,
                    "Consensus output MUST be added in consective order by number (already added)"
                )
            }
            PackError::CorruptPack(msg) => write!(f, "{msg}"),
            PackError::ConsensusNumberTooLow => write!(f, "Consensus number too low for this file"),
            PackError::ConsensusNumberTooHigh => {
                write!(f, "Consensus number too high for this file")
            }
            PackError::TooManyBatches(max) => {
                write!(f, "Too many batches buffered for one consensus output (max {max})")
            }
            PackError::InvalidVersion(expected, got) => {
                write!(f, "Unsupported pack file version {got} (current version {expected})")
            }
            PackError::UnexpectedConsensusDigest { expected, got } => {
                write!(f, "Consensus header digest mismatch: expected {expected}, got {got}")
            }
            PackError::EmptySubDag => {
                write!(f, "consensus header carries an empty sub-dag (no leader)")
            }
            PackError::BatchTooLarge { size, max } => {
                write!(f, "batch of {size} transaction bytes exceeds the {max}-byte limit")
            }
            PackError::OutputTooLarge { size, max } => {
                write!(
                    f,
                    "buffered batches for one output decode to {size} bytes, exceeds the \
                     {max}-byte per-output budget"
                )
            }
            PackError::ImportStalled { written, window } => {
                write!(
                    f,
                    "stream import wrote {written} bytes in {window:?}, under its progress bound"
                )
            }
            PackError::ImportDeadline { deadline } => {
                write!(f, "stream import did not finish within its {deadline:?} deadline")
            }
        }
    }
}

/// Why a checked batch read ([`ConsensusPack::batch_now`], [`PackReader`],
/// [`crate::consensus::ConsensusChain::live_batch`]) could not answer. A batch the pack does not
/// hold is `Ok(None)`, never one of these: each says the pack could not show whether it holds the
/// batch, or holds something else under its digest.
#[derive(Debug)]
pub enum BatchReadError {
    /// The batch-digest index lookup or the record's load failed: a damaged index or record
    /// (its CRC, decompression or decode), or an I/O error.
    Read(FetchError),
    /// The index names a position where the data log holds no record (at or past its end): an
    /// entry a save rolled back after indexing left behind (the pack fails every persist until a
    /// reopen rebuilds its indexes), or a damaged index.
    NoRecordAt {
        /// The position the index named.
        pos: u64,
    },
    /// The record the index names is not a batch.
    NotBatch {
        /// The position the index named.
        pos: u64,
    },
    /// The record the index names is a batch with another digest: an entry a rolled-back save
    /// left stale, with a later record written where it points.
    DigestMismatch {
        /// The position the index named.
        pos: u64,
        /// The digest of the batch stored there.
        found: BlockHash,
    },
    /// The pack is closed: it was sealed under the read (an epoch handoff seals the previous
    /// epoch's pack after a short grace), or a failed save took it out of service.
    Closed,
    /// The pack predates the v2 format. Its digest indexes use the old key placement, so a
    /// by-digest lookup misses batches it holds: only `ConsensusChain`'s read-side heal (a
    /// migration) makes it readable by digest.
    Legacy,
    /// The epoch's data log is not sealed: it is the live epoch, or the epoch a handoff is
    /// sealing. A past epoch that stays unsealed is damage (`db validate`, `db repair`).
    Unsealed,
    /// The epoch's pack failed to open ([`ConsensusPack::open_static`]). An epoch with no pack on
    /// disk is an error whose [`PackError::is_missing_static_files`] is true.
    Open(PackError),
    /// The epoch's data log is present but its derived files are missing or damaged, with no
    /// handoff or install in progress (`ConsensusChain`'s `LiveBatches::open_past`). The chain's
    /// read-side heal was asked to rebuild them from the data log, unless one is running or failed
    /// within the last minute; reads succeed once it is installed.
    Damaged(PackError),
}

impl Error for BatchReadError {}

impl Display for BatchReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read(e) => write!(f, "the batch could not be read from the pack: {e}"),
            Self::NoRecordAt { pos } => {
                write!(f, "the batch digest index names position {pos}, which holds no record")
            }
            Self::NotBatch { pos } => {
                write!(f, "the batch digest index names position {pos}, which is not a batch")
            }
            Self::DigestMismatch { pos, found } => write!(
                f,
                "the batch digest index names position {pos}, which holds the batch {found}"
            ),
            Self::Closed => write!(f, "the pack is closed"),
            Self::Legacy => write!(
                f,
                "the pack predates format v2 and cannot be read by digest until it is migrated"
            ),
            Self::Unsealed => write!(f, "the epoch's pack is not sealed"),
            Self::Open(e) => write!(f, "the epoch's pack failed to open: {e}"),
            Self::Damaged(e) => write!(
                f,
                "the epoch's pack is damaged beside its data log ({e}); its indexes are rebuilt \
                 from the data log, retry shortly"
            ),
        }
    }
}

impl From<OpenError> for PackError {
    fn from(value: OpenError) -> Self {
        Self::Open(Arc::new(value))
    }
}

impl From<FetchError> for PackError {
    fn from(value: FetchError) -> Self {
        Self::Fetch(value.to_string())
    }
}

impl From<io::Error> for PackError {
    fn from(value: io::Error) -> Self {
        Self::IO(Arc::new(value))
    }
}

#[cfg(test)]
pub(crate) mod test {
    use std::{
        collections::{BTreeMap, VecDeque},
        fs::{File, OpenOptions},
        io::{Seek as _, SeekFrom},
        num::NonZeroUsize,
        path::Path,
        sync::Arc,
        time::Duration,
    };

    use tempfile::TempDir;
    use tn_reth::RethChainSpec;
    use tn_test_utils::CommitteeFixture;
    use tn_types::{
        test_genesis, Batch, BlockHash, Certificate, CertifiedBatch, CommittedSubDag, Committee,
        ConsensusHeader, ConsensusHeaderDigest, ConsensusNumHash, ConsensusOutput, Epoch,
        EpochRecord, ExecHeader, Hash, HeaderBuilder, ReputationScores,
    };

    use crate::{
        archive::pack::{Pack, PackCompression, DATA_HEADER_BYTES},
        consensus_pack::{
            epoch_start_consensus_number, max_batches_per_output, ConsensusPack, EpochMeta,
            EpochMigrate, EpochRepair, Inner, OutputEncoder, PackRecord, PreparedOutput,
            PACK_VERSION,
        },
        mem_db::MemDatabase,
    };

    /// Build a [`ConsensusOutput`] whose single leader header references `num_batches` unique
    /// batches, standing in for a deep sub-DAG that exceeds the old fixed reconstruction cap
    /// but stays within the committee-derived bound.
    ///
    /// Reused by `pack_bench` as the single output-width knob for the observation benchmark.
    pub(crate) fn make_wide_test_output(
        committee: &Committee,
        chain: Arc<RethChainSpec>,
        number: u64,
        parent: ConsensusHeaderDigest,
        num_batches: usize,
    ) -> ConsensusOutput {
        // Reuse one transaction across many cheaply-distinct batches (each batch differs only by
        // its `epoch` field, which is enough to give it a unique digest) so a wide output
        // does not generate O(n^2) transactions.
        let txs =
            tn_reth::test_utils::batches(chain, 1).pop().expect("one batch").transactions().clone();
        let batches: Vec<Batch> = (0..num_batches as u32)
            .map(|epoch| Batch::new_for_test(txs.clone(), ExecHeader::default(), 0, epoch))
            .collect();
        let authorities = committee.authorities();
        let authority = authorities.first().expect("committee has authorities");
        let author_id = authority.id();
        let producer = authority.execution_address();

        let mut leader = Certificate::default();
        leader.update_header_author_for_test(author_id);
        // Accumulate the whole payload on a single builder so the header is only hashed once.
        let header = batches
            .iter()
            .fold(HeaderBuilder::from_header(leader.header()), |builder, batch| {
                builder.with_payload_batch(batch, 0_u16)
            })
            .build();
        leader.update_header_for_test(header);
        leader.update_header_round_for_test(1);
        leader.update_header_epoch_for_test(committee.epoch());

        let batch_digests: VecDeque<BlockHash> = batches.iter().map(|b| b.digest()).collect();
        let sub_dag = CommittedSubDag::new(
            vec![leader.clone()],
            leader,
            1,
            ReputationScores::default(),
            None,
            tn_types::EpochSeedChainValue::genesis_placeholder(),
        );
        ConsensusOutput::new(
            sub_dag,
            parent,
            number,
            false,
            batch_digests,
            vec![CertifiedBatch { address: producer, batches }],
        )
    }

    pub(crate) fn make_test_output(
        committee: &Committee,
        authority_index: usize,
        chain: Arc<RethChainSpec>,
        number: u64,
        parent: ConsensusHeaderDigest,
    ) -> ConsensusOutput {
        let batches_1 = tn_reth::test_utils::batches(chain, 4); // create 4 batches
        let authority_1 = committee
            .authorities()
            .get(authority_index)
            .expect("first in 4 auth committee for tests")
            .id();
        let batch_producer = committee
            .authorities()
            .get(authority_index)
            .expect("authority in committee")
            .execution_address();

        let mut leader_1 = Certificate::default();
        // update cert
        leader_1.update_header_author_for_test(authority_1);
        for batch in &batches_1 {
            let mut builder = HeaderBuilder::from_header(leader_1.header());
            builder = builder.with_payload_batch(batch, 0_u16);
            leader_1.update_header_for_test(builder.build());
        }
        let sub_dag_index_1 = 1;
        leader_1.update_header_round_for_test(sub_dag_index_1 as u32);
        leader_1.update_header_epoch_for_test(committee.epoch());
        let reputation_scores = ReputationScores::default();
        let previous_sub_dag = None;
        let batch_digests_1: VecDeque<BlockHash> = batches_1.iter().map(|b| b.digest()).collect();
        let subdag_1 = CommittedSubDag::new(
            vec![leader_1.clone()],
            leader_1,
            sub_dag_index_1,
            reputation_scores,
            previous_sub_dag,
            tn_types::EpochSeedChainValue::genesis_placeholder(),
        );
        ConsensusOutput::new(
            subdag_1.clone(),
            parent,
            number,
            false,
            batch_digests_1.clone(),
            vec![CertifiedBatch { address: batch_producer, batches: batches_1 }],
        )
    }

    /// Make a test output with two certificates from different authorities that share one
    /// batch digest.  The shared batch is only stored once in the pack file but must be
    /// assigned to both certificates when the output is rebuilt.
    fn make_test_output_shared_batch(
        committee: &Committee,
        chain: Arc<RethChainSpec>,
        number: u64,
        parent: ConsensusHeaderDigest,
    ) -> ConsensusOutput {
        let mut batches = tn_reth::test_utils::batches(chain, 3);
        let batch_2 = batches.pop().expect("three batches");
        let batch_1 = batches.pop().expect("three batches");
        let batch_0 = batches.pop().expect("three batches");

        let authorities = committee.authorities();
        let authority_a = authorities.first().expect("first in 4 auth committee");
        let authority_b = authorities.get(1).expect("second in 4 auth committee");

        let mut cert_a = Certificate::default();
        cert_a.update_header_author_for_test(authority_a.id());
        for batch in [&batch_0, &batch_1] {
            let builder =
                HeaderBuilder::from_header(cert_a.header()).with_payload_batch(batch, 0_u16);
            cert_a.update_header_for_test(builder.build());
        }
        cert_a.update_header_round_for_test(1);
        cert_a.update_header_epoch_for_test(committee.epoch());

        let mut cert_b = Certificate::default();
        cert_b.update_header_author_for_test(authority_b.id());
        // batch_1 is shared with cert_a's payload.
        for batch in [&batch_1, &batch_2] {
            let builder =
                HeaderBuilder::from_header(cert_b.header()).with_payload_batch(batch, 0_u16);
            cert_b.update_header_for_test(builder.build());
        }
        cert_b.update_header_round_for_test(1);
        cert_b.update_header_epoch_for_test(committee.epoch());

        let sub_dag = CommittedSubDag::new(
            vec![cert_a.clone(), cert_b.clone()],
            cert_b,
            1,
            ReputationScores::default(),
            None,
            tn_types::EpochSeedChainValue::genesis_placeholder(),
        );
        let batch_digests: VecDeque<BlockHash> =
            [batch_0.digest(), batch_1.digest(), batch_1.digest(), batch_2.digest()]
                .into_iter()
                .collect();
        ConsensusOutput::new(
            sub_dag,
            parent,
            number,
            false,
            batch_digests,
            vec![
                CertifiedBatch {
                    address: authority_a.execution_address(),
                    batches: vec![batch_0, batch_1.clone()],
                },
                CertifiedBatch {
                    address: authority_b.execution_address(),
                    batches: vec![batch_1, batch_2],
                },
            ],
        )
    }

    /// Epoch for the shared-batch scenarios: one above the adiri dup-batch replay cutoff
    /// (`ADIRI_DUP_BATCH_EPOCH`, 160), so the rebuilt output keeps the shared batch under every
    /// feature set and `compare_outputs` stays cfg-free (#1128). The literal is hard-coded
    /// because the constant only exists under the `adiri` feature; the assertion below pins the
    /// relation where the constant is visible. The replay (drop) side at low epochs is pinned by
    /// `test_shared_batch_replay_below_adiri_dup_cutoff`.
    const SHARED_BATCH_EPOCH: Epoch = 161;

    #[cfg(feature = "adiri")]
    const _: () = assert!(SHARED_BATCH_EPOCH > tn_types::forks::ADIRI_DUP_BATCH_EPOCH);

    /// Previous-epoch record linking a pack opened at [`SHARED_BATCH_EPOCH`]: final consensus
    /// number 0 keeps `start_consensus_number` at 1 and the final consensus hash keeps the
    /// first output's parent at the default header digest, so the scenario keeps the shape the
    /// epoch-0 tests use.
    fn shared_batch_previous_epoch(committee: &Committee) -> EpochRecord {
        EpochRecord {
            // 160 here is only `SHARED_BATCH_EPOCH - 1`, not the adiri cutoff; the
            // open, verify, and stream-import paths do not read this field.
            epoch: SHARED_BATCH_EPOCH - 1,
            committee: committee.bls_keys().iter().copied().collect(),
            next_committee: committee.bls_keys().iter().copied().collect(),
            final_consensus: ConsensusNumHash::new(0, ConsensusHeader::default().digest()),
            ..Default::default()
        }
    }

    pub(crate) fn compare_outputs(output1: &ConsensusOutput, output2: &ConsensusOutput) {
        assert_eq!(output1.digest(), output2.digest(), "Consensus Output have different hashes");
        assert_eq!(
            output1.batch_digests().len(),
            output2.batch_digests().len(),
            "Batch digests not the same length"
        );
        for (bi, batch_digest) in output1.batch_digests().iter().enumerate() {
            assert_eq!(
                batch_digest,
                output2.batch_digests().get(bi).unwrap(),
                "Batch digests are not the same"
            );
        }
        assert_eq!(output1.batches().len(), output2.batches().len(), "Batches not the same length");
        for (bi, batch) in output1.batches().iter().enumerate() {
            let batch2 = output2.batches().get(bi).unwrap();
            assert_eq!(batch.address, batch2.address);
            assert_eq!(
                batch.batches.len(),
                batch2.batches.len(),
                "Batch lengths within the certified batch are not the same"
            );
            for (b1, b2) in batch.batches.iter().zip(batch2.batches.iter()) {
                assert_eq!(b1, b2, "Batches (with certified batch) not the same");
            }
        }
    }

    /// Poll `condition` every 25ms until it holds, panicking with a clear message if it
    /// does not become true within 10s. Bounded, event-driven replacement for fixed sleeps.
    async fn wait_for(mut condition: impl AsyncFnMut() -> bool, msg: &str) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !condition().await {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out after 10s waiting for {msg}"));
    }

    /// Exercise the full `ConsensusPack` lifecycle (append, read-back, persist, reopen-static) on
    /// the memory-mapped file backend, so the mmap wiring for the data file + position index is
    /// covered by the default suite (the side-by-side timing lives in the `#[ignore]`d
    /// `pack_file_bench`).
    #[tokio::test]
    async fn test_consensus_pack_mmap_backend() {
        let temp_dir = TempDir::with_prefix("test_consensus_pack_mmap").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let committee = fixture.committee();
        let previous_epoch = EpochRecord {
            epoch: 0,
            committee: committee.bls_keys().iter().copied().collect(),
            next_committee: committee.bls_keys().iter().copied().collect(),
            ..Default::default()
        };
        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone())
            .expect("open mmap pack");

        let num_outputs = 50u64;
        let mut outputs = Vec::new();
        let mut parent = ConsensusHeader::default().digest();
        for number in 1..=num_outputs {
            let output =
                make_test_output(&committee, (number as usize) % 4, chain.clone(), number, parent);
            parent = output.consensus_header_hash();
            outputs.push(output.clone());
            pack.save_consensus_output(output).await.expect("save");
        }
        for (i, output) in outputs.iter().enumerate() {
            let db = pack.get_consensus_output(i as u64 + 1).await.expect("read back");
            compare_outputs(&db, output);
        }
        // Exercise the mmap digest index (hdx + odx overflow): every header and batch digest must
        // resolve through the hash index.
        for output in &outputs {
            assert!(
                pack.contains_consensus_header(output.consensus_header_hash()).await,
                "header digest must be found in the mmap hdx",
            );
            for batch_digest in output.batch_digests() {
                assert!(
                    pack.contains_batch(*batch_digest).await,
                    "batch digest must be found in the mmap hdx",
                );
            }
        }
        pack.persist().await.expect("persist");
        drop(pack);

        // Reopen the finished pack read-only on the mmap backend and re-verify every output and a
        // digest lookup (the reopened mmap hdx/odx).
        let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static mmap");
        for (i, output) in outputs.iter().enumerate() {
            let db = pack.get_consensus_output(i as u64 + 1).await.expect("read back static");
            compare_outputs(&db, output);
        }
        for output in &outputs {
            assert!(
                pack.contains_consensus_header(output.consensus_header_hash()).await,
                "header digest must be found after mmap reopen",
            );
        }
    }

    /// A pack and the outputs to save into it, chained from the default header.
    fn pack_with_outputs(
        dir: &std::path::Path,
        count: u64,
    ) -> (ConsensusPack, EpochRecord, Committee, Vec<ConsensusOutput>) {
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let committee = fixture.committee();
        let previous_epoch = EpochRecord {
            epoch: 0,
            committee: committee.bls_keys().iter().copied().collect(),
            next_committee: committee.bls_keys().iter().copied().collect(),
            ..Default::default()
        };
        let pack = ConsensusPack::open_append(dir, previous_epoch.clone(), committee.clone())
            .expect("open pack");
        let mut parent = ConsensusHeader::default().digest();
        let outputs = (1..=count)
            .map(|number| {
                let output = make_test_output(
                    &committee,
                    (number as usize) % 4,
                    chain.clone(),
                    number,
                    parent,
                );
                parent = output.consensus_header_hash();
                output
            })
            .collect();
        (pack, previous_epoch, committee, outputs)
    }

    /// The batch digests of `output`.
    fn batch_digests_of(output: &ConsensusOutput) -> Vec<BlockHash> {
        output.batches().iter().flat_map(|c| c.batches.iter().map(Batch::digest)).collect()
    }

    /// Reads run on other threads while saves land, and every output a reader can see (its number
    /// at or below the latest) reads back whole: its header by number and by digest, and each of
    /// its batches, one at a time and all at once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_consensus_pack_reads_run_beside_saves() {
        let temp_dir = TempDir::with_prefix("test_pack_reads_beside_saves").expect("temp dir");
        let (pack, _, _, outputs) = pack_with_outputs(temp_dir.path(), 40);
        let outputs = Arc::new(outputs);
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|reader| {
                let (pack, outputs, done) = (pack.clone(), outputs.clone(), done.clone());
                tokio::spawn(async move {
                    let mut reads = 0_u64;
                    let mut next = reader as u64;
                    while !done.load(std::sync::atomic::Ordering::Acquire) {
                        let latest = pack.latest_consensus_number().await.expect("latest");
                        if latest == 0 {
                            tokio::task::yield_now().await;
                            continue;
                        }
                        next = next % latest + 1;
                        let output = &outputs[next as usize - 1];
                        let digest = output.consensus_header_hash();
                        let header = pack.consensus_header_by_number(next).await.expect("visible");
                        assert_eq!(header.digest(), digest, "output {next} by number");
                        let by_digest = pack.consensus_header_by_digest(digest).await;
                        assert_eq!(by_digest.map(|h| h.digest()), Some(digest), "by digest");
                        let digests = batch_digests_of(output);
                        for d in &digests {
                            let batch = pack.batch(*d).await.expect("a visible output's batch");
                            assert_eq!(batch.digest(), *d);
                        }
                        let all = pack.batches(digests.clone()).await;
                        assert!(all
                            .iter()
                            .zip(&digests)
                            .all(|(b, d)| b.as_ref().map(Batch::digest) == Some(*d)));
                        reads += 1;
                    }
                    reads
                })
            })
            .collect();
        for (i, output) in outputs.iter().enumerate() {
            pack.save_consensus_output(output.clone()).await.expect("save");
            if i % 4 == 0 {
                pack.persist().await.expect("persist");
            }
        }
        done.store(true, std::sync::atomic::Ordering::Release);
        let mut reads = 0;
        for reader in readers {
            reads += reader.await.expect("reader");
        }
        assert!(reads > 0, "the readers ran");
        assert_eq!(pack.latest_consensus_number().await.expect("latest"), 40);
        pack.close().await;
    }

    /// A save that fails part way (its records appended and indexed, then rolled back) is never
    /// visible: not to readers running beside it, and not after it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_consensus_pack_failed_save_is_never_visible() {
        let temp_dir = TempDir::with_prefix("test_pack_failed_save_unseen").expect("temp dir");
        let (pack, _, _, outputs) = pack_with_outputs(temp_dir.path(), 6);
        for output in &outputs[..5] {
            pack.save_consensus_output(output.clone()).await.expect("save");
        }
        let failed = outputs[5].clone();
        let earlier: std::collections::HashSet<BlockHash> =
            outputs[..5].iter().flat_map(batch_digests_of).collect();
        let unseen: Vec<BlockHash> =
            batch_digests_of(&failed).into_iter().filter(|d| !earlier.contains(d)).collect();
        assert!(!unseen.is_empty(), "the failed output has batches of its own");
        let digest = failed.consensus_header_hash();
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        async fn check(pack: ConsensusPack, digest: ConsensusHeaderDigest, unseen: Vec<BlockHash>) {
            assert_eq!(pack.latest_consensus_number().await.expect("latest"), 5);
            assert!(pack.consensus_header_by_digest(digest).await.is_none(), "its header");
            assert!(pack.batches(unseen).await.iter().all(Option::is_none), "its batches");
        }
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (pack, unseen, done) = (pack.clone(), unseen.clone(), done.clone());
                tokio::spawn(async move {
                    while !done.load(std::sync::atomic::Ordering::Acquire) {
                        check(pack.clone(), digest, unseen.clone()).await;
                    }
                })
            })
            .collect();
        pack.fail_next_save();
        let err = pack.save_consensus_output(failed).await.expect_err("injected failure");
        assert!(matches!(err, super::PackError::IndexAppend(_)), "{err:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
        done.store(true, std::sync::atomic::Ordering::Release);
        for reader in readers {
            reader.await.expect("reader");
        }
        check(pack.clone(), digest, unseen).await;
        pack.close().await;
    }

    /// A failed save's index invalidation is sticky: a later successful save on the same handle
    /// (a same-epoch re-entry, with no restart between) does not stamp the digest markers again,
    /// so even after a clean close the pack is not trusted as consistent, and the reopen rebuilds
    /// every index from the log. Every persist of the handle after the rollback fails (so the
    /// epoch end stops the node), though it still makes the data durable.
    #[tokio::test]
    async fn test_failed_save_keeps_the_indexes_invalid_until_reopen() {
        let temp_dir = TempDir::with_prefix("test_pack_sticky_invalid").expect("temp dir");
        let (pack, previous_epoch, committee, outputs) = pack_with_outputs(temp_dir.path(), 3);
        pack.save_consensus_output(outputs[0].clone()).await.expect("save");
        pack.persist().await.expect("persist before any rollback");
        pack.fail_next_save();
        assert!(pack.save_consensus_output(outputs[1].clone()).await.is_err(), "injected");
        for output in &outputs[1..] {
            pack.save_consensus_output(output.clone()).await.expect("save on the same handle");
            let err = pack.persist().await.expect_err("a rolled-back save fails every persist");
            assert!(matches!(err, super::PackError::PersistError(_)), "{err:?}");
        }
        pack.close().await;

        let base_dir = temp_dir.path().join("epoch-0");
        let data = Pack::<PackRecord>::open(
            base_dir.join(Inner::DATA_NAME),
            0,
            true,
            PackCompression::ZStd,
            PACK_VERSION,
        )
        .expect("open the data log");
        assert!(!data.opened_unclean(), "the close sealed the pack");
        let (mut pos, consensus_digests, batch_digests) =
            Inner::try_open_indexes(&base_dir, data.header(), true).expect("open the indexes");
        assert!(
            !Inner::files_consistent(&data, &mut pos, &consensus_digests, &batch_digests),
            "a later save must not make the invalidated indexes look consistent"
        );
        drop((data, pos, consensus_digests, batch_digests));

        let reopened = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee)
            .expect("the reopen rebuilds the indexes");
        assert_eq!(reopened.latest_consensus_number().await.expect("latest"), 3);
        for output in &outputs {
            let digest = output.consensus_header_hash();
            assert!(reopened.consensus_header_by_digest(digest).await.is_some(), "by digest");
            for batch in batch_digests_of(output) {
                assert!(reopened.batch(batch).await.is_some(), "its batches by digest");
            }
        }
        reopened.close().await;
    }

    /// A save that panics part way takes the pack out of service: the save fails, and so does every
    /// later read. The pack is not sealed as clean, so reopening it recovers from the data log:
    /// every output saved before the panic, and the one it cut off only as far as whole outputs
    /// reached the log (here the panic came after all its records were appended, so it is whole).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_consensus_pack_panicking_save_takes_the_pack_out_of_service() {
        let temp_dir = TempDir::with_prefix("test_pack_panicking_save").expect("temp dir");
        let (pack, previous_epoch, committee, outputs) = pack_with_outputs(temp_dir.path(), 4);
        for output in &outputs[..3] {
            pack.save_consensus_output(output.clone()).await.expect("save");
        }
        pack.persist().await.expect("persist");
        pack.panic_next_save();
        let err = pack.save_consensus_output(outputs[3].clone()).await.expect_err("panicked");
        assert!(matches!(err, super::PackError::ReceiveFailed), "{err:?}");
        assert!(!pack.is_alive(), "out of service");
        assert!(pack.latest_consensus_number().await.is_err());
        assert!(pack.batch(batch_digests_of(&outputs[0])[0]).await.is_none());
        drop(pack);
        let data = Pack::<PackRecord>::open(
            temp_dir.path().join("epoch-0").join(Inner::DATA_NAME),
            0,
            true,
            PackCompression::ZStd,
            PACK_VERSION,
        )
        .expect("open the data log");
        assert!(data.opened_unclean(), "a panicked save's state is never sealed as clean");
        drop(data);
        let reopened = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee)
            .expect("reopen recovers");
        assert_eq!(reopened.latest_consensus_number().await.expect("latest"), 4);
        for (i, output) in outputs.iter().enumerate() {
            let read = reopened.get_consensus_output(i as u64 + 1).await.expect("read back");
            compare_outputs(&read, output);
        }
        reopened.close().await;
    }

    /// `output`'s batches by digest, as a save encodes them.
    fn batches_by_digest(output: &ConsensusOutput) -> BTreeMap<BlockHash, Batch> {
        output
            .batches()
            .iter()
            .flat_map(|c| c.batches.iter().map(|b| (b.digest(), b.clone())))
            .collect()
    }

    /// Each record of an output by the batch digest it stores (the default digest for the
    /// header), in the order they are appended.
    type Records = Vec<(BlockHash, Vec<u8>)>;

    /// An output's records as `encoder` stores them, header first, plus how many of its lanes
    /// encoded any.
    fn encoded_records(
        output: &ConsensusOutput,
        batches: &BTreeMap<BlockHash, Batch>,
        mut encoder: OutputEncoder,
    ) -> Result<(Records, usize), super::PackError> {
        let records = {
            let prepared = PreparedOutput::encode(output, 0, batches.clone(), &mut encoder)?;
            std::iter::once((BlockHash::default(), prepared.header.to_vec()))
                .chain(prepared.batches.iter().map(|(digest, stored)| (*digest, stored.to_vec())))
                .collect()
        };
        let used = encoder.lanes.iter().filter(|lane| !lane.bytes.is_empty()).count();
        Ok((records, used))
    }

    /// Splitting an output's batches across lanes that compress at once stores the same records,
    /// in the same order, as encoding them one after another.
    #[test]
    fn test_split_encoding_matches_one_lane() {
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let output = make_wide_test_output(
            &fixture.committee(),
            chain,
            1,
            ConsensusHeader::default().digest(),
            40,
        );
        let batches = batches_by_digest(&output);
        for compression in [PackCompression::None, PackCompression::ZStd] {
            let lanes = |max_lanes| OutputEncoder::with_lanes(compression, u32::MAX, max_lanes, 1);
            let (one, used) = encoded_records(&output, &batches, lanes(1)).expect("one lane");
            assert_eq!(used, 1);
            let (split, used) = encoded_records(&output, &batches, lanes(4)).expect("four lanes");
            assert_eq!(used, 4, "{compression:?}: the batches were split across every lane");
            assert_eq!(one.len(), batches.len() + 1);
            assert!(
                one[1..].iter().map(|(digest, _)| *digest).eq(batches.keys().copied()),
                "the batches in digest order"
            );
            assert!(one == split, "{compression:?}: the same records in the same order");
        }
    }

    /// A lane whose thread fails to start (the system out of threads for a moment) has its batches
    /// encoded on the saving thread instead of failing the save, which would stop the node: the
    /// records are the same, in the same order.
    #[test]
    fn test_split_encoding_survives_a_failed_thread_start() {
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let output = make_wide_test_output(
            &fixture.committee(),
            chain,
            1,
            ConsensusHeader::default().digest(),
            40,
        );
        let batches = batches_by_digest(&output);
        let lanes =
            |max_lanes| OutputEncoder::with_lanes(PackCompression::ZStd, u32::MAX, max_lanes, 1);
        let (one, _) = encoded_records(&output, &batches, lanes(1)).expect("one lane");
        let mut failing = lanes(4);
        failing.fail_spawns = true;
        let (split, used) = encoded_records(&output, &batches, failing).expect("no thread started");
        assert_eq!(used, 4, "every lane still encoded its share");
        assert!(one == split, "the same records in the same order");
    }

    /// A record too large for the pack fails the whole encode, on the saving thread or on another
    /// lane, and the encoder then encodes the next output normally.
    #[test]
    fn test_an_oversized_batch_fails_the_encode_in_any_lane() {
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let output = make_wide_test_output(
            &fixture.committee(),
            chain,
            1,
            ConsensusHeader::default().digest(),
            1,
        );
        let batch = |fill: u8, len: usize| {
            Batch::new_for_test(vec![vec![fill; len]], ExecHeader::default(), 0, u32::from(fill))
        };
        // Eight 16 KiB batches, so four lanes each take two.
        let fits: BTreeMap<BlockHash, Batch> =
            (1..=8).map(|fill| batch(fill, 16 * 1024)).map(|b| (b.digest(), b)).collect();
        let encoder = || OutputEncoder::with_lanes(PackCompression::None, 20 * 1024, 4, 1);
        let (expected, used) = encoded_records(&output, &fits, encoder()).expect("all fit");
        assert_eq!(used, 4);
        // A 24 KiB batch first in digest order (the saving thread's lane), or last (another's).
        for digest in [BlockHash::ZERO, BlockHash::repeat_byte(0xff)] {
            let mut batches = fits.clone();
            batches.insert(digest, batch(9, 24 * 1024));
            let mut encoder = encoder();
            let err = PreparedOutput::encode(&output, 0, batches, &mut encoder)
                .err()
                .expect("a record past the cap");
            assert!(err.to_string().contains("exceeds the maximum"), "{err}");
            let (after, _) = encoded_records(&output, &fits, encoder).expect("the next output");
            assert!(after == expected, "the failed encode left nothing behind");
        }
    }

    /// Between saves the lanes keep their buffers only up to a total, not each up to it: a large
    /// output's buffers are freed after it, and an ordinary one's are kept for the next save. The
    /// total counts each lane's encoder stage too, which grows to the largest record it encoded.
    #[test]
    fn test_released_lanes_keep_a_bounded_total() {
        let mut encoder = OutputEncoder::with_lanes(PackCompression::None, u32::MAX, 8, 1);
        let kept = |encoder: &OutputEncoder| {
            encoder
                .lanes
                .iter()
                .map(|lane| lane.bytes.capacity() + lane.encoder.stage_capacity())
                .sum::<usize>()
        };
        for lane in encoder.lanes_for(8) {
            lane.bytes.reserve(OutputEncoder::RETAIN_BYTES / 2);
        }
        encoder.release();
        assert!(kept(&encoder) <= OutputEncoder::RETAIN_BYTES, "kept {}", kept(&encoder));
        assert!(kept(&encoder) > 0, "the first lanes keep theirs");
        // A 2 MiB record in each of eight lanes fills its buffer and its stage alike.
        let mut encoder = OutputEncoder::with_lanes(PackCompression::None, u32::MAX, 8, 1);
        let large = PackRecord::Batch(Batch::new_for_test(
            vec![vec![7; 2 << 20]],
            ExecHeader::default(),
            0,
            0,
        ));
        for lane in encoder.lanes_for(8) {
            lane.encode(&large).expect("encode");
        }
        assert!(kept(&encoder) > 2 * OutputEncoder::RETAIN_BYTES, "kept {}", kept(&encoder));
        encoder.release();
        assert!(kept(&encoder) <= OutputEncoder::RETAIN_BYTES, "kept {}", kept(&encoder));
        assert!(kept(&encoder) > 0, "the first lanes keep theirs");
        let mut encoder = OutputEncoder::with_lanes(PackCompression::None, u32::MAX, 8, 1);
        for lane in encoder.lanes_for(8) {
            lane.bytes.extend_from_slice(&[1; 1024]);
        }
        let before = kept(&encoder);
        encoder.release();
        assert_eq!(kept(&encoder), before, "an ordinary save's buffers are all kept");
        assert!(encoder.lanes.iter().all(|lane| lane.bytes.is_empty()), "and emptied");
    }

    /// A pack whose saves split their batches across lanes stores and serves the same outputs,
    /// byte for byte, as one that encodes each on one thread.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_consensus_pack_split_saves_store_the_same_outputs() {
        let one_dir = TempDir::with_prefix("test_pack_one_lane").expect("temp dir");
        let split_dir = TempDir::with_prefix("test_pack_split_lanes").expect("temp dir");
        let (one, previous_epoch, committee, outputs) = pack_with_outputs(one_dir.path(), 6);
        let split = ConsensusPack::open_append(split_dir.path(), previous_epoch, committee)
            .expect("open pack");
        one.set_encode_lanes(1, usize::MAX);
        split.set_encode_lanes(3, 1);
        for output in &outputs {
            let a = one.save_consensus_output(output.clone()).await.expect("save");
            let b = split.save_consensus_output(output.clone()).await.expect("save");
            assert_eq!(a, b, "the same encoded size");
        }
        assert_eq!(
            one.data_file_len().await.expect("length"),
            split.data_file_len().await.expect("length")
        );
        for (i, output) in outputs.iter().enumerate() {
            let number = i as u64 + 1;
            assert_eq!(
                one.get_consensus_output_bytes(number).await.expect("bytes"),
                split.get_consensus_output_bytes(number).await.expect("bytes"),
                "output {number}"
            );
            let read = split.get_consensus_output(number).await.expect("read back");
            compare_outputs(&read, output);
            let digests = batch_digests_of(output);
            let found = split.batches(digests.clone()).await;
            assert!(found.iter().all(Option::is_some), "every batch of output {number}");
        }
        one.close().await;
        split.close().await;
    }

    /// Decoding an output decompresses, decodes and hashes each of its batches (milliseconds for a
    /// large one), so `get_consensus_output` decodes on the blocking pool, as it reads, never on
    /// the caller's async worker.
    #[tokio::test]
    async fn test_get_consensus_output_decodes_off_the_caller() {
        let temp_dir = TempDir::with_prefix("test_pack_decode_off_caller").expect("temp dir");
        let (pack, _, _, outputs) = pack_with_outputs(temp_dir.path(), 1);
        pack.save_consensus_output(outputs[0].clone()).await.expect("save");
        let read = pack.get_consensus_output(1).await.expect("read back");
        compare_outputs(&read, &outputs[0]);
        let decoded_on = pack.shared.decoded_on.lock().expect("decoded");
        assert_ne!(decoded_on, std::thread::current().id(), "decoded on the caller's thread");
        pack.close().await;
    }

    /// A request for many batches takes the pack's lock once per batch, so a save landing while it
    /// runs waits for at most one batch read, not the whole request (a peer may ask for hundreds
    /// of batches of up to a megabyte each, and the save is on the path to execution). The request
    /// is parked between two reads; a save must finish while it waits there, and the request then
    /// reads every batch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_consensus_pack_batch_reads_let_saves_in_between() {
        let temp_dir = TempDir::with_prefix("test_pack_batch_reads_yield").expect("temp dir");
        let (pack, _, _, outputs) = pack_with_outputs(temp_dir.path(), 6);
        for output in &outputs[..5] {
            pack.save_consensus_output(output.clone()).await.expect("save");
        }
        let digests: Vec<BlockHash> = outputs[..5].iter().flat_map(batch_digests_of).collect();
        let read = 3;
        assert!(digests.len() > read + 1, "reads left on both sides of the save");
        let (reached, resume) = pack.pause_batches_after(read);
        let reader = {
            let pack = pack.clone();
            let digests = digests.clone();
            tokio::spawn(async move { pack.batches(digests).await })
        };
        reached.await.expect("the request paused between two reads");
        // Held behind the whole request (or even the read lock across this pause), the save would
        // wait for the resume below, which comes only after it: the timeout is the failure.
        tokio::time::timeout(
            Duration::from_secs(10),
            pack.save_consensus_output(outputs[5].clone()),
        )
        .await
        .expect("the save got in between the request's reads")
        .expect("a save beside the reads");
        resume.send(()).expect("resume the request");
        let batches = reader.await.expect("reader");
        assert_eq!(batches.len(), digests.len(), "one answer per digest");
        for (batch, digest) in batches.iter().zip(&digests) {
            assert_eq!(batch.as_ref().map(Batch::digest), Some(*digest), "every batch, in order");
        }
        pack.close().await;
    }

    /// A batches request the pack is sealed under (an epoch handoff seals it after a short grace)
    /// keeps the batches it already read, in order, and reports only the rest as misses, logged
    /// below error: it is routine, and the caller asks elsewhere for what it misses.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_consensus_pack_batches_sealed_mid_request_keeps_its_reads() {
        let temp_dir = TempDir::with_prefix("test_pack_batches_sealed").expect("temp dir");
        let (pack, _, _, outputs) = pack_with_outputs(temp_dir.path(), 3);
        for output in &outputs {
            pack.save_consensus_output(output.clone()).await.expect("save");
        }
        let digests: Vec<BlockHash> = outputs.iter().flat_map(batch_digests_of).collect();
        assert!(digests.len() >= 4, "a request that outlasts the seal");
        let read = 2;
        let (reached, resume) = pack.pause_batches_after(read);
        // The request runs on this thread, so its log line is captured here.
        let (batches, levels) = warnings_and_errors(|| {
            let runtime = tokio::runtime::Handle::current();
            tokio::task::block_in_place(|| {
                runtime.block_on(async {
                    // The handoff seals the pack under the request once a few reads are done.
                    let sealer = {
                        let pack = pack.clone();
                        tokio::spawn(async move {
                            reached.await.expect("the request paused");
                            pack.seal_now().await;
                            resume.send(()).expect("resume the request");
                        })
                    };
                    let batches = pack.batches(digests.clone()).await;
                    sealer.await.expect("sealer");
                    batches
                })
            })
        });
        assert_eq!(batches.len(), digests.len(), "one answer per digest");
        for (batch, digest) in batches.iter().zip(&digests).take(read) {
            assert_eq!(batch.as_ref().map(Batch::digest), Some(*digest), "kept in order");
        }
        assert!(batches[read..].iter().all(Option::is_none), "the rest are misses");
        assert!(
            !levels.contains(&tracing::Level::ERROR),
            "a request sealed under it is routine, not an error: {levels:?}"
        );
    }

    /// A read whose caller was cancelled keeps running on the blocking pool, but it is not a
    /// handle: the last real handle is still the sole one, and its `close` seals the pack (after
    /// the read it waits for) instead of leaving the seal to whichever drop comes last.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_consensus_pack_cancelled_read_does_not_hold_off_close() {
        let temp_dir = TempDir::with_prefix("test_pack_cancelled_read").expect("temp dir");
        let (pack, _, _, outputs) = pack_with_outputs(temp_dir.path(), 2);
        for output in &outputs {
            pack.save_consensus_output(output.clone()).await.expect("save");
        }
        let digests: Vec<BlockHash> = outputs.iter().flat_map(batch_digests_of).collect();
        assert!(digests.len() >= 4, "a read that outlasts the test's checks");
        pack.slow_batch_reads(Duration::from_millis(100));
        let reader = {
            let pack = pack.clone();
            tokio::spawn(async move { pack.batches(digests).await })
        };
        // The blocking read is under way; cancel its caller (dropping its handle).
        tokio::time::sleep(Duration::from_millis(30)).await;
        reader.abort();
        assert!(reader.await.is_err(), "cancelled");
        assert!(pack.is_sole_handle(), "the running read is not a handle");
        pack.persist().await.expect("persist");
        pack.close().await;
        // Only a sealed pack opens static: `close` sealed it, not a later drop.
        let sealed = ConsensusPack::open_static(temp_dir.path(), 0).expect("sealed by close");
        sealed.close().await;
    }

    /// A cancelled request for many batches stops at the read under way, rather than decoding
    /// the rest of them (up to a chunk's hundreds of batches) for no one. The request is parked
    /// after its first read and its caller cancelled there; once resumed it must end without
    /// another read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_consensus_pack_cancelled_batches_request_stops_reading() {
        use std::sync::atomic::Ordering;
        let temp_dir = TempDir::with_prefix("test_pack_cancelled_batches").expect("temp dir");
        let (pack, _, _, outputs) = pack_with_outputs(temp_dir.path(), 3);
        for output in &outputs {
            pack.save_consensus_output(output.clone()).await.expect("save");
        }
        let digests: Vec<BlockHash> = outputs.iter().flat_map(batch_digests_of).collect();
        assert!(digests.len() >= 8, "a request with reads left after the cancel");
        let (reached, resume) = pack.pause_batches_after(1);
        let reader = {
            let pack = pack.clone();
            tokio::spawn(async move { pack.batches(digests).await })
        };
        reached.await.expect("the request paused after its first read");
        reader.abort();
        assert!(reader.await.expect_err("aborted").is_cancelled(), "cancelled");
        let read_at_cancel = pack.shared.batches_read.load(Ordering::Relaxed);
        assert_eq!(read_at_cancel, 1, "the read before the pause");
        resume.send(()).expect("resume the request");
        // The blocking task holds the pack's state until it returns.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while Arc::strong_count(&pack.shared) > 1 {
            assert!(std::time::Instant::now() < deadline, "the cancelled request never ended");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            pack.shared.batches_read.load(Ordering::Relaxed),
            read_at_cancel,
            "the cancelled request read on for no one"
        );
        pack.close().await;
    }

    /// The split keeps the batches in order and gives each lane about an equal share of their
    /// bytes, and a small output is not split at all.
    #[test]
    fn test_split_runs_are_ordered_and_balanced() {
        let batch = |fill: u8, len: usize| {
            let batch = Batch::new_for_test(
                vec![vec![fill; len]],
                ExecHeader::default(),
                0,
                u32::from(fill),
            );
            (batch.digest(), batch)
        };
        let sizes = [40, 10, 10, 10, 10, 30, 30, 20, 20, 20];
        let batches: Vec<_> =
            sizes.iter().enumerate().map(|(i, kib)| batch(i as u8, kib * 1024)).collect();
        let encoder = OutputEncoder::with_lanes(PackCompression::ZStd, u32::MAX, 4, 1);
        let runs = encoder.split(batches.clone());
        let kib: Vec<usize> = runs
            .iter()
            .map(|run| run.iter().map(|(_, b)| b.transactions[0].len() / 1024).sum())
            .collect();
        assert_eq!(kib, [50, 60, 50, 40], "each run closes once the runs so far hold their share");
        let flat: Vec<BlockHash> = runs.into_iter().flatten().map(|(digest, _)| digest).collect();
        assert!(flat.iter().eq(batches.iter().map(|(digest, _)| digest)), "in order");

        let small = OutputEncoder::with_lanes(PackCompression::ZStd, u32::MAX, 4, 1024 * 1024);
        assert_eq!(small.split(batches).len(), 1, "under a lane's worth: not split");
        assert_eq!(small.split(Vec::new()).len(), 1, "no batches: one empty run");
    }

    #[tokio::test]
    async fn test_pack_save_wrong_epoch_rejected() {
        let temp_dir = TempDir::with_prefix("test_pack_wrong_epoch").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let committee = fixture.committee();
        let previous_epoch = EpochRecord {
            epoch: 0,
            committee: committee.bls_keys().iter().copied().collect(),
            next_committee: committee.bls_keys().iter().copied().collect(),
            ..Default::default()
        };
        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone())
            .expect("open pack");

        // An output whose leader epoch differs from the pack's epoch must be rejected by
        // Inner::save_consensus_output rather than appended at a saturated index.
        let next_committee = committee.advance_epoch_for_test(1);
        let parent = ConsensusHeader::default().digest();
        let wrong = make_test_output(&next_committee, 0, chain.clone(), 1, parent);
        assert_ne!(wrong.sub_dag().leader_epoch(), committee.epoch());
        let err = pack.save_consensus_output(wrong).await;

        assert!(
            matches!(err, Err(super::PackError::InvalidEpoch(..))),
            "expected InvalidEpoch, got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_pack_save_below_start_number_rejected() {
        let temp_dir = TempDir::with_prefix("test_pack_below_start").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let committee = fixture.committee();
        let previous_epoch = EpochRecord {
            epoch: 0,
            committee: committee.bls_keys().iter().copied().collect(),
            next_committee: committee.bls_keys().iter().copied().collect(),
            ..Default::default()
        };
        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone())
            .expect("open pack");

        // Epoch 0's first consensus number is `start_consensus_number` (1). A correct-epoch output
        // whose number is below that must be rejected, not folded onto index 0 by `saturating_sub`
        // (where it would masquerade as already-saved or overwrite output 0).
        let parent = ConsensusHeader::default().digest();
        let below = make_test_output(&committee, 0, chain.clone(), 0, parent);
        assert_eq!(below.sub_dag().leader_epoch(), committee.epoch());
        let err = pack.save_consensus_output(below).await;

        assert!(
            matches!(err, Err(super::PackError::InvalidConsensusNumber(1, 0))),
            "expected InvalidConsensusNumber(1, 0), got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_consensus_pack() {
        let temp_dir = TempDir::with_prefix("test_consensus_pack").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let committee = fixture.committee();
        let previous_epoch = EpochRecord {
            // If we can't find the recort then this we should be starting at epoch 0- use this
            // filler.
            epoch: 0,
            committee: committee.bls_keys().iter().copied().collect(),
            next_committee: committee.bls_keys().iter().copied().collect(),
            ..Default::default()
        };
        // Create and load some data in initial file.
        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
                .expect("open pack");

        let num_outputs = 1000;
        let mut outputs = Vec::new();
        let mut parent = ConsensusHeader::default().digest();
        for i in 0..num_outputs {
            let consensus_output =
                make_test_output(&committee, i % 4, chain.clone(), (i as u64) + 1, parent);
            parent = consensus_output.digest();
            outputs.push(consensus_output.clone());
            pack.save_consensus_output(consensus_output).await.unwrap();
        }
        for i in 0..num_outputs {
            let output_db = pack
                .get_consensus_output(i as u64 + 1)
                .await
                .unwrap_or_else(|_| panic!("consensus output for {}", i + 1));
            let output = outputs.get(i).unwrap();
            compare_outputs(&output_db, output);
        }

        pack.persist().await.expect("persist");
        drop(pack);

        // Reopen in append and load some more data.
        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
                .expect("open pack");
        for i in 0..num_outputs {
            let consensus_output = make_test_output(
                &committee,
                i % 4,
                chain.clone(),
                (i + num_outputs) as u64 + 1,
                parent,
            );
            parent = consensus_output.digest();
            outputs.push(consensus_output.clone());
            pack.save_consensus_output(consensus_output).await.unwrap();
        }
        for i in 0..(num_outputs * 2) {
            let output_db = pack
                .get_consensus_output(i as u64 + 1)
                .await
                .unwrap_or_else(|e| panic!("failed output on {i}: {e}"));
            let output = outputs.get(i).unwrap();
            compare_outputs(&output_db, output);
        }
        pack.persist().await.expect("persist");
        drop(pack);

        // Open read only and verify.
        let pack = ConsensusPack::open_static(temp_dir.path(), 0).unwrap();
        for i in 0..(num_outputs * 2) {
            let output_db = pack.get_consensus_output(i as u64 + 1).await.unwrap();
            let output = outputs.get(i).unwrap();
            compare_outputs(&output_db, output);
        }
        assert!(pack.get_consensus_output(num_outputs as u64 * 2).await.is_ok());
        drop(pack);

        // Make sure we can stream the file to create another pack file. Production bounds the
        // export to the logical length (`data_file_len()`), so the clean-close sentinel is
        // never streamed; mirror that here by capping the raw-file stream at the logical
        // length.
        {
            use tokio::io::AsyncReadExt as _;
            let temp_dir2 = TempDir::with_prefix("test_consensus_pack").expect("temp dir");
            let data_file = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
            let logical_len = std::fs::metadata(&data_file).expect("meta").len()
                - crate::archive::data_file::SENTINEL_LEN;
            let stream =
                tokio::fs::File::open(&data_file).await.expect("log file").take(logical_len);
            let pack = ConsensusPack::stream_import(
                temp_dir2.path(),
                stream,
                0,
                &previous_epoch,
                ConsensusNumHash::new(
                    num_outputs as u64 * 2,
                    outputs.last().expect("outputs").digest(),
                ),
                Duration::from_secs(5),
            )
            .await
            .expect("open pack");
            // stream_import fully drains the stream before returning, so the data already
            // lives in the pack thread; wait (bounded) for the last output to be readable
            // instead of sleeping a fixed 2s.
            wait_for(
                async || pack.get_consensus_output(num_outputs as u64 * 2).await.is_ok(),
                "last stream-imported consensus output to be readable",
            )
            .await;
            for i in 0..num_outputs {
                let output_db = pack.get_consensus_output(i as u64 + 1).await.unwrap();
                let output = outputs.get(i).unwrap();
                compare_outputs(&output_db, output);
            }
            for i in 0..num_outputs {
                let output_db =
                    pack.get_consensus_output((i + num_outputs) as u64 + 1).await.unwrap();
                let output = outputs.get(i + num_outputs).unwrap();
                compare_outputs(&output_db, output);
            }
            assert!(pack.get_consensus_output(num_outputs as u64 * 2).await.is_ok());
            drop(pack);

            let mut f1 = File::open(temp_dir.path().join("epoch-0").join(Inner::DATA_NAME))
                .expect("log file");
            let mut f2 = File::open(temp_dir2.path().join("epoch-0").join(Inner::DATA_NAME))
                .expect("log file");
            assert_eq!(
                f1.seek(SeekFrom::End(0)).unwrap(),
                f2.seek(SeekFrom::End(0)).unwrap(),
                "files not the same length"
            );
        }

        let mut stream = OpenOptions::new()
            .read(true)
            .write(true)
            .open(temp_dir.path().join("epoch-0").join(Inner::DATA_NAME))
            .expect("log file");
        let stream_len = stream.seek(SeekFrom::End(0)).expect("stream length");
        // Strip the 8-byte clean-close sentinel and one more byte so the truncation damages the
        // last record (not just the sentinel).
        stream.set_len(stream_len - crate::archive::data_file::SENTINEL_LEN - 1).unwrap();
        drop(stream);
        // Reopen in append and load some more data.
        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
                .expect("open pack");
        for i in 0..(num_outputs * 2) - 1 {
            let output_db = pack
                .get_consensus_output(i as u64 + 1)
                .await
                .unwrap_or_else(|_| panic!("failed to get output (damage 1) {i}"));
            let output = outputs.get(i).unwrap();
            compare_outputs(&output_db, output);
        }
        assert!(pack.get_consensus_output(num_outputs as u64 * 2).await.is_err());
        let last_output = outputs.last().unwrap().clone();
        pack.save_consensus_output(last_output).await.unwrap();

        for i in 0..(num_outputs * 2) - 1 {
            let output_db = pack
                .get_consensus_output(i as u64 + 1)
                .await
                .unwrap_or_else(|_| panic!("failed to get output (damage 1) {i}"));
            let output = outputs.get(i).unwrap();
            compare_outputs(&output_db, output);
        }

        let output_db = pack.get_consensus_output(num_outputs as u64 * 2).await.unwrap();
        let output = outputs.get((num_outputs * 2) - 1).unwrap();
        compare_outputs(&output_db, output);
        pack.persist().await.unwrap();
        drop(pack);
        let mut stream =
            File::open(temp_dir.path().join("epoch-0").join(Inner::DATA_NAME)).expect("log file");
        let stream2_len = stream.seek(SeekFrom::End(0)).expect("stream length");
        assert_eq!(stream_len, stream2_len);
        drop(stream);

        let mut stream = OpenOptions::new()
            .read(true)
            .write(true)
            .open(temp_dir.path().join("epoch-0").join(Inner::DATA_NAME))
            .expect("log file");
        let stream_len = stream.seek(SeekFrom::End(0)).expect("stream length");
        stream.set_len(stream_len + 100).unwrap(); // Truncate last byte which will damage last record.
        drop(stream);
        // Reopen in append and load some more data.
        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
                .expect("open pack");
        for i in 0..(num_outputs * 2) {
            let output_db = pack
                .get_consensus_output(i as u64 + 1)
                .await
                .unwrap_or_else(|_| panic!("failed to get output (damage 1) {i}"));
            let output = outputs.get(i).unwrap();
            compare_outputs(&output_db, output);
        }
        drop(pack);
        let mut stream =
            File::open(temp_dir.path().join("epoch-0").join(Inner::DATA_NAME)).expect("log file");
        let stream2_len = stream.seek(SeekFrom::End(0)).expect("stream length");
        drop(stream);
        assert_eq!(stream_len, stream2_len);
    }

    /// Regression test: one batch digest referenced by two certificates within a single
    /// consensus output.  The batch is stored once in the pack file and must be assigned
    /// to both certificates when the output is rebuilt (previously failed with
    /// PackError::MissingBatch).  Runs at [`SHARED_BATCH_EPOCH`], above the adiri dup-batch
    /// replay cutoff, so the expectation holds for every feature set (#1128).
    #[tokio::test]
    async fn test_consensus_pack_dup_batch_across_certs() {
        let temp_dir = TempDir::with_prefix("test_consensus_pack_dup").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        // Run above the adiri dup-batch replay cutoff so the duplicate survives the rebuild
        // under every feature set and one unconditional comparison serves both builds.
        let committee = fixture.committee().advance_epoch_for_test(SHARED_BATCH_EPOCH);
        let previous_epoch = shared_batch_previous_epoch(&committee);
        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
                .expect("open pack");

        // Output 1 contains the shared batch, output 2 is a normal output to confirm
        // the pack continues cleanly after a duplicate.
        let output_1 = make_test_output_shared_batch(
            &committee,
            chain.clone(),
            1,
            ConsensusHeader::default().digest(),
        );
        let output_2 = make_test_output(&committee, 2, chain.clone(), 2, output_1.digest());
        pack.save_consensus_output(output_1.clone()).await.unwrap();
        pack.save_consensus_output(output_2.clone()).await.unwrap();

        compare_outputs(&pack.get_consensus_output(1).await.expect("dup batch output"), &output_1);
        compare_outputs(&pack.get_consensus_output(2).await.expect("output after dup"), &output_2);
        pack.persist().await.expect("persist");
        drop(pack);

        // Read back through the read only static path.
        let pack =
            ConsensusPack::open_static(temp_dir.path(), SHARED_BATCH_EPOCH).expect("open static");
        compare_outputs(&pack.get_consensus_output(1).await.expect("dup batch output"), &output_1);
        compare_outputs(&pack.get_consensus_output(2).await.expect("output after dup"), &output_2);
        drop(pack);

        // Stream into a new pack (peer epoch sync path) and read back. Bound to the logical length
        // (as production's export does) so the clean-close sentinel is not streamed.
        use tokio::io::AsyncReadExt as _;
        let temp_dir2 = TempDir::with_prefix("test_consensus_pack_dup2").expect("temp dir");
        let data_file =
            temp_dir.path().join(format!("epoch-{SHARED_BATCH_EPOCH}")).join(Inner::DATA_NAME);
        let logical_len = std::fs::metadata(&data_file).expect("meta").len()
            - crate::archive::data_file::SENTINEL_LEN;
        let stream = tokio::fs::File::open(&data_file).await.expect("log file").take(logical_len);
        let pack = ConsensusPack::stream_import(
            temp_dir2.path(),
            stream,
            SHARED_BATCH_EPOCH,
            &previous_epoch,
            ConsensusNumHash::new(2, output_2.digest()),
            Duration::from_secs(5),
        )
        .await
        .expect("stream import");
        compare_outputs(&pack.get_consensus_output(1).await.expect("dup batch output"), &output_1);
        compare_outputs(&pack.get_consensus_output(2).await.expect("output after dup"), &output_2);
        drop(pack);
    }

    pub(crate) fn test_previous_epoch(committee: &Committee) -> EpochRecord {
        EpochRecord {
            epoch: 0,
            committee: committee.bls_keys().iter().copied().collect(),
            next_committee: committee.bls_keys().iter().copied().collect(),
            ..Default::default()
        }
    }

    /// CP1: a peer stream that floods batch records without a terminating Consensus record must
    /// be rejected with TooManyBatches instead of buffering them all into memory.
    #[tokio::test]
    async fn test_iter_to_output_caps_buffered_batches() {
        use crate::{
            archive::pack::{Pack, DATA_HEADER_BYTES},
            consensus_pack::{bytes_to_output, max_batches_per_output, PackError, PackRecord},
        };
        use std::io::Cursor;

        let temp_dir = TempDir::with_prefix("test_cp_batch_cap").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        // The reader bound is derived from this committee, so an unauthenticated flood past it must
        // still be rejected to guard against OOM.
        let max_batches = max_batches_per_output(&committee);

        // Build a record stream of more batch records than the cap with no Consensus record.
        let path = temp_dir.path().join("batch_only");
        {
            let mut pack: Pack<PackRecord> =
                Pack::open(&path, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("open pack");
            let batch = tn_reth::test_utils::batches(chain.clone(), 1).pop().expect("one batch");
            for _ in 0..(max_batches + 5) {
                pack.append(&PackRecord::Batch(batch.clone())).expect("append batch");
            }
            pack.commit().expect("commit");
        }
        // bytes_to_output uses open_partial (no header) so feed the records past the data header.
        let file_bytes = std::fs::read(&path).expect("read file");
        let records = file_bytes[DATA_HEADER_BYTES..].to_vec();

        let res = bytes_to_output(
            Cursor::new(records),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
        )
        .await;
        // New format will fail by starting with a batch.  This would be TooManyBatches with v0.
        assert!(matches!(res, Err(PackError::UnexpectedRecord(_))), "expected UnexpectedRecord");
    }

    /// The decoded footprint of the batches buffered for one output is capped: once it passes the
    /// per-output budget the decode stops with `OutputTooLarge` instead of buffering on. The
    /// budget is forced down so an ordinary output crosses it.
    #[tokio::test]
    async fn test_iter_to_output_caps_buffered_bytes() {
        use crate::consensus_pack::{bytes_to_output, PackError};
        use std::io::Cursor;

        let temp_dir = TempDir::with_prefix("test_cp_buffer_budget").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let output = make_test_output(&committee, 0, chain, 1, ConsensusHeader::default().digest());
        let path = temp_dir.path().join("one_output");
        let len = {
            let mut pack: Pack<PackRecord> =
                Pack::open(&path, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("open pack");
            pack.append(&PackRecord::Consensus(Box::new(output.consensus_header())))
                .expect("append header");
            for batch in batches_by_digest(&output).into_values() {
                pack.append(&PackRecord::Batch(batch)).expect("append batch");
            }
            pack.commit().expect("commit");
            pack.file_len() as usize
        };
        let bytes = std::fs::read(&path).expect("read file")[DATA_HEADER_BYTES..len].to_vec();

        super::TEST_OUTPUT_BUFFER_BUDGET.with(|c| c.set(Some(1)));
        let res = bytes_to_output(
            Cursor::new(bytes.clone()),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
        )
        .await;
        super::TEST_OUTPUT_BUFFER_BUDGET.with(|c| c.set(None));
        assert!(
            matches!(res, Err(PackError::OutputTooLarge { max: 1, .. })),
            "expected OutputTooLarge, got {res:?}"
        );
        // Within the real budget the same output decodes.
        bytes_to_output(
            Cursor::new(bytes),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
        )
        .await
        .expect("the output decodes within the real budget");
    }

    /// A node catching up walks back from the next epoch before it has that epoch's record, so it
    /// decodes a next-epoch output with its own epoch's committee. That must decode: an author's
    /// execution address is the same in every epoch, so the output equals the one decoded with the
    /// output's own committee. A failure that comes from the lagging committee (here an author it
    /// lacks) is the caller's state, a local `LocalEpochMismatch` never charged to the sender,
    /// while the same failure with the output's own committee stays the sender's.
    #[tokio::test]
    async fn test_iter_to_output_decodes_with_a_lagging_committee() {
        use crate::consensus_pack::{bytes_to_output, PackError};
        use std::io::Cursor;

        let temp_dir = TempDir::with_prefix("test_cp_other_epoch").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let next_committee = committee.advance_epoch_for_test(committee.epoch() + 1);
        let batch = tn_reth::test_utils::batches(chain, 1).pop().expect("one batch");
        // One output's records, header first, as a peer streams them.
        let records = |name: &str, author, epoch| {
            let mut leader = leader_with_batches(&committee, author, std::slice::from_ref(&batch));
            leader.update_header_epoch_for_test(epoch);
            let path = temp_dir.path().join(name);
            let mut pack: Pack<PackRecord> =
                Pack::open(&path, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("open pack");
            pack.append(&PackRecord::Consensus(Box::new(header_with_leader(leader))))
                .expect("append header");
            pack.append(&PackRecord::Batch(batch.clone())).expect("append batch");
            pack.commit().expect("commit");
            let len = pack.file_len() as usize;
            drop(pack);
            std::fs::read(&path).expect("read file")[DATA_HEADER_BYTES..len].to_vec()
        };
        let decode = |bytes: Vec<u8>, committee: Committee| async move {
            bytes_to_output(
                Cursor::new(bytes),
                PackCompression::ZStd,
                Duration::from_secs(5),
                &committee,
            )
            .await
        };
        let summary = |output: &ConsensusOutput| {
            let batches = output
                .batches()
                .iter()
                .map(|certified| {
                    (
                        certified.address,
                        certified.batches.iter().map(Batch::digest).collect::<Vec<_>>(),
                    )
                })
                .collect::<Vec<_>>();
            (output.consensus_header_hash(), batches)
        };

        let member = committee.authorities().first().expect("committee has authorities").id();
        let next = records("member", member.clone(), committee.epoch() + 1);
        let lagging = decode(next.clone(), committee.clone())
            .await
            .expect("a next-epoch output decodes with the lagging committee");
        let own = decode(next, next_committee.clone()).await.expect("and with its own committee");
        assert_eq!(summary(&lagging), summary(&own), "both committees decode the same output");
        assert_eq!(lagging.batches().len(), 1, "the output's one certified batch is decoded");

        // An author outside the lagging committee: a local mismatch, not the sender's fault.
        let other = CommitteeFixture::builder(MemDatabase::default).build();
        let stranger = other.committee().authorities().first().expect("authorities").id();
        let res = decode(
            records("stranger_next", stranger.clone(), committee.epoch() + 1),
            committee.clone(),
        )
        .await;
        assert!(
            matches!(res, Err(PackError::LocalEpochMismatch { local: 0, found: 1 })),
            "expected LocalEpochMismatch, got {res:?}"
        );
        let res =
            decode(records("stranger_own", stranger, committee.epoch()), committee.clone()).await;
        assert!(
            matches!(res, Err(PackError::MissingAuthority)),
            "with the output's own committee a missing author is the sender's: got {res:?}"
        );
    }

    /// The bounds the committee sizes follow the same rule as a missing author: when a lagging
    /// committee's batch-count bound (`max_batches_per_output`) or per-output buffer budget
    /// rejects a next-epoch output, that is the caller's state, a local `LocalEpochMismatch` never
    /// charged to the sender, while the same rejection with the output's own committee stays the
    /// sender's (`TooManyBatches`, `OutputTooLarge`).
    #[tokio::test]
    async fn test_iter_to_output_lagging_committee_bounds_are_local() {
        use crate::consensus_pack::{bytes_to_output, PackError};
        use std::io::Cursor;

        let temp_dir = TempDir::with_prefix("test_cp_lagging_bounds").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let member = committee.authorities().first().expect("committee has authorities").id();
        // One output's records, header first, as a peer streams them: a leader by `member` in
        // `epoch` carrying `batches`, followed by those batches when `with_batches`.
        let records = |name: &str, batches: &[Batch], epoch, with_batches: bool| {
            let mut leader = leader_with_batches(&committee, member.clone(), batches);
            leader.update_header_epoch_for_test(epoch);
            let path = temp_dir.path().join(name);
            let mut pack: Pack<PackRecord> =
                Pack::open(&path, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("open pack");
            pack.append(&PackRecord::Consensus(Box::new(header_with_leader(leader))))
                .expect("append header");
            if with_batches {
                for batch in batches {
                    pack.append(&PackRecord::Batch(batch.clone())).expect("append batch");
                }
            }
            pack.commit().expect("commit");
            let len = pack.file_len() as usize;
            drop(pack);
            std::fs::read(&path).expect("read file")[DATA_HEADER_BYTES..len].to_vec()
        };
        let decode = |bytes: Vec<u8>| {
            bytes_to_output(
                Cursor::new(bytes),
                PackCompression::ZStd,
                Duration::from_secs(5),
                &committee,
            )
        };
        let (local, next) = (committee.epoch(), committee.epoch() + 1);

        // More distinct batches than the committee allows one output (cheap: one shared tx).
        let txs = tn_reth::test_utils::batches(chain.clone(), 1)
            .pop()
            .expect("one batch")
            .transactions()
            .clone();
        let wide: Vec<Batch> = (0..=max_batches_per_output(&committee) as u32)
            .map(|epoch| Batch::new_for_test(txs.clone(), ExecHeader::default(), 0, epoch))
            .collect();
        let res = decode(records("wide_next", &wide, next, false)).await;
        assert!(
            matches!(res, Err(PackError::LocalEpochMismatch { local: 0, found: 1 })),
            "too many batches for a lagging committee is local, got {res:?}"
        );
        let res = decode(records("wide_own", &wide, local, false)).await;
        assert!(
            matches!(res, Err(PackError::TooManyBatches(_))),
            "too many batches for the output's own committee is the sender's, got {res:?}"
        );

        // A per-output buffer budget the output's batches exceed.
        let batch = tn_reth::test_utils::batches(chain, 1).pop().expect("one batch");
        let one_next = records("one_next", std::slice::from_ref(&batch), next, true);
        let one_own = records("one_own", std::slice::from_ref(&batch), local, true);
        super::TEST_OUTPUT_BUFFER_BUDGET.with(|c| c.set(Some(1)));
        let lagging = decode(one_next).await;
        let own = decode(one_own).await;
        super::TEST_OUTPUT_BUFFER_BUDGET.with(|c| c.set(None));
        assert!(
            matches!(lagging, Err(PackError::LocalEpochMismatch { local: 0, found: 1 })),
            "an output over a lagging committee's budget is local, got {lagging:?}"
        );
        assert!(
            matches!(own, Err(PackError::OutputTooLarge { max: 1, .. })),
            "an output over its own committee's budget is the sender's, got {own:?}"
        );
    }

    /// CP1b: in the v1 (header-first) format a hostile header whose sub-dag declares more than the
    /// committee-derived bound (`max_batches_per_output`) of payload digests must be rejected up
    /// front, before any batch is read, rather than allocating/reading a batch per declared digest.
    #[tokio::test]
    async fn test_iter_to_output_caps_expected_batches() {
        use crate::{
            archive::pack::{Pack, DATA_HEADER_BYTES},
            consensus_pack::{bytes_to_output, max_batches_per_output, PackError, PackRecord},
        };
        use std::io::Cursor;

        let temp_dir = TempDir::with_prefix("test_cp_expected_cap").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();

        // Craft a single consensus header whose leader references more distinct batch digests than
        // the committee-derived bound, cheaply (one shared tx, header hashed once).
        let max_batches = max_batches_per_output(&committee);
        let output = make_wide_test_output(
            &committee,
            chain.clone(),
            1,
            ConsensusHeader::default().digest(),
            max_batches + 5,
        );
        assert!(output.sub_dag().num_primary_batches() > max_batches, "test must exceed the cap");

        // Write just the header record (v1: header first) with no batch records to follow.
        let path = temp_dir.path().join("header_only");
        {
            let mut pack: Pack<PackRecord> =
                Pack::open(&path, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("open pack");
            pack.append(&PackRecord::Consensus(Box::new(output.consensus_header())))
                .expect("append header");
            pack.commit().expect("commit");
        }
        let file_bytes = std::fs::read(&path).expect("read file");
        let records = file_bytes[DATA_HEADER_BYTES..].to_vec();

        let res = bytes_to_output(
            Cursor::new(records),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
        )
        .await;
        assert!(matches!(res, Err(PackError::TooManyBatches(_))), "expected TooManyBatches");
    }

    /// Out-of-memory guard: the batch buffer in `iter_to_output` is bounded only by count, not
    /// bytes, so a `Batch` whose transaction bytes exceed `max_batch_size(epoch)` must be
    /// rejected — the same limit the batch validator enforces at production/gossip — rather
    /// than buffered at up to `MAX_RECORD_SIZE` (16 MiB) each. Without the cap this decodes
    /// `Ok`; with it, `BatchTooLarge`.
    #[tokio::test]
    async fn test_iter_to_output_rejects_oversized_batch() {
        use crate::{
            archive::pack::{Pack, DATA_HEADER_BYTES},
            consensus_pack::{bytes_to_output, PackError, PackRecord},
        };
        use std::io::Cursor;

        let temp_dir = TempDir::with_prefix("test_cp_oversized_batch").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();

        // One batch whose single transaction is one byte over the epoch's limit; well under the
        // 16 MiB record cap, so it decodes and reaches the byte check rather than being rejected as
        // an oversized record.
        let oversized = Batch::new_for_test(
            vec![vec![0_u8; tn_types::max_batch_size(committee.epoch()) + 1]],
            ExecHeader::default(),
            0,
            committee.epoch(),
        );

        // A leader header that references exactly that batch (so the output declares one batch and
        // the decoder reaches the buffering loop).
        let authority = committee.authorities();
        let authority = authority.first().expect("committee has authorities");
        let mut leader = Certificate::default();
        leader.update_header_author_for_test(authority.id());
        leader.update_header_for_test(
            HeaderBuilder::from_header(leader.header())
                .with_payload_batch(&oversized, 0_u16)
                .build(),
        );
        leader.update_header_epoch_for_test(committee.epoch());
        let sub_dag = CommittedSubDag::new(
            vec![leader.clone()],
            leader,
            1,
            ReputationScores::default(),
            None,
            tn_types::EpochSeedChainValue::genesis_placeholder(),
        );
        let header = ConsensusHeader {
            parent_hash: Default::default(),
            sub_dag,
            number: 1,
            extra: Default::default(),
        };

        // v1 stream: header first, then the oversized batch record.
        let path = temp_dir.path().join("oversized");
        {
            let mut pack: Pack<PackRecord> =
                Pack::open(&path, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("open pack");
            pack.append(&PackRecord::Consensus(Box::new(header))).expect("append header");
            pack.append(&PackRecord::Batch(oversized)).expect("append oversized batch");
            pack.commit().expect("commit");
        }
        let file_bytes = std::fs::read(&path).expect("read file");
        let records = file_bytes[DATA_HEADER_BYTES..].to_vec();

        let res = bytes_to_output(
            Cursor::new(records),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
        )
        .await;
        assert!(
            matches!(res, Err(PackError::BatchTooLarge { .. })),
            "an oversized batch must be rejected as BatchTooLarge, got {res:?}"
        );
    }

    /// A batch carrying a zero-byte (empty) transaction is invalid and must fail the import at
    /// decode — a peer uses a flood of empty transactions (which compress to almost nothing but
    /// decode to a huge `Vec<Vec<u8>>`) to exhaust memory. The `Batch` deserializer rejects it, so
    /// `bytes_to_output` errors instead of buffering it.
    #[tokio::test]
    async fn test_iter_to_output_rejects_empty_transaction() {
        use crate::{
            archive::pack::{Pack, DATA_HEADER_BYTES},
            consensus_pack::{bytes_to_output, PackRecord},
        };
        use std::io::Cursor;

        let temp_dir = TempDir::with_prefix("test_cp_empty_tx").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();

        // One batch whose single transaction is zero bytes.
        let bad = Batch::new_for_test(vec![vec![]], ExecHeader::default(), 0, committee.epoch());
        let authority = committee.authorities();
        let authority = authority.first().expect("committee has authorities");
        let mut leader = Certificate::default();
        leader.update_header_author_for_test(authority.id());
        leader.update_header_for_test(
            HeaderBuilder::from_header(leader.header()).with_payload_batch(&bad, 0_u16).build(),
        );
        leader.update_header_epoch_for_test(committee.epoch());
        let sub_dag = CommittedSubDag::new(
            vec![leader.clone()],
            leader,
            1,
            ReputationScores::default(),
            None,
            tn_types::EpochSeedChainValue::genesis_placeholder(),
        );
        let header = ConsensusHeader {
            parent_hash: Default::default(),
            sub_dag,
            number: 1,
            extra: Default::default(),
        };

        let path = temp_dir.path().join("empty_tx");
        {
            let mut pack: Pack<PackRecord> =
                Pack::open(&path, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("open pack");
            pack.append(&PackRecord::Consensus(Box::new(header))).expect("append header");
            // Encoding does not validate, so the malicious batch is written; decode must reject it.
            pack.append(&PackRecord::Batch(bad)).expect("append empty-tx batch");
            pack.commit().expect("commit");
        }
        let file_bytes = std::fs::read(&path).expect("read file");
        let records = file_bytes[DATA_HEADER_BYTES..].to_vec();

        let res = bytes_to_output(
            Cursor::new(records),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
        )
        .await;
        assert!(
            res.is_err(),
            "a batch with a zero-byte transaction must be rejected on import, got {res:?}"
        );
    }

    /// A `ConsensusOutput` that references more than the old fixed 1000-batch cap but stays within
    /// the committee-derived bound must round-trip through the pack: it is executed live on
    /// every node, so it must always be reconstructable.  Regression test for the writer/reader
    /// batch-count asymmetry (#896) — before the fix the write succeeded but the read failed
    /// with `TooManyBatches`, wedging restart replay and observer sync.
    #[tokio::test]
    async fn test_deep_output_round_trips() {
        let temp_dir = TempDir::with_prefix("test_cp_deep_output").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();

        let max_batches = max_batches_per_output(&committee);
        assert!(max_batches > 1_000, "derived bound must exceed the old fixed 1000 cap");
        // Exceeds the old fixed cap yet stays within the committee-derived bound.
        let num_batches = 1_100;
        assert!(num_batches < max_batches, "test output must fit within the derived bound");

        let previous_epoch = test_previous_epoch(&committee);
        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone())
            .expect("open pack");
        let parent = ConsensusHeader::default().digest();
        let output = make_wide_test_output(&committee, chain.clone(), 1, parent, num_batches);
        pack.save_consensus_output(output.clone()).await.expect("save deep output");
        let read_back = pack.get_consensus_output(1).await.expect("read back deep output");
        compare_outputs(&output, &read_back);
    }

    /// The verified single-output decode ([`bytes_to_verified_output`]) accepts an output whose
    /// header hashes to the expected digest and returns the equal output, and rejects one that does
    /// not with [`PackError::UnexpectedConsensusDigest`] carrying the real header digest.
    #[tokio::test]
    async fn test_bytes_to_verified_output_accepts_and_rejects() {
        use crate::consensus_pack::{bytes_to_verified_output, PackError};
        use std::io::Cursor;

        let temp_dir = TempDir::with_prefix("test_verified_output").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone())
            .expect("open pack");
        let parent = ConsensusHeader::default().digest();
        let original = make_test_output(&committee, 0, chain, 1, parent);
        pack.save_consensus_output(original.clone()).await.unwrap();
        pack.persist().await.expect("persist");
        // v1 pack serves header-first record bytes (no data header), exactly what the sync stream
        // reassembles and what `bytes_to_verified_output` (open_partial) consumes.
        let bytes = pack.get_consensus_output_bytes(1).await.expect("bytes");

        // Correct digest: accepted and equal to the original.
        let decoded = bytes_to_verified_output(
            Cursor::new(bytes.clone()),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
            original.digest(),
        )
        .await
        .expect("verified decode");
        compare_outputs(&decoded, &original);

        // Wrong digest: rejected with UnexpectedConsensusDigest reporting the real header digest.
        let wrong = ConsensusHeader::default().digest();
        assert_ne!(wrong, original.digest(), "wrong digest must differ from the real one");
        let res = bytes_to_verified_output(
            Cursor::new(bytes),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
            wrong,
        )
        .await;
        match res {
            Err(PackError::UnexpectedConsensusDigest { expected, got }) => {
                assert_eq!(expected, wrong);
                assert_eq!(got, original.digest());
            }
            other => panic!("expected UnexpectedConsensusDigest, got {other:?}"),
        }
        drop(pack);
    }

    /// A peer's record padded with a zstd skippable frame past its stored bound
    /// (`pack_iter::stored_bound`) is refused by [`bytes_to_verified_output`] as
    /// [`PackError::UndecodableRecord`], though its frame CRC is valid and its content decodes;
    /// the same bytes unpadded verify, so the pad is the cause (GHSA-8fj9-xc3h-gmxm, #1787).
    #[tokio::test]
    async fn test_bytes_to_verified_output_rejects_a_padded_record() {
        use crate::{
            archive::{
                crc::{crc32, crc32_update},
                pack_iter::stored_bound,
            },
            consensus_pack::{bytes_to_verified_output, PackError},
        };
        use std::io::Cursor;

        let temp_dir = TempDir::with_prefix("test_padded_record").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone())
            .expect("open pack");
        let parent = ConsensusHeader::default().digest();
        let original = make_test_output(&committee, 0, chain, 1, parent);
        pack.save_consensus_output(original.clone()).await.unwrap();
        pack.persist().await.expect("persist");
        // Header-first record bytes with no data header, as the sync stream reassembles them.
        let bytes = pack.get_consensus_output_bytes(1).await.expect("bytes");

        // Unpadded, the record bytes verify.
        let decoded = bytes_to_verified_output(
            Cursor::new(bytes.clone()),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
            original.digest(),
        )
        .await
        .expect("verified decode");
        compare_outputs(&decoded, &original);

        // The first record: `[u32 LE len][payload][u32 LE crc32(len_bytes || payload)]`.
        let len_bytes: [u8; 4] =
            bytes.get(..4).and_then(|b| <[u8; 4]>::try_from(b).ok()).expect("record length");
        let len = usize::try_from(u32::from_le_bytes(len_bytes)).expect("record length fits");
        let payload = bytes.get(4..4 + len).expect("first record payload");
        let rest = bytes.get(4 + len + 4..).expect("records after the first");
        let content_len = zstd::stream::decode_all(payload).expect("record decompresses").len();
        // A skippable frame (RFC 8878 3.1.2) whose body alone is as long as the bound, so the
        // padded record is above `stored_bound` whatever the size of the real frame.
        let pad_len = stored_bound(content_len);
        let new_payload: Vec<u8> = 0x184D_2A50_u32
            .to_le_bytes()
            .into_iter()
            .chain(u32::try_from(pad_len).expect("pad length").to_le_bytes())
            .chain(vec![0_u8; pad_len])
            .chain(payload.iter().copied())
            .collect();
        let new_len = u32::try_from(new_payload.len()).expect("padded length").to_le_bytes();
        // The CRC exactly as `AsyncPackIter::read_frame` computes it, so `decompress_checked` is
        // what refuses the record.
        let crc = crc32_update(crc32(&new_len), &new_payload);
        let padded: Vec<u8> = new_len
            .into_iter()
            .chain(new_payload)
            .chain(crc.to_le_bytes())
            .chain(rest.iter().copied())
            .collect();

        let result = bytes_to_verified_output(
            Cursor::new(padded),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
            original.digest(),
        )
        .await;
        assert!(
            matches!(result, Err(PackError::UndecodableRecord(_))),
            "a padded record must be undecodable, got {result:?}"
        );
        drop(pack);
    }

    /// Load-bearing security assertion: the verified decode rejects a wrong-hash header BEFORE
    /// reading any batch. Fed a header-only stream (the header declares batches, none follow), a
    /// wrong expected digest yields [`PackError::UnexpectedConsensusDigest`] — NOT a
    /// missing/too-many-batches error — proving the header hash is checked before batch records are
    /// read (so an unverified peer cannot force buffering the declared batches). A zero-batch
    /// header with the correct digest is accepted (the `num_blocks == 0` short-circuit runs
    /// only after the header check passes).
    #[tokio::test]
    async fn test_bytes_to_verified_output_rejects_before_batches() {
        use crate::{
            archive::pack::{Pack, DATA_HEADER_BYTES},
            consensus_pack::{bytes_to_verified_output, PackError, PackRecord},
        };
        use std::io::Cursor;

        let temp_dir = TempDir::with_prefix("test_verified_early").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();

        // Serialize a single Consensus header record (v1: header first) with NO batch records.
        let header_only = |name: &str, header: PackRecord| -> Vec<u8> {
            let path = temp_dir.path().join(name);
            {
                let mut pack: Pack<PackRecord> =
                    Pack::open(&path, 0, false, PackCompression::ZStd, PACK_VERSION)
                        .expect("open pack");
                pack.append(&header).expect("append header");
                pack.commit().expect("commit");
            }
            std::fs::read(&path).expect("read file")[DATA_HEADER_BYTES..].to_vec()
        };

        // A header that declares batches, with none following. A wrong expected digest is caught at
        // the header — if the check ran after batches this would be a MissingBatch / read error.
        let output = make_test_output(&committee, 0, chain, 1, ConsensusHeader::default().digest());
        assert!(output.sub_dag().num_primary_batches() > 0, "header must declare batches");
        let records =
            header_only("hdr", PackRecord::Consensus(Box::new(output.consensus_header())));
        let res = bytes_to_verified_output(
            Cursor::new(records),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
            ConsensusHeader::default().digest(),
        )
        .await;
        match res {
            Err(PackError::UnexpectedConsensusDigest { got, .. }) => {
                assert_eq!(got, output.digest(), "must report the real header digest");
            }
            other => {
                panic!("expected UnexpectedConsensusDigest before any batch read, got {other:?}")
            }
        }

        // A zero-batch header with the CORRECT digest is accepted.
        let empty = ConsensusHeader::default();
        let records = header_only("empty", PackRecord::Consensus(Box::new(empty.clone())));
        let decoded = bytes_to_verified_output(
            Cursor::new(records),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
            empty.digest(),
        )
        .await
        .expect("zero-batch verified decode");
        assert_eq!(decoded.consensus_header().digest(), empty.digest());
    }

    /// Adiri replay pin: at epochs at or below `ADIRI_DUP_BATCH_EPOCH` the rebuild must DROP a
    /// shared batch from the second certificate, reproducing the historical duplicate-batch
    /// outputs so adiri testnet can sync (the gate in `iter_to_output`). Adiri's oldest epochs are
    /// v0 packs, read only after their migration to v2, so this builds one, migrates it, and checks
    /// the skip side on both the local read and the decode of the served bytes. The push side
    /// above the cutoff is exercised by the two shared-batch tests at [`SHARED_BATCH_EPOCH`]
    /// (#1128).
    #[cfg(feature = "adiri")]
    #[tokio::test]
    async fn test_shared_batch_replay_below_adiri_dup_cutoff() {
        use crate::consensus_pack::bytes_to_output;
        use std::io::Cursor;
        use tokio::io::BufReader;

        let temp_dir = TempDir::with_prefix("test_dup_replay").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        // The fixture committee is at epoch 0, at or below the replay cutoff.
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // A v0 pack, as a pre-v1 build left it on disk.
        let pack = ConsensusPack::open_append_version(
            temp_dir.path(),
            previous_epoch,
            committee.clone(),
            0,
        )
        .expect("open v0 pack");
        let original = make_test_output_shared_batch(
            &committee,
            chain.clone(),
            1,
            ConsensusHeader::default().digest(),
        );
        // The replay gate reads the leader epoch of the sub-dag, so the guard pins
        // that quantity, not the committee epoch it was stamped from.
        assert!(
            original.sub_dag().leader_epoch() <= tn_types::forks::ADIRI_DUP_BATCH_EPOCH,
            "scenario must run at or below the replay cutoff"
        );
        pack.save_consensus_output(original.clone()).await.expect("save shared-batch output");
        pack.persist().await.expect("persist");
        pack.close().await;
        strip_sentinel(&temp_dir.path().join("epoch-0").join(Inner::DATA_NAME));
        match ConsensusPack::migrate_epoch(temp_dir.path(), 0, true).await.expect("migrate") {
            EpochMigrate::Migrated(_) => {}
            other => panic!("expected the v0 pack to migrate, got {other:?}"),
        }
        let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open migrated pack");

        // The digest both certificates reference: the one listed twice in batch_digests.
        let shared_digest = original
            .batch_digests()
            .iter()
            .find(|digest| {
                original.batch_digests().iter().filter(|other| other == digest).count() == 2
            })
            .copied()
            .expect("scenario shares one digest across certs");

        let assert_replay_shape = |rebuilt: &ConsensusOutput| {
            // The sub-dag, parent link and declared digest list (duplicate included) survive
            // untouched; only the second certificate's materialized batches change.
            assert_eq!(rebuilt.digest(), original.digest(), "consensus digest must be preserved");
            assert_eq!(
                rebuilt.batch_digests(),
                original.batch_digests(),
                "declared digests keep the duplicate"
            );
            let cert_a = rebuilt.batches().first().expect("two certified batches");
            let cert_a_original = original.batches().first().expect("two certified batches");
            assert_eq!(cert_a.address, cert_a_original.address);
            assert_eq!(cert_a.batches, cert_a_original.batches, "first certificate is untouched");
            let cert_b = rebuilt.batches().get(1).expect("two certified batches");
            let cert_b_original = original.batches().get(1).expect("two certified batches");
            assert_eq!(cert_b.address, cert_b_original.address);
            let expected: Vec<Batch> = cert_b_original
                .batches
                .iter()
                .filter(|batch| batch.digest() != shared_digest)
                .cloned()
                .collect();
            assert_eq!(expected.len(), 1, "one unshared batch must remain");
            assert_eq!(
                cert_b.batches, expected,
                "replay must drop the shared batch from the second certificate"
            );
        };

        // Local read of the migrated pack.
        assert_replay_shape(&pack.get_consensus_output(1).await.expect("local read"));

        // The same output's served bytes, decoded as a peer decodes them.
        let bytes = pack.get_consensus_output_bytes(1).await.expect("bytes");
        let decoded = bytes_to_output(
            BufReader::new(Cursor::new(bytes)),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
        )
        .await
        .expect("v1 decode");
        assert_replay_shape(&decoded);
        pack.close().await;
    }

    /// CP2: get_consensus_output with a number below start_consensus_number must error rather
    /// than saturating to index 0 and silently returning the first output.
    #[tokio::test]
    async fn test_get_consensus_output_rejects_below_range() {
        let temp_dir = TempDir::with_prefix("test_cp_oob_number").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone())
            .expect("open pack");
        let mut parent = ConsensusHeader::default().digest();
        for i in 0..3 {
            let output = make_test_output(&committee, i % 4, chain.clone(), (i as u64) + 1, parent);
            parent = output.digest();
            pack.save_consensus_output(output).await.unwrap();
        }
        // start_consensus_number is 1 for epoch 0; 0 is below range.
        assert!(pack.get_consensus_output(0).await.is_err(), "number below start must error");
        assert!(pack.get_consensus_output(1).await.is_ok(), "in-range number works");
    }

    /// CP3: a pack recovered on open (rebuilding the indexes from the WAL and truncating a torn
    /// tail record) but not followed by a save must still reconcile the index lengths, so a
    /// later read-only open passes the consistency check.
    #[tokio::test]
    async fn test_heal_without_save_then_open_static() {
        let temp_dir = TempDir::with_prefix("test_cp_heal_static").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("open pack");
            let mut parent = ConsensusHeader::default().digest();
            for i in 0..5 {
                let output =
                    make_test_output(&committee, i % 4, chain.clone(), (i as u64) + 1, parent);
                parent = output.digest();
                pack.save_consensus_output(output).await.unwrap();
            }
            pack.persist().await.expect("persist");
        }

        // Damage the tail of the data file (truncate last byte of the last record).
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        {
            let f = OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            let len = f.metadata().expect("meta").len();
            // Strip the clean-close sentinel and one more byte so the last record is truly damaged.
            f.set_len(len - crate::archive::data_file::SENTINEL_LEN - 1).expect("truncate");
        }

        // Open append: heals (truncates the damaged record) but we do NOT save afterward.
        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("open append heals");
            pack.persist().await.expect("persist after heal");
        }

        // A read-only open runs files_consistent; with the index lengths reconciled during heal
        // this must succeed rather than reporting CorruptPack.
        let pack =
            ConsensusPack::open_static(temp_dir.path(), 0).expect("open static after recover");
        // The recovered pack dropped the incomplete 5th output; the first four remain readable.
        assert!(pack.get_consensus_output(1).await.is_ok());
        assert!(pack.get_consensus_output(4).await.is_ok());
        assert!(pack.get_consensus_output(5).await.is_err(), "torn 5th output must be dropped");
    }

    /// Build `n` sequential outputs into a fresh pack at `temp_dir` and persist the data log.
    async fn build_test_pack(
        temp_dir: &TempDir,
        committee: &Committee,
        chain: &Arc<RethChainSpec>,
        previous_epoch: &EpochRecord,
        n: u64,
    ) {
        build_test_pack_version(temp_dir, committee, chain, previous_epoch, n, PACK_VERSION).await;
    }

    /// Build `n` sequential outputs into a fresh pack stamped with an explicit data-file `version`
    /// and persist the data log. v0/v1 exercise the pre-sentinel legacy formats a pre-mmap build
    /// wrote; the current `PACK_VERSION` (v2) is the sentinel-era format.
    async fn build_test_pack_version(
        temp_dir: &TempDir,
        committee: &Committee,
        chain: &Arc<RethChainSpec>,
        previous_epoch: &EpochRecord,
        n: u64,
        version: u16,
    ) -> Vec<ConsensusOutput> {
        let pack = ConsensusPack::open_append_version(
            temp_dir.path(),
            previous_epoch.clone(),
            committee.clone(),
            version,
        )
        .expect("open pack");
        let mut parent = ConsensusHeader::default().digest();
        let mut outputs = Vec::new();
        for i in 0..n {
            let output =
                make_test_output(committee, (i % 4) as usize, chain.clone(), i + 1, parent);
            parent = output.digest();
            outputs.push(output.clone());
            pack.save_consensus_output(output).await.expect("save output");
        }
        pack.persist().await.expect("persist");
        outputs
    }

    /// For a current-version (v2) pack the clean-close sentinel is the *definitive* consistency
    /// gate: a pack whose lengths all still agree (physical == logical == index markers) but which
    /// lost its data-file sentinel is treated as inconsistent. `open_static` refuses it
    /// (CorruptPack); `open_append_exists` recovers it. (A pre-sentinel v0/v1 pack has no sentinel
    /// to lose — see `test_open_static_accepts_sentinelless_legacy_pack`.)
    #[tokio::test]
    async fn test_missing_sentinel_forces_recovery_even_when_lengths_agree() {
        let temp_dir = TempDir::with_prefix("test_missing_sentinel").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        // Strip exactly the 8-byte clean-close sentinel from the data file. The physical length is
        // now the logical length, which equals the index markers, so the length-based checks still
        // pass — only the missing sentinel signals that the file was not cleanly closed.
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        {
            let f = OpenOptions::new().write(true).open(&data_path).expect("open data");
            let len = f.metadata().expect("meta").len();
            f.set_len(len - crate::archive::data_file::SENTINEL_LEN).expect("strip sentinel");
        }

        // Read-only door: a pack that was not cleanly sealed is rejected rather than served.
        match ConsensusPack::open_static(temp_dir.path(), 0) {
            Err(super::PackError::CorruptPack(_)) => {}
            other => panic!("open_static must reject an unsealed pack, got {other:?}"),
        }

        // Write door: the same unsealed pack recovers (rebuilds from the WAL) and reads back.
        let pack = ConsensusPack::open_append_exists(temp_dir.path(), 0)
            .expect("open_append_exists must recover an unsealed pack");
        for i in 1..=3 {
            assert!(
                pack.get_consensus_output(i).await.is_ok(),
                "output {i} must read back after recovery"
            );
        }
    }

    /// Migration (finding #3): a pack written before the clean-close sentinel existed (v0/v1) has
    /// no sentinel on disk, so the pre-sentinel version must be recognized and the missing
    /// sentinel treated as normal rather than as an unclean shutdown. `open_static` must open such
    /// a pack instead of returning `CorruptPack` — `ConsensusChain::get_static` opens it to find it
    /// is legacy and migrate it before anything reads it — and must not rewrite the file. The
    /// cross-file length checks still carry the integrity guarantee (exactly the length-only test
    /// pre-mmap `main` used). A v1 pack's outputs decode like v2's; a v0 pack's are never decoded
    /// (only its migration reads it), so its reads are refused.
    #[tokio::test]
    async fn test_open_static_accepts_sentinelless_legacy_pack() {
        for version in [0_u16, 1] {
            let temp_dir = TempDir::with_prefix("test_legacy_static").expect("temp dir");
            let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
            let fixture = CommitteeFixture::builder(MemDatabase::default).build();
            let committee = fixture.committee();
            let previous_epoch = test_previous_epoch(&committee);
            build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, version)
                .await;

            // Synthesize the pre-PR on-disk shape: strip the 8-byte clean-close sentinel the
            // current build appends on close, leaving a bare v{0,1} data file just as
            // the buffered backend wrote it (physical == logical, no sentinel).
            let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
            let len_before = {
                let f = OpenOptions::new().write(true).open(&data_path).expect("open data");
                let len = f.metadata().expect("meta").len();
                let stripped = len - crate::archive::data_file::SENTINEL_LEN;
                f.set_len(stripped).expect("strip sentinel");
                stripped
            };

            // The read-only door must accept it. Before the version gate this returned CorruptPack
            // for every pre-upgrade epoch, halting peer sync and restart-time state restore.
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).unwrap_or_else(|e| {
                panic!("open_static must accept a sentinel-less v{version} pack, got {e:?}")
            });
            assert!(pack.is_legacy(), "v{version} must be recognized as legacy");
            for i in 1..=3 {
                let read = pack.get_consensus_output(i).await;
                if version == 0 {
                    assert!(
                        matches!(read, Err(super::PackError::InvalidVersion(_, 0))),
                        "a v0 output is never decoded, got {read:?}"
                    );
                } else {
                    assert!(read.is_ok(), "v1 output {i} must read back, got {read:?}");
                }
            }
            pack.close().await;

            // A read-only open must not have re-sealed or otherwise rewritten the data file.
            let len_after = std::fs::metadata(&data_path).expect("meta").len();
            assert_eq!(len_after, len_before, "open_static must not mutate a v{version} pack");
        }
    }

    /// Peek the on-disk data-file format version of an epoch-0 pack (read-only, no mutation).
    fn peek_pack_version(data_path: &Path) -> u16 {
        Pack::<PackRecord>::open(data_path, 0, true, PackCompression::ZStd, PACK_VERSION)
            .expect("open data read-only")
            .version()
    }

    /// Strip the 8-byte clean-close sentinel the current build appends on close, synthesizing the
    /// genuine pre-PR on-disk shape of a v0/v1 pack (physical == logical, no sentinel).
    fn strip_sentinel(data_path: &Path) -> u64 {
        let f = OpenOptions::new().write(true).open(data_path).expect("open data");
        let len = f.metadata().expect("meta").len();
        let stripped = len - crate::archive::data_file::SENTINEL_LEN;
        f.set_len(stripped).expect("strip sentinel");
        stripped
    }

    /// HIGH-1: a sealed legacy (pre-v2) pack's on-disk digest index was written under the OLD key
    /// placement, so a by-digest lookup would silently miss present records. `build_static_heal`
    /// — the path `get_static` now routes a legacy pack through on read — must ACCEPT the
    /// legacy pack (previously rejected: a legacy pack has no sentinel so it reads back
    /// `opened_unclean == true`, which the old seal-only guard rejected), migrate it to v2, and
    /// rebuild the indexes under the current placement, so by-digest AND by-number both resolve
    /// afterward.
    ///
    /// (This build can only write the current `stable_hash` placement, so the fixture cannot
    /// reproduce the exact old-placement bytes; the test instead pins the mechanism that closes the
    /// gap — heal accepts a legacy pack, migrates it to v2, and every header resolves by digest
    /// after migration. Pre-fix this test fails at the heal call, which
    /// returned `CorruptPack` for a legacy pack.)
    #[tokio::test]
    async fn test_heal_static_indexes_migrates_legacy_pack_by_digest() {
        for version in [0_u16, 1] {
            let temp_dir = TempDir::with_prefix("heal_legacy_by_digest").expect("temp dir");
            let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
            let fixture = CommitteeFixture::builder(MemDatabase::default).build();
            let committee = fixture.committee();
            let previous_epoch = test_previous_epoch(&committee);
            build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, version)
                .await;
            let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
            strip_sentinel(&data_path);
            assert_eq!(peek_pack_version(&data_path), version, "precondition: on-disk v{version}");
            assert!(
                ConsensusPack::epoch_is_legacy(temp_dir.path(), 0),
                "v{version}: pack must be detected as legacy before healing"
            );

            // Capture each header's digest (by number, the placement-independent path).
            let before =
                ConsensusPack::open_static(temp_dir.path(), 0).expect("open legacy static");
            let mut digests = Vec::new();
            for i in 1..=3u64 {
                digests
                    .push(before.consensus_header_by_number(i).await.expect("legacy hdr").digest());
            }
            before.close().await;

            // Read-side heal: a legacy pack must be accepted, migrated to v2, and its indexes
            // rebuilt.
            let heal = ConsensusPack::build_static_heal(temp_dir.path(), 0)
                .unwrap_or_else(|e| {
                    panic!("v{version}: heal must migrate a legacy pack, got {e:?}")
                })
                .expect("a legacy pack always needs a heal");
            ConsensusPack::install_static_heal(temp_dir.path(), 0, heal)
                .unwrap_or_else(|e| panic!("v{version}: installing the migration failed: {e:?}"));
            assert_eq!(peek_pack_version(&data_path), PACK_VERSION, "v{version}: migrated to v2");
            assert!(
                !ConsensusPack::epoch_is_legacy(temp_dir.path(), 0),
                "v{version}: pack must no longer be legacy after migration"
            );

            // Every header now resolves by digest (placement-dependent) AND by number.
            let after =
                ConsensusPack::open_static(temp_dir.path(), 0).expect("open migrated static");
            for (idx, digest) in digests.iter().enumerate() {
                let n = idx as u64 + 1;
                assert!(
                    after.contains_consensus_header(*digest).await,
                    "v{version}: header {n} missing by digest after heal"
                );
                let by_digest =
                    after.consensus_header_by_digest(*digest).await.unwrap_or_else(|| {
                        panic!("v{version}: header {n} not found by digest after heal")
                    });
                assert_eq!(by_digest.digest(), *digest, "v{version}: wrong header by digest");
                assert!(
                    after.get_consensus_output(n).await.is_ok(),
                    "v{version}: output {n} must read back by number"
                );
            }
            after.close().await;
        }
    }

    /// A legacy v0 (batches-first) or v1 (header-first) pack migrates 1:1 into a current v2
    /// pack. After migration the pack is v2, opens through the sentinel-gated read-only door,
    /// and every consensus output round-trips unchanged. Re-running the migration is a no-op
    /// (`AlreadyCurrent`).
    #[tokio::test]
    async fn test_migrate_legacy_pack_roundtrip() {
        for version in [0_u16, 1] {
            let temp_dir = TempDir::with_prefix("test_migrate_roundtrip").expect("temp dir");
            let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
            let fixture = CommitteeFixture::builder(MemDatabase::default).build();
            let committee = fixture.committee();
            let previous_epoch = test_previous_epoch(&committee);
            // The original outputs, for a 1:1 comparison after migration.
            let expected =
                build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, version)
                    .await;
            let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
            strip_sentinel(&data_path);
            assert_eq!(peek_pack_version(&data_path), version, "precondition: on-disk v{version}");

            match ConsensusPack::migrate_epoch(temp_dir.path(), 0, true).await.expect("migrate") {
                EpochMigrate::Migrated(_) => {}
                other => panic!("v{version}: expected Migrated, got {other:?}"),
            }

            // Now v2, opens read-only clean, and every output matches the pre-migration bytes.
            assert_eq!(peek_pack_version(&data_path), PACK_VERSION, "v{version} -> v2");
            let after = ConsensusPack::open_static(temp_dir.path(), 0).unwrap_or_else(|e| {
                panic!("v{version}: migrated pack must open_static, got {e:?}")
            });
            for (i, want) in expected.iter().enumerate() {
                let got =
                    after.get_consensus_output(i as u64 + 1).await.expect("read migrated output");
                assert_eq!(
                    got.digest(),
                    want.digest(),
                    "v{version}: output {} must survive migration unchanged",
                    i + 1
                );
            }
            after.close().await;

            // Idempotent: a second migration finds it already current and writes nothing.
            match ConsensusPack::migrate_epoch(temp_dir.path(), 0, true).await.expect("migrate 2") {
                EpochMigrate::AlreadyCurrent => {}
                other => panic!("v{version}: re-migrate expected AlreadyCurrent, got {other:?}"),
            }
            // No temp/aside dirs are left behind.
            assert!(!temp_dir.path().join("epoch-0.migrating").exists());
            assert!(!temp_dir.path().join("epoch-0.replaced").exists());
        }
    }

    /// Migration replaces the whole `epoch-N` directory, so it must carry over the epoch's
    /// per-epoch certificate pack (`cert_data` + `cert_hash/`). Otherwise upgrading a node
    /// mid-epoch (which migrates the in-progress epoch on its writable reopen) drops that
    /// epoch's certificate archive.
    #[tokio::test]
    async fn test_migrate_keeps_certificate_pack() {
        let temp_dir = TempDir::with_prefix("test_migrate_certs").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, 1).await;
        let epoch_dir = temp_dir.path().join("epoch-0");
        strip_sentinel(&epoch_dir.join(Inner::DATA_NAME));
        let cert_data = epoch_dir.join(crate::certificate_pack::DATA_NAME);
        let cert_index = epoch_dir.join(crate::certificate_pack::HASH_NAME).join("index.hdx");
        std::fs::write(&cert_data, b"cert log bytes").expect("write cert data");
        std::fs::create_dir_all(cert_index.parent().expect("parent")).expect("cert index dir");
        std::fs::write(&cert_index, b"cert index bytes").expect("write cert index");

        let outcome =
            ConsensusPack::migrate_epoch(temp_dir.path(), 0, true).await.expect("migrate");
        assert!(matches!(outcome, EpochMigrate::Migrated(_)), "got {outcome:?}");
        assert_eq!(peek_pack_version(&epoch_dir.join(Inner::DATA_NAME)), PACK_VERSION);
        assert_eq!(std::fs::read(&cert_data).expect("cert data kept"), b"cert log bytes");
        assert_eq!(std::fs::read(&cert_index).expect("cert index kept"), b"cert index bytes");
    }

    /// A migration dry run (`apply == false`) reports what it would do but writes nothing — the
    /// on-disk version and length are unchanged and no temp dir is left behind.
    #[tokio::test]
    async fn test_migrate_dry_run_writes_nothing() {
        let temp_dir = TempDir::with_prefix("test_migrate_dry").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, 1).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let len_before = strip_sentinel(&data_path);

        match ConsensusPack::migrate_epoch(temp_dir.path(), 0, false).await.expect("dry run") {
            EpochMigrate::WouldMigrate(_) => {}
            other => panic!("expected WouldMigrate, got {other:?}"),
        }
        assert_eq!(peek_pack_version(&data_path), 1, "dry run must not change the version");
        assert_eq!(
            std::fs::metadata(&data_path).expect("meta").len(),
            len_before,
            "dry run must not change the data file"
        );
        assert!(!temp_dir.path().join("epoch-0.migrating").exists());
    }

    /// F6 regression (the core bug): a legacy pack whose committed final record is damaged must NOT
    /// be silently truncated. `db repair --force` (via `repair_epoch`) on such a v1 pack reports it
    /// Unrepairable and leaves the pack byte-for-byte untouched (still v1, same length, no
    /// temp/aside dirs) — never the old "REPAIRED" that dropped the committed output.
    #[tokio::test]
    async fn test_repair_legacy_damaged_tail_is_not_truncated() {
        let temp_dir = TempDir::with_prefix("test_migrate_f6").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, 1).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let len = strip_sentinel(&data_path);

        // Corrupt the final committed record by flipping the last byte (part of its CRC). The pack
        // is length-consistent (a complete, sealed-equivalent legacy pack), so this is
        // at-rest damage, not a truncatable unacked tail.
        let mut bytes = std::fs::read(&data_path).expect("read data");
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        std::fs::write(&data_path, &bytes).expect("write corrupted data");

        match ConsensusPack::repair_epoch(temp_dir.path(), 0, true).await.expect("repair") {
            EpochRepair::Unrepairable(_) => {}
            other => panic!("F6: a damaged legacy tail must be Unrepairable, got {other:?}"),
        }
        // Untouched: still v1 and the same length (no truncation, no partial migration installed).
        assert_eq!(peek_pack_version(&data_path), 1, "must not migrate a corrupt legacy pack");
        assert_eq!(
            std::fs::metadata(&data_path).expect("meta").len(),
            len,
            "F6: the committed data must not be truncated"
        );
        assert!(!temp_dir.path().join("epoch-0.migrating").exists());
        assert!(!temp_dir.path().join("epoch-0.replaced").exists());
    }

    /// The at-rest doors a sealed past epoch's legacy pack migrates through.
    #[derive(Clone, Copy, Debug)]
    enum LegacyDoor {
        /// The read-side heal `ConsensusChain::get_static` runs.
        Heal,
        /// `db migrate --force`.
        Migrate,
        /// `db repair --force`.
        Repair,
    }

    /// A 3-output legacy v1 pack at `epoch-0` with no sentinel and its `missing` index directory
    /// removed, beside an `epoch-1` directory so epoch 0 is a past epoch. With `damage` the last
    /// byte of the final output is flipped. Returns the data log's path.
    async fn past_legacy_pack_missing_index(
        temp_dir: &TempDir,
        missing: &str,
        damage: bool,
    ) -> std::path::PathBuf {
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(temp_dir, &committee, &chain, &previous_epoch, 3, 1).await;
        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        strip_sentinel(&data_path);
        std::fs::remove_dir_all(epoch_dir.join(missing)).expect("remove index");
        std::fs::create_dir(temp_dir.path().join("epoch-1")).expect("later epoch dir");
        if damage {
            let mut bytes = std::fs::read(&data_path).expect("read data");
            let last = bytes.len() - 1;
            bytes[last] ^= 0xFF;
            std::fs::write(&data_path, &bytes).expect("damage the final output");
        }
        data_path
    }

    /// A legacy past epoch whose final output is damaged, with one of its indexes missing (so its
    /// length attestation cannot be read), is refused by every door: a past epoch is complete, so
    /// a replay that stops short of the log's end is damage to committed data, never an unacked
    /// tail to drop. Nothing is changed. The control (an index missing, no damage) migrates all
    /// three outputs through every door.
    #[tokio::test]
    async fn test_legacy_past_epoch_damaged_final_output_is_refused() {
        for door in [LegacyDoor::Heal, LegacyDoor::Migrate, LegacyDoor::Repair] {
            for missing in Inner::INDEX_DIRS {
                let temp_dir = TempDir::with_prefix("legacy_past_damaged").expect("temp dir");
                let data_path = past_legacy_pack_missing_index(&temp_dir, missing, true).await;
                let before = std::fs::read(&data_path).expect("read data");
                let case = format!("{door:?}, `{missing}` missing");
                match door {
                    LegacyDoor::Heal => {
                        match ConsensusPack::build_static_heal(temp_dir.path(), 0) {
                            Err(super::PackError::CorruptPack(_)) => {}
                            other => panic!("{case}: the heal must refuse, got {other:?}"),
                        }
                    }
                    LegacyDoor::Migrate => {
                        assert!(
                            super::legacy_migration_dry_run(&data_path, 0).is_err(),
                            "{case}: the dry run must refuse"
                        );
                        for apply in [false, true] {
                            match ConsensusPack::migrate_epoch(temp_dir.path(), 0, apply).await {
                                Ok(EpochMigrate::Corrupt(_)) => {}
                                other => panic!("{case}, apply {apply}: got {other:?}"),
                            }
                        }
                    }
                    LegacyDoor::Repair => {
                        match ConsensusPack::repair_epoch(temp_dir.path(), 0, true).await {
                            Ok(EpochRepair::Unrepairable(_)) => {}
                            other => panic!("{case}: repair must refuse, got {other:?}"),
                        }
                    }
                }
                assert_eq!(std::fs::read(&data_path).expect("read"), before, "{case}: untouched");
                let mut left: Vec<_> = std::fs::read_dir(temp_dir.path())
                    .expect("list")
                    .map(|e| e.expect("entry").file_name().into_string().expect("utf8"))
                    .collect();
                left.sort();
                assert_eq!(left, ["epoch-0", "epoch-1"], "{case}: no staging left");

                // The newest epoch may carry an unacked tail, which the migration drops.
                std::fs::remove_dir(temp_dir.path().join("epoch-1")).expect("remove later epoch");
                assert_eq!(super::legacy_migration_dry_run(&data_path, 0), Ok(2), "{case}");
            }
        }

        for door in [LegacyDoor::Heal, LegacyDoor::Migrate, LegacyDoor::Repair] {
            for missing in Inner::INDEX_DIRS {
                let temp_dir = TempDir::with_prefix("legacy_past_control").expect("temp dir");
                let data_path = past_legacy_pack_missing_index(&temp_dir, missing, false).await;
                let case = format!("control {door:?}, `{missing}` missing");
                match door {
                    LegacyDoor::Heal => {
                        let heal = ConsensusPack::build_static_heal(temp_dir.path(), 0)
                            .unwrap_or_else(|e| panic!("{case}: {e:?}"))
                            .expect("a legacy pack needs a heal");
                        ConsensusPack::install_static_heal(temp_dir.path(), 0, heal)
                            .unwrap_or_else(|e| panic!("{case}: install: {e:?}"));
                    }
                    LegacyDoor::Migrate => {
                        match ConsensusPack::migrate_epoch(temp_dir.path(), 0, true).await {
                            Ok(EpochMigrate::Migrated(_)) => {}
                            other => panic!("{case}: got {other:?}"),
                        }
                    }
                    LegacyDoor::Repair => {
                        match ConsensusPack::repair_epoch(temp_dir.path(), 0, true).await {
                            Ok(EpochRepair::Repaired(_)) => {}
                            other => panic!("{case}: got {other:?}"),
                        }
                    }
                }
                assert_eq!(peek_pack_version(&data_path), PACK_VERSION, "{case}");
                let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open migrated");
                for i in 1..=3 {
                    assert!(pack.get_consensus_output(i).await.is_ok(), "{case}: output {i}");
                }
                pack.close().await;
            }
        }
    }

    /// A node reopening its current epoch for append after an upgrade migrates the legacy pack to
    /// v2 transparently through `open_append_exists`, then keeps appending: the pack becomes
    /// v2, the pre-upgrade outputs still read back, and a freshly appended output reads back
    /// too.
    #[tokio::test]
    async fn test_open_append_auto_migrates_legacy() {
        let temp_dir = TempDir::with_prefix("test_migrate_open_append").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, 1).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        strip_sentinel(&data_path);

        // Reopen the (legacy) current epoch for append — this migrates it up to v2 in place.
        let pack = ConsensusPack::open_append_exists(temp_dir.path(), 0)
            .expect("open_append_exists must migrate and open a legacy pack");
        assert_eq!(peek_pack_version(&data_path), PACK_VERSION, "reopened pack must be v2");

        // Continue writing: append a 4th output chained off output 3.
        let parent = pack.get_consensus_output(3).await.expect("read output 3").digest();
        let output = make_test_output(&committee, 3, chain.clone(), 4, parent);
        pack.save_consensus_output(output).await.expect("append after migration");
        pack.persist().await.expect("persist");
        pack.close().await;

        // All four outputs read back through the sentinel-gated read-only door.
        let ro =
            ConsensusPack::open_static(temp_dir.path(), 0).expect("open migrated+appended pack");
        for i in 1..=4 {
            assert!(ro.get_consensus_output(i).await.is_ok(), "output {i} must read back");
        }
        ro.close().await;
    }

    /// The release before v2 could stop between writing a new epoch's data header and its meta,
    /// leaving a legacy data log that holds only its header (and its empty indexes). There is
    /// nothing in it to migrate: the writable open starts the epoch's pack afresh in the current
    /// format, as for a brand-new epoch, rather than refusing the pack. The read-only doors keep
    /// refusing it (a past epoch is never header-only).
    #[tokio::test]
    async fn test_open_append_restarts_a_header_only_legacy_pack() {
        let temp_dir = TempDir::with_prefix("test_header_only_legacy").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 0, 1).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        // What a stop before the meta leaves: the v1 header, then the grown capacity's zeros.
        let mut header_only =
            std::fs::read(&data_path).expect("read data")[..DATA_HEADER_BYTES].to_vec();
        header_only.resize(DATA_HEADER_BYTES + 4096, 0);
        std::fs::write(&data_path, &header_only).expect("write header-only legacy data");
        assert_eq!(peek_pack_version(&data_path), 1, "precondition: a v1 data log");

        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone())
            .expect("a header-only legacy pack restarts as a new epoch's pack");
        let output =
            make_test_output(&committee, 0, chain.clone(), 1, ConsensusHeader::default().digest());
        pack.save_consensus_output(output).await.expect("save into the restarted pack");
        pack.persist().await.expect("persist");
        pack.close().await;
        assert_eq!(peek_pack_version(&data_path), PACK_VERSION, "the restarted pack is v2");
        let ro = ConsensusPack::open_static(temp_dir.path(), 0).expect("the restarted pack seals");
        assert!(ro.get_consensus_output(1).await.is_ok(), "its output reads back");
        ro.close().await;

        // A legacy pack whose meta's length prefix reads as zero but whose outputs remain past it
        // is not header-only: it is kept, untouched, and refused, never started afresh.
        let temp_dir = TempDir::with_prefix("test_header_only_legacy_held").expect("temp dir");
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, 1).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let mut data = std::fs::read(&data_path).expect("read data");
        data[DATA_HEADER_BYTES..DATA_HEADER_BYTES + 4].fill(0);
        std::fs::write(&data_path, &data).expect("write data");
        assert!(
            ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone()).is_err(),
            "a legacy pack with data past a zeroed meta prefix is refused"
        );
        assert_eq!(std::fs::read(&data_path).expect("read data"), data, "and left untouched");
    }

    /// A legacy pack that reaches a writable open unmigrated (its read-only legacy check failed)
    /// is refused by both writable doors, with nothing written: v2 is the only writable format.
    /// The next open migrates it. An environmental failure of the check itself (here a permission
    /// error) surfaces as that I/O error rather than being read as "not legacy".
    #[tokio::test]
    async fn test_writable_open_refuses_unmigrated_legacy_pack() {
        use std::os::unix::fs::PermissionsExt as _;

        let temp_dir = TempDir::with_prefix("test_writable_legacy").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, 1).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        strip_sentinel(&data_path);
        let before = std::fs::read(&data_path).expect("read data");

        super::SKIP_NEXT_LEGACY_CHECK.with(|skip| skip.set(true));
        match ConsensusPack::open_append_exists(temp_dir.path(), 0) {
            Err(super::PackError::InvalidVersion(..)) => {}
            other => panic!("open_append_exists must refuse a v1 pack, got {other:?}"),
        }
        super::SKIP_NEXT_LEGACY_CHECK.with(|skip| skip.set(true));
        match ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
        {
            Err(super::PackError::InvalidVersion(..)) => {}
            other => panic!("open_append must refuse a v1 pack, got {other:?}"),
        }
        assert_eq!(std::fs::read(&data_path).expect("read data"), before, "nothing written");

        let set_mode = |mode| {
            std::fs::set_permissions(&data_path, std::fs::Permissions::from_mode(mode))
                .expect("chmod data")
        };
        set_mode(0o000);
        if std::fs::File::open(&data_path).is_err() {
            let result = ConsensusPack::open_append_exists(temp_dir.path(), 0);
            set_mode(0o644);
            match result {
                Err(super::PackError::IO(e)) => {
                    assert_eq!(e.kind(), std::io::ErrorKind::PermissionDenied)
                }
                other => panic!("expected the check's I/O error, got {other:?}"),
            }
        } else {
            // Permissions are not enforced (running as root): nothing to exercise here.
            set_mode(0o644);
        }

        let pack = ConsensusPack::open_append_exists(temp_dir.path(), 0).expect("migrate on open");
        assert_eq!(peek_pack_version(&data_path), PACK_VERSION, "migrated");
        pack.close().await;
    }

    /// `validate_pack_file` cross-checks every derived index entry against the data log, so a
    /// zeroed BLOOM filter (which the bucket-CRC scan cannot see — the buckets are still valid) now
    /// flips the verdict to `Invalid` via an `IndexMismatch`, and `db repair` rebuilds it back to
    /// `Valid`/`Healthy`. Before the cross-check this reported `Valid`+`Healthy` while every lookup
    /// silently missed.
    #[tokio::test]
    async fn test_validate_cross_check_catches_zeroed_bloom() {
        use crate::pack_validate::{validate_pack_file, PackIssue, Verdict};

        let temp_dir = TempDir::with_prefix("test_xcheck_bloom").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);

        // Control: a clean pack validates and repairs as Healthy.
        assert_eq!(
            validate_pack_file(&data_path, 0, None).expect("validate").verdict,
            Verdict::Valid,
            "a clean pack must validate"
        );

        // Zero ONLY the bloom region of the consensus (hash) index — the buckets after it stay CRC
        // valid, so the bucket scan still passes; only the cross-check can catch this.
        let hdx = temp_dir.path().join("epoch-0").join("hash").join("index.hdx");
        {
            // hdx layout: [68-byte header][BLOOM_SIZE_BYTES bloom][buckets...].
            const HDX_HEADER: usize = 68;
            let bloom = crate::archive::digest_index::bloom::BLOOM_SIZE_BYTES;
            let mut bytes = std::fs::read(&hdx).expect("read hdx");
            for b in &mut bytes[HDX_HEADER..HDX_HEADER + bloom] {
                *b = 0;
            }
            std::fs::write(&hdx, &bytes).expect("write hdx");
        }

        let report = validate_pack_file(&data_path, 0, None).expect("validate");
        assert_eq!(report.verdict, Verdict::Invalid, "zeroed bloom must be Invalid: {report}");
        assert!(
            report.issues.iter().any(|i| matches!(i, PackIssue::IndexMismatch { .. })),
            "must be flagged as an index/log mismatch: {report}"
        );
        assert!(
            report.index_scan.is_none_or(|s| s.is_clean()),
            "the bucket scan must be clean — this is a bloom (cross-check) miss, not a bucket defect"
        );

        // `db repair` rebuilds the index (bloom included) and it validates clean again.
        match ConsensusPack::repair_epoch(temp_dir.path(), 0, true).await.expect("repair") {
            EpochRepair::Repaired(_) => {}
            other => panic!("expected Repaired, got {other:?}"),
        }
        assert_eq!(
            validate_pack_file(&data_path, 0, None).expect("re-validate").verdict,
            Verdict::Valid,
            "repair must rebuild the bloom back to Valid"
        );
    }

    /// A tear INSIDE the in-flight output (header + some batches durable, the last batch torn
    /// — the ordinary crash shape) must not report the unwritten batches as false "absent".
    /// Bounding the prefix walk at the WAL `consistent_end` (last COMPLETE output) is Valid;
    /// the old bound at the first-bad-record offset falsely reported INVALID with absent
    /// batches.
    #[tokio::test]
    async fn test_validate_bounded_at_consistent_end_no_false_absent() {
        use crate::pack_validate::{
            classify_physical_corruption, validate_pack_file_bounded, BatchClass, Verdict,
        };

        let temp_dir = TempDir::with_prefix("test_tear_in_output").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);

        // Make it an unclean pack with a tear inside the final output: strip the sentinel, then lop
        // one byte off the last batch record (its CRC read now falls short).
        strip_sentinel(&data_path);
        {
            let f = OpenOptions::new().write(true).open(&data_path).expect("open data");
            let len = f.metadata().expect("meta").len();
            f.set_len(len - 1).expect("truncate 1 byte");
        }

        let corruption = classify_physical_corruption(&data_path, 0)
            .expect("classify")
            .expect("a tear was introduced");
        assert!(
            corruption.kind.is_truncatable(),
            "a torn in-flight tail must be truncatable, got {:?}",
            corruption.kind
        );

        // Old bound (first bad record offset) walks into the incomplete output and false-reports
        // its unwritten batches as absent.
        let at_offset = validate_pack_file_bounded(&data_path, 0, None, Some(corruption.offset))
            .expect("bounded at offset");
        assert_eq!(at_offset.verdict, Verdict::Invalid, "old bound should show the false-absent");
        assert!(
            at_offset.missing_batch_count(BatchClass::Absent) > 0,
            "old bound should report absent batches (the false positive we are fixing)"
        );

        // New bound (WAL consistent end = last complete output) is clean.
        let end = super::wal_consistent_end(&data_path, 0).expect("consistent end");
        let at_end =
            validate_pack_file_bounded(&data_path, 0, None, Some(end)).expect("bounded at end");
        assert_eq!(
            at_end.verdict,
            Verdict::Valid,
            "bounding at the WAL consistent end must be Valid (no false-absent): {at_end}"
        );
    }

    /// `seal_now` seals the pack even while another handle (clone) is still alive — the graceful-
    /// shutdown case where an RPC clone outlived the sole-owner drain. The gated `close()` would
    /// have no-op'd under the clone, leaving the pack unsealed (and a WAL recovery on the next
    /// start); this asserts the forced seal ran (read-only reopen succeeds — which for a v2
    /// pack requires the clean-close sentinel) and that dropping the sibling clone afterwards
    /// does not double-seal/panic.
    #[tokio::test]
    async fn test_seal_now_seals_under_a_live_clone() {
        let temp_dir = TempDir::with_prefix("test_seal_now_clone").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // Open a live (unsealed) pack and write a few outputs.
        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone())
            .expect("open append");
        let mut parent = ConsensusHeader::default().digest();
        for i in 0..3u64 {
            let output =
                make_test_output(&committee, (i % 4) as usize, chain.clone(), i + 1, parent);
            parent = output.digest();
            pack.save_consensus_output(output).await.expect("save output");
        }
        pack.persist().await.expect("persist");

        // Hold a second handle so the actor is NOT sole-owned, then force-seal through the clone.
        let clone = pack.clone();
        assert!(!pack.is_sole_handle(), "precondition: a clone keeps the pack non-sole");
        clone.seal_now().await;

        // The actor has sealed and exited, but `pack` (the sibling clone) is still alive. Its
        // reads/writes must fail CLEANLY on the now-closed channel — no panic, no hang, and
        // crucially no access to the truncated/unmapped file (a clone is a channel-only
        // handle, so there is no mmap to dangle). This is the direct answer to "should
        // reads/writes now error?": yes, safely.
        assert!(
            pack.get_consensus_output(1).await.is_err(),
            "a read on a clone whose actor was force-sealed must error, not touch freed memory"
        );
        assert!(!pack.contains_batch(BlockHash::default()).await);
        assert!(pack.consensus_header_by_digest(ConsensusHeaderDigest::default()).await.is_none());
        drop(clone);
        drop(pack); // Drop finds the handle already taken by seal_now -> no-op (no double-seal/panic).

        // The pack really sealed: the sentinel-gated read-only door opens and every output reads
        // back.
        let ro = ConsensusPack::open_static(temp_dir.path(), 0)
            .expect("open_static must succeed on the force-sealed pack");
        for i in 1..=3 {
            assert!(ro.get_consensus_output(i).await.is_ok(), "output {i} must read back");
        }
        ro.close().await;
    }

    /// `close_checked` reports the seal's outcome, which a read-back of the files cannot: a good
    /// seal leaves a pack `open_static` opens; a failed final fsync of the data log fails it
    /// although the files then read back sealed; a pack whose state is already gone (closed
    /// before) has no seal to report and fails.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_close_checked_reports_the_seal() {
        let temp_dir = TempDir::with_prefix("test_close_checked").expect("temp dir");
        let good = temp_dir.path().join("good");
        let (pack, _, _, outputs) = pack_with_outputs(&good, 2);
        for output in outputs {
            pack.save_consensus_output(output).await.expect("save");
        }
        let clone = pack.clone();
        pack.close_checked().await.expect("a healthy pack seals");
        clone.close_checked().await.expect_err("the pack was already closed");
        ConsensusPack::open_static(&good, 0).expect("sealed").close().await;

        let failed = temp_dir.path().join("failed");
        let (pack, _, _, outputs) = pack_with_outputs(&failed, 2);
        for output in outputs {
            pack.save_consensus_output(output).await.expect("save");
        }
        pack.fail_next_seal_sync_for_test();
        let err = pack.close_checked().await.expect_err("a failed fsync fails the seal");
        assert!(matches!(err, super::PackError::PersistError(_)), "{err}");
        assert!(err.to_string().contains("fsync"), "{err}");
        super::check_installed_pack_sealed(&failed.join("epoch-0"), 0)
            .expect("the read-back cannot see the failed fsync");
    }

    /// `pack_unsealed_version` reports whether a pack carries the clean-close sentinel — the
    /// signal the `db validate` warning uses to flag a pack a writer may still be finishing,
    /// whatever its epoch number.
    #[tokio::test]
    async fn test_pack_unsealed_version_reports_seal_state() {
        let temp_dir = TempDir::with_prefix("test_unsealed_probe").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);

        // A cleanly-sealed pack reports sealed (opened_unclean == false).
        assert_eq!(
            super::pack_unsealed_version(&data_path, 0),
            Some((PACK_VERSION, false)),
            "a sealed pack must report not-unsealed"
        );

        // After stripping the sentinel it reports unsealed.
        strip_sentinel(&data_path);
        assert_eq!(
            super::pack_unsealed_version(&data_path, 0),
            Some((PACK_VERSION, true)),
            "a sentinel-less pack must report unsealed"
        );
    }

    /// New packs are written at the current `PACK_VERSION`, the sentinel-era format: a freshly
    /// built, cleanly-closed pack reports a version at or above [`SENTINEL_MIN_VERSION`] and opens
    /// through the read-only door — which for a sentinel-era pack only succeeds when the
    /// clean-close sentinel is present, so this also proves the pack was sealed.
    #[tokio::test]
    async fn test_fresh_pack_is_sentinel_version_and_sealed() {
        let temp_dir = TempDir::with_prefix("test_fresh_sentinel").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        let pack = ConsensusPack::open_static(temp_dir.path(), 0)
            .expect("a cleanly-closed current-version pack opens read-only");
        assert_eq!(pack.version, PACK_VERSION, "a fresh pack must be written at PACK_VERSION");
        assert!(
            pack.version >= super::SENTINEL_MIN_VERSION,
            "PACK_VERSION must be a sentinel-era version so new packs get crash detection"
        );
    }

    /// A v0 (batches-first) pack whose sidecar indexes were lost is RECOVERED on a writable open:
    /// the migration to v2 reorders the intact data log header-first and rebuilds the indexes from
    /// it, so the pack opens and every output reads back. (Before v0→v2 migration existed the
    /// header-first WAL replay could not rebuild a v0 log, so this was rejected with a re-sync
    /// message; migration makes it recoverable.)
    #[tokio::test]
    async fn test_open_append_migrates_v0_pack_with_lost_indexes() {
        let temp_dir = TempDir::with_prefix("test_v0_recover").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, 0).await;

        // Drop the sidecar indexes; only the intact v0 data log survives.
        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        for name in ["idx", "hash", "bhash"] {
            std::fs::remove_dir_all(epoch_dir.join(name)).expect("remove index dir");
        }

        // The writable door migrates the v0 log up to v2 (reordering it and rebuilding the
        // indexes).
        let pack = ConsensusPack::open_append_exists(temp_dir.path(), 0)
            .expect("open_append_exists must migrate + recover a v0 pack with lost indexes");
        pack.close().await;
        assert_eq!(peek_pack_version(&data_path), PACK_VERSION, "recovered pack must be v2");

        let ro = ConsensusPack::open_static(temp_dir.path(), 0).expect("open recovered pack");
        for i in 1..=3 {
            assert!(ro.get_consensus_output(i).await.is_ok(), "output {i} must read back");
        }
        ro.close().await;
    }

    /// Recovery rebuilds BOTH indexes purely from the data-log WAL: after the position and digest
    /// indexes are lost (the "don't sync indexes" regime taken to its limit), reopening replays the
    /// log so every output is again reachable by number and by digest, and the pack is consistent.
    #[tokio::test]
    async fn test_recover_rebuilds_indexes_from_wal() {
        let temp_dir = TempDir::with_prefix("test_recover_rebuild").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 5).await;

        // Lose the indexes entirely; only the data log survives.
        let epoch_dir = temp_dir.path().join("epoch-0");
        for name in ["idx", "hash", "bhash"] {
            std::fs::remove_dir_all(epoch_dir.join(name)).expect("remove index dir");
        }

        // Reopen (append) -> files_consistent fails -> recover_pack rebuilds from the log.
        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("open append rebuilds");
            pack.persist().await.expect("persist");
        }

        // Perf-regression guard: recovery must `mark_consistent` (and the clean `Drop` re-seal)
        // every backing file, so the next open finds them consistent instead of rebuilding the
        // whole WAL on every restart.
        assert_all_pack_files_sealed(&epoch_dir);

        // Consistent again, and every output is reachable by number and by digest.
        let pack =
            ConsensusPack::open_static(temp_dir.path(), 0).expect("open static after rebuild");
        for i in 1..=5u64 {
            let out = pack.get_consensus_output(i).await.expect("output by number");
            assert!(
                pack.contains_consensus_header(out.consensus_header_hash()).await,
                "consensus digest for output {i} must be indexed"
            );
            if let Some(bd) =
                out.batches().first().and_then(|c| c.batches.first()).map(|b| b.digest())
            {
                assert!(
                    pack.contains_batch(bd).await,
                    "batch digest for output {i} must be indexed"
                );
            }
        }
    }

    /// Truncate an index file below its header so its next open short-reads and errors, standing in
    /// for an index that is present on disk but will not open (a corrupt/torn header). Truncation
    /// is a deterministic open failure for every index type; a zero-length file would instead
    /// be (re)created empty and never exercise the open-error path, so keep a few bytes.
    fn break_index_file(path: &std::path::Path) {
        let f = OpenOptions::new().write(true).open(path).expect("open index file to corrupt");
        f.set_len(4).expect("truncate index file header");
    }

    /// After an append open rebuilt the indexes, every output `1..=n` must be reachable again by
    /// number and by digest through a fresh read-only open — proof the pack is self-consistent.
    async fn assert_pack_reads_back(temp_dir: &TempDir, n: u64) {
        let pack =
            ConsensusPack::open_static(temp_dir.path(), 0).expect("open static after rebuild");
        for i in 1..=n {
            let out = pack.get_consensus_output(i).await.expect("output by number");
            assert!(
                pack.contains_consensus_header(out.consensus_header_hash()).await,
                "consensus digest for output {i} must be indexed after rebuild"
            );
            if let Some(bd) =
                out.batches().first().and_then(|c| c.batches.first()).map(|b| b.digest())
            {
                assert!(
                    pack.contains_batch(bd).await,
                    "batch digest for output {i} must be indexed after rebuild"
                );
            }
        }
    }

    /// Perf-regression guard: after a recover + clean-drop cycle, every backing file (the data
    /// log and all index files) must carry a valid clean-close sentinel — `opened_unclean()` is
    /// false. If recovery did not `mark_consistent` (and thus re-seal) a rebuilt file, that file
    /// would reopen unclean and force a full WAL rebuild on EVERY restart. Each file is read with a
    /// read-only `MmapDataFile` (whose `Drop` never seals), so the check itself never mutates
    /// state.
    fn assert_all_pack_files_sealed(epoch_dir: &std::path::Path) {
        use crate::archive::data_file::MmapDataFile;
        let files = [
            epoch_dir.join(Inner::DATA_NAME),
            epoch_dir.join(Inner::CONSENSUS_POS_NAME).join("index_pos.pdx"),
            epoch_dir.join(Inner::CONSENSUS_HASH_NAME).join("index.hdx"),
            epoch_dir.join(Inner::CONSENSUS_HASH_NAME).join("index.odx"),
            epoch_dir.join(Inner::BATCH_HASH_NAME).join("index.hdx"),
            epoch_dir.join(Inner::BATCH_HASH_NAME).join("index.odx"),
        ];
        for f in files {
            let df = MmapDataFile::open(&f, true).expect("open backing file read-only");
            assert!(
                !df.opened_unclean(),
                "backing file must be sealed after recovery (else it rebuilds every restart): {}",
                f.display(),
            );
        }
    }

    /// Build a pack, break one index file so it will not open, then reopen for append: the open
    /// must discard all indexes and rebuild them from the (intact) data log rather than
    /// aborting with an error. `rel_index` is the epoch-relative path of the index file to
    /// corrupt.
    async fn assert_corrupt_index_rebuilds_on_append(rel_index: &[&str]) {
        let temp_dir = TempDir::with_prefix("test_corrupt_index_rebuild").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 5).await;

        // Corrupt the chosen index; the data log stays untouched (it is the source of truth).
        let mut index_path = temp_dir.path().join("epoch-0");
        for part in rel_index {
            index_path = index_path.join(part);
        }
        break_index_file(&index_path);

        // Append open must not abort on the broken index — it rebuilds all indexes from the log.
        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("open append must rebuild a broken index instead of aborting");
            pack.persist().await.expect("persist");
        }

        assert_pack_reads_back(&temp_dir, 5).await;
    }

    /// A present-but-corrupt *position* index must not abort an append open: it is rebuilt from the
    /// data log.
    #[tokio::test]
    async fn test_open_append_rebuilds_on_corrupt_position_index() {
        assert_corrupt_index_rebuilds_on_append(&["idx", "index_pos.pdx"]).await;
    }

    /// A present-but-corrupt *consensus digest* index must not abort an append open: it is rebuilt
    /// from the data log.
    #[tokio::test]
    async fn test_open_append_rebuilds_on_corrupt_consensus_digest_index() {
        assert_corrupt_index_rebuilds_on_append(&["hash", "index.hdx"]).await;
    }

    /// A present-but-corrupt *batch digest* index must not abort an append open: it is rebuilt from
    /// the data log.
    #[tokio::test]
    async fn test_open_append_rebuilds_on_corrupt_batch_digest_index() {
        assert_corrupt_index_rebuilds_on_append(&["bhash", "index.hdx"]).await;
    }

    /// The `open_append_exists` door (taken on restart for an already-created epoch) also rebuilds
    /// a broken index from the data log rather than aborting.
    #[tokio::test]
    async fn test_open_append_exists_rebuilds_on_corrupt_index() {
        let temp_dir = TempDir::with_prefix("test_corrupt_index_exists").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 4).await;

        // Break the consensus digest index; the data log is intact.
        break_index_file(&temp_dir.path().join("epoch-0").join("hash").join("index.hdx"));

        {
            let pack = ConsensusPack::open_append_exists(temp_dir.path(), 0)
                .expect("open_append_exists must rebuild a broken index instead of aborting");
            pack.persist().await.expect("persist");
        }

        assert_pack_reads_back(&temp_dir, 4).await;
    }

    /// C1: a mid-save failure rolls the data log and position index back to exactly the pre-save
    /// state (no orphan records), so a retry re-saves the output cleanly with no duplicate and
    /// every output still reads back by number and digest.
    #[tokio::test]
    async fn test_save_consensus_output_rolls_back_on_failure() {
        let temp_dir = TempDir::with_prefix("test_cp_save_rollback").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // Build 3 outputs directly on the Inner so we can drive the test-only failure injector.
        let mut inner =
            Inner::open_append(temp_dir.path(), &previous_epoch, committee.clone(), PACK_VERSION)
                .expect("open append");
        let mut parent = ConsensusHeader::default().digest();
        let mut outputs = Vec::new();
        for i in 0..3u64 {
            let output =
                make_test_output(&committee, (i % 4) as usize, chain.clone(), i + 1, parent);
            parent = output.digest();
            inner.save_consensus_output(&output).expect("save");
            outputs.push(output);
        }
        assert_eq!(inner.consensus_pos_idx.len(), 3);
        let data_len_before = inner.data.file_len();

        // Output 4, saved with the injector armed: fully appended + indexed, then errors.
        let output4 = make_test_output(&committee, 3, chain.clone(), 4, parent);
        inner.fail_save_after_append = true;
        let err = inner.save_consensus_output(&output4).expect_err("injected mid-save failure");
        assert!(matches!(err, super::PackError::IndexAppend(_)), "got {err:?}");

        // Atomic rollback: the data log and the position index are back to the pre-save state.
        assert_eq!(inner.data.file_len(), data_len_before, "data log rolled back");
        assert_eq!(inner.consensus_pos_idx.len(), 3, "position index rolled back");

        // Retry the same output: it saves cleanly (the injector already cleared itself).
        inner.save_consensus_output(&output4).expect("retry saves");
        assert_eq!(inner.consensus_pos_idx.len(), 4, "output 4 now saved exactly once");

        // Exactly four Consensus records on the log — no duplicate from the rolled-back attempt.
        let consensus_records = inner
            .data
            .raw_iter()
            .expect("raw iter")
            .filter(|r| matches!(r, Ok(PackRecord::Consensus(_))))
            .count();
        assert_eq!(consensus_records, 4, "no duplicate consensus record");

        inner.persist().expect("persist");
        drop(inner); // clean close

        // The rollback's index invalidation outlives the retry and the clean close: the read-only
        // door refuses the pack until a writable open rebuilds its indexes from the log.
        assert!(
            ConsensusPack::open_static(temp_dir.path(), 0).is_err(),
            "the indexes stay invalid until a rebuild"
        );
        ConsensusPack::open_append_exists(temp_dir.path(), 0)
            .expect("the writable open rebuilds the indexes")
            .close()
            .await;

        // Every output reads back by number and by digest through the read-only door.
        let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
        for (i, output) in outputs.iter().chain(std::iter::once(&output4)).enumerate() {
            let number = i as u64 + 1;
            let got = pack.get_consensus_output(number).await.expect("output by number");
            assert_eq!(got.number(), number);
            assert!(
                pack.contains_consensus_header(output.consensus_header_hash()).await,
                "output {number} header must be indexed"
            );
        }
        assert!(pack.get_consensus_output(5).await.is_err(), "no phantom 5th output");
    }

    /// Build a consensus output whose single certificate's payload is exactly `batches`. Used to
    /// force the (production-impossible) case where the same batch digest appears in two different
    /// outputs, so a rolled-back save's or a cut output's overwrite of that digest's index slot can
    /// be exercised.
    fn make_output_reusing_batches(
        committee: &Committee,
        authority_index: usize,
        number: u64,
        parent: ConsensusHeaderDigest,
        batches: Vec<Batch>,
    ) -> ConsensusOutput {
        let authority =
            committee.authorities().get(authority_index).expect("authority in committee").id();
        let batch_producer = committee
            .authorities()
            .get(authority_index)
            .expect("authority in committee")
            .execution_address();
        let mut leader = Certificate::default();
        leader.update_header_author_for_test(authority);
        let builder =
            batches.iter().fold(HeaderBuilder::from_header(leader.header()), |b, batch| {
                b.with_payload_batch(batch, 0_u16)
            });
        leader.update_header_for_test(builder.build());
        leader.update_header_round_for_test(number as u32);
        leader.update_header_epoch_for_test(committee.epoch());
        let batch_digests: VecDeque<BlockHash> = batches.iter().map(Batch::digest).collect();
        let sub_dag = CommittedSubDag::new(
            vec![leader.clone()],
            leader,
            number,
            ReputationScores::default(),
            None,
            tn_types::EpochSeedChainValue::genesis_placeholder(),
        );
        ConsensusOutput::new(
            sub_dag,
            parent,
            number,
            false,
            batch_digests,
            vec![CertifiedBatch { address: batch_producer, batches }],
        )
    }

    /// Regression: a rolled-back save that overwrote a duplicate batch's index slot in place
    /// must not hide that batch's earlier, still-valid copy. Save output 1 (carrying batch B);
    /// save output 2 re-using B and fail after the batch-index overwrite (the injector) →
    /// `rollback_output`; a clean close + reopen must leave B readable. The fix invalidates the
    /// digest commit marker on rollback, so the reopen rebuilds the indexes from the WAL
    /// (output 1) instead of trusting the clobbered entry. Duplicate batches across outputs
    /// cannot occur in production, so B is shared via a hand-built output. The existing
    /// rollback test retries the failed output immediately (which re-stamps the marker) and
    /// never checks the earlier batch before that retry.
    #[tokio::test]
    async fn test_rollback_keeps_previously_saved_batch_readable() {
        let temp_dir = TempDir::with_prefix("test_cp_rollback_dup_batch").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // Output 1 carries batch B; capture B (digest + bytes) from it.
        let parent = ConsensusHeader::default().digest();
        let output1 = make_test_output(&committee, 0, chain.clone(), 1, parent);
        let (b_digest, b_batch) = super::collect_batches(&output1)
            .into_iter()
            .next()
            .expect("output 1 has at least one batch");
        // Output 2 re-uses B (production-impossible, so built explicitly).
        let output2 =
            make_output_reusing_batches(&committee, 1, 2, output1.digest(), vec![b_batch]);

        let mut inner =
            Inner::open_append(temp_dir.path(), &previous_epoch, committee.clone(), PACK_VERSION)
                .expect("open append");
        inner.save_consensus_output(&output1).expect("save output 1");
        assert!(inner.contains_batch(b_digest), "B is readable after output 1 is saved");

        // Fail output 2 after its records + index updates land (B's slot is overwritten), then roll
        // back. Do NOT retry (the production path is a fatal shutdown, not an in-process retry).
        inner.fail_save_after_append = true;
        let err = inner.save_consensus_output(&output2).expect_err("injected mid-save failure");
        assert!(matches!(err, super::PackError::IndexAppend(_)), "got {err:?}");

        inner.persist().expect("persist");
        drop(inner); // clean close seals the (now rebuild-marked) indexes

        // Reopen for append (the fatal-save restart path) → `recover_pack` rebuilds from the WAL.
        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
                .expect("reopen for append rebuilds the indexes");
        pack.persist().await.expect("persist after rebuild");

        assert!(
            pack.contains_batch(b_digest).await,
            "batch B from output 1 must stay readable after a rolled-back duplicate save"
        );
        // Output 1 still reads back by number; the rolled-back output 2 is absent.
        assert_eq!(pack.get_consensus_output(1).await.expect("output 1 by number").number(), 1);
        assert!(pack.get_consensus_output(2).await.is_err(), "rolled-back output 2 must be absent");
    }

    /// The WAL rebuild indexes an output's digests only once the output is complete. Output 1
    /// carries batch B; output 2 carries B again, then a batch that a crash tore. The unclean
    /// reopen cuts output 2; had its rebuild indexed B as it read B's record, B's entry would point
    /// at output 2's copy past the cut and the batch would read as missing. Duplicate batches
    /// across outputs cannot occur in production, so B is shared via a hand-built output.
    #[tokio::test]
    async fn test_wal_rebuild_keeps_a_batch_shared_with_a_cut_output() {
        let temp_dir = TempDir::with_prefix("test_cp_rebuild_dup_batch").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // Batches are stored in digest order, so output 2 = {B, C} with B the smallest and C the
        // largest of output 1's batches stores B first: tearing C leaves B's record whole.
        let parent = ConsensusHeader::default().digest();
        let output1 = make_test_output(&committee, 0, chain.clone(), 1, parent);
        let batches = super::collect_batches(&output1);
        assert!(batches.len() >= 2, "output 1 has at least two batches");
        let (&b_digest, b_batch) = batches.first_key_value().expect("first batch");
        let (_, c_batch) = batches.last_key_value().expect("last batch");
        let output2 = make_output_reusing_batches(
            &committee,
            1,
            2,
            output1.digest(),
            vec![b_batch.clone(), c_batch.clone()],
        );

        let mut inner =
            Inner::open_append(temp_dir.path(), &previous_epoch, committee.clone(), PACK_VERSION)
                .expect("open append");
        inner.save_consensus_output(&output1).expect("save output 1");
        inner.save_consensus_output(&output2).expect("save output 2");
        inner.persist().expect("persist");
        // Output 2's last record is C; find where it starts.
        let c_pos = {
            let mut iter = inner.data.raw_iter().expect("iter");
            let mut last = 0;
            loop {
                let pos = iter.logical_position();
                match iter.next() {
                    Some(Ok(_)) => last = pos,
                    None => break,
                    Some(Err(e)) => panic!("clean log: {e}"),
                }
            }
            last
        };
        drop(inner);

        // A crash tore C: the log ends a few bytes into its record (unsealed, no commit marker).
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        OpenOptions::new()
            .write(true)
            .open(&data_path)
            .expect("open data")
            .set_len(c_pos + 3)
            .expect("tear C");

        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
                .expect("the unclean reopen cuts the torn output");
        assert!(pack.get_consensus_output(2).await.is_err(), "the torn output 2 is cut");
        assert!(pack.contains_batch(b_digest).await, "B keeps output 1's copy");
        assert_eq!(pack.batch(b_digest).await.as_ref(), Some(b_batch), "B reads back");
        pack.persist().await.expect("persist");
        pack.close().await;

        // The rebuilt indexes were sealed as they are: a clean reopen still finds B.
        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
                .expect("clean reopen");
        assert_eq!(pack.batch(b_digest).await.as_ref(), Some(b_batch), "B after a clean reopen");
        assert_eq!(pack.get_consensus_output(1).await.expect("output 1").number(), 1);
    }

    /// `recover_pack` rebuilds the indexes in a side directory and swaps them in only once its
    /// second pass agrees with its first. A pass 2 that fails a read leaves the live position index
    /// byte-identical (with it the attestation a retry checks its cut against) and the data log
    /// uncut, and removes its side directory; a leftover side directory of a killed recovery is
    /// removed by the next one, whose swap then cuts the torn output.
    #[tokio::test]
    async fn test_recovery_pass_two_read_error_keeps_the_live_indexes() {
        use crate::archive::pack_iter::{FAIL_READ_AT, FAIL_READ_SKIP};
        let temp_dir = TempDir::with_prefix("test_cp_recover_side_dir").expect("temp dir");
        let (pack, previous_epoch, committee, outputs) = pack_with_outputs(temp_dir.path(), 3);
        for output in &outputs {
            pack.save_consensus_output(output.clone()).await.expect("save");
        }
        let output2_at = pack.consensus_output_end(1).await.expect("output 1 end");
        let output3_at = pack.consensus_output_end(2).await.expect("output 2 end");
        pack.persist().await.expect("persist");
        pack.close().await;

        // A crash tore output 3: the log ends a few bytes into its header (unsealed, no marker).
        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        OpenOptions::new()
            .write(true)
            .open(&data_path)
            .expect("open data")
            .set_len(output3_at + 3)
            .expect("tear output 3");
        let pdx_path = epoch_dir.join(Inner::CONSENSUS_POS_NAME).join(Inner::CONSENSUS_POS_FILE);
        let data_before = std::fs::read(&data_path).expect("read data");
        let pdx_before = std::fs::read(&pdx_path).expect("read pdx");
        let staging = |dir: &Path| -> Vec<String> {
            std::fs::read_dir(dir)
                .expect("read epoch dir")
                .flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|name| name.starts_with(Inner::REINDEX_DIR))
                .collect()
        };

        // Output 2's header reads in pass 1 and fails in pass 2.
        FAIL_READ_AT.with(|at| at.set(Some(output2_at)));
        FAIL_READ_SKIP.with(|skip| skip.set(1));
        let res =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone());
        FAIL_READ_SKIP.with(|skip| skip.set(0));
        assert!(
            FAIL_READ_AT.with(|at| at.take()).is_none(),
            "the injected read failure was reached"
        );
        assert!(matches!(res, Err(super::PackError::ReadError(_))), "pass 2 read error: {res:?}");
        assert_eq!(std::fs::read(&pdx_path).expect("read pdx"), pdx_before, "position index kept");
        assert_eq!(std::fs::read(&data_path).expect("read data"), data_before, "nothing was cut");
        assert!(staging(&epoch_dir).is_empty(), "side dir removed: {:?}", staging(&epoch_dir));

        // A killed recovery's side directory, numbered as this process's next build may be.
        for n in 0..4 {
            let leftover =
                epoch_dir.join(format!("{}-{n}{}", Inner::REINDEX_DIR, Inner::RECOVER_SUFFIX));
            std::fs::create_dir_all(leftover.join(Inner::CONSENSUS_POS_NAME)).expect("leftover");
            std::fs::write(
                leftover.join(Inner::CONSENSUS_POS_NAME).join(Inner::CONSENSUS_POS_FILE),
                b"junk",
            )
            .expect("leftover file");
        }
        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
                .expect("the retry recovers");
        assert!(staging(&epoch_dir).is_empty(), "leftovers removed: {:?}", staging(&epoch_dir));
        assert_eq!(pack.latest_consensus_number().await.expect("latest"), 2, "output 3 cut");
        for output in &outputs[..2] {
            let got = pack.get_consensus_output(output.number()).await.expect("kept output");
            assert_eq!(got.consensus_header_hash(), output.consensus_header_hash());
            for digest in batch_digests_of(output) {
                assert!(pack.contains_batch(digest).await, "batch of a kept output");
            }
        }
        pack.save_consensus_output(outputs[2].clone()).await.expect("re-save output 3");
        pack.persist().await.expect("persist");
        pack.close().await;
        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee)
            .expect("clean reopen");
        assert_eq!(pack.latest_consensus_number().await.expect("latest"), 3);
    }

    /// The levels of the warnings and errors logged on this thread while `f` runs.
    ///
    /// The capturing subscriber is the test binary's global default, installed once, and records
    /// only the threads capturing at the time. A thread-local (`with_default`) subscriber would
    /// miss events: tests run in parallel, and another thread's subscriber coming or going can
    /// rebuild tracing's global level filter without this one.
    pub(crate) fn warnings_and_errors<R>(f: impl FnOnce() -> R) -> (R, Vec<tracing::Level>) {
        use tracing::{level_filters::LevelFilter, span, Event, Level, Metadata, Subscriber};
        thread_local! {
            /// The levels logged on this thread while it captures.
            static CAPTURED: std::cell::RefCell<Option<Vec<Level>>> =
                const { std::cell::RefCell::new(None) };
        }
        /// Records each warning's and error's level, for the thread that logged it.
        struct Capture;
        impl Subscriber for Capture {
            fn enabled(&self, metadata: &Metadata<'_>) -> bool {
                *metadata.level() <= Level::WARN
            }
            fn max_level_hint(&self) -> Option<LevelFilter> {
                Some(LevelFilter::WARN)
            }
            fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
                span::Id::from_u64(1)
            }
            fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
            fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
            fn event(&self, event: &Event<'_>) {
                let level = *event.metadata().level();
                CAPTURED.with(|captured| {
                    if let Some(levels) = captured.borrow_mut().as_mut() {
                        levels.push(level);
                    }
                });
            }
            fn enter(&self, _: &span::Id) {}
            fn exit(&self, _: &span::Id) {}
        }
        static INSTALLED: std::sync::Once = std::sync::Once::new();
        INSTALLED.call_once(|| {
            tracing::subscriber::set_global_default(Capture)
                .expect("no other global subscriber in this test binary");
        });
        CAPTURED.with(|captured| *captured.borrow_mut() = Some(Vec::new()));
        let result = f();
        let levels = CAPTURED.with(|captured| captured.borrow_mut().take()).unwrap_or_default();
        (result, levels)
    }

    /// A batch read that finds a stored record it cannot serve returns `None`, as a miss does, but
    /// says so: an entry left stale by a rolled-back save (it points at another batch) is a
    /// warning, and a record that fails its CRC is an error. Rot is otherwise silently treated as
    /// absent: the worker re-fetches the batch from peers and serves peers a short answer.
    #[test]
    fn test_unservable_stored_batch_is_logged() {
        use crate::archive::index::Index as _;
        let temp_dir = TempDir::with_prefix("test_cp_batch_read_logged").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let output = make_test_output(&committee, 0, chain, 1, ConsensusHeader::default().digest());
        let digests = batch_digests_of(&output);
        assert!(digests.len() >= 2, "fixture has batches");
        let mut inner =
            Inner::open_append(temp_dir.path(), &previous_epoch, committee, PACK_VERSION)
                .expect("open append");
        inner.save_consensus_output(&output).expect("save");
        let (read, logged) = warnings_and_errors(|| inner.batch(digests[0]));
        assert!(read.is_some(), "a stored batch reads back");
        assert!(logged.is_empty(), "a good read logs nothing: {logged:?}");

        // A stale entry: a digest indexed at another batch's record.
        let stale = BlockHash::repeat_byte(0xab);
        let other = inner.batch_digests.get(digests[1]).expect("indexed");
        inner.batch_digests.save(stale, other).expect("index the stale entry");
        let (read, logged) = warnings_and_errors(|| inner.batch(stale));
        assert!(read.is_none(), "a batch under another digest is not served");
        assert_eq!(logged, [tracing::Level::WARN], "a stale entry is a warning");

        // Rot: a byte of a sealed batch record flipped at rest.
        let pos = inner.batch_digests.get(digests[0]).expect("indexed");
        inner.persist().expect("persist");
        drop(inner);
        corrupt_byte_at(&temp_dir.path().join("epoch-0").join(Inner::DATA_NAME), pos + 8);
        let inner = Inner::open_static(temp_dir.path(), 0).expect("open static");
        let (read, logged) = warnings_and_errors(|| inner.batch(digests[0]));
        assert!(read.is_none(), "a corrupt batch is not served");
        assert_eq!(logged, [tracing::Level::ERROR], "a corrupt batch is an error");
    }

    /// A checked batch read (`batch_now`) answers `Ok(None)` only for a digest the pack does not
    /// hold. An entry naming another batch's record is `DigestMismatch`, an entry past the data
    /// end `NoRecordAt`, a record damaged at rest a read error, and a read of a closed pack
    /// `Closed`: none reads as absent, as each does through `batch`.
    #[tokio::test]
    async fn test_batch_now_tells_absent_from_unservable() {
        use crate::{
            archive::{error::fetch::FetchError, index::Index as _},
            consensus_pack::BatchReadError,
        };
        let temp_dir = TempDir::with_prefix("test_cp_batch_now").expect("temp dir");
        let (pack, _, _, outputs) = pack_with_outputs(temp_dir.path(), 2);
        for output in &outputs {
            pack.save_consensus_output(output.clone()).await.expect("save");
        }
        pack.persist().await.expect("persist");
        let digests = batch_digests_of(&outputs[0]);
        assert!(digests.len() >= 2, "fixture has batches");
        for (digest, batch) in batches_by_digest(&outputs[0]) {
            let read = pack.batch_now(digest).expect("a stored batch reads");
            assert_eq!(read, Some(batch), "a stored batch reads back");
        }
        let absent = BlockHash::repeat_byte(0xcd);
        assert!(matches!(pack.batch_now(absent), Ok(None)), "an absent digest is a miss");

        // A stale entry: a digest indexed at another batch's record.
        let stale = BlockHash::repeat_byte(0xab);
        let (other, data_len) = {
            let mut guard = pack.shared.inner.write();
            let inner = guard.as_mut().expect("open");
            let other = inner.batch_digests.get(digests[1]).expect("indexed");
            inner.batch_digests.save(stale, other).expect("index the stale entry");
            (other, inner.data.file_len())
        };
        let read = pack.batch_now(stale);
        assert!(
            matches!(read, Err(BatchReadError::DigestMismatch { pos, found })
                if pos == other && found == digests[1]),
            "a batch under another digest is a mismatch, got {read:?}"
        );
        // An entry past the data log's end, as a rolled-back save leaves.
        let past = BlockHash::repeat_byte(0xef);
        pack.shared
            .inner
            .write()
            .as_mut()
            .expect("open")
            .batch_digests
            .save(past, data_len + 64)
            .expect("index the entry past the end");
        let read = pack.batch_now(past);
        assert!(
            matches!(read, Err(BatchReadError::NoRecordAt { pos }) if pos == data_len + 64),
            "an entry past the end is no record, got {read:?}"
        );
        // `batch` collapses both to a miss.
        assert!(pack.batch(stale).await.is_none() && pack.batch(past).await.is_none());

        // A clone of a pack sealed under it.
        let clone = pack.clone();
        pack.seal_now().await;
        let read = clone.batch_now(digests[0]);
        assert!(matches!(read, Err(BatchReadError::Closed)), "got {read:?}");
        drop(clone);

        // Rot: a byte of a sealed batch record flipped at rest.
        let pos = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            let pos = pack
                .read_now(|inner| inner.batch_digests.get(digests[0]).expect("indexed"))
                .expect("open");
            pack.close().await;
            pos
        };
        corrupt_byte_at(&temp_dir.path().join("epoch-0").join(Inner::DATA_NAME), pos + 8);
        let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
        let read = pack.batch_now(digests[0]);
        assert!(
            matches!(read, Err(BatchReadError::Read(FetchError::CrcFailed))),
            "a damaged record is a read error, got {read:?}"
        );
        assert!(matches!(pack.batch_now(digests[1]), Ok(Some(_))), "the next batch still reads");
        assert!(matches!(pack.batch_now(absent), Ok(None)), "an absent digest is still a miss");
        pack.close().await;
    }

    /// A legacy (pre-v2) pack opens, but its by-digest lookups miss what it holds, so a checked
    /// read never answers from it: `PackReader::open` and `batch_now` both refuse it as `Legacy`.
    /// A damaged one is an open error.
    #[tokio::test]
    async fn test_checked_batch_reads_refuse_a_legacy_pack() {
        use crate::consensus_pack::{BatchReadError, PackReader};
        let temp_dir = TempDir::with_prefix("test_cp_legacy_reader").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let outputs =
            build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 2, 1).await;
        let digest = batch_digests_of(&outputs[0])[0];

        let read = PackReader::open(temp_dir.path(), 0);
        assert!(matches!(read, Err(BatchReadError::Legacy)), "got {read:?}");
        let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("a legacy pack opens");
        assert!(pack.is_legacy(), "precondition: a v1 pack");
        let read = pack.batch_now(digest);
        assert!(matches!(read, Err(BatchReadError::Legacy)), "got {read:?}");
        pack.close().await;

        // A legacy log never carries a seal, so a legacy pack the open refuses is damage, never
        // `Unsealed`.
        break_index_file(&temp_dir.path().join("epoch-0").join("idx").join("index_pos.pdx"));
        let read = PackReader::open(temp_dir.path(), 0);
        assert!(
            matches!(&read, Err(BatchReadError::Open(e)) if !e.is_missing_static_files()),
            "got {read:?}"
        );
    }

    /// `PackReader` serves only a sealed epoch: the live writer's pack is refused as `Unsealed`,
    /// an epoch with no pack as a missing one, and a sealed pack with a damaged index as
    /// `CorruptPack` (not `Unsealed`). Once sealed, two readers read it side by side, and dropping
    /// them leaves every file of the epoch as it was.
    #[tokio::test]
    async fn test_pack_reader_serves_only_a_sealed_epoch() {
        use crate::consensus_pack::{BatchReadError, PackError, PackReader};
        let temp_dir = TempDir::with_prefix("test_cp_pack_reader").expect("temp dir");
        let (pack, _, _, outputs) = pack_with_outputs(temp_dir.path(), 2);
        for output in &outputs {
            pack.save_consensus_output(output.clone()).await.expect("save");
        }
        pack.persist().await.expect("persist");
        let read = PackReader::open(temp_dir.path(), 0);
        assert!(matches!(read, Err(BatchReadError::Unsealed)), "the live pack, got {read:?}");
        let read = PackReader::open(temp_dir.path(), 1);
        assert!(
            matches!(&read, Err(BatchReadError::Open(e)) if e.is_missing_static_files()),
            "an epoch with no pack, got {read:?}"
        );
        pack.close().await;

        let epoch_dir = temp_dir.path().join("epoch-0");
        let files = |dir: &Path| {
            let mut files = BTreeMap::new();
            let mut dirs = vec![dir.to_path_buf()];
            while let Some(dir) = dirs.pop() {
                for entry in std::fs::read_dir(&dir).expect("read dir") {
                    let path = entry.expect("entry").path();
                    if path.is_dir() {
                        dirs.push(path);
                    } else {
                        let bytes = std::fs::read(&path).expect("read file");
                        files.insert(path, bytes);
                    }
                }
            }
            files
        };
        let before = files(&epoch_dir);
        let (first, second) = (
            PackReader::open(temp_dir.path(), 0).expect("a sealed epoch opens"),
            PackReader::open(temp_dir.path(), 0).expect("a second reader opens beside it"),
        );
        assert_eq!(first.epoch(), 0);
        for (digest, batch) in batches_by_digest(&outputs[1]) {
            assert_eq!(first.batch(digest).expect("read"), Some(batch.clone()));
            assert_eq!(second.batch(digest).expect("read"), Some(batch));
        }
        assert!(matches!(first.batch(BlockHash::repeat_byte(0xcd)), Ok(None)));
        drop((first, second));
        assert!(files(&epoch_dir) == before, "dropping a reader writes nothing");

        break_index_file(&epoch_dir.join("idx").join("index_pos.pdx"));
        let read = PackReader::open(temp_dir.path(), 0);
        assert!(
            matches!(read, Err(BatchReadError::Open(PackError::CorruptPack(_)))),
            "a damaged sealed pack is not unsealed, got {read:?}"
        );
    }

    /// `ConsensusPack::close` is an async drop: it must fully SEAL the pack (commit the data, sync
    /// the indexes, write the clean-close sentinels) before returning — not merely persist the
    /// data. Proof: `open_static` requires a consistent, cleanly-sealed pack (it never
    /// rebuilds), so its success right after `close().await` means the seal completed.
    #[tokio::test]
    async fn test_pack_close_seals_cleanly() {
        let temp_dir = TempDir::with_prefix("test_cp_close_seals").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
                .expect("open pack");
        let mut parent = ConsensusHeader::default().digest();
        for i in 0..4u64 {
            let output =
                make_test_output(&committee, (i % 4) as usize, chain.clone(), i + 1, parent);
            parent = output.digest();
            pack.save_consensus_output(output).await.expect("save");
        }
        // Async-close (sole reference) instead of dropping.
        pack.close().await;

        // Cleanly sealed: open_static succeeds (no rebuild) and every output reads back.
        let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static after close");
        for i in 1..=4u64 {
            assert!(
                pack.get_consensus_output(i).await.is_ok(),
                "output {i} reads back after close"
            );
        }
    }

    /// A pack whose position index directory is gone (a crash between two index renames, or an
    /// operator's deletion) still has every output in its data log and digest indexes. A writable
    /// open must recognise the recreated, empty position index as lost and rebuild it from the
    /// log, not accept "no outputs positioned" as consistent with a log full of outputs.
    #[tokio::test]
    async fn test_open_append_rebuilds_a_lost_position_index() {
        let temp_dir = TempDir::with_prefix("test_lost_pos_index").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        std::fs::remove_dir_all(temp_dir.path().join("epoch-0").join(Inner::CONSENSUS_POS_NAME))
            .expect("remove the position index dir");
        assert!(
            ConsensusPack::open_static(temp_dir.path(), 0).is_err(),
            "the read-only door must not serve a pack whose position index is missing"
        );

        let pack = ConsensusPack::open_append_exists(temp_dir.path(), 0)
            .expect("the writable open rebuilds the lost index");
        let latest = pack
            .latest_consensus_header()
            .await
            .expect("latest header")
            .expect("the rebuilt position index holds every output");
        assert_eq!(latest.number, 3, "every output must be positioned again");
        for n in 1..=3u64 {
            assert!(pack.get_consensus_output(n).await.is_ok(), "output {n} reads by number");
        }
        pack.close().await;
        ConsensusPack::open_static(temp_dir.path(), 0).expect("sealed and consistent again");
    }

    /// Every heal build stages in a directory of its own: a build whose awaiting task was
    /// cancelled may still be running when the next build of the same epoch starts, and the two
    /// must never share (or delete each other's) staging. The startup sweep removes them all.
    #[tokio::test]
    async fn test_heal_builds_stage_in_distinct_directories() {
        let temp_dir = TempDir::with_prefix("test_heal_staging").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let base_dir = temp_dir.path().join("epoch-0");
        let data_file = base_dir.join(Inner::DATA_NAME);

        let first = Inner::build_static_indexes(&base_dir, &data_file, 0).expect("first build");
        let second = Inner::build_static_indexes(&base_dir, &data_file, 0).expect("second build");
        assert_ne!(first, second, "two builds must stage in distinct directories");
        assert!(first.is_dir() && second.is_dir());

        // Installing one and abandoning the other leaves a consistent pack; the sweep removes
        // whatever staging a crash would have left behind.
        Inner::install_static_indexes(&base_dir, &first).expect("install the first build");
        ConsensusPack::open_static(temp_dir.path(), 0).expect("consistent after the install");
        assert!(second.is_dir(), "the abandoned build is untouched by the other's install");
        ConsensusPack::remove_stale_heal_dirs(&base_dir);
        assert!(!second.is_dir(), "the startup sweep removes abandoned staging");
        ConsensusPack::open_static(temp_dir.path(), 0).expect("still consistent after the sweep");
    }

    /// A data log the heal cannot open says nothing about the pack, at its first open or at the
    /// rebuild's reopen. An environmental failure (permissions, descriptor exhaustion) is
    /// classified environmental, which the heal back-off does not remember; a failed disk read
    /// (`EIO`) is not, so the back-off remembers it and a failing disk is not rebuilt from on
    /// every read, and it is never the at-rest-corruption verdict either. A heal without a fault
    /// then completes.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_static_heal_open_failure_is_not_corruption() {
        use std::{io, os::unix::fs::PermissionsExt as _};

        use super::FAIL_HEAL_DATA_OPEN;
        use crate::consensus_pack::PackError;
        let temp_dir = TempDir::with_prefix("test_heal_open_eacces").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let base_dir = temp_dir.path().join("epoch-0");
        let data_path = base_dir.join(Inner::DATA_NAME);
        let data_before = std::fs::read(&data_path).expect("read data");
        let heal_with = |skip: u32, errno: i32| {
            FAIL_HEAL_DATA_OPEN.with(|fault| fault.set(Some((skip, errno))));
            let result = ConsensusPack::build_static_heal(temp_dir.path(), 0);
            assert!(FAIL_HEAL_DATA_OPEN.with(|fault| fault.get()).is_none(), "the hook fired");
            result.map(|heal| heal.is_some())
        };

        // The first open, on an intact pack: a disk read error is a read error.
        match heal_with(0, libc::EIO) {
            Err(e @ PackError::ReadError(_)) => assert!(!e.is_environmental(), "got {e:?}"),
            other => panic!("expected a read error for a failed data-log read, got {other:?}"),
        }

        // A broken index sends the heal on to its rebuild, whose reopen of the data log fails.
        break_index_file(&base_dir.join(Inner::CONSENSUS_POS_NAME).join(Inner::CONSENSUS_POS_FILE));
        match heal_with(1, libc::EMFILE) {
            Err(e) => assert!(e.is_environmental(), "descriptor exhaustion at the reopen: {e:?}"),
            Ok(built) => panic!("the reopen failed, so no heal is built (got {built})"),
        }
        match heal_with(1, libc::EIO) {
            Err(e) => assert!(
                !e.is_environmental() && !matches!(e, PackError::CorruptPack(_)),
                "a failed disk read at the reopen is neither environmental nor corrupt: {e:?}"
            ),
            Ok(built) => panic!("the reopen failed, so no heal is built (got {built})"),
        }
        assert_eq!(std::fs::read(&data_path).expect("read data"), data_before, "nothing changed");
        let leftovers = std::fs::read_dir(&base_dir)
            .expect("read epoch dir")
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with(Inner::REINDEX_DIR))
            .count();
        assert_eq!(leftovers, 0, "a failed build leaves no staging");

        // The first open refused by permissions (as root they are not enforced: skipped).
        let set_mode = |mode| {
            std::fs::set_permissions(&data_path, std::fs::Permissions::from_mode(mode))
                .expect("chmod data")
        };
        set_mode(0o000);
        if std::fs::File::open(&data_path).is_err() {
            let result = ConsensusPack::build_static_heal(temp_dir.path(), 0);
            set_mode(0o644);
            match result {
                Err(PackError::IO(e)) => assert_eq!(e.kind(), io::ErrorKind::PermissionDenied),
                other => panic!("expected the open's I/O error, got {other:?}"),
            }
        }
        set_mode(0o644);

        let heal = ConsensusPack::build_static_heal(temp_dir.path(), 0)
            .expect("a heal without a fault")
            .expect("the broken index needs one");
        ConsensusPack::install_static_heal(temp_dir.path(), 0, heal).expect("install");
        ConsensusPack::open_static(temp_dir.path(), 0).expect("healed").close().await;
    }

    /// A built heal that is never installed (its caller stopped waiting, or the epoch went live)
    /// removes its staging directory when dropped, rather than leaving a rebuilt index copy on disk
    /// until the next startup sweep.
    #[tokio::test]
    async fn test_uninstalled_static_heal_removes_its_staging() {
        let temp_dir = TempDir::with_prefix("test_heal_drop").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let base_dir = temp_dir.path().join("epoch-0");
        std::fs::remove_dir_all(base_dir.join(Inner::CONSENSUS_HASH_NAME)).expect("remove index");
        let staging = || {
            std::fs::read_dir(&base_dir)
                .expect("read epoch dir")
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().starts_with(Inner::REINDEX_DIR))
                .count()
        };

        let heal = ConsensusPack::build_static_heal(temp_dir.path(), 0)
            .expect("build")
            .expect("a missing index needs a heal");
        assert_eq!(staging(), 1, "the build stages its rebuilt indexes");
        drop(heal);
        assert_eq!(staging(), 0, "an uninstalled heal removes its staging");
    }

    /// A heal or migration whose install fails removes its staging directory instead of leaving
    /// a rebuilt copy on disk until the next startup sweep, and a later attempt still installs.
    /// Covers the index heal, the read-side legacy migration and `db migrate`'s install.
    #[tokio::test]
    async fn test_failed_install_removes_its_staging() {
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let entries = |dir: &Path| -> Vec<String> {
            let mut names: Vec<String> = std::fs::read_dir(dir)
                .expect("read dir")
                .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
                .collect();
            names.sort();
            names
        };
        let fail_next_install = || super::FAIL_NEXT_INSTALL.with(|fail| fail.set(true));

        // The index heal of a sealed v2 epoch.
        let temp_dir = TempDir::with_prefix("test_heal_install_fails").expect("temp dir");
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let base_dir = temp_dir.path().join("epoch-0");
        std::fs::remove_dir_all(base_dir.join(Inner::CONSENSUS_HASH_NAME)).expect("remove index");
        let heal = ConsensusPack::build_static_heal(temp_dir.path(), 0)
            .expect("build")
            .expect("a missing index needs a heal");
        fail_next_install();
        assert!(ConsensusPack::install_static_heal(temp_dir.path(), 0, heal).is_err());
        assert!(
            !entries(&base_dir).iter().any(|name| name.starts_with(Inner::REINDEX_DIR)),
            "a failed index install leaves no staging: {:?}",
            entries(&base_dir)
        );
        let heal = ConsensusPack::build_static_heal(temp_dir.path(), 0)
            .expect("rebuild")
            .expect("the epoch still needs its heal");
        ConsensusPack::install_static_heal(temp_dir.path(), 0, heal).expect("install");
        ConsensusPack::open_static(temp_dir.path(), 0).expect("healed").close().await;

        // The read-side migration of a legacy epoch, then `db migrate`'s.
        let temp_dir = TempDir::with_prefix("test_migration_install_fails").expect("temp dir");
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, 1).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        strip_sentinel(&data_path);
        let heal = ConsensusPack::build_static_heal(temp_dir.path(), 0)
            .expect("build")
            .expect("a legacy pack needs a heal");
        fail_next_install();
        assert!(ConsensusPack::install_static_heal(temp_dir.path(), 0, heal).is_err());
        assert_eq!(entries(temp_dir.path()), ["epoch-0"], "a failed migration install");
        assert_eq!(peek_pack_version(&data_path), 1, "the legacy pack stays in place");
        fail_next_install();
        assert!(Inner::migrate_pack(temp_dir.path(), 0, true, false).is_err());
        assert_eq!(entries(temp_dir.path()), ["epoch-0"], "a failed `db migrate` install");
        assert_eq!(peek_pack_version(&data_path), 1, "the legacy pack stays in place");
        match Inner::migrate_pack(temp_dir.path(), 0, true, false).expect("migrate") {
            EpochMigrate::Migrated(_) => {}
            other => panic!("expected Migrated, got {other:?}"),
        }
        assert_eq!(peek_pack_version(&data_path), PACK_VERSION, "migrated");
    }

    /// An install's rename moves the staged directory out of its own parent and into the live
    /// one; when those differ (an import staged under `import-N/`), both are synced.
    #[test]
    fn test_install_syncs_both_directories_of_the_rename() {
        let temp_dir = TempDir::with_prefix("test_install_syncs").expect("temp dir");
        let parent = temp_dir.path();
        let staging_parent = parent.join("import-0");
        let staged = staging_parent.join("epoch-0");
        let live = parent.join("epoch-0");
        std::fs::create_dir_all(&staged).expect("staged dir");
        std::fs::write(staged.join("data"), b"new").expect("staged file");
        std::fs::create_dir(&live).expect("live dir");

        super::INSTALL_DIR_SYNCS.with(|syncs| syncs.borrow_mut().clear());
        super::install_dir_rename_aside(parent, &live, &parent.join("epoch-0.replaced"), &staged)
            .expect("install");
        let synced = super::INSTALL_DIR_SYNCS.with(|syncs| syncs.take());
        assert!(synced.iter().any(|dir| dir == parent), "the live parent: {synced:?}");
        assert!(synced.contains(&staging_parent), "the staged parent: {synced:?}");
        assert_eq!(std::fs::read(live.join("data")).expect("installed"), b"new");
        assert!(!staged.exists() && !parent.join("epoch-0.replaced").exists());
    }

    /// A migration whose staged v2 pack did not seal (a poisoned log the seal refuses, or a
    /// failed final fsync that a read-back cannot see) is not installed: the legacy pack stays in
    /// place and the staging is removed, where installing it would replace the source with a
    /// pack a read-only open can refuse. A later attempt migrates.
    #[tokio::test]
    async fn test_migration_refuses_a_staged_pack_that_did_not_seal() {
        let temp_dir = TempDir::with_prefix("test_migration_unsealed").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, 1).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        strip_sentinel(&data_path);

        for fault in [super::SealFault::Unsealed, super::SealFault::Sync] {
            super::FAIL_NEXT_MIGRATION_SEAL.with(|fail| fail.set(Some(fault)));
            assert!(Inner::migrate_pack(temp_dir.path(), 0, true, false).is_err(), "{fault:?}");
            assert!(super::FAIL_NEXT_MIGRATION_SEAL.with(|fail| fail.get()).is_none(), "fired");
            assert_eq!(peek_pack_version(&data_path), 1, "the legacy pack stays in place");
            assert!(!temp_dir.path().join("epoch-0.migrating").exists(), "staging removed");
        }

        match Inner::migrate_pack(temp_dir.path(), 0, true, false).expect("migrate") {
            EpochMigrate::Migrated(_) => {}
            other => panic!("expected Migrated, got {other:?}"),
        }
        ConsensusPack::open_static(temp_dir.path(), 0).expect("migrated").close().await;
    }

    /// A seal check of a staged legacy migration that fails for an environmental reason
    /// (descriptor exhaustion) returns that error as it came, not a failed seal, so the read-side
    /// heal does not back off on it. Nothing is installed and a later heal migrates.
    #[tokio::test]
    async fn test_legacy_heal_passes_an_environmental_seal_check_failure_through() {
        let temp_dir = TempDir::with_prefix("test_heal_seal_env").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, 1).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);

        super::ENVIRONMENTAL_NEXT_SEAL_CHECK.with(|fail| fail.set(true));
        match ConsensusPack::build_static_heal(temp_dir.path(), 0) {
            Err(e) if e.is_environmental() => {}
            Err(other) => panic!("expected the environmental error as it came, got {other:?}"),
            Ok(_) => panic!("a migration whose seal check failed must fail"),
        }
        assert!(!super::ENVIRONMENTAL_NEXT_SEAL_CHECK.with(|fail| fail.get()), "the hook fired");
        assert_eq!(peek_pack_version(&data_path), 1, "the legacy pack stays in place");

        let heal = ConsensusPack::build_static_heal(temp_dir.path(), 0)
            .expect("heal")
            .expect("a legacy pack needs a heal");
        ConsensusPack::install_static_heal(temp_dir.path(), 0, heal).expect("install");
        ConsensusPack::open_static(temp_dir.path(), 0).expect("migrated").close().await;
    }

    /// An index heal whose rebuilt index did not seal (left unsealed, which the read-back sees, or
    /// a failed final fsync, which only the seal's result shows) fails, so the read-side back-off
    /// applies, instead of reporting a heal after which `open_static`
    /// still refuses the epoch and every read rebuilds it again. Nothing is installed and no
    /// staging is left; a later heal installs.
    #[tokio::test]
    async fn test_static_heal_refuses_indexes_that_did_not_seal() {
        use crate::consensus_pack::PackError;
        let temp_dir = TempDir::with_prefix("test_heal_unsealed").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let base_dir = temp_dir.path().join("epoch-0");
        std::fs::remove_dir_all(base_dir.join(Inner::CONSENSUS_HASH_NAME)).expect("remove index");
        let staging = || {
            std::fs::read_dir(&base_dir)
                .expect("read epoch dir")
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().starts_with(Inner::REINDEX_DIR))
                .count()
        };

        for fault in [super::SealFault::Unsealed, super::SealFault::Sync] {
            super::FAIL_NEXT_HEAL_SEAL.with(|fail| fail.set(Some(fault)));
            match ConsensusPack::build_static_heal(temp_dir.path(), 0) {
                Err(PackError::PersistError(_)) => {}
                Err(other) => panic!("{fault:?}: expected a PersistError, got {other:?}"),
                Ok(_) => panic!("{fault:?}: a heal whose index did not seal must fail"),
            }
            assert!(super::FAIL_NEXT_HEAL_SEAL.with(|fail| fail.get()).is_none(), "the hook fired");
            assert_eq!(staging(), 0, "the failed build leaves no staging");
            assert!(!base_dir.join(Inner::CONSENSUS_HASH_NAME).exists(), "nothing was installed");
            assert!(ConsensusPack::open_static(temp_dir.path(), 0).is_err(), "still unhealed");
        }

        let heal = ConsensusPack::build_static_heal(temp_dir.path(), 0)
            .expect("rebuild")
            .expect("the epoch still needs its heal");
        ConsensusPack::install_static_heal(temp_dir.path(), 0, heal).expect("install");
        ConsensusPack::open_static(temp_dir.path(), 0).expect("healed").close().await;
    }

    /// `check_installed_pack_sealed` accepts a pack that closed cleanly and refuses the same files
    /// once one of them lacks its clean-close sentinel.
    #[tokio::test]
    async fn test_check_installed_pack_sealed() {
        let temp_dir = TempDir::with_prefix("test_check_sealed").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let base_dir = temp_dir.path().join("epoch-0");
        super::check_installed_pack_sealed(&base_dir, 0).expect("a cleanly closed pack");
        strip_sentinel(&base_dir.join(Inner::DATA_NAME));
        assert!(
            matches!(
                super::check_installed_pack_sealed(&base_dir, 0),
                Err(super::PackError::PersistError(_))
            ),
            "a data log without its sentinel is not sealed"
        );
    }

    /// A read-side heal must refuse a pack whose leading epoch meta `open_static` would refuse
    /// (missing, or for another epoch) rather than install a heal after which the open still
    /// fails: a "successful" heal is never backed off, so every read would rerun it. The refusal
    /// is a `CorruptPack`, which the heal back-off remembers. Covers the index rebuild of a sealed
    /// v2 pack and the migration of a legacy one.
    #[tokio::test]
    async fn test_static_heal_refuses_a_pack_open_static_cannot_serve() {
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        // (data version, keep a meta (re-labelled to epoch 5) or drop it)
        for (version, keep_meta) in [(PACK_VERSION, false), (PACK_VERSION, true), (1, true)] {
            let case = format!("v{version}, meta kept: {keep_meta}");
            let temp_dir = TempDir::with_prefix("test_heal_bad_meta").expect("temp dir");
            build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
            let epoch_dir = temp_dir.path().join("epoch-0");
            let data_path = epoch_dir.join(Inner::DATA_NAME);
            let mut records: Vec<PackRecord> = {
                let src = Pack::<PackRecord>::open(
                    &data_path,
                    0,
                    true,
                    PackCompression::ZStd,
                    PACK_VERSION,
                )
                .expect("open data");
                src.raw_iter().expect("iter").map(|r| r.expect("record")).collect()
            };
            match records.first_mut() {
                Some(PackRecord::EpochMeta(meta)) if keep_meta => meta.epoch = 5,
                Some(PackRecord::EpochMeta(_)) => {
                    records.remove(0);
                }
                other => panic!("the first record is the meta, got {other:?}"),
            }
            // A sealed copy holding those records, in place of the data log.
            let rewritten = epoch_dir.join("data.rewritten");
            {
                let mut dst =
                    Pack::<PackRecord>::open(&rewritten, 0, false, PackCompression::ZStd, version)
                        .expect("create data");
                for record in &records {
                    dst.append(record).expect("append");
                }
                dst.commit().expect("commit");
            }
            std::fs::rename(&rewritten, &data_path).expect("replace data");
            if version < super::SENTINEL_MIN_VERSION {
                strip_sentinel(&data_path);
            }
            for name in Inner::INDEX_DIRS {
                std::fs::remove_dir_all(epoch_dir.join(name)).expect("remove index");
            }

            match ConsensusPack::build_static_heal(temp_dir.path(), 0) {
                Err(super::PackError::CorruptPack(_)) => {}
                other => panic!("{case}: the heal must refuse, got {other:?}"),
            }
        }
    }

    /// When what fails the read-only open's consistency check is the position index's own last
    /// entry (its CRC), the remediation is the index one (rebuild it from the intact log), not the
    /// data log's.
    #[tokio::test]
    async fn test_open_static_damaged_last_position_entry_reports_the_index() {
        let temp_dir = TempDir::with_prefix("test_static_bad_last_pdx").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let pdx = temp_dir
            .path()
            .join("epoch-0")
            .join(Inner::CONSENSUS_POS_NAME)
            .join(Inner::CONSENSUS_POS_FILE);
        let mut bytes = std::fs::read(&pdx).expect("read pdx");
        let last_entry = bytes.len()
            - crate::archive::data_file::SENTINEL_LEN as usize
            - <super::IndexPositions as crate::archive::position_index::index::PosIndexValue>::buffer_len();
        bytes[last_entry + 3] ^= 0xFF;
        std::fs::write(&pdx, &bytes).expect("write pdx");

        let err = ConsensusPack::open_static(temp_dir.path(), 0)
            .expect_err("a damaged position entry must fail a read-only open");
        assert!(
            err.to_string().contains("a derived index is damaged"),
            "expected the index remediation, got {err}"
        );
    }

    /// A read-only `open_static` of a sealed epoch whose position index is damaged at rest must
    /// surface the actionable `corrupt_static_index` remediation (a real error, not a clean miss) —
    /// the read-only door cannot rebuild the index, but the operator must not see the bare
    /// `LoadHeaderError`.
    #[tokio::test]
    async fn test_open_static_corrupt_index_reports_actionable_error() {
        let temp_dir = TempDir::with_prefix("test_static_corrupt_index").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 5).await;

        // Corrupt the sealed epoch's position index; the data log is intact.
        break_index_file(&temp_dir.path().join("epoch-0").join("idx").join("index_pos.pdx"));

        let err = ConsensusPack::open_static(temp_dir.path(), 0)
            .expect_err("a damaged index must fail a read-only open");
        assert!(
            matches!(err, super::PackError::CorruptPack(_)),
            "a damaged read-only index must surface the CorruptPack remediation, got {err:?}"
        );
        assert!(
            !err.is_missing_static_files(),
            "a damaged (present) index is a real error, not a clean miss: {err:?}"
        );
    }

    /// Removing a sealed epoch's index directory entirely keeps the clean-miss classification
    /// (`is_missing_static_files`), so the import-staging-window race still resolves to "absent" —
    /// only a *damaged* (present-but-unreadable) index becomes the hard `CorruptPack` error above.
    #[tokio::test]
    async fn test_open_static_missing_index_is_a_clean_miss() {
        let temp_dir = TempDir::with_prefix("test_static_missing_index").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        // Remove the position index directory entirely (a genuinely absent index file).
        std::fs::remove_dir_all(temp_dir.path().join("epoch-0").join("idx"))
            .expect("remove idx dir");

        let err = ConsensusPack::open_static(temp_dir.path(), 0)
            .expect_err("a missing index must still fail the read-only open");
        assert!(
            err.is_missing_static_files(),
            "an absent index file must classify as a clean miss, got {err:?}"
        );
    }

    // ---- db repair: repair_epoch / epoch_dirs ----

    /// A damaged index on a sealed epoch is rebuilt from the data log by
    /// `repair_epoch(apply=true)`, after which the epoch opens read-only cleanly and all
    /// outputs read back.
    #[tokio::test]
    async fn test_repair_epoch_rebuilds_broken_index() {
        let temp_dir = TempDir::with_prefix("test_repair_index").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 5).await;

        break_index_file(&temp_dir.path().join("epoch-0").join("idx").join("index_pos.pdx"));

        let outcome = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("repair must not err");
        assert!(
            matches!(outcome, EpochRepair::Repaired(_)),
            "broken index must repair, got {outcome:?}"
        );
        assert_pack_reads_back(&temp_dir, 5).await;
    }

    /// R4: `repair_epoch` must not declare a pack `Healthy` when a corrupt NON-first digest bucket
    /// slips past `open_static` (which only CRC-checks the first bucket). The full validator
    /// catches it, so repair must diagnose it, force a rebuild, and re-validate before
    /// reporting `Repaired`. Uses the same corruption as
    /// `test_validate_scans_index_bucket_crcs`.
    #[tokio::test]
    async fn test_repair_rebuilds_corrupt_nonfirst_bucket() {
        use crate::pack_validate::{validate_pack_file, Verdict};

        // On-disk width of one hdx bucket (KSIZE=32); the final BUCKET_SIZE bytes of a clean-closed
        // hdx are exactly the last (non-first) bucket.
        const HDX_BUCKET: usize = 16 + (32 + 8) * 32;

        let temp_dir = TempDir::with_prefix("test_repair_nonfirst_bucket").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        let hdx_path = epoch_dir.join(Inner::CONSENSUS_HASH_NAME).join("index.hdx");

        // Flip a payload byte in the LAST (non-first) bucket, leaving its stamped CRC -> a corrupt
        // bucket that a first-bucket-only open cannot see.
        {
            let mut bytes = std::fs::read(&hdx_path).expect("read hdx");
            let n = bytes.len();
            bytes[n - HDX_BUCKET + 12] ^= 0xFF;
            std::fs::write(&hdx_path, &bytes).expect("write hdx");
        }

        // The bug context: open_static still succeeds, but full validation reports the corruption.
        assert!(
            ConsensusPack::open_static(temp_dir.path(), 0).is_ok(),
            "a corrupt NON-first bucket must still pass the first-bucket-only read-only open"
        );
        assert_eq!(
            validate_pack_file(&data_path, 0, None).expect("validate").verdict,
            Verdict::Invalid,
            "the full validator must detect the corrupt bucket"
        );

        // Dry run must NOT say Healthy, and must not change anything.
        let dry = ConsensusPack::repair_epoch(temp_dir.path(), 0, false)
            .await
            .expect("dry run must not err");
        assert!(
            matches!(dry, EpochRepair::WouldRepair(_)),
            "a corrupt non-first bucket must be WouldRepair on a dry run, got {dry:?}"
        );
        assert_eq!(
            validate_pack_file(&data_path, 0, None).expect("validate").verdict,
            Verdict::Invalid,
            "dry run must leave the corruption in place"
        );

        // Apply: repair rebuilds the index and re-validates clean.
        let applied = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("apply must not err");
        assert!(
            matches!(applied, EpochRepair::Repaired(_)),
            "a corrupt non-first bucket must be Repaired on apply, got {applied:?}"
        );
        assert_eq!(
            validate_pack_file(&data_path, 0, None).expect("validate").verdict,
            Verdict::Valid,
            "after repair the pack must validate clean"
        );
        assert_pack_reads_back(&temp_dir, 3).await;
    }

    /// A position index entry's CRC covers its offsets, not its slot, so a CRC-valid entry copied
    /// into another slot still decodes. The by-number read must refuse the header it resolves to
    /// (wrong number), and the byte reads must refuse an entry that is not contiguous with its
    /// neighbour, instead of serving another output's header or bytes.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_misplaced_position_entry_is_refused_by_number_reads() {
        use super::PackError;
        use crate::archive::position_index::index::PDX_HEADER_SIZE;
        use std::os::unix::fs::FileExt as _;

        let temp_dir = TempDir::with_prefix("test_misplaced_pos_entry").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        // Consensus numbers 1..=3 sit in slots 0..=2. Copy slot 2's entry over slot 1.
        const ENTRY: usize = 28;
        let pdx =
            temp_dir.path().join("epoch-0").join(Inner::CONSENSUS_POS_NAME).join("index_pos.pdx");
        let file = std::fs::OpenOptions::new().read(true).write(true).open(&pdx).expect("open pdx");
        let slot = |n: usize| (PDX_HEADER_SIZE + n * ENTRY) as u64;
        let mut entry = [0u8; ENTRY];
        file.read_exact_at(&mut entry, slot(2)).expect("read slot 2");
        file.write_all_at(&entry, slot(1)).expect("overwrite slot 1");
        drop(file);

        let pack = ConsensusPack::open_static(temp_dir.path(), 0)
            .expect("only the last entry is checked at open");
        // Slot 1 now resolves to the header of consensus number 3.
        assert!(
            matches!(pack.consensus_header_by_number(2).await, Err(PackError::CorruptPack(_))),
            "a by-number read must refuse a header whose number differs from the one asked for"
        );
        // Slot 1 does not start where slot 0 ends.
        assert!(
            matches!(pack.get_consensus_output_bytes(2).await, Err(PackError::CorruptPack(_))),
            "a misplaced entry's bytes must not be served"
        );
        assert!(
            matches!(pack.consensus_output_end(2).await, Err(PackError::CorruptPack(_))),
            "a misplaced entry's output end must not be served"
        );
        // Slot 0 is checked against the slot after it.
        assert!(
            matches!(pack.get_consensus_output_bytes(1).await, Err(PackError::CorruptPack(_))),
            "slot 0 must be checked against the next entry's start"
        );
        // The headers of the undamaged slots still read back by number.
        assert_eq!(pack.consensus_header_by_number(1).await.expect("slot 0").number, 1);
        assert_eq!(pack.consensus_header_by_number(3).await.expect("slot 2").number, 3);
        pack.close().await;
    }

    /// A writable open discards only the index that failed to open. A readable position index
    /// survives a broken digest index, and with it the attested output boundaries recovery uses
    /// to tell a torn tail from damage to acked data.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_open_append_exists_keeps_position_index_when_a_digest_index_is_broken() {
        use std::os::unix::fs::MetadataExt as _;

        let temp_dir = TempDir::with_prefix("test_selective_index_reset").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        let epoch_dir = temp_dir.path().join("epoch-0");
        let pdx = epoch_dir.join(Inner::CONSENSUS_POS_NAME).join("index_pos.pdx");
        let pdx_inode = std::fs::metadata(&pdx).expect("pdx").ino();
        // A header too short to load: the consensus digest index will not open.
        let break_hdx = || {
            std::fs::OpenOptions::new()
                .write(true)
                .open(epoch_dir.join(Inner::CONSENSUS_HASH_NAME).join("index.hdx"))
                .expect("open hdx")
                .set_len(16)
                .expect("truncate hdx");
        };
        break_hdx();

        // The index open keeps the readable position index, entries and file, and discards only
        // the digest index that failed. (Checked here: the recovery that follows replaces every
        // index file with a rebuilt one, see `install_recovered_indexes`.)
        {
            let data = Pack::<PackRecord>::open(
                epoch_dir.join(Inner::DATA_NAME),
                0,
                true,
                PackCompression::ZStd,
                PACK_VERSION,
            )
            .expect("open data");
            let (pos, _, _) = Inner::open_indexes_for_append(&epoch_dir, data.header())
                .expect("a broken digest index must not abort the index open");
            assert_eq!(pos.len(), 3, "the readable position index keeps its entries");
        }
        assert_eq!(
            std::fs::metadata(&pdx).expect("pdx").ino(),
            pdx_inode,
            "the readable position index must not have been discarded"
        );

        // The index open above recreated the digest index empty: break it again.
        break_hdx();
        let pack = ConsensusPack::open_append_exists(temp_dir.path(), 0)
            .expect("a broken digest index must not abort the writable open");
        for n in 1..=3 {
            pack.get_consensus_output(n).await.expect("output reads back after the rebuild");
        }
        pack.close().await;
    }

    /// Environmental index-open failures (resources, permissions) are surfaced instead of
    /// discarding the index; failures that describe the file itself still lead to a rebuild.
    #[test]
    fn test_is_environmental_index_error() {
        use super::PackError;
        use crate::archive::error::{
            commit::CommitError, insert::AppendError, load_header::LoadHeaderError, open::OpenError,
        };
        use std::io;
        let index_io = |kind: io::ErrorKind| {
            PackError::Open(Arc::new(OpenError::IndexFileOpen(LoadHeaderError::IO(
                io::Error::from(kind),
            ))))
        };
        assert!(index_io(io::ErrorKind::PermissionDenied).is_environmental_index_error());
        assert!(index_io(io::ErrorKind::OutOfMemory).is_environmental_index_error());
        assert!(PackError::Open(Arc::new(OpenError::IndexFileOpen(LoadHeaderError::IO(
            io::Error::from_raw_os_error(libc::EMFILE)
        ))))
        .is_environmental_index_error());
        assert!(!index_io(io::ErrorKind::UnexpectedEof).is_environmental_index_error());
        assert!(!index_io(io::ErrorKind::NotFound).is_environmental_index_error());
        assert!(!PackError::Open(Arc::new(OpenError::IndexFileOpen(
            LoadHeaderError::InvalidIndexGeometry
        )))
        .is_environmental_index_error());
        assert!(!PackError::Open(Arc::new(OpenError::DataFileOpen(LoadHeaderError::IO(
            io::Error::from(io::ErrorKind::PermissionDenied)
        ))))
        .is_environmental_index_error());
        // A data-log open failure as a `?` open returns it: environmental by its I/O error.
        let data_io = |e: io::Error| {
            PackError::Open(Arc::new(OpenError::DataFileOpen(LoadHeaderError::IO(e))))
        };
        assert!(data_io(io::Error::from_raw_os_error(libc::EMFILE)).is_environmental());
        assert!(data_io(io::Error::from(io::ErrorKind::PermissionDenied)).is_environmental());
        assert!(!data_io(io::Error::from(io::ErrorKind::UnexpectedEof)).is_environmental());
        assert!(!PackError::Open(Arc::new(OpenError::DataFileOpen(LoadHeaderError::Unwritten)))
            .is_environmental());
        // Judged by the inner error, not the variant: a failing disk (`EIO`) is not the
        // environment, from an open, a sync or any other OS call.
        let eio = || io::Error::from_raw_os_error(libc::EIO);
        let enospc = || io::Error::from_raw_os_error(libc::ENOSPC);
        assert!(!data_io(eio()).is_environmental());
        assert!(!PackError::Open(Arc::new(OpenError::IndexFileOpen(LoadHeaderError::IO(eio()))))
            .is_environmental());
        assert!(PackError::Open(Arc::new(OpenError::IndexFileOpen(LoadHeaderError::IO(
            io::Error::from_raw_os_error(libc::EMFILE)
        ))))
        .is_environmental());
        assert!(!PackError::from(eio()).is_environmental());
        assert!(PackError::from(io::Error::from_raw_os_error(libc::EMFILE)).is_environmental());
        assert!(PackError::from(enospc()).is_environmental());
        // Append and sync failures keep the OS error's kind: a full disk stays environmental.
        assert!(PackError::append_failed(AppendError::WriteDataError(enospc())).is_environmental());
        assert!(!PackError::append_failed(AppendError::WriteDataError(eio())).is_environmental());
        assert!(PackError::index_append_failed("batch", AppendError::WriteDataError(enospc()))
            .is_environmental());
        assert!(PackError::persist_failed(CommitError::IndexFileSync(enospc())).is_environmental());
        assert!(!PackError::persist_failed(CommitError::IndexFileSync(eio())).is_environmental());
        assert!(!PackError::append_failed(AppendError::DuplicateKey).is_environmental());
    }

    /// Re-saving the output already stored under a number is an idempotent no-op (restart replay),
    /// but a DIFFERENT output under that number must be refused rather than reported as persisted
    /// while the pack keeps the other one.
    #[tokio::test]
    async fn test_save_refuses_a_conflicting_output_under_a_stored_number() {
        let temp_dir = TempDir::with_prefix("test_save_conflict").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone()).unwrap();
        let parent = ConsensusHeader::default().digest();
        let stored = make_test_output(&committee, 0, chain.clone(), 1, parent);
        let other = make_test_output(&committee, 1, chain.clone(), 1, parent);
        assert_ne!(stored.digest(), other.digest(), "fixture outputs must differ");

        let bytes = pack.save_consensus_output(stored.clone()).await.expect("save");
        assert_eq!(
            pack.save_consensus_output(stored).await.expect("idempotent re-save"),
            bytes,
            "re-saving the stored output is a no-op reporting its size"
        );
        let err = pack.save_consensus_output(other).await.expect_err("conflict must be refused");
        assert!(
            matches!(err, super::PackError::ConflictingOutput { number: 1, .. }),
            "got {err:?}"
        );
        pack.close().await;
    }

    /// An output whose batches are not exactly the set its sub-dag declares would be written but
    /// make the pack unrecoverable (replay expects exactly the declared batch records), so it is
    /// refused before anything is written: a partial set, an extra batch, or none at all.
    #[tokio::test]
    async fn test_save_refuses_an_output_whose_batches_do_not_match_its_sub_dag() {
        let temp_dir = TempDir::with_prefix("test_save_batch_set").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone()).unwrap();
        let parent = ConsensusHeader::default().digest();
        let full = make_test_output(&committee, 0, chain.clone(), 1, parent);
        let len_before = pack.data_file_len().await.expect("len");

        let with_batches = |batches: Vec<Batch>| {
            let mut certified = full.batches().to_vec();
            certified[0].batches = batches;
            ConsensusOutput::new(
                full.sub_dag().clone(),
                parent,
                1,
                false,
                full.batch_digests().clone(),
                certified,
            )
        };
        let mut partial = full.batches()[0].batches.clone();
        let dropped = partial.pop().expect("fixture has batches");
        let err = pack
            .save_consensus_output(with_batches(partial.clone()))
            .await
            .expect_err("a partial batch set must be refused");
        assert!(matches!(err, super::PackError::MissingBatches), "partial: {err:?}");

        let stray = make_test_output(&committee, 1, chain.clone(), 2, parent).batches()[0].batches
            [0]
        .clone();
        let mut extra = full.batches()[0].batches.clone();
        extra.push(stray);
        let err = pack
            .save_consensus_output(with_batches(extra))
            .await
            .expect_err("an extra batch must be refused");
        assert!(matches!(err, super::PackError::ExtraBatches), "extra: {err:?}");

        // A sub-dag declaring batches with none of them carried is no exception.
        let none = ConsensusOutput::new(
            full.sub_dag().clone(),
            parent,
            1,
            false,
            full.batch_digests().clone(),
            Vec::new(),
        );
        let err = pack.save_consensus_output(none).await.expect_err("no batches carried");
        assert!(matches!(err, super::PackError::MissingBatches), "none: {err:?}");

        assert_eq!(pack.data_file_len().await.expect("len"), len_before, "nothing was written");
        partial.push(dropped);
        pack.save_consensus_output(with_batches(partial)).await.expect("the full set saves");
        pack.close().await;
    }

    /// A save or a persist the OS failed is `PackError::IO`, keeping the `io::ErrorKind`, so a
    /// caller can tell a full disk from a failed device.
    #[tokio::test]
    async fn test_failed_save_and_persist_keep_the_io_error_kind() {
        let temp_dir = TempDir::with_prefix("test_save_io_kind").expect("temp dir");
        let (pack, _, _, outputs) = pack_with_outputs(temp_dir.path(), 1);
        let is_full_disk = |err: &super::PackError| matches!(err, super::PackError::IO(e) if e.kind() == std::io::ErrorKind::StorageFull);
        pack.shared.inner.write().as_mut().expect("open").data.fail_next_append_for_test();
        let err = pack.save_consensus_output(outputs[0].clone()).await.expect_err("injected");
        assert!(is_full_disk(&err), "save: {err:?}");
        // The failed write poisoned the data log, so the persist refuses with its error.
        let err = pack.persist().await.expect_err("poisoned");
        assert!(is_full_disk(&err), "persist: {err:?}");
    }

    /// An unclean pack can end in an incomplete output whose last record happens to end the file
    /// (no torn frame, no padding). Every record frames, so the physical walk finds nothing,
    /// and a full validation reports the output's missing batches. It is still the unacked
    /// in-flight write recovery truncates: `db repair` must plan that truncation (dry run and
    /// apply), not call the pack Unrepairable.
    #[tokio::test]
    async fn test_repair_truncates_incomplete_output_on_a_record_boundary() {
        use crate::{
            consensus_pack::PackError,
            pack_validate::{
                classify_physical_corruption, incomplete_trailing_output, validate_pack_file,
            },
        };

        let temp_dir = TempDir::with_prefix("test_repair_incomplete_output").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);

        // Record starts: 0 meta, 1-5 output 1, 6-10 output 2, 11 output 3's header, 12-15 its
        // batches.
        let mut starts = Vec::new();
        {
            let pack =
                Pack::<PackRecord>::open(&data_path, 0, true, PackCompression::ZStd, PACK_VERSION)
                    .expect("open pack");
            let mut iter = pack.raw_iter().expect("iter");
            loop {
                let pos = iter.logical_position();
                match iter.next() {
                    None => break,
                    Some(record) => {
                        record.expect("clean record");
                        starts.push(pos);
                    }
                }
            }
        }
        assert_eq!(starts.len(), 16, "fixture layout changed");
        // Keep output 3's header and two of its batches, ending exactly on a record boundary; the
        // cut also drops the clean-close sentinel, so the pack reads as unclean.
        OpenOptions::new()
            .write(true)
            .open(&data_path)
            .expect("open data")
            .set_len(starts[14])
            .expect("cut data");

        assert!(
            classify_physical_corruption(&data_path, 0).expect("classify").is_none(),
            "precondition: every record frames"
        );
        assert!(
            validate_pack_file(&data_path, 0, None).expect("validate").has_data_logical_issue(),
            "precondition: a full validation sees output 3's missing batches"
        );
        assert_eq!(
            incomplete_trailing_output(&data_path, 0).expect("no read error"),
            Some(starts[11])
        );

        // A read the disk fails while the check replays the log is an error, not a "re-sync"
        // verdict, and nothing is changed. `repair_epoch`'s validation and classifier read the
        // frame before the check does.
        let before = std::fs::read(&data_path).expect("read data");
        fail_read_at(starts[6], 0, false);
        let result = incomplete_trailing_output(&data_path, 0);
        assert!(read_failure_fired(), "the read failure fired");
        assert!(matches!(result, Err(PackError::ReadError(_))), "got {result:?}");
        // The same failure in the validation of the complete prefix, after the replay read it
        // whole: still an error, never "no incomplete output".
        fail_read_at(starts[6], 1, false);
        let result = incomplete_trailing_output(&data_path, 0);
        assert!(read_failure_fired(), "the read failure fired in the prefix validation");
        assert!(matches!(result, Err(PackError::ReadError(_))), "got {result:?}");
        fail_read_at(starts[6], 2, false);
        let result = ConsensusPack::repair_epoch(temp_dir.path(), 0, false).await;
        assert!(read_failure_fired(), "the read failure fired in repair");
        assert!(
            matches!(result, Err(PackError::ReadError(_))),
            "a read error is no verdict, got {result:?}"
        );
        assert_eq!(std::fs::read(&data_path).expect("read data"), before, "pack changed");

        let dry = ConsensusPack::repair_epoch(temp_dir.path(), 0, false)
            .await
            .expect("dry run must not err");
        assert!(matches!(dry, EpochRepair::WouldRepair(_)), "dry run: {dry:?}");
        let applied = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("apply must not err");
        assert!(matches!(applied, EpochRepair::Repaired(_)), "apply: {applied:?}");
        assert_pack_reads_back(&temp_dir, 2).await;
        let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open repaired");
        assert!(pack.get_consensus_output(3).await.is_err(), "the incomplete output is gone");
        pack.close().await;
    }

    /// The same R4 blind spot for the POSITION index: opening a pack checks only its last entry,
    /// so a CRC-bad earlier entry passed `open_static`, validated clean, and `repair_epoch`
    /// declared the pack `Healthy`. Meanwhile by-number reads of that output failed, as did
    /// restart's walk of the index (`read_last_committed` / `count_leaders`). The validator
    /// must check every entry against the log, and repair must then rebuild the index.
    #[tokio::test]
    async fn test_repair_rebuilds_corrupt_nonlast_position_entry() {
        use crate::pack_validate::{validate_pack_file, Verdict};

        // One position entry: consensus_header, output_start, output_end (u64 each) + crc32.
        const PDX_ENTRY: usize = 28;

        let temp_dir = TempDir::with_prefix("test_repair_pdx_entry").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        let pdx_path = epoch_dir.join(Inner::CONSENSUS_POS_NAME).join("index_pos.pdx");

        // Flip a byte inside the FIRST of the three entries (the sealed file ends with the three
        // entries followed by the clean-close sentinel), leaving its CRC stale.
        {
            let mut bytes = std::fs::read(&pdx_path).expect("read pdx");
            let first_entry =
                bytes.len() - crate::archive::data_file::SENTINEL_LEN as usize - 3 * PDX_ENTRY;
            bytes[first_entry + 2] ^= 0xFF;
            std::fs::write(&pdx_path, &bytes).expect("write pdx");
        }

        let pack = ConsensusPack::open_static(temp_dir.path(), 0)
            .expect("a corrupt NON-last entry still passes the last-entry-only open");
        assert!(pack.get_consensus_output(1).await.is_err(), "output 1 must be unreadable");
        pack.close().await;
        assert_eq!(
            validate_pack_file(&data_path, 0, None).expect("validate").verdict,
            Verdict::Invalid,
            "the full validator must detect the corrupt position entry"
        );

        let dry = ConsensusPack::repair_epoch(temp_dir.path(), 0, false)
            .await
            .expect("dry run must not err");
        assert!(
            matches!(dry, EpochRepair::WouldRepair(_)),
            "a corrupt position entry must be WouldRepair on a dry run, got {dry:?}"
        );
        let applied = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("apply must not err");
        assert!(
            matches!(applied, EpochRepair::Repaired(_)),
            "a corrupt position entry must be Repaired on apply, got {applied:?}"
        );
        assert_eq!(
            validate_pack_file(&data_path, 0, None).expect("validate").verdict,
            Verdict::Valid,
            "after repair the pack must validate clean"
        );
        assert_pack_reads_back(&temp_dir, 3).await;
    }

    /// `db repair` on a legacy v0 pack whose derived index is corrupt MIGRATES it to v2: the
    /// migration rebuilds the indexes purely from the intact data log, so the corrupt bucket is
    /// discarded and the repaired pack validates clean. The dry run predicts the apply (both
    /// actionable). (The Finding #4 "prove WAL replays before wiping the indexes" guard still
    /// governs the non-legacy v2 path in `repair_epoch`; a v0 log is now replayable via
    /// migration, so it is no longer an example of an unrebuildable pack.)
    #[tokio::test]
    async fn test_repair_migrates_legacy_v0_pack_with_corrupt_index() {
        use crate::pack_validate::{validate_pack_file, Verdict};

        const HDX_BUCKET: usize = 16 + (32 + 8) * 32;

        let temp_dir = TempDir::with_prefix("test_repair_v0_migrate").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, 0).await;

        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        let hdx_path = epoch_dir.join(Inner::CONSENSUS_HASH_NAME).join("index.hdx");

        // Corrupt a non-first bucket so `open_static` (first-bucket-only) still succeeds — the
        // corrupt-index setup. A v0 pack is not walked by the validator (only its migration reads
        // it), so the damage is judged by the repair below.
        {
            let mut bytes = std::fs::read(&hdx_path).expect("read hdx");
            let n = bytes.len();
            bytes[n - HDX_BUCKET + 12] ^= 0xFF;
            std::fs::write(&hdx_path, &bytes).expect("write hdx");
        }
        assert!(
            matches!(
                validate_pack_file(&data_path, 0, None),
                Err(super::PackError::InvalidVersion(_, 0))
            ),
            "the validator refuses to walk a v0 pack"
        );

        // Dry run predicts the apply: a legacy pack is actionable (would migrate), not
        // Unrepairable.
        let dry = ConsensusPack::repair_epoch(temp_dir.path(), 0, false)
            .await
            .expect("dry run must not err");
        assert!(
            matches!(dry, EpochRepair::WouldRepair(_)),
            "a legacy v0 pack must be actionable (would migrate) on a dry run, got {dry:?}"
        );

        // Apply migrates it to v2, rebuilding the indexes from the data log.
        let applied = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("apply must not err");
        assert!(
            matches!(applied, EpochRepair::Repaired(_)),
            "a legacy v0 pack must be Repaired (migrated) on apply, got {applied:?}"
        );
        assert_eq!(peek_pack_version(&data_path), PACK_VERSION, "repaired pack must be v2");
        assert_eq!(
            validate_pack_file(&data_path, 0, None).expect("validate").verdict,
            Verdict::Valid,
            "the migrated pack must validate clean (corrupt bucket rebuilt from the log)"
        );
        assert!(
            ConsensusPack::open_static(temp_dir.path(), 0).is_ok(),
            "open_static must succeed on the migrated pack"
        );
    }

    /// Finding #7: a fresh pack whose first write sized the `data` file to 1 MiB of zeros but
    /// crashed before the header was durable is *unwritten*, not corrupt. A writable `open_append`
    /// must reinitialize it in place (so the node stops crash-looping at `new_epoch`) rather than
    /// failing with a bare CRC error.
    #[tokio::test]
    async fn test_open_append_reinitializes_unwritten_file() {
        let temp_dir = TempDir::with_prefix("test_unwritten_append").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // Simulate the crash: an epoch dir with a 1 MiB all-zero `data` file.
        let epoch_dir = temp_dir.path().join("epoch-0");
        std::fs::create_dir_all(&epoch_dir).expect("mkdir");
        std::fs::write(epoch_dir.join(Inner::DATA_NAME), vec![0_u8; 1 << 20]).expect("write zeros");

        // Writable open reinitializes the unwritten file and behaves like a fresh pack.
        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
                .expect("open_append must reinitialize an all-zero data file");
        let output =
            make_test_output(&committee, 0, chain.clone(), 1, ConsensusHeader::default().digest());
        pack.save_consensus_output(output).await.expect("save output");
        pack.persist().await.expect("persist");
        pack.close().await;

        let pack =
            ConsensusPack::open_static(temp_dir.path(), 0).expect("open static after reinit");
        assert!(pack.get_consensus_output(1).await.is_ok(), "output must read back after reinit");
    }

    /// Finding #7: a read-only door cannot reinitialize, so it must surface the all-zero file as a
    /// classifiable, actionable error rather than a bare "invalid crc32 checksum".
    #[tokio::test]
    async fn test_open_static_rejects_unwritten_file() {
        let temp_dir = TempDir::with_prefix("test_unwritten_static").expect("temp dir");
        let epoch_dir = temp_dir.path().join("epoch-0");
        std::fs::create_dir_all(&epoch_dir).expect("mkdir");
        std::fs::write(epoch_dir.join(Inner::DATA_NAME), vec![0_u8; 1 << 20]).expect("write zeros");

        let err = ConsensusPack::open_static(temp_dir.path(), 0)
            .expect_err("read-only open of an all-zero file must fail");
        assert!(err.is_unwritten_data_file(), "must be classified as unwritten, got {err:?}");
        assert!(
            err.to_string().contains("all zeros"),
            "the error must be actionable (mention 'all zeros'), got: {err}"
        );
    }

    /// Finding #7 (refinement): only a file up to the first-grow size (`initial_size` = 1 MiB) is
    /// treated as unwritten. A larger all-zero file is not a first-write artifact (growing past the
    /// first allocation requires writing a non-zero header first), so it must NOT be classified as
    /// unwritten — it falls through to the normal corrupt-header path, and the zero-scan never runs
    /// over it.
    #[tokio::test]
    async fn test_oversized_zero_file_is_not_unwritten() {
        let temp_dir = TempDir::with_prefix("test_oversized_zero").expect("temp dir");
        let epoch_dir = temp_dir.path().join("epoch-0");
        std::fs::create_dir_all(&epoch_dir).expect("mkdir");
        // One byte past the 1 MiB first-grow size.
        std::fs::write(epoch_dir.join(Inner::DATA_NAME), vec![0_u8; (1 << 20) + 1])
            .expect("write zeros");

        let err = ConsensusPack::open_static(temp_dir.path(), 0)
            .expect_err("read-only open of an oversized all-zero file must fail");
        assert!(
            !err.is_unwritten_data_file(),
            "a file larger than the first grow must NOT be classified as unwritten, got {err:?}"
        );
    }

    /// Finding #7: `db repair` on an all-zero file reports `Unrepairable` (there is nothing to
    /// rebuild) with an actionable message, and does NOT mutate the file (no sealing the zeros into
    /// an 8-byte sentinel, which would erase the forensic signal).
    #[tokio::test]
    async fn test_repair_epoch_unwritten_is_unrepairable() {
        let temp_dir = TempDir::with_prefix("test_unwritten_repair").expect("temp dir");
        let epoch_dir = temp_dir.path().join("epoch-0");
        std::fs::create_dir_all(&epoch_dir).expect("mkdir");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        std::fs::write(&data_path, vec![0_u8; 1 << 20]).expect("write zeros");

        for apply in [false, true] {
            let res = ConsensusPack::repair_epoch(temp_dir.path(), 0, apply)
                .await
                .expect("repair must not err");
            match res {
                EpochRepair::Unrepairable(msg) => {
                    assert!(
                        msg.contains("all zeros"),
                        "an unwritten file must be Unrepairable with an actionable message, got: \
                         {msg}"
                    );
                    // The newest epoch's is re-initialized when the node enters the epoch.
                    assert!(
                        msg.contains("leave it, the node re-initializes the file"),
                        "the newest epoch is left to the node: {msg}"
                    );
                    assert!(!msg.contains("nothing needs to be done"), "{msg}");
                }
                other => {
                    panic!("an unwritten file must be Unrepairable (apply={apply}), got {other:?}")
                }
            }
        }
        assert_eq!(
            std::fs::metadata(&data_path).expect("stat").len(),
            1 << 20,
            "repair must not mutate the unwritten data file"
        );

        // The epoch the node resumes is opened to resume, not created: the start refuses its
        // all-zero file
        // (test_start_reinitializes_an_all_zero_data_file_only_above_the_resume_epoch),
        // so it is never "left to the node", nor removed.
        crate::consensus::ConsensusChain::write_latest_consensus_hint(temp_dir.path(), 0, 5)
            .expect("hint");
        for apply in [false, true] {
            let res = ConsensusPack::repair_epoch(temp_dir.path(), 0, apply).await.expect("repair");
            let EpochRepair::Unrepairable(msg) = res else {
                panic!("the resume epoch's unwritten file must be Unrepairable, got {res:?}")
            };
            assert!(msg.contains("the epoch the node resumes from"), "{msg}");
            assert!(msg.contains("do not remove it"), "{msg}");
            assert!(msg.contains("restore a whole restore point"), "{msg}");
            assert!(!msg.contains("re-initializes"), "{msg}");
        }
        // at the hint's (0, 0) the start creates epoch 0, re-initializing the file
        crate::consensus::ConsensusChain::write_latest_consensus_hint(temp_dir.path(), 0, 0)
            .expect("hint");
        let res = ConsensusPack::repair_epoch(temp_dir.path(), 0, false).await.expect("repair");
        assert!(
            matches!(&res, EpochRepair::Unrepairable(msg) if msg.contains("re-initializes")),
            "{res:?}"
        );

        // A past epoch's all-zero data file lost its outputs: nothing recreates it, and removing
        // it is never the advice.
        std::fs::create_dir(temp_dir.path().join("epoch-1")).expect("later epoch");
        let res = ConsensusPack::repair_epoch(temp_dir.path(), 0, true).await.expect("repair");
        let EpochRepair::Unrepairable(msg) = res else {
            panic!("a past epoch's unwritten file must be Unrepairable, got {res:?}")
        };
        assert!(msg.contains("outputs are lost"), "a past epoch lost its outputs: {msg}");
        assert!(!msg.contains("recreated"), "a past epoch is never recreated: {msg}");
        assert!(!msg.contains("re-sync") && !msg.contains("from peers"), "no re-sync: {msg}");
        assert!(msg.contains("from a backup"), "must name a backup: {msg}");
        assert_eq!(
            std::fs::metadata(&data_path).expect("stat").len(),
            1 << 20,
            "repair must not mutate the unwritten data file"
        );
    }

    /// Where the node's start meets a newest epoch whose data file is all zeros. Above the epoch it
    /// resumes from, it enters the epoch with `new_epoch`, whose `open_append` re-initializes the
    /// file in place. At the resume epoch, `ConsensusChain::new` opens it with
    /// `open_append_exists`, which finds no epoch meta to resume and refuses the start.
    #[tokio::test]
    async fn test_start_reinitializes_an_all_zero_data_file_only_above_the_resume_epoch() {
        use crate::consensus::ConsensusChain;
        let temp_dir = TempDir::with_prefix("test_unwritten_start").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let epoch0 = test_previous_epoch(&committee);
        let base = temp_dir.path().to_path_buf();
        let data1 = base.join("epoch-1").join(Inner::DATA_NAME);
        let zero_epoch_1 = || {
            std::fs::create_dir_all(data1.parent().expect("epoch dir")).expect("mkdir");
            std::fs::write(&data1, vec![0_u8; 1 << 20]).expect("write zeros");
        };

        // epoch 0 holds outputs 1..=3 and the node resumes it; epoch 1's file is all zeros
        let consensus_chain = ConsensusChain::new(base.clone(), committee.clone()).expect("open");
        consensus_chain.new_epoch(epoch0.clone(), committee.clone()).await.expect("epoch 0");
        let mut parent = ConsensusHeader::default().digest();
        for n in 1..=3u64 {
            let output = make_test_output(&committee, (n as usize) % 4, chain.clone(), n, parent);
            parent = output.digest();
            consensus_chain.save_consensus_output(output).await.expect("save");
        }
        consensus_chain.persist_current().await.expect("persist");
        let record0 = EpochRecord {
            parent_hash: epoch0.digest(),
            final_consensus: ConsensusNumHash { number: 3, hash: parent },
            ..epoch0.clone()
        };
        zero_epoch_1();
        assert_eq!(ConsensusChain::resume_epoch(&base), Some(0));
        consensus_chain
            .new_epoch(record0, committee.advance_epoch_for_test(1))
            .await
            .expect("entering the epoch above the resume epoch re-initializes its all-zero file");
        consensus_chain.persist_current().await.expect("persist");
        let pack = Pack::<PackRecord>::open(&data1, 1, true, PackCompression::ZStd, PACK_VERSION)
            .expect("the re-initialized file has a header");
        let meta = pack.fetch(DATA_HEADER_BYTES as u64).expect("and an epoch meta");
        assert_eq!(meta.into_epoch().expect("an epoch meta").epoch, 1);
        drop(pack);
        drop(consensus_chain);

        // the node resumes epoch 1, whose file is all zeros: the start refuses it
        ConsensusChain::write_latest_consensus_hint(&base, 1, 4).expect("hint");
        zero_epoch_1();
        assert_eq!(ConsensusChain::resume_epoch(&base), Some(1));
        let started = ConsensusChain::new(base.clone(), committee.clone());
        assert!(started.is_err(), "the resume epoch's all-zero file is not re-initialized");
        let restarted = ConsensusChain::new(base.clone(), committee.clone());
        assert!(restarted.is_err(), "and every later start refuses it too");
    }

    /// A later epoch left only as an interrupted install (`epoch-1.replaced` with no `epoch-1`,
    /// which the node's next start puts back) makes epoch 0 a past epoch: its all-zero data file
    /// lost its outputs, and the dry run never calls it the newest epoch that needs nothing.
    #[tokio::test]
    async fn test_repair_epoch_counts_an_interrupted_install_as_a_later_epoch() {
        let temp_dir = TempDir::with_prefix("test_unwritten_repair_aside").expect("temp dir");
        let epoch_dir = temp_dir.path().join("epoch-0");
        std::fs::create_dir_all(&epoch_dir).expect("mkdir");
        std::fs::write(epoch_dir.join(Inner::DATA_NAME), vec![0_u8; 1 << 20]).expect("zeros");
        std::fs::create_dir(temp_dir.path().join("epoch-1.replaced")).expect("aside");
        assert!(super::has_later_epoch(temp_dir.path(), 0).expect("look"));
        assert!(!super::has_later_epoch(temp_dir.path(), 1).expect("look"));

        let res = ConsensusPack::repair_epoch(temp_dir.path(), 0, false).await.expect("repair");
        let EpochRepair::Unrepairable(msg) = res else {
            panic!("a past epoch's unwritten file must be Unrepairable, got {res:?}")
        };
        assert!(msg.contains("outputs are lost"), "a past epoch lost its outputs: {msg}");
        assert!(!msg.contains("nothing needs to be done"), "it is not the newest epoch: {msg}");
        assert!(msg.contains("from a backup"), "must name a backup: {msg}");
    }

    /// A torn trailing tail (stray bytes appended past the sealed data) is truncated back to the
    /// last complete output by `repair_epoch`.
    #[tokio::test]
    async fn test_repair_epoch_truncates_torn_tail() {
        use std::io::Write as _;
        let temp_dir = TempDir::with_prefix("test_repair_tail").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 4).await;

        let data = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        {
            let mut f = OpenOptions::new().append(true).open(&data).expect("open data");
            f.write_all(&[1, 2, 3, 4, 5]).expect("append stray bytes");
        }
        assert!(
            ConsensusPack::open_static(temp_dir.path(), 0).is_err(),
            "a torn tail must fail the read-only open"
        );

        let outcome = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("repair must not err");
        assert!(
            matches!(outcome, EpochRepair::Repaired(_)),
            "torn tail must repair, got {outcome:?}"
        );
        assert_pack_reads_back(&temp_dir, 4).await;
    }

    /// Dry run (`apply=false`) reports what it would do and writes nothing; the pack stays damaged.
    #[tokio::test]
    async fn test_repair_epoch_dry_run_makes_no_change() {
        let temp_dir = TempDir::with_prefix("test_repair_dryrun").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 4).await;

        let pdx = temp_dir.path().join("epoch-0").join("idx").join("index_pos.pdx");
        break_index_file(&pdx);
        let before = std::fs::read(&pdx).expect("read pdx");

        let outcome = ConsensusPack::repair_epoch(temp_dir.path(), 0, false)
            .await
            .expect("dry run must not err");
        assert!(
            matches!(outcome, EpochRepair::WouldRepair(_)),
            "dry run must report WouldRepair, got {outcome:?}"
        );
        assert_eq!(std::fs::read(&pdx).expect("reread pdx"), before, "dry run must not write");
        assert!(
            ConsensusPack::open_static(temp_dir.path(), 0).is_err(),
            "dry run must leave the pack damaged"
        );
    }

    /// A failure the environment caused (descriptor exhaustion here) is no verdict on the pack:
    /// `repair_epoch` returns it as an error to retry, from its recoverability check and from the
    /// apply's writable open, never `Unrepairable` with re-sync advice, and a rerun repairs the
    /// epoch.
    #[tokio::test]
    async fn test_repair_epoch_reports_environmental_failures_as_errors() {
        use super::{ENVIRONMENTAL_NEXT_INDEX_OPEN, ENVIRONMENTAL_NEXT_RECOVERY_CHECK};
        let temp_dir = TempDir::with_prefix("test_repair_environmental").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 4).await;
        break_index_file(&temp_dir.path().join("epoch-0").join("idx").join("index_pos.pdx"));
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let before = std::fs::read(&data_path).expect("read data");

        for apply in [false, true] {
            ENVIRONMENTAL_NEXT_RECOVERY_CHECK.with(|fail| fail.set(true));
            let err = ConsensusPack::repair_epoch(temp_dir.path(), 0, apply)
                .await
                .expect_err("an environmental failure is an error, not a verdict");
            assert!(!ENVIRONMENTAL_NEXT_RECOVERY_CHECK.with(|fail| fail.get()), "the hook fired");
            assert!(err.is_environmental(), "apply={apply}: got {err:?}");
            assert_eq!(std::fs::read(&data_path).expect("read data"), before, "nothing changed");
        }

        ENVIRONMENTAL_NEXT_INDEX_OPEN.with(|fail| fail.set(true));
        let err = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect_err("an environmental failure in the writable open is an error");
        assert!(!ENVIRONMENTAL_NEXT_INDEX_OPEN.with(|fail| fail.get()), "the hook fired");
        assert!(err.is_environmental(), "got {err:?}");

        let applied = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("a rerun once the cause is gone");
        assert!(matches!(applied, EpochRepair::Repaired(_)), "got {applied:?}");
        assert_pack_reads_back(&temp_dir, 4).await;
    }

    /// A recovery whose rebuilt indexes did not seal (a failed final fsync in `recover_pack`'s
    /// pass 2, before anything is cut) is no verdict on the pack: `repair_epoch`'s apply returns
    /// the `PersistError` as an error to retry, never `Unrepairable` with re-sync advice. The data
    /// log is unchanged, and a rerun repairs the epoch.
    #[tokio::test]
    async fn test_repair_epoch_reports_an_unsealed_recovery_as_an_error() {
        use super::{PackError, FAIL_NEXT_RECOVERY_SEAL};
        let temp_dir = TempDir::with_prefix("test_repair_unsealed_recovery").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 4).await;
        break_index_file(&temp_dir.path().join("epoch-0").join("idx").join("index_pos.pdx"));
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let before = std::fs::read(&data_path).expect("read data");

        FAIL_NEXT_RECOVERY_SEAL.with(|fail| fail.set(true));
        let err = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect_err("an unsealed recovery is an error, not a verdict");
        assert!(!FAIL_NEXT_RECOVERY_SEAL.with(|fail| fail.get()), "the hook fired");
        assert!(matches!(err, PackError::PersistError(_)), "got {err:?}");
        assert_eq!(std::fs::read(&data_path).expect("read data"), before, "nothing was cut");

        let applied = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("a rerun once the cause is gone");
        assert!(matches!(applied, EpochRepair::Repaired(_)), "got {applied:?}");
        assert_pack_reads_back(&temp_dir, 4).await;
    }

    /// A validation whose data-log open fails for an environmental reason (descriptor exhaustion)
    /// is no verdict on the pack: `repair_epoch` returns the error to retry, dry run and apply
    /// alike, rather than reporting a healthy pack as `WouldRepair` (and, on the apply, wiping and
    /// rebuilding its indexes for nothing). Nothing changes, and a rerun reports it healthy.
    #[tokio::test]
    async fn test_repair_epoch_reports_an_environmental_validate_failure_as_an_error() {
        use crate::pack_validate::ENVIRONMENTAL_NEXT_VALIDATE_OPEN;
        let temp_dir = TempDir::with_prefix("test_repair_validate_env").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 4).await;
        let epoch_dir = temp_dir.path().join("epoch-0");
        let index_dirs =
            [Inner::CONSENSUS_HASH_NAME, Inner::BATCH_HASH_NAME].map(|name| epoch_dir.join(name));

        for apply in [false, true] {
            ENVIRONMENTAL_NEXT_VALIDATE_OPEN.with(|fail| fail.set(true));
            let err = ConsensusPack::repair_epoch(temp_dir.path(), 0, apply)
                .await
                .expect_err("an environmental failure is an error, not a verdict");
            assert!(!ENVIRONMENTAL_NEXT_VALIDATE_OPEN.with(|fail| fail.get()), "the hook fired");
            assert!(err.is_environmental(), "apply={apply}: got {err:?}");
            for dir in &index_dirs {
                assert!(dir.is_dir(), "apply={apply}: {} was not touched", dir.display());
            }
        }

        let healthy = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("a rerun once the cause is gone");
        assert!(matches!(healthy, EpochRepair::Healthy), "got {healthy:?}");
        assert_pack_reads_back(&temp_dir, 4).await;
    }

    /// A data log the disk fails to open (`EIO`, not a failure the environment caused) is no
    /// verdict on the pack either: `check_recoverable` reports a read error, and `repair_epoch`
    /// returns it as an error to rerun, dry run and apply alike, never `Unrepairable` with re-sync
    /// advice. Nothing changes, and a rerun repairs the epoch.
    #[tokio::test]
    async fn test_recovery_check_reports_a_failed_data_open_as_a_read_error() {
        use super::{check_recoverable, PackError, FAIL_HEAL_DATA_OPEN};
        let temp_dir = TempDir::with_prefix("test_recovery_check_data_open").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 4).await;
        break_index_file(&temp_dir.path().join("epoch-0").join("idx").join("index_pos.pdx"));
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let before = std::fs::read(&data_path).expect("read data");
        let read_error = |what: &str, err: PackError| {
            assert!(
                FAIL_HEAL_DATA_OPEN.with(|fault| fault.get()).is_none(),
                "{what}: the hook fired"
            );
            assert!(
                matches!(&err, PackError::ReadError(msg) if msg.contains("opening its data log")),
                "{what}: a failed data-log open must be a read error, got {err:?}"
            );
        };

        FAIL_HEAL_DATA_OPEN.with(|fault| fault.set(Some((0, libc::EIO))));
        let err = check_recoverable(&data_path, 0).expect_err("the open failed");
        read_error("check_recoverable", err);
        for apply in [false, true] {
            FAIL_HEAL_DATA_OPEN.with(|fault| fault.set(Some((0, libc::EIO))));
            let err = ConsensusPack::repair_epoch(temp_dir.path(), 0, apply)
                .await
                .expect_err("a failed data-log open is an error, not a verdict");
            read_error(&format!("repair_epoch apply={apply}"), err);
            assert_eq!(std::fs::read(&data_path).expect("read data"), before, "nothing changed");
        }

        let applied = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("a rerun once the disk reads again");
        assert!(matches!(applied, EpochRepair::Repaired(_)), "got {applied:?}");
        assert_pack_reads_back(&temp_dir, 4).await;
    }

    /// An OS failure in the apply's recovery that is not environmental (here a leftover recovery
    /// side directory that cannot be removed, as a failing disk refuses an unlink) is still no
    /// verdict on the pack: `repair_epoch` returns it as an error, never `Unrepairable` with
    /// re-sync advice, and a rerun once it is gone repairs the epoch.
    #[tokio::test]
    async fn test_repair_epoch_reports_an_os_failure_as_an_error() {
        let temp_dir = TempDir::with_prefix("test_repair_os_failure").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 4).await;
        let epoch_dir = temp_dir.path().join("epoch-0");
        break_index_file(&epoch_dir.join("idx").join("index_pos.pdx"));
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        let before = std::fs::read(&data_path).expect("read data");
        // A file where recovery expects a side directory: removing it fails (`ENOTDIR`).
        let leftover = epoch_dir.join(format!("{}-0{}", Inner::REINDEX_DIR, Inner::RECOVER_SUFFIX));
        std::fs::write(&leftover, b"x").expect("write leftover");

        let err = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect_err("an OS failure is an error, not a verdict");
        assert!(matches!(err, super::PackError::IO(_)) && !err.is_environmental(), "got {err:?}");
        assert_eq!(std::fs::read(&data_path).expect("read data"), before, "nothing changed");

        std::fs::remove_file(&leftover).expect("remove leftover");
        let applied = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("a rerun once the cause is gone");
        assert!(matches!(applied, EpochRepair::Repaired(_)), "got {applied:?}");
        assert_pack_reads_back(&temp_dir, 4).await;
    }

    /// A legacy (pre-v2) pack has no clean-close sentinel, so `db validate` judges its torn tail by
    /// what the migration to v2 would do, the same verdict `db repair`/`db migrate` reach: an
    /// unacked tail past the last complete output is truncatable, damage below the pack's length
    /// attestation is refused.
    #[tokio::test]
    async fn test_legacy_tail_verdict_matches_the_migration() {
        use std::io::{Seek as _, SeekFrom, Write as _};

        use crate::pack_validate::{
            classify_physical_corruption, recovery_refusal, CorruptionKind,
        };
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // An unacked torn record after the last complete output.
        let temp_dir = TempDir::with_prefix("test_legacy_torn_tail").expect("temp dir");
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, 1).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        {
            let mut f = OpenOptions::new().append(true).open(&data_path).expect("open data");
            f.write_all(&[64, 0, 0, 0, 1, 2, 3]).expect("append torn record");
        }
        let corruption = classify_physical_corruption(&data_path, 0)
            .expect("classify")
            .expect("a torn tail is detected");
        assert_eq!(corruption.kind, CorruptionKind::TornTrailingTail);
        assert_eq!(recovery_refusal(&data_path, 0), None, "the migration drops this tail");
        let dry = ConsensusPack::migrate_epoch(temp_dir.path(), 0, false).await.expect("dry run");
        assert!(matches!(dry, EpochMigrate::WouldMigrate(_)), "migration dry run: {dry:?}");

        // A committed output damaged in place: the pack's indexes still attest its full length.
        let temp_dir = TempDir::with_prefix("test_legacy_mid_log").expect("temp dir");
        build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, 1).await;
        let boundary = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(1).await.expect("output 1 end")
        };
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        {
            let mut f =
                OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.seek(SeekFrom::Start(boundary + 8)).expect("seek into output 2");
            f.write_all(&[0xFF; 4]).expect("damage output 2");
        }
        assert!(recovery_refusal(&data_path, 0).is_some(), "damage below the attested length");
    }

    /// A sealed pack's derived indexes form one set: with any one of them missing the read-only
    /// open refuses the pack, so validation must not call it `Valid`. A bare data file (no
    /// derived indexes at all) still validates on its own.
    #[tokio::test]
    async fn test_validate_reports_a_partial_index_set() {
        use crate::pack_validate::{validate_pack_file, PackIssue, Verdict};
        let temp_dir = TempDir::with_prefix("test_validate_partial_index").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        assert_eq!(
            validate_pack_file(&data_path, 0, None).expect("validate").verdict,
            Verdict::Valid
        );

        for name in Inner::INDEX_DIRS {
            let aside = epoch_dir.join(format!("{name}.aside"));
            std::fs::rename(epoch_dir.join(name), &aside).expect("move index aside");
            let report = validate_pack_file(&data_path, 0, None).expect("validate");
            assert_eq!(report.verdict, Verdict::Invalid, "{name} missing: {report}");
            assert!(
                report.issues.iter().any(|i| matches!(i, PackIssue::IndexUnreadable { .. })),
                "{name} missing: {report}"
            );
            std::fs::rename(&aside, epoch_dir.join(name)).expect("restore index");
        }

        let bare_dir = TempDir::with_prefix("test_validate_bare_data").expect("temp dir");
        let bare = bare_dir.path().join(Inner::DATA_NAME);
        std::fs::copy(&data_path, &bare).expect("copy data file");
        assert_eq!(validate_pack_file(&bare, 0, None).expect("validate").verdict, Verdict::Valid);
    }

    /// A clean, sealed epoch is `Healthy` and is left byte-for-byte untouched.
    #[tokio::test]
    async fn test_repair_epoch_healthy_is_untouched() {
        let temp_dir = TempDir::with_prefix("test_repair_healthy").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        let data = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let before = std::fs::read(&data).expect("read data");

        let outcome = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("repair must not err");
        assert!(matches!(outcome, EpochRepair::Healthy), "clean epoch is Healthy, got {outcome:?}");
        assert_eq!(std::fs::read(&data).expect("reread data"), before, "healthy epoch untouched");
    }

    /// A torn epoch-meta with no outputs behind it is `Unrepairable` (the committee can't be
    /// rebuilt locally) and is left untouched.
    #[tokio::test]
    async fn test_repair_epoch_torn_meta_is_unrepairable() {
        let temp_dir = TempDir::with_prefix("test_repair_torn_meta").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 2).await;

        // Truncate into the meta record: a dataless torn meta.
        let data = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        {
            let f = OpenOptions::new().write(true).open(&data).expect("open data");
            f.set_len(DATA_HEADER_BYTES as u64 + 2).expect("truncate into the meta");
        }
        let before = std::fs::read(&data).expect("read data");

        let outcome = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("repair must not err");
        let EpochRepair::Unrepairable(why) = outcome else {
            panic!("a torn meta is unrepairable, got {outcome:?}")
        };
        assert_eq!(
            std::fs::read(&data).expect("reread data"),
            before,
            "unrepairable epoch untouched"
        );
        // The newest epoch holds no output: removing it is safe, the node creates it again.
        assert!(why.contains("newest epoch"), "must name the newest-epoch case: {why}");
        assert!(why.contains("remove `epoch-0/`"), "the newest epoch's fix is removal: {why}");

        // With a later epoch beside it, it is a past epoch whose outputs are lost: never removal,
        // and no re-sync (nothing fetches a past epoch's pack again).
        std::fs::create_dir(temp_dir.path().join("epoch-1")).expect("later epoch");
        let outcome = ConsensusPack::repair_epoch(temp_dir.path(), 0, true)
            .await
            .expect("repair must not err");
        let EpochRepair::Unrepairable(why) = outcome else {
            panic!("a past epoch's torn meta is unrepairable, got {outcome:?}")
        };
        assert!(why.contains("outputs are lost"), "a past epoch lost its outputs: {why}");
        assert!(!why.contains("remove `epoch-0/`"), "never remove a past epoch: {why}");
        assert!(!why.contains("re-sync") && !why.contains("from peers"), "no re-sync: {why}");
        assert!(why.contains("from a backup"), "must name a backup: {why}");
        assert_eq!(std::fs::read(&data).expect("reread data"), before, "still untouched");
    }

    /// Mid-log corruption — a damaged byte with valid records still behind it — is `Unrepairable`
    /// at the `repair_epoch` level in BOTH dry-run and apply modes (truncation would drop
    /// durably-committed outputs), and the pack is left byte-for-byte untouched. This is the
    /// `repair_epoch`-level companion to `test_recover_mid_log_corruption_errors`, which asserts
    /// the same damage errors at the lower `open_append`/`recover_pack` level.
    #[tokio::test]
    async fn test_repair_epoch_mid_log_is_unrepairable() {
        use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
        let temp_dir = TempDir::with_prefix("test_repair_mid_log").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        // Flip a byte inside output 2's header, a few bytes past the 4-byte record size prefix so
        // the framing stays intact and output 2's batches + output 3 still decode AFTER the
        // damage — the signature of mid-log corruption (valid records past the tear) rather
        // than a torn tail.
        let boundary = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(1).await.expect("output 1 end")
        };
        let data = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        {
            let mut f = OpenOptions::new().read(true).write(true).open(&data).expect("open data");
            f.seek(SeekFrom::Start(boundary + 20)).expect("seek");
            let mut byte = [0u8; 1];
            f.read_exact(&mut byte).expect("read");
            byte[0] ^= 0xFF;
            f.seek(SeekFrom::Start(boundary + 20)).expect("seek back");
            f.write_all(&byte).expect("write");
        }
        // Force `repair_epoch` past its read-only `open_static` "healthy" short-circuit into the
        // physical-corruption classifier: drop the digest indexes so the open fails. (A sealed
        // pack's interior bit-flip is otherwise silent to `open_static`, which trusts the seal +
        // indexes; it surfaces only at read time / via `db validate`.) This models damaged indexes
        // sitting atop mid-log-corrupt data — repair must refuse, not rebuild indexes over the
        // corruption.
        for name in ["hash", "bhash"] {
            std::fs::remove_dir_all(temp_dir.path().join("epoch-0").join(name))
                .expect("remove digest dir");
        }
        let before = std::fs::read(&data).expect("read data");

        // Dry run and apply both classify Unrepairable (the mid-log arm returns before the
        // apply/dry-run split) and neither may touch the file.
        let dry = ConsensusPack::repair_epoch(temp_dir.path(), 0, false).await.expect("dry run");
        assert!(
            matches!(dry, EpochRepair::Unrepairable(_)),
            "mid-log dry run must be Unrepairable, got {dry:?}"
        );
        let applied = ConsensusPack::repair_epoch(temp_dir.path(), 0, true).await.expect("apply");
        assert!(
            matches!(applied, EpochRepair::Unrepairable(_)),
            "mid-log apply must be Unrepairable, got {applied:?}"
        );
        assert_eq!(
            std::fs::read(&data).expect("reread data"),
            before,
            "an unrepairable mid-log pack must be left untouched"
        );
        // The reason names the recovery that exists (nothing fetches the pack again) and warns off
        // removing the epoch's directory.
        let EpochRepair::Unrepairable(why) = applied else { unreachable!() };
        assert!(!why.contains("re-sync") && !why.contains("from peers"), "no re-sync: {why}");
        assert!(why.contains("from a backup"), "must name a backup: {why}");
        assert!(why.contains("Do NOT delete `epoch-0`"), "must keep the pack: {why}");
    }

    /// `epoch_dirs` lists only `epoch-{N}` directories (not files, not `staging-*`), sorted
    /// ascending.
    #[test]
    fn test_epoch_dirs_enumerates_sorted() {
        let temp_dir = TempDir::with_prefix("test_epoch_dirs").expect("temp dir");
        for n in [2u32, 0, 10, 1] {
            std::fs::create_dir_all(temp_dir.path().join(format!("epoch-{n}"))).expect("mkdir");
        }
        std::fs::create_dir_all(temp_dir.path().join("staging-3")).expect("mkdir"); // ignored
        std::fs::write(temp_dir.path().join("epoch-99"), b"a file, not a dir").expect("write"); // ignored

        // A symlinked `epoch-N/` must be enumerated (the node opens epochs by path and follows
        // symlinks); `path().is_dir()` follows the link where `file_type().is_dir()` did not.
        #[cfg(unix)]
        {
            let target = temp_dir.path().join("real-epoch-5");
            std::fs::create_dir_all(&target).expect("mkdir target");
            std::os::unix::fs::symlink(&target, temp_dir.path().join("epoch-5"))
                .expect("symlink epoch-5");
        }

        let epochs = ConsensusPack::epoch_dirs(temp_dir.path()).expect("list epochs");
        #[cfg(unix)]
        assert_eq!(epochs, vec![0, 1, 2, 5, 10]);
        #[cfg(not(unix))]
        assert_eq!(epochs, vec![0, 1, 2, 10]);
    }

    /// A torn *next* output header (a partial record appended after several complete outputs) is
    /// dropped without losing the last complete output — recovery finalizes each output before
    /// reading the next header, so a broken next header only truncates itself.
    #[tokio::test]
    async fn test_recover_torn_next_header_keeps_last_output() {
        use std::io::Write as _;
        let temp_dir = TempDir::with_prefix("test_recover_torn_header").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        // Append a torn next-output header: a size prefix whose payload was never written, so the
        // next open short-reads it (a torn tail record) rather than seeing a clean EOF.
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        {
            let mut f = OpenOptions::new().append(true).open(&data_path).expect("open data");
            f.write_all(&1024u32.to_le_bytes()).expect("write torn size prefix");
        }

        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("open append recovers");
            pack.persist().await.expect("persist");
        }

        let pack =
            ConsensusPack::open_static(temp_dir.path(), 0).expect("open static after recover");
        for i in 1..=3u64 {
            assert!(pack.get_consensus_output(i).await.is_ok(), "output {i} must be preserved");
        }
        assert!(
            pack.get_consensus_output(4).await.is_err(),
            "no phantom output from the torn header"
        );
    }

    /// Corruption of a non-final record (a bit-flip with valid outputs still after it) is not a
    /// clean torn tail: recovery reports `CorruptPack` rather than silently discarding good data.
    #[tokio::test]
    async fn test_recover_mid_log_corruption_errors() {
        use std::io::{Read as _, Seek as _, SeekFrom, Write as _};

        use crate::consensus_pack::PackError;
        let temp_dir = TempDir::with_prefix("test_recover_corrupt").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        // Corrupt a byte inside output 2's header payload (output 2 begins where output 1 ends).
        // Staying past the 4-byte record size prefix leaves the framing intact, so output 2's
        // batches and output 3 still decode AFTER the damage -> provably not the final record.
        let boundary = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(1).await.expect("output 1 end")
        };
        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        {
            let mut f =
                OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.seek(SeekFrom::Start(boundary + 20)).expect("seek");
            let mut byte = [0u8; 1];
            f.read_exact(&mut byte).expect("read");
            byte[0] ^= 0xFF;
            f.seek(SeekFrom::Start(boundary + 20)).expect("seek back");
            f.write_all(&byte).expect("write");
        }
        // Force recovery to run by dropping the digest indexes so files_consistent fails.
        for name in ["hash", "bhash"] {
            std::fs::remove_dir_all(epoch_dir.join(name)).expect("remove digest dir");
        }

        let res =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone());
        assert!(
            matches!(res, Err(PackError::CorruptPack(_))),
            "mid-log corruption must error, got {res:?}"
        );
    }

    /// Finding #37: a second, non-leading `EpochMeta` in the data log is append-order-impossible
    /// (each pack is written with exactly one meta, first). `replay_wal` must reject it as
    /// `CorruptPack` rather than silently folding it into the consistent prefix — which would leave
    /// the on-disk log validating as damaged after any repair (validate flags the stray meta, so
    /// `repair_epoch` would rebuild and then return `Unrepairable`). Mirrors
    /// `test_recover_mid_log_corruption_errors`.
    #[tokio::test]
    async fn test_recover_rejects_stray_mid_log_epoch_meta() {
        use std::io::{Seek as _, SeekFrom, Write as _};

        use crate::{
            archive::pack::{Pack, DATA_HEADER_BYTES},
            consensus_pack::{EpochMeta, PackError, PackRecord},
        };
        let temp_dir = TempDir::with_prefix("test_recover_stray_meta").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        // Frame a stray EpochMeta record exactly as the writer would (a hand-rolled size prefix
        // would desync the reader): write one into a scratch pack, then lift its bytes past
        // the data-file header. Read after the pack drops so the file is truncated to
        // `[header][record][sentinel]`; the trailing clean-close sentinel is harmless —
        // replay rejects the stray meta well before it reaches the tail.
        let scratch = temp_dir.path().join("scratch_meta");
        {
            let mut pack: Pack<PackRecord> =
                Pack::open(&scratch, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("open scratch");
            pack.append(&PackRecord::EpochMeta(EpochMeta {
                epoch: 0,
                committee: committee.clone(),
                start_consensus_number: 1,
                genesis_exec_state: previous_epoch.final_state,
                genesis_consensus: previous_epoch.final_consensus,
            }))
            .expect("append stray meta");
            pack.commit().expect("commit scratch");
        }
        let stray_meta_bytes =
            std::fs::read(&scratch).expect("read scratch")[DATA_HEADER_BYTES..].to_vec();

        // Overwrite from the end of the last output (output 3) with the framed stray meta,
        // clobbering the clean-close sentinel that sits there. Appending past the sentinel
        // instead would leave its 8 bytes between output 3 and the stray meta, and replay
        // would stop at them as a torn tail before ever reaching the meta.
        let boundary = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(3).await.expect("output 3 end")
        };
        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        {
            let mut f =
                OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.seek(SeekFrom::Start(boundary)).expect("seek to output 3 end");
            f.write_all(&stray_meta_bytes).expect("write stray meta bytes");
        }
        // Force recovery (replay_wal) to run by dropping the digest indexes.
        for name in ["hash", "bhash"] {
            std::fs::remove_dir_all(epoch_dir.join(name)).expect("remove digest dir");
        }

        let res =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone());
        assert!(
            matches!(res, Err(PackError::CorruptPack(_))),
            "a stray mid-log EpochMeta must error, got {res:?}"
        );
    }

    /// Finding #19: a corrupted mid-log record *size prefix* (not payload) desyncs the size-walking
    /// probe, so `output_after_tear` cannot reach the intact outputs after the damage. On an
    /// unclean pack with no commit marker the position index is the only desync-immune witness
    /// — a still-attested output past the replay's stopping point makes recovery reject with
    /// `CorruptPack` rather than silently truncating committed outputs. (Contrast
    /// `test_recover_mid_log_corruption_errors`, which corrupts the payload with framing intact and
    /// is caught by the walk itself.)
    #[tokio::test]
    async fn test_recover_size_prefix_corruption_errors_via_index() {
        use std::io::{Seek as _, SeekFrom, Write as _};

        use crate::consensus_pack::PackError;
        let temp_dir = TempDir::with_prefix("test_recover_size_prefix").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        // Output 2 begins where output 1 ends; overwrite its 4-byte record size prefix (not the
        // payload) with a small bogus size so the size-walking probe jumps to a misaligned offset
        // and cannot re-sync to output 3.
        let boundary = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(1).await.expect("output 1 end")
        };
        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        {
            let mut f =
                OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.seek(SeekFrom::Start(boundary)).expect("seek to size prefix");
            f.write_all(&7u32.to_le_bytes()).expect("corrupt size prefix");
        }
        // Strip the clean-close sentinel so the pack opens unclean (forcing recovery) with NO
        // commit marker — a sealed pack's tail holds none — leaving the (intact) position
        // index as the only witness. Keep the digest indexes so recovery receives an intact
        // position index.
        {
            let f = OpenOptions::new().write(true).open(&data_path).expect("open data to unseal");
            let len = f.metadata().expect("metadata").len();
            f.set_len(len - crate::archive::data_file::SENTINEL_LEN).expect("strip sentinel");
        }

        let res =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone());
        assert!(
            matches!(res, Err(PackError::CorruptPack(_))),
            "size-prefix corruption with a surviving attested output must error, got {res:?}"
        );
    }

    /// Finding #19 (read-only path): the classifier must not misread size-prefix corruption as a
    /// truncatable tail. With a surviving attested output past the damage,
    /// `classify_physical_corruption` reports `MidLogCorruption` (DATA LOSS / re-sync), not
    /// `TornTrailingTail` ("SAFE") — via the position index, immune to the size-walk desync.
    #[tokio::test]
    async fn test_classify_size_prefix_corruption_is_mid_log() {
        use std::io::{Seek as _, SeekFrom, Write as _};

        let temp_dir = TempDir::with_prefix("test_classify_size_prefix").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        let boundary = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(1).await.expect("output 1 end")
        };
        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        {
            let mut f =
                OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.seek(SeekFrom::Start(boundary)).expect("seek to size prefix");
            f.write_all(&7u32.to_le_bytes()).expect("corrupt size prefix");
        }
        // Unclean (stripped sentinel) so the pre-fix walk would call a torn tail "SAFE"; the
        // position index (kept intact) attests output 3 survives past the damage.
        {
            let f = OpenOptions::new().write(true).open(&data_path).expect("open data to unseal");
            let len = f.metadata().expect("metadata").len();
            f.set_len(len - crate::archive::data_file::SENTINEL_LEN).expect("strip sentinel");
        }

        let corruption = crate::pack_validate::classify_physical_corruption(&data_path, 0)
            .expect("classify")
            .expect("corruption detected");
        assert_eq!(
            corruption.kind,
            crate::pack_validate::CorruptionKind::MidLogCorruption,
            "size-prefix corruption with a surviving attested output must classify as mid-log, got \
             {:?}",
            corruption.kind
        );
    }

    /// The read-only checks behind `db validate` and `db repair`'s dry run must attest the same
    /// output boundaries as the writable open, including from a position index that was not
    /// cleanly closed. Such an index is still capacity-padded, so its tail is not a whole number
    /// of entries and a read-only index open refuses it; the checks read its entries straight
    /// from the file instead. Here a corrupted size prefix hides an intact later output from the
    /// WAL walk and no commit marker survives, so only the position index shows that the damage
    /// lies below acked data: every verdict must be the writable open's refusal.
    #[tokio::test]
    async fn test_dry_run_matches_apply_on_unsealed_padded_position_index() {
        use std::io::{Seek as _, SeekFrom, Write as _};

        use crate::{
            consensus_pack::{check_recoverable, PackError},
            pack_validate::{classify_physical_corruption, recovery_refusal, CorruptionKind},
        };
        let temp_dir = TempDir::with_prefix("test_unsealed_pdx_parity").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        let boundary = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(1).await.expect("output 1 end")
        };
        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        {
            let mut f =
                OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.seek(SeekFrom::Start(boundary)).expect("seek to size prefix");
            f.write_all(&7u32.to_le_bytes()).expect("corrupt size prefix");
        }
        strip_sentinel(&data_path);
        // The position index as a crash leaves it: no sentinel, zero-padded to its capacity.
        let pdx_path = epoch_dir.join(Inner::CONSENSUS_POS_NAME).join("index_pos.pdx");
        strip_sentinel(&pdx_path);
        OpenOptions::new()
            .write(true)
            .open(&pdx_path)
            .expect("open pdx")
            .set_len(1 << 20)
            .expect("pad pdx");

        assert!(
            check_recoverable(&data_path, 0).is_err(),
            "the read-only recovery check must refuse what the writable open refuses"
        );
        assert!(recovery_refusal(&data_path, 0).is_some(), "validate must not call it truncatable");
        let corruption = classify_physical_corruption(&data_path, 0)
            .expect("classify")
            .expect("corruption detected");
        assert_eq!(corruption.kind, CorruptionKind::MidLogCorruption);
        let dry = ConsensusPack::repair_epoch(temp_dir.path(), 0, false).await.expect("dry run");
        assert!(matches!(dry, EpochRepair::Unrepairable(_)), "dry run: {dry:?}");
        let applied = ConsensusPack::repair_epoch(temp_dir.path(), 0, true).await.expect("apply");
        assert!(matches!(applied, EpochRepair::Unrepairable(_)), "apply: {applied:?}");
        let res =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone());
        assert!(matches!(res, Err(PackError::CorruptPack(_))), "writable open: {res:?}");
    }

    /// A position index the disk fails to read attests nothing either way, so it must not pass
    /// for "no attested output". Here a corrupted size prefix hides an intact later output from
    /// the WAL walk and no commit marker survives, so only the position index shows that the
    /// damage lies below acked data. With that index unreadable, every recovery check reports a
    /// read error (never a truncatable tail), and the writable open refuses with both the data log
    /// and the index left byte-identical, rather than discarding the index and cutting the
    /// attested output.
    #[tokio::test]
    async fn test_unreadable_position_index_refuses_recovery() {
        use std::io::{Seek as _, SeekFrom, Write as _};

        use crate::{
            archive::position_index::index::{FAIL_NEXT_PDX_OPEN, FAIL_NEXT_PDX_READ},
            consensus_pack::{attested_output_survives_past, check_recoverable, PackError},
            pack_validate::{classify_physical_corruption, recovery_refusal},
        };
        let temp_dir = TempDir::with_prefix("test_unreadable_pdx").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        let boundary = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(1).await.expect("output 1 end")
        };
        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        {
            let mut f =
                OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.seek(SeekFrom::Start(boundary)).expect("seek to size prefix");
            f.write_all(&7u32.to_le_bytes()).expect("corrupt size prefix");
        }
        strip_sentinel(&data_path);
        let pdx_path = epoch_dir.join(Inner::CONSENSUS_POS_NAME).join(Inner::CONSENSUS_POS_FILE);
        // Readable, the index makes every check refuse (the control for the cases below).
        assert!(matches!(check_recoverable(&data_path, 0), Err(PackError::CorruptPack(_))));
        assert!(attested_output_survives_past(&data_path, 0, boundary).expect("readable"));

        let read_error = |what: &str, res: Result<(), PackError>| match res {
            Err(PackError::ReadError(msg)) => assert!(msg.contains("index"), "{what}: {msg}"),
            other => panic!("{what}: an unreadable index must be a read error, got {other:?}"),
        };
        FAIL_NEXT_PDX_READ.with(|fail| fail.set(true));
        read_error("check_recoverable", check_recoverable(&data_path, 0));
        FAIL_NEXT_PDX_READ.with(|fail| fail.set(true));
        read_error(
            "attested_output_survives_past",
            attested_output_survives_past(&data_path, 0, boundary).map(|_| ()),
        );
        FAIL_NEXT_PDX_READ.with(|fail| fail.set(true));
        read_error("classify", classify_physical_corruption(&data_path, 0).map(|_| ()));
        FAIL_NEXT_PDX_READ.with(|fail| fail.set(true));
        assert!(
            recovery_refusal(&data_path, 0).is_some(),
            "validate must not call a tail truncatable on an index it could not read"
        );

        // The writable open: the index open fails its read. Refused, nothing discarded or cut.
        let data_before = std::fs::read(&data_path).expect("read data");
        let pdx_before = std::fs::read(&pdx_path).expect("read pdx");
        FAIL_NEXT_PDX_OPEN.with(|fail| fail.set(true));
        let res =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone());
        read_error("writable open", res.map(|_| ()));
        assert!(!FAIL_NEXT_PDX_OPEN.with(|fail| fail.get()), "the open reached the index");
        assert_eq!(std::fs::read(&data_path).expect("read data"), data_before, "data log kept");
        assert_eq!(std::fs::read(&pdx_path).expect("read pdx"), pdx_before, "index kept");
        // Once the index reads again, the open refuses on what it attests.
        let res =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone());
        assert!(matches!(res, Err(PackError::CorruptPack(_))), "writable open: {res:?}");
    }

    /// R1 regression: a *failed* recovery must be idempotent and non-destructive. Recovery
    /// validates the data-log WAL (index-free) BEFORE it touches any index or truncates the
    /// log, so a detected corruption returns without mutating on-disk state and a retry (a
    /// plain node restart, or `db repair`) re-derives the SAME reject from the unchanged log.
    /// Here output 2 is torn with output 3 decodable after it (corruption of committed data);
    /// both attempts must reject with `CorruptPack`, and the data bytes must survive untouched
    /// across both.
    #[tokio::test]
    async fn test_failed_recovery_preserves_data_on_retry() {
        use std::io::{Read as _, Seek as _, SeekFrom, Write as _};

        use crate::consensus_pack::PackError;
        let temp_dir = TempDir::with_prefix("test_failed_recovery_retry").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        let boundary = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(1).await.expect("output 1 end")
        };
        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        // The committed data length (all three outputs + the clean-close sentinel) that every
        // recovery attempt must preserve. Flipping one byte below does not change it.
        let committed_len = std::fs::metadata(&data_path).expect("metadata").len();

        // Corrupt a byte inside output 2's header payload (past the 4-byte size prefix, so the
        // framing stays intact and output 3 still decodes AFTER the damage -> provably not the
        // final record).
        {
            let mut f =
                OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.seek(SeekFrom::Start(boundary + 20)).expect("seek");
            let mut byte = [0u8; 1];
            f.read_exact(&mut byte).expect("read");
            byte[0] ^= 0xFF;
            f.seek(SeekFrom::Start(boundary + 20)).expect("seek back");
            f.write_all(&byte).expect("write");
        }
        // Force recovery by dropping the digest indexes (so `files_consistent` fails). Detection is
        // index-free: output 3 decoding past the torn output 2 is corruption regardless of what any
        // index says.
        for name in ["hash", "bhash"] {
            std::fs::remove_dir_all(epoch_dir.join(name)).expect("remove digest dir");
        }

        // First attempt: correctly rejects, and leaves the data bytes intact.
        let first =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone());
        assert!(
            matches!(first, Err(PackError::CorruptPack(_))),
            "first recovery must reject mid-log corruption, got {first:?}"
        );
        assert_eq!(
            std::fs::metadata(&data_path).expect("metadata").len(),
            committed_len,
            "a rejected recovery must not truncate the data log"
        );

        // Second attempt (a plain restart): must STILL reject and STILL preserve the data. This is
        // the regression: pre-fix, the first attempt had reduced the durable watermark, so this
        // open truncated outputs 2 and 3 back to output 1 and returned Ok.
        let second =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone());
        assert!(
            matches!(second, Err(PackError::CorruptPack(_))),
            "the retry must also reject, not silently truncate committed data, got {second:?}"
        );
        assert_eq!(
            std::fs::metadata(&data_path).expect("metadata").len(),
            committed_len,
            "the retry must preserve committed outputs 2 and 3 (no truncation back to output 1)"
        );
    }

    /// Index-free corruption detection (the #5 regression). `persist()` acks the DATA (msync)
    /// without syncing indexes, so after a crash the indexes are stale; the old
    /// index-attested-end watermark then collapsed and *silently truncated* committed
    /// outputs. Here output 2 is damaged at rest but output 3 — a complete LATER output — still
    /// decodes past the tear. With EVERY index deleted (the post-crash state and proof no index is
    /// consulted), `output_after_tear` sees output 3's header: an output written past the tear
    /// implies output 2 was durably committed first, so this is corruption of committed data and
    /// recovery must reject it, not drop outputs 2-3.
    #[tokio::test]
    async fn test_recover_corruption_before_a_later_output_is_index_free() {
        use std::io::{Read as _, Seek as _, SeekFrom, Write as _};

        use crate::consensus_pack::PackError;
        let temp_dir = TempDir::with_prefix("test_recover_index_free_corrupt").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        // End of output 1 is where a naive replay stops once output 2 is torn.
        let output1_end = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(1).await.expect("output 1 end")
        };
        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        let full_len = std::fs::metadata(&data_path).expect("metadata").len();
        assert!(full_len > output1_end, "outputs 2 and 3 must extend past output 1");

        // Corrupt a byte inside output 2's header payload (past the 4-byte size prefix, so the
        // framing stays intact and output 3 — a complete later output — still decodes AFTER it).
        {
            let mut f =
                OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.seek(SeekFrom::Start(output1_end + 20)).expect("seek");
            let mut byte = [0u8; 1];
            f.read_exact(&mut byte).expect("read");
            byte[0] ^= 0xFF;
            f.seek(SeekFrom::Start(output1_end + 20)).expect("seek back");
            f.write_all(&byte).expect("write");
        }
        // Delete EVERY index (the post-crash state, and proof the detection needs no index at all).
        for name in ["hash", "bhash", "idx"] {
            std::fs::remove_dir_all(epoch_dir.join(name)).expect("remove index dir");
        }

        // A later complete output decodes past the tear → committed data was damaged → reject.
        let result =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone());
        assert!(
            matches!(result, Err(PackError::CorruptPack(_))),
            "corruption before a later committed output must be rejected, got {result:?}"
        );
        // A rejected recovery mutates nothing, so the data log is untouched.
        assert_eq!(
            std::fs::metadata(&data_path).expect("metadata").len(),
            full_len,
            "a rejected recovery must not truncate the data log"
        );
    }

    /// Build `n` outputs and `persist()` (which stamps the tail commit marker) via the `Inner`,
    /// then leak it so no clean close runs — an unclean data file with the marker intact on
    /// disk. Returns the end offset of output `n-1` (the last complete boundary once output
    /// `n`'s header is torn).
    fn build_unclean_pack_with_marker(
        temp_dir: &TempDir,
        committee: &Committee,
        chain: &Arc<RethChainSpec>,
        previous_epoch: &EpochRecord,
        n: u64,
    ) -> u64 {
        let mut inner =
            Inner::open_append(temp_dir.path(), previous_epoch, committee.clone(), PACK_VERSION)
                .expect("open_append inner");
        let mut parent = ConsensusHeader::default().digest();
        for i in 0..n {
            let output =
                make_test_output(committee, (i % 4) as usize, chain.clone(), i + 1, parent);
            parent = output.digest();
            inner.save_consensus_output(&output).expect("save output");
        }
        inner.persist().expect("persist stamps the marker");
        let prev_end = inner.output_end_for_consensus(n - 1).expect("boundary");
        std::mem::forget(inner); // unclean exit: skip the clean close so the marker survives
        prev_end
    }

    /// Flip one byte at `pos` in the file at `path` (corruption at rest).
    fn corrupt_byte_at(path: &std::path::Path, pos: u64) {
        use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
        let mut f = OpenOptions::new().read(true).write(true).open(path).expect("open data");
        f.seek(SeekFrom::Start(pos)).expect("seek");
        let mut byte = [0u8; 1];
        f.read_exact(&mut byte).expect("read");
        byte[0] ^= 0xFF;
        f.seek(SeekFrom::Start(pos)).expect("seek back");
        f.write_all(&byte).expect("write");
    }

    /// The tail commit marker closes the residual the structural probe cannot see: at-rest
    /// corruption of the LAST committed output with nothing decodable after it. The marker records
    /// the durable acked end, so a WAL replay that stops below it means committed data was damaged.
    #[tokio::test]
    async fn test_recover_last_output_corruption_caught_by_commit_marker() {
        use crate::consensus_pack::PackError;
        let temp_dir = TempDir::with_prefix("test_marker_last_corrupt").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // Unclean pack; the marker records committed_end == output 3's end.
        let output2_end =
            build_unclean_pack_with_marker(&temp_dir, &committee, &chain, &previous_epoch, 3);
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        // Corrupt output 3's header (past its 4-byte size prefix): replay stops at output 2 and no
        // complete output decodes after, so only the marker can flag it.
        corrupt_byte_at(&data_path, output2_end + 20);

        // `db repair`'s dry run must predict that refusal rather than report `WouldRepair`, and
        // the apply must refuse without changing the pack.
        let bytes_before = std::fs::read(&data_path).expect("read data");
        for apply in [false, true] {
            let verdict = ConsensusPack::repair_epoch(temp_dir.path(), 0, apply)
                .await
                .expect("repair must not err");
            assert!(
                matches!(verdict, EpochRepair::Unrepairable(_)),
                "repair (apply={apply}) must report the damaged acked output, got {verdict:?}"
            );
        }
        assert_eq!(std::fs::read(&data_path).expect("read data"), bytes_before, "pack changed");

        let result = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee);
        assert!(
            matches!(result, Err(PackError::CorruptPack(_))),
            "the commit marker must catch at-rest corruption of the last output, got {result:?}"
        );
    }

    /// Fail-safe degrade: with the marker cleared (a power loss that lost the best-effort write),
    /// the same last-output corruption is indistinguishable from an unacked torn tail, so
    /// recovery truncates it rather than raising a false error (the pre-marker / probe-only
    /// behavior).
    #[tokio::test]
    async fn test_recover_last_output_corruption_without_marker_truncates() {
        use std::io::{Seek as _, SeekFrom, Write as _};
        let temp_dir = TempDir::with_prefix("test_marker_last_nomark").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        let output2_end =
            build_unclean_pack_with_marker(&temp_dir, &committee, &chain, &previous_epoch, 3);
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        corrupt_byte_at(&data_path, output2_end + 20);
        // Clear the marker (zero the last 16 bytes of the padded, unclean file).
        {
            let mut f = OpenOptions::new().read(true).write(true).open(&data_path).expect("open");
            f.seek(SeekFrom::End(-16)).expect("seek end");
            f.write_all(&[0u8; 16]).expect("clear marker");
        }

        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee)
            .expect("without the marker, recovery truncates the torn last output");
        assert!(pack.get_consensus_output(2).await.is_ok(), "output 2 survives");
        assert!(pack.get_consensus_output(3).await.is_err(), "torn output 3 truncated");
    }

    /// Each record's start in the data log at `data_path`, with whether it is an output's header,
    /// read through a read-only handle (nothing is changed).
    fn record_starts(data_path: &Path) -> Vec<(u64, bool)> {
        let data =
            Pack::<PackRecord>::open(data_path, 0, true, PackCompression::ZStd, PACK_VERSION)
                .expect("open data read-only");
        let mut iter = data.raw_iter().expect("raw iter");
        let mut starts = Vec::new();
        loop {
            let pos = iter.logical_position();
            match iter.next() {
                Some(Ok(record)) => starts.push((pos, matches!(record, PackRecord::Consensus(_)))),
                Some(Err(_)) | None => return starts,
            }
        }
    }

    /// The start of output `n`'s (1-based) header and of its first batch in `starts`.
    fn output_record_starts(starts: &[(u64, bool)], n: usize) -> (u64, u64) {
        let (index, &(header, _)) = starts
            .iter()
            .enumerate()
            .filter(|(_, (_, is_header))| *is_header)
            .nth(n - 1)
            .expect("the output's header");
        let (batch, is_header) = starts[index + 1];
        assert!(!is_header, "output {n} has batches");
        (header, batch)
    }

    /// Arm a one-off read failure at `pos` that lets `skip` reads there succeed first.
    fn fail_read_at(pos: u64, skip: u32, torn: bool) {
        use crate::archive::pack_iter::{FAIL_READ_AT, FAIL_READ_SKIP, FAIL_READ_TORN};
        FAIL_READ_SKIP.with(|s| s.set(skip));
        FAIL_READ_TORN.with(|t| t.set(torn));
        FAIL_READ_AT.with(|at| at.set(Some(pos)));
    }

    /// `db validate` never turns a check it could not run into a verdict: a read the disk fails
    /// in the validation walk or in the index cross-check's walk after it is an error (the
    /// cross-check does not silently stop short), and a data log that cannot be opened is an
    /// error to the incomplete-output check and "recoverability unknown" to the recovery check,
    /// never "would truncate".
    #[tokio::test]
    async fn test_validate_reports_failed_reads_instead_of_verdicts() {
        use crate::{
            consensus_pack::PackError,
            pack_validate::{
                incomplete_trailing_output, recovery_refusal, validate_pack_file, Verdict,
            },
        };

        let temp_dir = TempDir::with_prefix("test_validate_failed_reads").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let report = validate_pack_file(&data_path, 0, None).expect("validate");
        assert_eq!(report.verdict, Verdict::Valid, "precondition: a healthy sealed pack");
        // A record in the middle of the log (output 2's header).
        let mid = {
            let pack =
                Pack::<PackRecord>::open(&data_path, 0, true, PackCompression::ZStd, PACK_VERSION)
                    .expect("open pack");
            assert!(!pack.opened_unclean(), "precondition: sealed, so the cross-check runs");
            let mut iter = pack.raw_iter().expect("iter");
            let mut starts = Vec::new();
            while let Some(record) = {
                starts.push(iter.logical_position());
                iter.next()
            } {
                record.expect("clean record");
            }
            starts[6]
        };

        // The validation walk (skip 0), then the cross-check's walk after it (skip 1).
        for skip in [0, 1] {
            fail_read_at(mid, skip, false);
            let result = validate_pack_file(&data_path, 0, None);
            assert!(read_failure_fired(), "skip {skip}: the read failure fired");
            assert!(matches!(result, Err(PackError::ReadError(_))), "skip {skip}: got {result:?}");
        }
        // `db repair` meeting it in its validation: an error, not a repair plan for a healthy pack.
        fail_read_at(mid, 0, false);
        let result = ConsensusPack::repair_epoch(temp_dir.path(), 0, false).await;
        assert!(read_failure_fired(), "the read failure fired in repair");
        assert!(matches!(result, Err(PackError::ReadError(_))), "got {result:?}");

        let missing = temp_dir.path().join("epoch-1").join(Inner::DATA_NAME);
        let result = incomplete_trailing_output(&missing, 1);
        assert!(matches!(result, Err(PackError::Open(_))), "got {result:?}");
        let refusal = recovery_refusal(&missing, 1).expect("an unopenable log is no proof");
        assert!(refusal.contains("recoverability unknown"), "got {refusal}");
    }

    /// Whether the read failure armed by [`fail_read_at`] fired; disarms it either way.
    fn read_failure_fired() -> bool {
        use crate::archive::pack_iter::{FAIL_READ_AT, FAIL_READ_SKIP, FAIL_READ_TORN};
        FAIL_READ_SKIP.with(|s| s.set(0));
        FAIL_READ_TORN.with(|t| t.set(false));
        FAIL_READ_AT.with(|at| at.take()).is_none()
    }

    /// A read the disk fails during recovery is not a torn tail. Whichever pass meets it (the
    /// validation or the rebuild), with the commit marker current or lost (as after a power loss),
    /// at a header or a batch, in the last output or a middle one: the open refuses with
    /// `ReadError` (not `CorruptPack`, which would send the operator to re-sync intact bytes), the
    /// data log is unchanged, and a retry once the device reads keeps every acked output.
    #[tokio::test]
    async fn test_recovery_read_error_is_not_a_torn_tail() {
        use std::io::Write as _;

        use crate::consensus_pack::PackError;
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        for lose_marker in [false, true] {
            for output in [2, 3] {
                for at_header in [false, true] {
                    for skip in [0, 1] {
                        let case = format!(
                            "lose_marker={lose_marker} output={output} at_header={at_header} \
                             pass={}",
                            skip + 1
                        );
                        let temp_dir = TempDir::with_prefix("test_recovery_eio").expect("temp dir");
                        build_unclean_pack_with_marker(
                            &temp_dir,
                            &committee,
                            &chain,
                            &previous_epoch,
                            3,
                        );
                        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
                        if lose_marker {
                            let mut f = OpenOptions::new()
                                .read(true)
                                .write(true)
                                .open(&data_path)
                                .expect("open");
                            f.seek(SeekFrom::End(-16)).expect("seek end");
                            f.write_all(&[0u8; 16]).expect("clear marker");
                        }
                        let (header, batch) =
                            output_record_starts(&record_starts(&data_path), output);
                        let before = std::fs::read(&data_path).expect("read data");

                        fail_read_at(if at_header { header } else { batch }, skip, false);
                        let result = ConsensusPack::open_append(
                            temp_dir.path(),
                            previous_epoch.clone(),
                            committee.clone(),
                        );
                        assert!(read_failure_fired(), "{case}: the read failure fired");
                        assert!(
                            matches!(result, Err(PackError::ReadError(_))),
                            "{case}: a read error must refuse the open, got {result:?}"
                        );
                        assert_eq!(
                            std::fs::read(&data_path).expect("read data"),
                            before,
                            "{case}: a refused recovery changes nothing in the data log"
                        );

                        let pack = ConsensusPack::open_append(
                            temp_dir.path(),
                            previous_epoch.clone(),
                            committee.clone(),
                        )
                        .expect("the retry recovers");
                        assert_eq!(
                            pack.latest_consensus_number().await.expect("latest"),
                            3,
                            "{case}: the retry keeps every output"
                        );
                        pack.close().await;
                    }
                }
            }
        }
    }

    /// Recovery cuts only to an end both of its passes found: a rebuild pass that reads the
    /// unchanged log differently from the validation pass (here a short read only it meets, in
    /// the last output, where neither the commit marker nor the position index can see) refuses
    /// the open instead of cutting the acked output, and a retry keeps it.
    #[tokio::test]
    async fn test_recovery_refuses_when_its_two_passes_disagree() {
        use crate::consensus_pack::PackError;
        let temp_dir = TempDir::with_prefix("test_recovery_passes").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_unclean_pack_with_marker(&temp_dir, &committee, &chain, &previous_epoch, 3);
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let (_, batch) = output_record_starts(&record_starts(&data_path), 3);
        let before = std::fs::read(&data_path).expect("read data");

        fail_read_at(batch, 1, true);
        let result =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone());
        assert!(read_failure_fired(), "the short read fired in the rebuild pass");
        assert!(
            matches!(result, Err(PackError::ReadError(_))),
            "passes that disagree must refuse the open, got {result:?}"
        );
        assert_eq!(std::fs::read(&data_path).expect("read data"), before, "nothing was cut");

        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee)
            .expect("the retry recovers");
        assert_eq!(pack.latest_consensus_number().await.expect("latest"), 3, "every output kept");
        pack.close().await;
    }

    /// The legacy migration's walks make the same split. A read the disk fails while its replay
    /// finds the end of an unclean v1 pack (no sentinel or commit marker, a torn unacked record
    /// after its last output), or while its copy pass reads the epoch meta or an output of a v1 or
    /// v0 pack, refuses the migration as a read error: it neither migrates the outputs before the
    /// error and drops the rest nor reports the intact bytes as corrupt. The legacy pack is left as
    /// it was, and a retry migrates every output.
    #[tokio::test]
    async fn test_legacy_migration_read_error_drops_nothing() {
        use std::io::Write as _;

        use crate::consensus_pack::PackError;
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        // (version, the frame that fails, reads of it that succeed first). A v1 pack's replay
        // reads each frame once before its copy pass does; a v0 pack has only the copy pass.
        for (version, frame, skip) in [
            (1u16, "batch", 0u32),
            (1, "batch", 1),
            (1, "header", 1),
            (1, "meta", 1),
            (0, "batch", 0),
            (0, "header", 0),
            (0, "meta", 0),
        ] {
            let case = format!("v{version} {frame} skip={skip}");
            let temp_dir = TempDir::with_prefix("test_migration_eio").expect("temp dir");
            build_test_pack_version(&temp_dir, &committee, &chain, &previous_epoch, 3, version)
                .await;
            let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
            if version == 1 {
                strip_sentinel(&data_path);
            }
            let starts = record_starts(&data_path);
            let pos = match (version, frame) {
                (_, "meta") => starts[0].0,
                (1, "header") => output_record_starts(&starts, 3).0,
                (1, _) => output_record_starts(&starts, 3).1,
                // v0 is batches-first: output 1's first batch follows the meta, its header follows
                // its batches.
                (_, "header") => starts.iter().find(|(_, is_header)| *is_header).expect("header").0,
                _ => {
                    assert!(!starts[1].1, "{case}: a batch follows the meta");
                    starts[1].0
                }
            };
            if version == 1 {
                // An unacked record cut short after output 3: a frame declaring more bytes than
                // follow.
                let mut f = OpenOptions::new().append(true).open(&data_path).expect("open data");
                f.write_all(&64u32.to_le_bytes()).expect("size prefix");
                f.write_all(&[7u8; 10]).expect("partial payload");
                drop(f);
            }
            let before = std::fs::read(&data_path).expect("read data");

            fail_read_at(pos, skip, false);
            let result = ConsensusPack::open_append_exists(temp_dir.path(), 0);
            assert!(read_failure_fired(), "{case}: the read failure fired");
            assert!(
                matches!(result, Err(PackError::ReadError(_))),
                "{case}: a read error must refuse the migration, got {result:?}"
            );
            assert_eq!(
                std::fs::read(&data_path).expect("read data"),
                before,
                "{case}: legacy pack unchanged"
            );
            assert_eq!(peek_pack_version(&data_path), version, "{case}: still the legacy pack");
            assert!(!temp_dir.path().join("epoch-0.migrating").exists(), "{case}: no staging left");

            let pack = ConsensusPack::open_append_exists(temp_dir.path(), 0).expect("migrates");
            assert_eq!(peek_pack_version(&data_path), PACK_VERSION, "{case}: migrated");
            assert_eq!(
                pack.latest_consensus_number().await.expect("latest"),
                3,
                "{case}: every output kept"
            );
            pack.close().await;
        }
    }

    /// `db repair` makes the same split: a read the disk fails while it classifies the log, checks
    /// that it is recoverable, or (applying) recovers it is an error, not an `Unrepairable` verdict
    /// telling the operator to re-sync intact bytes, and nothing is changed.
    #[tokio::test]
    async fn test_repair_read_error_is_not_a_verdict() {
        use crate::consensus_pack::PackError;
        let temp_dir = TempDir::with_prefix("test_repair_eio").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_unclean_pack_with_marker(&temp_dir, &committee, &chain, &previous_epoch, 3);
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let (_, batch) = output_record_starts(&record_starts(&data_path), 3);
        let before = std::fs::read(&data_path).expect("read data");

        // Each walk reads the frame once, in order: the validation (whose failure only means "not
        // healthy"), the classifier, the recoverability check, then the apply's two recovery
        // passes.
        for apply in [false, true] {
            for skip in 1..if apply { 5 } else { 3 } {
                fail_read_at(batch, skip, false);
                let result = ConsensusPack::repair_epoch(temp_dir.path(), 0, apply).await;
                assert!(read_failure_fired(), "apply={apply} skip={skip}: the failure fired");
                assert!(
                    matches!(result, Err(PackError::ReadError(_))),
                    "apply={apply} skip={skip}: a read error is no verdict, got {result:?}"
                );
                assert_eq!(std::fs::read(&data_path).expect("read data"), before, "pack changed");
            }
        }
    }

    /// The zeros recovery writes over the tail it cuts reach the disk. The unclean open's sync had
    /// made the old tail durable, so zeros left only in memory would be lost to a power loss
    /// before writeback, bringing the cut records back behind whatever is written next.
    #[tokio::test]
    async fn test_pack_recovery_flushes_the_tail_it_cuts() {
        use crate::archive::data_file::disk_model;
        let temp_dir = TempDir::with_prefix("test_pack_recovery_flush").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        // Two acked outputs, then a wide unacked one spanning several pages, then a crash.
        let (cut, end) = {
            let mut inner = Inner::open_append(
                temp_dir.path(),
                &previous_epoch,
                committee.clone(),
                PACK_VERSION,
            )
            .expect("open_append inner");
            let mut parent = ConsensusHeader::default().digest();
            for i in 0..2 {
                let output = make_test_output(&committee, i, chain.clone(), i as u64 + 1, parent);
                parent = output.digest();
                inner.save_consensus_output(&output).expect("save output");
            }
            inner.persist().expect("persist");
            let wide = make_wide_test_output(&committee, chain.clone(), 3, parent, 400);
            inner.save_consensus_output(&wide).expect("save the unacked output");
            let cut = inner.output_end_for_consensus(2).expect("output 2's end");
            let end = inner.data.file_len();
            std::mem::forget(inner);
            (cut, end)
        };
        assert!(
            end - cut > 4 * 16384,
            "the unacked output spans pages past the cut: {}",
            end - cut
        );
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        // Damage its last record: recovery cuts it, back to output 2.
        corrupt_byte_at(&data_path, end - 2);

        disk_model::track(&data_path);
        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
                .expect("recovery cuts the torn output");
        assert_eq!(pack.latest_consensus_number().await.expect("latest"), 2, "cut at output 2");
        std::mem::forget(pack); // crash: no clean close
        disk_model::power_loss(&data_path);
        let mut tail = vec![0_u8; (end - cut) as usize];
        File::open(&data_path)
            .and_then(|mut f| {
                use std::io::Read as _;
                f.seek(SeekFrom::Start(cut))?;
                f.read_exact(&mut tail)
            })
            .expect("read past the cut");
        disk_model::untrack(&data_path);
        assert!(tail.iter().all(|&b| b == 0), "the cut tail's zeros reached the disk");
    }

    /// The zeros a failed save's rollback writes over the abandoned bytes reach the disk. Those
    /// bytes may already be on disk (the system's writeback), and no later persist covers a region
    /// behind the log's end, so zeros left only in memory would let a power loss bring the failed
    /// save back as a complete output.
    #[tokio::test]
    async fn test_rollback_flushes_the_failed_save_it_cuts() {
        use crate::archive::data_file::disk_model;
        let temp_dir = TempDir::with_prefix("test_rollback_flush").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let mut inner =
            Inner::open_append(temp_dir.path(), &previous_epoch, committee.clone(), PACK_VERSION)
                .expect("open_append inner");
        let mut parent = ConsensusHeader::default().digest();
        for i in 0..2 {
            let output = make_test_output(&committee, i, chain.clone(), i as u64 + 1, parent);
            parent = output.digest();
            inner.save_consensus_output(&output).expect("save output");
        }
        inner.persist().expect("persist");

        disk_model::track(&data_path);
        // A wide output spanning several pages, written in full and then rolled back, as a save
        // that fails at its last step is; writeback reached the disk before the rollback.
        let start = inner.data.file_len();
        let pos_idx_start = inner.consensus_pos_idx.len();
        let wide = make_wide_test_output(&committee, chain.clone(), 3, parent, 400);
        inner.save_consensus_output(&wide).expect("save the output to roll back");
        let end = inner.data.file_len();
        assert!(end - start > 4 * 16384, "the output spans pages: {}", end - start);
        inner.data.view().msync(start, end).expect("writeback before the rollback");
        inner.rollback_output(start, pos_idx_start);
        std::mem::forget(inner); // crash: no clean close
        disk_model::power_loss(&data_path);
        let mut tail = vec![0_u8; (end - start) as usize];
        File::open(&data_path)
            .and_then(|mut f| {
                use std::io::Read as _;
                f.seek(SeekFrom::Start(start))?;
                f.read_exact(&mut tail)
            })
            .expect("read the rolled-back region");
        disk_model::untrack(&data_path);
        assert!(tail.iter().all(|&b| b == 0), "the rolled-back save stays gone");
    }

    /// A pack whose first record (the epoch meta) is corrupt must fail `open_append` with
    /// `EpochLoad` instead of treating the unreadable record as absent and appending a second
    /// meta after it.  The flipped byte leaves a *complete* record on disk, so the tear heal
    /// does not apply: the file continues past the meta and those records stay addressable.
    #[tokio::test]
    async fn test_open_append_rejects_corrupt_first_record() {
        let temp_dir = TempDir::with_prefix("test_cp_corrupt_meta").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("open pack");
            let mut parent = ConsensusHeader::default().digest();
            for i in 0..3 {
                let output =
                    make_test_output(&committee, i % 4, chain.clone(), (i as u64) + 1, parent);
                parent = output.digest();
                pack.save_consensus_output(output).await.unwrap();
            }
            pack.persist().await.expect("persist");
        }

        // Flip one byte inside the meta record's value; the record crc covers it, so the
        // meta fetch itself fails rather than decoding to different values.
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let mut bytes = std::fs::read(&data_path).expect("read data");
        bytes[DATA_HEADER_BYTES + 6] ^= 0xff;
        std::fs::write(&data_path, &bytes).expect("write data");
        let len_before = bytes.len() as u64;

        let result = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone());
        assert!(
            matches!(result, Err(super::PackError::EpochLoad(_))),
            "expected EpochLoad, got {result:?}"
        );
        let len_after = std::fs::metadata(&data_path).expect("metadata").len();
        assert_eq!(len_before, len_after, "failed open must leave the data file untouched");
    }

    /// A physically sound pack classifies as `None` (run the logical validator for the rest).
    #[tokio::test]
    async fn test_classify_physical_corruption_clean_pack() {
        use crate::pack_validate::classify_physical_corruption;
        let temp_dir = TempDir::with_prefix("test_classify_clean").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        assert!(
            classify_physical_corruption(&data_path, 0).expect("classify").is_none(),
            "a clean pack must classify as physically sound"
        );
    }

    /// A torn record with nothing readable after it is a truncatable trailing tail.
    #[tokio::test]
    async fn test_classify_physical_corruption_torn_trailing_tail() {
        use crate::pack_validate::{classify_physical_corruption, CorruptionKind};
        let temp_dir = TempDir::with_prefix("test_classify_torn_tail").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let output2_end = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(2).await.expect("output 2 end")
        };
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        // Truncate a few bytes into output 3's header payload: torn record, nothing after.
        {
            let f = OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.set_len(output2_end + 6).expect("truncate");
        }
        let c = classify_physical_corruption(&data_path, 0).expect("classify").expect("corruption");
        assert_eq!(c.kind, CorruptionKind::TornTrailingTail);
        assert!(c.kind.is_truncatable(), "a torn trailing tail is truncatable");
        assert!(!c.decodable_after);
    }

    /// A CRC-failed interior record with valid records after it is data-losing mid-log corruption.
    #[tokio::test]
    async fn test_classify_physical_corruption_mid_log() {
        use crate::pack_validate::{classify_physical_corruption, CorruptionKind};
        let temp_dir = TempDir::with_prefix("test_classify_mid_log").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let output1_end = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(1).await.expect("output 1 end")
        };
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        // Flip a byte inside output 2's header payload (past the size prefix): its CRC fails but
        // output 3 still decodes after it.
        let mut bytes = std::fs::read(&data_path).expect("read data");
        bytes[output1_end as usize + 20] ^= 0xff;
        std::fs::write(&data_path, &bytes).expect("write data");
        let c = classify_physical_corruption(&data_path, 0).expect("classify").expect("corruption");
        assert_eq!(c.kind, CorruptionKind::MidLogCorruption);
        assert!(!c.kind.is_truncatable(), "mid-log corruption is not truncatable");
        assert!(c.decodable_after);
    }

    /// A torn epoch-meta with no outputs behind it holds no committed data, but it is not a
    /// truncatable tail: both open doors refuse it, so `db validate` must not report it as one.
    #[tokio::test]
    async fn test_classify_physical_corruption_torn_meta_empty() {
        use crate::pack_validate::{classify_physical_corruption, CorruptionKind};
        let temp_dir = TempDir::with_prefix("test_classify_torn_meta").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        // Meta-only pack (no outputs), then tear the meta within its size prefix.
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 0).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        {
            let f = OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.set_len(DATA_HEADER_BYTES as u64 + 2).expect("truncate");
        }
        let c = classify_physical_corruption(&data_path, 0).expect("classify").expect("corruption");
        assert_eq!(c.kind, CorruptionKind::TornMetaEmpty);
        assert!(!c.kind.is_truncatable(), "a torn epoch-meta is refused, not truncated");
    }

    /// An unreadable epoch-meta with outputs behind it is data loss (the outputs are unreachable).
    #[tokio::test]
    async fn test_classify_physical_corruption_corrupt_meta_with_data() {
        use crate::pack_validate::{classify_physical_corruption, CorruptionKind};
        let temp_dir = TempDir::with_prefix("test_classify_corrupt_meta").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        // Flip a byte inside the (complete) meta record's payload: its CRC fails but the outputs
        // behind it still decode.
        let mut bytes = std::fs::read(&data_path).expect("read data");
        bytes[DATA_HEADER_BYTES + 6] ^= 0xff;
        std::fs::write(&data_path, &bytes).expect("write data");
        let c = classify_physical_corruption(&data_path, 0).expect("classify").expect("corruption");
        assert_eq!(c.kind, CorruptionKind::CorruptMetaWithData);
        assert!(!c.kind.is_truncatable(), "corrupt meta with data behind it is not truncatable");
        assert!(c.decodable_after);
    }

    /// A CRC failure in the FINAL record of a cleanly-SEALED pack is at-rest corruption (bit rot),
    /// not a truncatable tail — the clean-close sentinel proves the log was complete. `db validate`
    /// must classify it `CorruptSealedRecord` (data loss), NOT `TornTrailingTail` ("SAFE").
    #[tokio::test]
    async fn test_classify_physical_corruption_corrupt_sealed_record() {
        use crate::pack_validate::{classify_physical_corruption, CorruptionKind};
        let temp_dir = TempDir::with_prefix("test_classify_sealed_corrupt").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let output3_end = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(3).await.expect("output 3 end")
        };
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        // Flip a payload byte of the LAST record (past its size prefix, before its CRC): the record
        // framing and the clean-close sentinel stay intact, so the pack is still SEALED and nothing
        // decodes after the damage.
        corrupt_byte_at(&data_path, output3_end - 8);
        let c = classify_physical_corruption(&data_path, 0).expect("classify").expect("corruption");
        assert_eq!(c.kind, CorruptionKind::CorruptSealedRecord);
        assert!(!c.kind.is_truncatable(), "a corrupt record in a sealed pack is not truncatable");
        assert!(!c.decodable_after, "nothing decodes after the last record");
    }

    /// `db repair --force` (and its dry run) must NOT truncate a sealed pack's bit-rotted committed
    /// output — it reports `Unrepairable` and leaves the data untouched.
    #[tokio::test]
    async fn test_repair_epoch_sealed_corrupt_record_is_unrepairable() {
        let temp_dir = TempDir::with_prefix("test_repair_sealed_corrupt").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let output3_end = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(3).await.expect("output 3 end")
        };
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let full_len = std::fs::metadata(&data_path).expect("metadata").len();
        corrupt_byte_at(&data_path, output3_end - 8);

        for apply in [false, true] {
            let outcome = ConsensusPack::repair_epoch(temp_dir.path(), 0, apply)
                .await
                .expect("repair must not err");
            assert!(
                matches!(outcome, EpochRepair::Unrepairable(_)),
                "sealed bit-rot must be Unrepairable (apply={apply}), got {outcome:?}"
            );
            assert_eq!(
                std::fs::metadata(&data_path).expect("metadata").len(),
                full_len,
                "an unrepairable pack must not be truncated (apply={apply})"
            );
        }
    }

    /// The recovery authority itself refuses a sealed pack's corrupt record (guard, not just the
    /// CLI messaging): with the digest indexes deleted `files_consistent` fails and
    /// `recover_pack` replays the WAL, where the sealed-log guard errors instead of truncating.
    #[tokio::test]
    async fn test_recover_pack_refuses_sealed_corrupt_record() {
        use crate::consensus_pack::PackError;
        let temp_dir = TempDir::with_prefix("test_recover_sealed_corrupt").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;
        let output3_end = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(3).await.expect("output 3 end")
        };
        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        corrupt_byte_at(&data_path, output3_end - 8);
        // Delete the digest indexes so `files_consistent` fails and `recover_pack` replays the WAL.
        for name in ["hash", "bhash"] {
            std::fs::remove_dir_all(epoch_dir.join(name)).expect("remove digest dir");
        }
        let result = ConsensusPack::open_append_exists(temp_dir.path(), 0);
        assert!(
            matches!(result, Err(PackError::CorruptPack(_))),
            "recover_pack must refuse a sealed pack's corrupt record, got {result:?}"
        );
    }

    /// A pack whose first record is torn (a crash mid meta append left only part of the size
    /// prefix), even with nothing indexed behind it, is an invalid pack: `open_append` rejects it
    /// rather than truncating and rewriting the meta.  The meta is committed the instant it is
    /// written, so a torn meta is not a normal state; the operator removes the epoch dir and it
    /// rebuilds.
    #[tokio::test]
    async fn test_open_append_rejects_dataless_torn_first_record() {
        let temp_dir = TempDir::with_prefix("test_cp_torn_meta").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // Open + persist a clean meta-only pack, then DROP it so the on-disk file is exactly its
        // logical length before we tear it.
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("open pack");
            pack.persist().await.expect("persist");
        }

        // Tear the meta record mid size-prefix: record bytes exist past the header, but the
        // first record cannot be read and no output was ever committed behind it.
        let torn_len = DATA_HEADER_BYTES as u64 + 2;
        {
            let f = OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.set_len(torn_len).expect("truncate");
        }

        let result =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone());
        assert!(
            matches!(result, Err(super::PackError::EpochLoad(_))),
            "a torn meta must be rejected, got {result:?}"
        );

        // No repair happened: the meta was not rewritten, so reopening still fails the same way
        // (the old heal would have made this second open succeed).
        let again = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone());
        assert!(
            matches!(again, Err(super::PackError::EpochLoad(_))),
            "a torn meta must stay invalid across reopens (no repair), got {again:?}"
        );
    }

    /// The export copies the pack's `data` file bounded to its logical length (`data_file_len`),
    /// not to physical EOF, so it never captures the mmap capacity padding — no
    /// reconcile/truncate — and a concurrent append after the length is captured cannot corrupt
    /// the copy. This is the padding-immunity + re-growth-immunity the reconcile-then-copy
    /// sequence achieved only under a fragile "epoch is quiescent" assumption.
    #[tokio::test]
    async fn test_bounded_copy_of_padded_pack_stream_imports() {
        use std::io::Read as _;

        let temp_dir = TempDir::with_prefix("test_cp_bounded_copy").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);

        let pack =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone())
                .expect("open pack");
        let num_outputs = 3usize;
        let mut outputs = Vec::new();
        let mut parent = ConsensusHeader::default().digest();
        for i in 0..num_outputs {
            let output = make_test_output(&committee, i % 4, chain.clone(), i as u64 + 1, parent);
            parent = output.digest();
            outputs.push(output.clone());
            pack.save_consensus_output(output).await.unwrap();
        }
        pack.persist().await.expect("persist");

        // The live pack keeps its mmap capacity padding: the physical file is larger than the
        // logical data length the export bounds its copy to.
        let data_len = pack.data_file_len().await.expect("data len");
        let padded_len = std::fs::metadata(&data_path).expect("metadata").len();
        assert!(
            padded_len > data_len,
            "a live pack must be physically padded ({padded_len} > logical {data_len})"
        );

        // Append MORE after capturing `data_len`. The bounded copy must still yield exactly the
        // first three outputs: `[0, data_len)` is immutable append-only data, so a later append
        // (which only extends past `end`) cannot leak into the copy.
        let extra = make_test_output(
            &committee,
            0,
            chain.clone(),
            num_outputs as u64 + 1,
            outputs[num_outputs - 1].digest(),
        );
        pack.save_consensus_output(extra).await.unwrap();
        pack.persist().await.expect("persist extra");

        // Bounded copy of exactly `data_len` bytes — what the export does (no reconcile/truncate).
        let bundle_dir = TempDir::with_prefix("test_cp_bounded_bundle").expect("temp dir");
        let copy_dst = bundle_dir.path().join("consensus_data");
        {
            let mut src = std::fs::File::open(&data_path).expect("open src");
            let mut dst = std::fs::File::create(&copy_dst).expect("create dst");
            std::io::copy(&mut (&mut src).take(data_len), &mut dst).expect("bounded copy");
        }
        assert_eq!(
            std::fs::metadata(&copy_dst).expect("metadata").len(),
            data_len,
            "the copy must be exactly the logical length, not the padded physical size"
        );

        let dst_dir = TempDir::with_prefix("test_cp_bounded_dst").expect("temp dir");
        let stream = tokio::fs::File::open(&copy_dst).await.expect("open copy");
        let imported = ConsensusPack::stream_import(
            dst_dir.path(),
            stream,
            0,
            &previous_epoch,
            ConsensusNumHash::new(num_outputs as u64, outputs[num_outputs - 1].digest()),
            Duration::from_secs(5),
        )
        .await
        .expect("bounded copy of a padded pack must stream_import");
        wait_for(
            async || imported.get_consensus_output(num_outputs as u64).await.is_ok(),
            "last stream-imported output to be readable",
        )
        .await;
        for (i, expected) in outputs.iter().enumerate().take(num_outputs) {
            let got = imported.get_consensus_output(i as u64 + 1).await.unwrap();
            compare_outputs(&got, expected);
        }
        // The output appended after the snapshot must NOT be in the bounded copy.
        assert!(
            imported.get_consensus_output(num_outputs as u64 + 1).await.is_err(),
            "a post-snapshot append must not appear in the bounded copy"
        );
        drop(imported);
        drop(pack);
    }

    /// `db validate` (via `validate_pack_file`) must scan the sidecar digest indexes' bucket CRCs —
    /// the only detector for a lost/corrupt or zeroed hdx bucket, which nothing else runs. A clean
    /// pack scans clean; a payload flip reports `corrupt` and a whole-bucket zero reports `dirty`
    /// (the launder-prone lost-page shape), both flipping the verdict to Invalid; a bare data file
    /// with no sidecar dirs is validated data-only (`index_scan = None`).
    #[tokio::test]
    async fn test_validate_scans_index_bucket_crcs() {
        use crate::pack_validate::{validate_pack_file, Verdict};

        // The on-disk width of one hdx bucket (KSIZE=32): 16 + (32+8)*32. A clean-closed hdx is
        // `header + bloom + buckets*BUCKET_SIZE` with no trailing bytes, so the final BUCKET_SIZE
        // bytes are exactly the last bucket — corrupt there without depending on the header/bloom
        // sizes (the bloom size is feature-gated).
        const HDX_BUCKET: usize = 16 + (32 + 8) * 32;

        let temp_dir = TempDir::with_prefix("test_validate_index_scan").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        let epoch_dir = temp_dir.path().join("epoch-0");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        let hdx_path = epoch_dir.join(Inner::CONSENSUS_HASH_NAME).join("index.hdx");

        // Clean pack: the sidecar indexes are scanned and clean; verdict Valid.
        let report = validate_pack_file(&data_path, 0, None).expect("validate clean pack");
        let scan = report.index_scan.expect("sidecar indexes must be scanned when present");
        assert!(scan.is_clean(), "a clean-closed index has no dirty/corrupt buckets: {scan:?}");
        assert_eq!(report.verdict, Verdict::Valid);

        // A bare data file with no sidecar dirs validates data-only (index_scan None), still Valid.
        {
            let bare = TempDir::with_prefix("test_validate_bare").expect("temp dir");
            let bare_data = bare.path().join(Inner::DATA_NAME);
            std::fs::copy(&data_path, &bare_data).expect("copy data file");
            let report = validate_pack_file(&bare_data, 0, None).expect("validate bare data file");
            assert!(report.index_scan.is_none(), "no sidecar dirs -> data-only validation");
            assert_eq!(report.verdict, Verdict::Valid);
        }

        // Flip a byte in the last bucket's payload, leaving its (non-zero) stamped CRC in place ->
        // a corrupt bucket the scan must surface.
        {
            let mut bytes = std::fs::read(&hdx_path).expect("read hdx");
            let n = bytes.len();
            bytes[n - HDX_BUCKET + 12] ^= 0xFF; // payload region, not the trailing 4-byte CRC
            std::fs::write(&hdx_path, &bytes).expect("write hdx");
        }
        let report = validate_pack_file(&data_path, 0, None).expect("validate corrupt bucket");
        let scan = report.index_scan.expect("scanned");
        assert!(scan.consensus.corrupt >= 1, "a payload flip must report corrupt: {scan:?}");
        assert_eq!(report.verdict, Verdict::Invalid, "a degraded index makes the pack Invalid");

        // Zero the whole last bucket (payload + CRC): the launder-prone lost-page shape -> dirty.
        {
            let mut bytes = std::fs::read(&hdx_path).expect("read hdx");
            let n = bytes.len();
            bytes[n - HDX_BUCKET..].fill(0);
            std::fs::write(&hdx_path, &bytes).expect("write hdx");
        }
        let report = validate_pack_file(&data_path, 0, None).expect("validate zeroed bucket");
        let scan = report.index_scan.expect("scanned");
        assert!(scan.consensus.dirty >= 1, "a zeroed bucket must report dirty: {scan:?}");
        assert_eq!(report.verdict, Verdict::Invalid);
    }

    /// A crash between the data-header write and the first epoch-meta append leaves the file grown
    /// to its mmap capacity and zero-padded, with no clean-close sentinel and no meta record.
    /// `open_append` must treat that as header-only and (re)initialize the meta — dropping the
    /// padding so the meta lands at `DATA_HEADER_BYTES` — rather than mistaking the zero padding
    /// for a torn meta and failing fatally (which would strand a fresh node on first boot).
    #[tokio::test]
    async fn test_open_append_reinitializes_meta_after_crash_before_meta_write() {
        let temp_dir = TempDir::with_prefix("test_cp_crash_before_meta").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // Seed a valid epoch-0 data header by cleanly creating (and closing) a real pack.
        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("seed pack");
            pack.persist().await.expect("persist");
        }

        // Reconstruct the exact on-disk state a crash-before-meta leaves: the 28-byte header
        // followed by zero padding (the grown mmap capacity), with no clean-close sentinel and no
        // meta record. Keeping only the header discards the meta the seed pack wrote.
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let mut padded =
            std::fs::read(&data_path).expect("read seed data")[..DATA_HEADER_BYTES].to_vec();
        padded.resize(DATA_HEADER_BYTES + 4096, 0);
        std::fs::write(&data_path, &padded).expect("write padded header-only file");

        // Must not fail: the padding is not a torn meta. The meta is reinitialized and the pack is
        // usable again.
        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("open_append must reinitialize the meta, not reject the padding");
            let output = make_test_output(
                &committee,
                0,
                chain.clone(),
                1,
                ConsensusHeader::default().digest(),
            );
            pack.save_consensus_output(output).await.expect("save output after reinit");
            pack.persist().await.expect("persist");
        }

        // The reinitialized pack is consistent and serves the output through the read-only door.
        let pack =
            ConsensusPack::open_static(temp_dir.path(), 0).expect("open static after reinit");
        assert!(
            pack.get_consensus_output(1).await.is_ok(),
            "output must read back after the meta was reinitialized"
        );
    }

    /// The heal above must stay narrow.  A first record whose size prefix has been corrupted to
    /// run past EOF looks torn, but the position index still holds committed outputs behind it,
    /// so `open_append` must fail closed rather than truncate real consensus data away.
    #[tokio::test]
    async fn test_open_append_rejects_torn_first_record_with_indexed_outputs() {
        let temp_dir = TempDir::with_prefix("test_cp_torn_with_data").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("open pack");
            let mut parent = ConsensusHeader::default().digest();
            for i in 0..3 {
                let output =
                    make_test_output(&committee, i % 4, chain.clone(), (i as u64) + 1, parent);
                parent = output.digest();
                pack.save_consensus_output(output).await.unwrap();
            }
            pack.persist().await.expect("persist");
        }

        // Inflate the meta record's size prefix so its declared extent runs past EOF: the record
        // reads as torn even though three outputs sit behind it, fully addressable through the
        // position index.  The value stays under MAX_RECORD_SIZE so the read reaches EOF rather
        // than tripping the size guard.
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let mut bytes = std::fs::read(&data_path).expect("read data");
        let len_before = bytes.len() as u64;
        let inflated = len_before as u32;
        bytes[DATA_HEADER_BYTES..DATA_HEADER_BYTES + 4].copy_from_slice(&inflated.to_le_bytes());
        std::fs::write(&data_path, &bytes).expect("write data");

        let result = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone());
        assert!(
            matches!(result, Err(super::PackError::EpochLoad(_))),
            "expected EpochLoad, got {result:?}"
        );
        let len_after = std::fs::metadata(&data_path).expect("metadata").len();
        assert_eq!(len_before, len_after, "failed open must leave the data file untouched");
    }

    /// R2 regression: zeroing the epoch meta's 4-byte length prefix on an *occupied* pack must not
    /// be mistaken for a header-only file and re-initialized -- that would silently erase the meta
    /// payload and every committed output. `open_append` must fail closed (like
    /// `open_append_exists` and the torn-prefix path) and leave the data untouched. The
    /// existing meta-corruption tests use a damaged payload or an inflated, *nonzero* prefix,
    /// so they take the rejecting `if` branch and miss this zeroed-prefix `else`-branch case.
    #[tokio::test]
    async fn test_zero_meta_length_preserves_existing_outputs() {
        use std::io::{Seek as _, SeekFrom, Write as _};

        let temp_dir = TempDir::with_prefix("test_cp_zero_meta_len").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        // All three outputs + meta + clean-close sentinel; must survive the rejected open.
        let committed_len = std::fs::metadata(&data_path).expect("metadata").len();

        // Zero ONLY the meta record's 4-byte length prefix at DATA_HEADER_BYTES, leaving the meta
        // payload, all outputs, the indexes, and the clean-close sentinel intact.
        // `record_present_at` now reads the prefix as empty even though the pack is fully
        // occupied.
        {
            let mut f =
                OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.seek(SeekFrom::Start(DATA_HEADER_BYTES as u64)).expect("seek");
            f.write_all(&[0u8; 4]).expect("zero the meta length prefix");
            f.sync_all().expect("sync");
        }

        // Must reject (not re-initialize), and must leave the occupied data untouched.
        let res =
            ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), committee.clone());
        assert!(
            matches!(res, Err(super::PackError::EpochLoad(_))),
            "a zeroed meta length prefix over committed data must reject, got {res:?}"
        );
        assert_eq!(
            std::fs::metadata(&data_path).expect("metadata").len(),
            committed_len,
            "the rejected open must not truncate the occupied pack (outputs preserved)"
        );
    }

    /// An unclean stop while an epoch's first output is in flight can leave the position index
    /// holding that output's lone entry while the data log ends at the epoch meta or inside the
    /// output. Recovery rebuilds the index from the data log, so the lone entry must not survive
    /// any of these shapes: the pack reports `start - 1` as its latest number, has no latest
    /// header, and accepts the output again.
    #[tokio::test]
    async fn test_recover_drops_lone_index_entry_for_torn_first_output() {
        use crate::{
            archive::{
                data_file::SENTINEL_LEN, pack::DataHeader, position_index::index::PositionIndex,
            },
            consensus_pack::IndexPositions,
        };
        use std::io::Write as _;

        /// Where the data log ends relative to output 1 when the pack reopens.
        #[derive(Debug, Clone, Copy)]
        enum TornFirstOutput {
            /// Cut back to the end of the epoch meta after a clean close.
            CutToMeta,
            /// Cut one byte short of the output's end after a clean close.
            CutInsideOutput,
            /// A power loss before the output's persist: the index entry reached disk and the
            /// output's data did not.
            PowerLoss,
        }

        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let output =
            make_test_output(&committee, 0, chain.clone(), 1, ConsensusHeader::default().digest());

        for case in [
            TornFirstOutput::CutToMeta,
            TornFirstOutput::CutInsideOutput,
            TornFirstOutput::PowerLoss,
        ] {
            let temp_dir = TempDir::with_prefix("test_cp_lone_torn_entry").expect("temp dir");
            let epoch_dir = temp_dir.path().join("epoch-0");
            let data_path = epoch_dir.join(Inner::DATA_NAME);
            // lengths come from the pack's logical end: while a pack is open the physical length
            // is the mmap capacity
            let (meta_end, output_end) = match case {
                TornFirstOutput::CutToMeta | TornFirstOutput::CutInsideOutput => {
                    let pack = ConsensusPack::open_append(
                        temp_dir.path(),
                        previous_epoch.clone(),
                        committee.clone(),
                    )
                    .expect("open pack");
                    pack.persist().await.expect("persist meta");
                    let meta_end = pack.data_file_len().await.expect("meta end");
                    pack.save_consensus_output(output.clone()).await.expect("save output");
                    let output_end = pack.data_file_len().await.expect("output end");
                    pack.persist().await.expect("persist output");
                    pack.close().await;
                    // a clean close trims the log to its logical end plus the clean-close sentinel
                    let full_len = std::fs::metadata(&data_path).expect("metadata").len();
                    assert_eq!(full_len, output_end + SENTINEL_LEN, "{case:?}: sealed log length");
                    let cut_len = if matches!(case, TornFirstOutput::CutToMeta) {
                        meta_end
                    } else {
                        full_len - SENTINEL_LEN - 1
                    };
                    let f = OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(&data_path)
                        .expect("open data");
                    f.set_len(cut_len).expect("truncate");
                    (meta_end, output_end)
                }
                TornFirstOutput::PowerLoss => {
                    let mut inner = Inner::open_append(
                        temp_dir.path(),
                        &previous_epoch,
                        committee.clone(),
                        PACK_VERSION,
                    )
                    .expect("open_append inner");
                    inner.persist().expect("persist meta");
                    let meta_end = inner.data.file_len();
                    inner.save_consensus_output(&output).expect("save output");
                    let output_end = inner.data.file_len();
                    // the process dies before the output's persist and before any clean close
                    std::mem::forget(inner);
                    // writeback order is arbitrary, so the index page can reach disk while the
                    // output's data pages do not
                    let mut f = OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(&data_path)
                        .expect("open data");
                    f.seek(SeekFrom::Start(meta_end)).expect("seek");
                    f.write_all(&vec![0u8; (output_end - meta_end) as usize])
                        .expect("zero the output");
                    (meta_end, output_end)
                }
            };

            // the on-disk index holds exactly the lone entry for output 1. zero padding past an
            // unsealed index decodes as zero entries, which never point past the meta.
            let header =
                DataHeader::load_header(&mut File::open(&data_path).expect("open data"), 0)
                    .expect("data header");
            let pdx_path =
                epoch_dir.join(Inner::CONSENSUS_POS_NAME).join(Inner::CONSENSUS_POS_FILE);
            let entries: Vec<_> = PositionIndex::<IndexPositions>::raw_entries(&pdx_path, &header)
                .expect("read the position index")
                .into_iter()
                .filter(|p| p.consensus_header >= meta_end)
                .map(|p| (p.consensus_header, p.output_start, p.output_end))
                .collect();
            assert_eq!(
                entries,
                vec![(meta_end, meta_end, output_end)],
                "{case:?}: the lone index entry must be on disk before the reopen"
            );

            let pack = ConsensusPack::open_append_exists(temp_dir.path(), 0)
                .unwrap_or_else(|e| panic!("{case:?}: the open must recover the pack: {e:?}"));
            // epoch 0 starts at number 1, so a pack without outputs reports 0
            assert_eq!(
                pack.latest_consensus_number().await.expect("latest number"),
                0,
                "{case:?}: the lone torn index entry must be dropped"
            );
            let latest = pack.latest_consensus_header().await;
            assert!(matches!(latest, Ok(None)), "{case:?}: expected Ok(None), got {latest:?}");
            assert_eq!(
                pack.data_file_len().await.expect("data len"),
                meta_end,
                "{case:?}: recovery must rewind the log to the meta"
            );
            pack.save_consensus_output(output.clone())
                .await
                .unwrap_or_else(|e| panic!("{case:?}: the dropped output must be accepted: {e:?}"));
            pack.persist().await.expect("persist after recovery");
            pack.close().await;

            let pack = ConsensusPack::open_append_exists(temp_dir.path(), 0)
                .unwrap_or_else(|e| panic!("{case:?}: reopen after the save: {e:?}"));
            assert_eq!(
                pack.latest_consensus_number().await.expect("latest number"),
                1,
                "{case:?}: the saved output is the new tail"
            );
            let latest =
                pack.latest_consensus_header().await.expect("read latest").expect("latest header");
            assert_eq!(latest.number, 1, "{case:?}: latest header number");
            assert_eq!(
                pack.data_file_len().await.expect("data len"),
                output_end,
                "{case:?}: exactly one copy of output 1 follows the meta"
            );
            pack.close().await;
        }
    }

    /// The header-only branch reinitializes the digest index lengths: the data file is rolled back
    /// to exactly `DATA_HEADER_BYTES` while the digest indexes keep their larger pre-damage length.
    /// That branch writes a fresh meta, so it needs the index length reinitialized -- without
    /// `recover_pack` re-stamping `set_data_file_length`, recovery cuts the new meta down to the
    /// stale length and hands back a live pack whose first record is torn.
    #[tokio::test]
    async fn test_header_only_reinitializes_index_lengths_for_a_longer_meta() {
        let temp_dir = TempDir::with_prefix("test_cp_header_only_longer").expect("temp dir");
        let small = CommitteeFixture::builder(MemDatabase::default)
            .committee_size(NonZeroUsize::new(4).expect("nonzero"))
            .build();
        let small_committee = small.committee();
        let prev_small = test_previous_epoch(&small_committee);

        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                prev_small.clone(),
                small_committee.clone(),
            )
            .expect("open pack");
            pack.persist().await.expect("persist");
        }

        // Roll the data file back to exactly the header, leaving the digest indexes synced to
        // the pre-damage length.  This lands in the header-only branch, not the tear heal.
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let small_len = std::fs::metadata(&data_path).expect("metadata").len();
        {
            let f = OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.set_len(DATA_HEADER_BYTES as u64).expect("truncate");
        }

        let big = CommitteeFixture::builder(MemDatabase::default)
            .committee_size(NonZeroUsize::new(10).expect("nonzero"))
            .build();
        let big_committee = big.committee();
        let prev_big = test_previous_epoch(&big_committee);
        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                prev_big.clone(),
                big_committee.clone(),
            )
            .expect("header-only reopen with a longer meta");
            pack.persist().await.expect("persist after reopen");
        }

        let healed_len = std::fs::metadata(&data_path).expect("metadata").len();
        assert!(
            healed_len > small_len,
            "rewritten meta ({healed_len}) was cut back to the stale index length ({small_len})"
        );
        ConsensusPack::open_static(temp_dir.path(), 0)
            .expect("pack must open read-only with a readable meta");
    }

    /// A torn *tail* on a pack whose meta is intact is the one recovery path the
    /// `wrote_fresh_meta` guard never touches: `open_append` reads a valid first record
    /// (`have_pack == true`, `wrote_fresh_meta == false`), so the guard at the top of the open
    /// does not fire and the only thing that reconciles the digest indexes' tracked
    /// `data_file_length` down to the truncated log is `recover_pack`'s `set_data_file_length`
    /// re-stamp after replay.  Delete that re-stamp and `files_consistent` fails on the next open,
    /// so this pins it directly -- unlike the longer-meta heals above, which `recover_pack` would
    /// still fix even with the guard removed.
    #[tokio::test]
    async fn test_recover_pack_restamps_index_length_on_a_torn_tail() {
        let temp_dir = TempDir::with_prefix("test_cp_torn_tail_restamp").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack(&temp_dir, &committee, &chain, &previous_epoch, 3).await;

        // End of output 2 is the last self-consistent point once output 3 is torn.
        let output2_end = {
            let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("open static");
            pack.consensus_output_end(2).await.expect("output 2 end")
        };
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let full_len = std::fs::metadata(&data_path).expect("metadata").len();
        assert!(full_len > output2_end, "output 3 must extend past output 2");

        // Tear output 3 mid-record, a few bytes past output 2's end.  The digest indexes still
        // track `full_len`, so recovery is forced to rebuild -- but the meta stays intact, so the
        // wrote_fresh_meta guard does not fire and only `recover_pack` can re-stamp the length.
        {
            let f = OpenOptions::new().read(true).write(true).open(&data_path).expect("open data");
            f.set_len(output2_end + 4).expect("truncate");
        }

        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("torn tail with an intact meta must recover");
            pack.persist().await.expect("persist after recovery");
        }

        // recover_pack dropped the torn output 3 and re-stamped the tracked length to the last
        // complete output, so the logical data ends at output 2; the clean close then re-appends
        // the 8-byte sentinel.
        let recovered_len = std::fs::metadata(&data_path).expect("metadata").len();
        assert_eq!(
            recovered_len,
            output2_end + crate::archive::data_file::SENTINEL_LEN,
            "recovery must trim the torn tail back to the last complete output"
        );

        // `open_static` runs `files_consistent`, whose exact-equality check (`data_file_length`
        // == `file_len`) only holds if `recover_pack` re-stamped the shortened length onto the
        // rebuilt indexes.  Output 2 must survive; the torn output 3 must be gone.
        let pack = ConsensusPack::open_static(temp_dir.path(), 0)
            .expect("recovered pack must pass files_consistent and open read-only");
        assert_eq!(
            pack.get_consensus_output(2).await.expect("output 2 survives").number(),
            2,
            "the last complete output must read back after recovery"
        );
        assert!(
            pack.get_consensus_output(3).await.is_err(),
            "the torn output 3 must not be readable after recovery"
        );
    }

    /// The other half of the narrowing: an empty position index alone is not licence to
    /// truncate.  This meta record is whole on disk and merely fails its crc, which is
    /// corruption at rest rather than an interrupted append, so `open_append` must fail closed
    /// even though nothing is indexed behind it.
    #[tokio::test]
    async fn test_open_append_rejects_corrupt_first_record_without_outputs() {
        let temp_dir = TempDir::with_prefix("test_cp_corrupt_no_data").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("open pack");
            pack.persist().await.expect("persist");
        }

        // Flip a byte inside the meta value.  The record is complete -- size prefix and crc
        // suffix are both present -- so this reads as corruption, not as a tear.
        let data_path = temp_dir.path().join("epoch-0").join(Inner::DATA_NAME);
        let mut bytes = std::fs::read(&data_path).expect("read data");
        bytes[DATA_HEADER_BYTES + 6] ^= 0xff;
        std::fs::write(&data_path, &bytes).expect("write data");
        let len_before = bytes.len() as u64;

        let result = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone());
        assert!(
            matches!(result, Err(super::PackError::EpochLoad(_))),
            "expected EpochLoad, got {result:?}"
        );
        let len_after = std::fs::metadata(&data_path).expect("metadata").len();
        assert_eq!(len_before, len_after, "failed open must leave the data file untouched");
    }

    /// The crash window "data header written, meta never appended" must stay recoverable:
    /// `open_append` on a header-only data file appends the meta and the pack works from
    /// then on.
    #[tokio::test]
    async fn test_open_append_appends_meta_to_header_only_file() {
        let temp_dir = TempDir::with_prefix("test_cp_header_only").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // Write only the data header, the state a crash right after pack creation leaves.
        let base_dir = temp_dir.path().join("epoch-0");
        std::fs::create_dir_all(&base_dir).expect("create epoch dir");
        let data_path = base_dir.join(Inner::DATA_NAME);
        {
            let raw: Pack<PackRecord> =
                Pack::open(&data_path, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("raw pack");
            raw.commit().expect("commit header");
        }
        assert_eq!(
            std::fs::metadata(&data_path).expect("metadata").len(),
            DATA_HEADER_BYTES as u64 + crate::archive::data_file::SENTINEL_LEN,
            "setup must produce a header-only data file (plus the clean-close sentinel)"
        );

        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("open append on header-only file");
            let parent = ConsensusHeader::default().digest();
            let output = make_test_output(&committee, 0, chain.clone(), 1, parent);
            pack.save_consensus_output(output).await.unwrap();
            pack.persist().await.expect("persist");
        }
        assert!(
            std::fs::metadata(&data_path).expect("metadata").len() > DATA_HEADER_BYTES as u64,
            "meta must have been appended"
        );

        // Reopening finds the appended meta and compares clean: recovering the crash window
        // is idempotent.
        {
            let pack =
                ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee.clone())
                    .expect("reopen append");
            assert!(pack.get_consensus_output(1).await.is_ok());
            pack.persist().await.expect("persist after reopen");
        }

        // The append reopen heals through `recover_pack`; `open_static` is the door that runs
        // `files_consistent`, so a read-only reopen pins the recovered pack for read-only
        // consumers too.
        let pack = ConsensusPack::open_static(temp_dir.path(), 0)
            .expect("open static after header-only recovery");
        let output = pack
            .get_consensus_output(1)
            .await
            .expect("recovered output reads back through the static path");
        assert_eq!(output.number(), 1, "static read must return the recovered output");
    }

    /// The header-only recovery must also handle a *padded* header-only file: a crash right after
    /// pack creation can leave the data file grown to its mmap capacity (zero-padded past the
    /// 28-byte header) with no clean-close sentinel -- unlike the exactly-header-sized file the
    /// sibling test uses. `open_append` must roll the logical end back to the header (via
    /// `rewind_to`) and append the meta, rather than mistake the padding for a torn record. This is
    /// the only test that reaches the `pack_len > DATA_HEADER_BYTES` trim in the header-only
    /// branch.
    #[tokio::test]
    async fn test_open_append_recovers_padded_header_only_file() {
        let temp_dir = TempDir::with_prefix("test_cp_padded_header_only").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // Write the data header, then LEAK the pack (skip the clean-close Drop) so the file keeps
        // its mmap capacity padding and gets no sentinel -- the on-disk shape of a crash between
        // the header write and the first (meta) append.
        let base_dir = temp_dir.path().join("epoch-0");
        std::fs::create_dir_all(&base_dir).expect("create epoch dir");
        let data_path = base_dir.join(Inner::DATA_NAME);
        {
            let raw: Pack<PackRecord> =
                Pack::open(&data_path, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("raw pack");
            raw.commit().expect("commit header");
            std::mem::forget(raw); // no clean close: no truncate, no sentinel
        }
        let padded_len = std::fs::metadata(&data_path).expect("metadata").len();
        assert!(
            padded_len > DATA_HEADER_BYTES as u64 + crate::archive::data_file::SENTINEL_LEN,
            "setup must leave a padded, unsentineled header-only file (got {padded_len} bytes)"
        );

        // open_append must reach the header-only branch, roll the padding back, and append the
        // meta.
        {
            let pack = ConsensusPack::open_append(
                temp_dir.path(),
                previous_epoch.clone(),
                committee.clone(),
            )
            .expect("padded header-only file must recover");
            let parent = ConsensusHeader::default().digest();
            let output = make_test_output(&committee, 0, chain.clone(), 1, parent);
            pack.save_consensus_output(output).await.unwrap();
            pack.persist().await.expect("persist");
        }

        // Reopen read-only: the meta + output are durable and consistent.
        let pack =
            ConsensusPack::open_static(temp_dir.path(), 0).expect("open static after recovery");
        assert_eq!(
            pack.get_consensus_output(1).await.expect("recovered output").number(),
            1,
            "static read must return the recovered output",
        );
    }

    /// `verify_epoch_meta` committee linkage across the shapes a mid-epoch on-chain ejection
    /// (governance `burn` / slash-to-zero) produces. The committee check is set-based
    /// (`BTreeSet`), so the stored order of `next_committee` must not matter — only shrinking
    /// or growing the set does.
    #[test]
    fn test_verify_epoch_meta_across_ejection_shapes() {
        use std::collections::BTreeMap;

        use rand::{rngs::StdRng, SeedableRng as _};
        use tn_types::{Address, Authority, BlsKeypair, BlsPublicKey, ConsensusNumHash, Epoch};

        use crate::consensus_pack::{verify_epoch_meta, EpochMeta, PackError};

        let mut rng = StdRng::seed_from_u64(0xE2EC7);
        let keypairs: Vec<BlsKeypair> = (0..5).map(|_| BlsKeypair::generate(&mut rng)).collect();
        let keys: Vec<BlsPublicKey> = keypairs.iter().map(|kp| *kp.public()).collect();

        let build_committee = |members: &[BlsPublicKey], epoch: Epoch| {
            let authorities = members
                .iter()
                .enumerate()
                .map(|(i, k)| (*k, Authority::new_for_test(*k, Address::repeat_byte(i as u8 + 1))))
                .collect::<BTreeMap<_, _>>();
            Committee::new_for_test(authorities, epoch, BTreeMap::default())
        };

        let meta_for = |epoch: Epoch, committee: &Committee, prev: &EpochRecord| EpochMeta {
            epoch,
            committee: committee.clone(),
            start_consensus_number: prev.final_consensus.number + 1,
            genesis_exec_state: prev.final_state,
            genesis_consensus: prev.final_consensus,
        };

        // Swap-and-pop ejection of keys[2] out of the five-member committee.
        let survivors = vec![keys[0], keys[1], keys[4], keys[3]];
        let committee5 = build_committee(&keys, 1);
        let committee4 = build_committee(&survivors, 1);

        // rec0: pre-ejection record. `next_committee` is deliberately stored in reversed
        // order to pin that the comparison is order-insensitive.
        let mut next0 = keys.clone();
        next0.reverse();
        let rec0 = EpochRecord {
            epoch: 0,
            committee: keys.clone(),
            next_committee: next0,
            final_consensus: ConsensusNumHash::new(10, ConsensusHeaderDigest::default()),
            ..Default::default()
        };

        // Full record committee vs full meta committee (any order) → Ok.
        verify_epoch_meta(1, &rec0, &meta_for(1, &committee5, &rec0))
            .expect("full vs full must verify");

        // Full record vs shrunken meta → Err: the meta was rebuilt from a post-ejection
        // chain read while the record predates the burn.
        let err = verify_epoch_meta(1, &rec0, &meta_for(1, &committee4, &rec0))
            .expect_err("full vs shrunken must fail");
        assert!(matches!(err, PackError::InvalidEpoch(1, _)), "got {err:?}");

        // rec1: the ejection epoch's record — committee and next committee both shrunken.
        let rec1 = EpochRecord {
            epoch: 1,
            committee: survivors.clone(),
            next_committee: survivors.clone(),
            parent_hash: rec0.digest(),
            final_consensus: ConsensusNumHash::new(20, ConsensusHeaderDigest::default()),
            ..Default::default()
        };
        let committee4_next = committee4.advance_epoch_for_test(2);
        let committee5_next = committee5.advance_epoch_for_test(2);

        // Shrunken record vs shrunken meta → Ok: the epoch after the ejection opens cleanly.
        verify_epoch_meta(2, &rec1, &meta_for(2, &committee4_next, &rec1))
            .expect("shrunken vs shrunken must verify");

        // Shrunken record vs full meta → Err: a committee cannot silently grow back.
        let err = verify_epoch_meta(2, &rec1, &meta_for(2, &committee5_next, &rec1))
            .expect_err("shrunken vs full must fail");
        assert!(matches!(err, PackError::InvalidEpoch(2, _)), "got {err:?}");
    }

    /// `verify_epoch_meta` links a pack to the record of the epoch right before it. Given another
    /// epoch's record, it refuses even a meta that agrees with that record on every field, as the
    /// caller's mismatch (`LocalEpochMismatch`), not the sender's.
    #[test]
    fn test_verify_epoch_meta_requires_the_previous_epochs_record() {
        use crate::consensus_pack::{verify_epoch_meta, EpochMeta, PackError};

        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let rec0 = EpochRecord {
            epoch: 0,
            committee: committee.bls_keys().iter().copied().collect(),
            next_committee: committee.bls_keys().iter().copied().collect(),
            final_consensus: ConsensusNumHash::new(10, ConsensusHeaderDigest::default()),
            ..Default::default()
        };
        let meta_for = |epoch: Epoch| EpochMeta {
            epoch,
            committee: committee.advance_epoch_for_test(epoch),
            start_consensus_number: rec0.final_consensus.number + 1,
            genesis_exec_state: rec0.final_state,
            genesis_consensus: rec0.final_consensus,
        };

        verify_epoch_meta(1, &rec0, &meta_for(1)).expect("the next epoch links to its record");
        let err = verify_epoch_meta(2, &rec0, &meta_for(2))
            .expect_err("epoch 0's record is not the one before epoch 2");
        assert!(matches!(err, PackError::LocalEpochMismatch { local: 0, found: 2 }), "got {err:?}");
    }

    /// `verify_epoch_meta` pins the [`EpochMeta`]'s embedded committee to the record's own epoch.
    ///
    /// The committee's epoch is what selects its bcs layout, so a meta whose outer epoch and
    /// committee epoch disagree carries a committee decoded under a layout that record does not
    /// select — while `epoch_meta.epoch` and `epoch_meta.committee` are used downstream as if they
    /// agreed. Every other check here is satisfied (identical key set, matching start number and
    /// genesis links), so only the committee-epoch check can reject these metas, and the error text
    /// is asserted to prove it is the arm that fired.
    #[test]
    fn test_verify_epoch_meta_rejects_committee_epoch_mismatch() {
        use std::collections::BTreeMap;

        use rand::{rngs::StdRng, SeedableRng as _};
        use tn_types::{Address, Authority, BlsKeypair, BlsPublicKey};

        use crate::consensus_pack::{verify_epoch_meta, EpochMeta, PackError};

        let mut rng = StdRng::seed_from_u64(0xC0FFEE);
        let keys: Vec<BlsPublicKey> =
            (0..3).map(|_| *BlsKeypair::generate(&mut rng).public()).collect();
        let authorities = keys
            .iter()
            .enumerate()
            .map(|(i, k)| (*k, Authority::new_for_test(*k, Address::repeat_byte(i as u8 + 1))))
            .collect::<BTreeMap<_, _>>();
        let committee = Committee::new_for_test(authorities, 1, BTreeMap::default());

        let previous = EpochRecord {
            epoch: 0,
            committee: keys.clone(),
            next_committee: keys.clone(),
            final_consensus: ConsensusNumHash::new(77, ConsensusHeaderDigest::default()),
            ..Default::default()
        };
        let meta_with = |committee: Committee| EpochMeta {
            epoch: 1,
            committee,
            start_consensus_number: previous.final_consensus.number + 1,
            genesis_exec_state: previous.final_state,
            genesis_consensus: previous.final_consensus,
        };

        // A committee carrying the record's own epoch verifies.
        verify_epoch_meta(1, &previous, &meta_with(committee.clone()))
            .expect("a committee at the record's epoch must verify");

        // A committee from either side of the record's epoch does not, even though its key set is
        // the one the previous record hands off to.
        for committee_epoch in [0, 2] {
            let meta = meta_with(committee.advance_epoch_for_test(committee_epoch));
            let Err(err) = verify_epoch_meta(1, &previous, &meta) else {
                panic!("committee epoch {committee_epoch} must not verify in an epoch-1 record")
            };
            assert!(
                matches!(err, PackError::InvalidEpoch(1, _)),
                "committee epoch {committee_epoch}: got {err:?}"
            );
            assert!(
                err.to_string().contains(&format!("committee is for epoch {committee_epoch}")),
                "committee epoch {committee_epoch}: a different check rejected this meta: {err}"
            );
        }
    }

    /// An epoch-1 committee and the epoch-0 record that hands off to it, with non-default genesis
    /// links so every authenticated [`EpochMeta`] field has a value to drift from.
    fn open_append_meta_fixture() -> (Committee, EpochRecord) {
        use std::collections::BTreeMap;

        use rand::{rngs::StdRng, SeedableRng as _};
        use tn_types::{Address, Authority, BlockNumHash, BlsKeypair, BlsPublicKey};

        let mut rng = StdRng::seed_from_u64(0x0BE7A);
        let keys: Vec<BlsPublicKey> =
            (0..4).map(|_| *BlsKeypair::generate(&mut rng).public()).collect();
        let authorities = keys
            .iter()
            .enumerate()
            .map(|(i, k)| (*k, Authority::new_for_test(*k, Address::repeat_byte(i as u8 + 1))))
            .collect::<BTreeMap<_, _>>();
        let committee = Committee::new_for_test(authorities, 1, BTreeMap::default());
        let previous = EpochRecord {
            epoch: 0,
            committee: keys.clone(),
            next_committee: keys,
            final_state: BlockNumHash::new(42, BlockHash::repeat_byte(0x42)),
            final_consensus: ConsensusNumHash::new(10, ConsensusHeaderDigest::default()),
            ..Default::default()
        };
        (committee, previous)
    }

    /// The meta `Inner::open_append` derives for `committee`'s epoch from the `previous` record:
    /// the first record of a pack this node creates, and what a reopen compares the on-disk meta
    /// against.
    fn derived_epoch_meta(committee: &Committee, previous: &EpochRecord) -> EpochMeta {
        let epoch = committee.epoch();
        EpochMeta {
            epoch,
            committee: committee.clone(),
            start_consensus_number: epoch_start_consensus_number(epoch, previous),
            genesis_exec_state: previous.final_state,
            genesis_consensus: previous.final_consensus,
        }
    }

    /// `committee` with fields outside its BLS key set changed: every execution address and, where
    /// the multi-worker fork is active for its epoch, the worker count. A pack imported from a peer
    /// can carry such a committee, because import authenticates only the key set. Before the fork
    /// (adiri builds) the committee layout encodes a single worker, so only the addresses drift.
    fn with_unauthenticated_drift(committee: &Committee) -> Committee {
        use tn_types::{forks::multi_workers_fork_active, Address, Authority};

        let authorities = committee
            .authorities()
            .into_iter()
            .map(|authority| {
                let key = *authority.protocol_key();
                (key, Authority::new_for_test(key, Address::repeat_byte(0xEE)))
            })
            .collect();
        // the pre-fork layout refuses to encode any worker count but one
        let added = if multi_workers_fork_active(committee.epoch()) { 2 } else { 0 };
        let workers = NonZeroUsize::new(committee.number_of_workers() + added)
            .expect("a positive worker count");
        let drifted =
            Committee::new_for_test(authorities, committee.epoch(), committee.bootstrap_servers())
                .with_num_workers(workers);
        assert_eq!(drifted.bls_keys(), committee.bls_keys(), "drift must keep the BLS key set");
        assert_ne!(&drifted, committee, "drift must change the committee");
        drifted
    }

    /// Writes `meta` as the only record of a fresh data file for `epoch` under `dir`, standing in
    /// for a pack whose meta this node did not write itself (an import), and returns the data
    /// file's path. `epoch` places and stamps the file, so `meta` may claim a different one.
    fn write_epoch_meta_by_hand(dir: &Path, epoch: Epoch, meta: &EpochMeta) -> std::path::PathBuf {
        let epoch_dir = dir.join(format!("epoch-{epoch}"));
        std::fs::create_dir_all(&epoch_dir).expect("create epoch dir");
        let data_path = epoch_dir.join(Inner::DATA_NAME);
        let mut pack: Pack<PackRecord> =
            Pack::open(&data_path, epoch as u64, false, PackCompression::ZStd, PACK_VERSION)
                .expect("open data file");
        pack.append(&PackRecord::EpochMeta(meta.clone())).expect("append meta");
        pack.commit().expect("commit meta");
        data_path
    }

    /// Reads the epoch meta at the head of the data file at `data_path`.
    fn read_epoch_meta(data_path: &Path, epoch: Epoch) -> EpochMeta {
        let pack: Pack<PackRecord> =
            Pack::open(data_path, epoch as u64, true, PackCompression::ZStd, PACK_VERSION)
                .expect("open data file read-only");
        pack.fetch(DATA_HEADER_BYTES as u64)
            .expect("fetch the first record")
            .into_epoch()
            .expect("the first record is the epoch meta")
    }

    /// `open_append` reopens an epoch whose on-disk meta matches the chain-derived meta on every
    /// field import authenticates but carries a committee that differs outside its key set, as a
    /// pack imported from a peer can. The pack carries the chain-derived committee and the on-disk
    /// meta stays as it was.
    #[tokio::test]
    async fn test_open_append_accepts_unauthenticated_committee_drift() {
        use crate::consensus_pack::verify_epoch_meta;

        let temp_dir = TempDir::with_prefix("test_cp_meta_unauth_drift").expect("temp dir");
        let (committee, previous) = open_append_meta_fixture();
        let on_disk = EpochMeta {
            committee: with_unauthenticated_drift(&committee),
            ..derived_epoch_meta(&committee, &previous)
        };
        verify_epoch_meta(1, &previous, &on_disk).expect("import must accept the drifted meta");
        let data_path = write_epoch_meta_by_hand(temp_dir.path(), 1, &on_disk);

        let pack = ConsensusPack::open_append(temp_dir.path(), previous, committee.clone())
            .expect("a committee drifted outside its BLS key set must not refuse the reopen");
        assert_eq!(pack.committee(), &committee, "the pack must carry the chain-derived committee");
        pack.close().await;

        assert_eq!(
            read_epoch_meta(&data_path, 1),
            on_disk,
            "the reopen must not rewrite the on-disk meta"
        );
    }

    /// `Inner::open_append` over an on-disk meta drifted outside the authenticated fields keeps
    /// the meta it derives from the chain, not the one it read. The [`ConsensusPack`] wrapper
    /// stores the caller's committee either way, so only the inner meta shows which one was kept.
    #[test]
    fn test_inner_open_append_keeps_chain_derived_meta() {
        let temp_dir = TempDir::with_prefix("test_cp_meta_inner_keeps").expect("temp dir");
        let (committee, previous) = open_append_meta_fixture();
        let derived = derived_epoch_meta(&committee, &previous);
        let on_disk =
            EpochMeta { committee: with_unauthenticated_drift(&committee), ..derived.clone() };
        write_epoch_meta_by_hand(temp_dir.path(), 1, &on_disk);

        let inner = Inner::open_append(temp_dir.path(), &previous, committee, PACK_VERSION)
            .expect("a committee drifted outside its BLS key set must not refuse the reopen");
        assert_eq!(inner.epoch_meta, derived, "the open must keep the chain-derived meta");
        assert_ne!(inner.epoch_meta, on_disk, "the on-disk meta must not replace it");
    }

    /// `open_append` refuses to reopen an epoch whose on-disk meta differs from the chain-derived
    /// meta on any field import authenticates. The error names the differing field, and the
    /// refusal comes before any write: the epoch directory is left byte for byte as it was.
    #[tokio::test]
    async fn test_open_append_rejects_authenticated_meta_drift() {
        use std::collections::BTreeMap;

        use tn_types::BlockNumHash;

        use crate::consensus_pack::PackError;

        let (committee, previous) = open_append_meta_fixture();
        let local = derived_epoch_meta(&committee, &previous);
        let one_dropped = Committee::new_for_test(
            committee.authorities().into_iter().skip(1).map(|a| (*a.protocol_key(), a)).collect(),
            committee.epoch(),
            BTreeMap::default(),
        );
        let drifts = [
            ("epoch", EpochMeta { epoch: 2, ..local.clone() }),
            (
                "committee epoch",
                EpochMeta { committee: committee.advance_epoch_for_test(2), ..local.clone() },
            ),
            ("committee bls keys", EpochMeta { committee: one_dropped, ..local.clone() }),
            (
                "genesis_consensus",
                EpochMeta {
                    genesis_consensus: ConsensusNumHash::new(
                        local.genesis_consensus.number,
                        ConsensusHeader::default().digest(),
                    ),
                    ..local.clone()
                },
            ),
            (
                "start_consensus_number",
                EpochMeta {
                    start_consensus_number: local.start_consensus_number + 1,
                    ..local.clone()
                },
            ),
            (
                "genesis_exec_state",
                EpochMeta {
                    genesis_exec_state: BlockNumHash::new(
                        local.genesis_exec_state.number,
                        BlockHash::repeat_byte(0x24),
                    ),
                    ..local.clone()
                },
            ),
        ];
        // every entry of the epoch directory, with each file's bytes
        let snapshot = |dir: &Path| {
            std::fs::read_dir(dir)
                .expect("read epoch dir")
                .map(|entry| {
                    let path = entry.expect("epoch dir entry").path();
                    let bytes = path.is_file().then(|| std::fs::read(&path).expect("read file"));
                    (path, bytes)
                })
                .collect::<BTreeMap<_, _>>()
        };

        for (field, on_disk) in drifts {
            assert_ne!(on_disk, local, "{field}: the case must drift");
            let temp_dir = TempDir::with_prefix("test_cp_meta_auth_drift").expect("temp dir");
            let data_path = write_epoch_meta_by_hand(temp_dir.path(), 1, &on_disk);
            let epoch_dir = data_path.parent().expect("data file is in its epoch dir");
            let before = snapshot(epoch_dir);

            let Err(err) =
                ConsensusPack::open_append(temp_dir.path(), previous.clone(), committee.clone())
            else {
                panic!("{field}: a drifted authenticated field must refuse the reopen")
            };
            let PackError::InvalidEpoch(1, msg) = &err else {
                panic!("{field}: expected InvalidEpoch(1, _), got {err:?}")
            };
            assert!(
                msg.starts_with(&format!("open append has unexpected meta data: {field}:")),
                "{field}: the error must name the field: {msg}"
            );
            assert_eq!(
                snapshot(epoch_dir),
                before,
                "{field}: a refused reopen must leave the epoch directory unchanged"
            );
        }
    }

    /// Over the ejection shapes of `test_verify_epoch_meta_across_ejection_shapes`, `open_append`'s
    /// reopen check accepts an imported meta exactly when `verify_epoch_meta` does, for a node
    /// whose chain-derived committee holds the key set import authenticates against
    /// (`previous.next_committee`) but different addresses (and, past the multi-worker fork,
    /// worker count). Two shapes are accepted and two refused, so it fails if
    /// `authenticated_mismatch` compares a field import does not authenticate or stops comparing
    /// the key set.
    #[test]
    fn test_open_append_check_is_implied_by_verify_epoch_meta() {
        use std::collections::BTreeMap;

        use rand::{rngs::StdRng, SeedableRng as _};
        use tn_types::{Address, Authority, BlsKeypair, BlsPublicKey};

        use crate::consensus_pack::verify_epoch_meta;

        let mut rng = StdRng::seed_from_u64(0xE2EC7);
        let keys: Vec<BlsPublicKey> =
            (0..5).map(|_| *BlsKeypair::generate(&mut rng).public()).collect();
        let build_committee = |members: &[BlsPublicKey], epoch: Epoch| {
            let authorities = members
                .iter()
                .enumerate()
                .map(|(i, k)| (*k, Authority::new_for_test(*k, Address::repeat_byte(i as u8 + 1))))
                .collect::<BTreeMap<_, _>>();
            Committee::new_for_test(authorities, epoch, BTreeMap::default())
        };

        // swap-and-pop ejection of keys[2]: rec0 predates it (next committee stored in reverse
        // order), rec1 is the ejection epoch's record
        let survivors = vec![keys[0], keys[1], keys[4], keys[3]];
        let mut next0 = keys.clone();
        next0.reverse();
        let rec0 = EpochRecord {
            epoch: 0,
            committee: keys.clone(),
            next_committee: next0,
            final_consensus: ConsensusNumHash::new(10, ConsensusHeaderDigest::default()),
            ..Default::default()
        };
        let rec1 = EpochRecord {
            epoch: 1,
            committee: survivors.clone(),
            next_committee: survivors.clone(),
            final_consensus: ConsensusNumHash::new(20, ConsensusHeaderDigest::default()),
            ..Default::default()
        };
        let shapes = [
            (&rec0, build_committee(&keys, 1)),
            (&rec0, build_committee(&survivors, 1)),
            (&rec1, build_committee(&survivors, 2)),
            (&rec1, build_committee(&keys, 2)),
        ];

        let mut accepted = 0;
        for (previous, imported_committee) in shapes {
            let imported = derived_epoch_meta(&imported_committee, previous);
            let epoch = imported.epoch;
            let local_committee =
                with_unauthenticated_drift(&build_committee(&previous.next_committee, epoch));
            let local = derived_epoch_meta(&local_committee, previous);
            let import_accepts = verify_epoch_meta(epoch, previous, &imported).is_ok();
            assert_eq!(
                local.authenticated_mismatch(&imported).is_none(),
                import_accepts,
                "epoch {epoch}: open_append must reopen exactly the metas import accepts"
            );
            accepted += usize::from(import_accepts);
        }
        assert_eq!(accepted, 2, "two of the ejection shapes are metas import accepts");
    }

    /// PEER PATH: `stream_import` rejects a record stream whose [`EpochMeta`] carries a committee
    /// for a different epoch, and rejects it before appending anything.
    ///
    /// This is the door the check exists for: a local write cannot produce such a meta, since
    /// `Inner::open_append` derives the record's epoch from the committee it is handed. Only a
    /// hostile or buggy peer (or an imported bundle) can, and the committee it ships is the
    /// validator set every output in the pack would then be verified against.
    #[tokio::test]
    async fn test_stream_import_rejects_committee_epoch_mismatch() {
        use crate::{
            archive::pack::Pack,
            consensus_pack::{EpochMeta, PackError, PackRecord},
        };

        let temp_dir = TempDir::with_prefix("test_cp_meta_committee_epoch").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // The container and every linkage field are well formed for epoch 0; only the embedded
        // committee claims epoch 1.
        let source = temp_dir.path().join("peer_stream");
        {
            let mut pack: Pack<PackRecord> =
                Pack::open(&source, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("open peer stream");
            pack.append(&PackRecord::EpochMeta(EpochMeta {
                epoch: 0,
                committee: committee.advance_epoch_for_test(1),
                start_consensus_number: 1,
                genesis_exec_state: previous_epoch.final_state,
                genesis_consensus: previous_epoch.final_consensus,
            }))
            .expect("append hostile meta");
            pack.commit().expect("commit peer stream");
        }

        let target = TempDir::with_prefix("test_cp_meta_committee_epoch_out").expect("temp dir");
        let stream = tokio::fs::File::open(&source).await.expect("open peer stream");
        let err = ConsensusPack::stream_import(
            target.path(),
            stream,
            0,
            &previous_epoch,
            ConsensusNumHash::new(1, ConsensusHeaderDigest::default()),
            Duration::from_secs(5),
        )
        .await
        .expect_err("a meta whose committee is for another epoch must not import");
        assert!(matches!(err, PackError::InvalidEpoch(0, _)), "got {err:?}");
        assert!(
            err.to_string().contains("committee is for epoch 1"),
            "a different check rejected the import: {err}"
        );

        // Rejected before the append: the epoch has no readable meta record, so no reader can pick
        // the hostile committee up.
        assert!(
            ConsensusPack::open_append_exists(target.path(), 0).is_err(),
            "the rejected meta was appended anyway"
        );
    }

    /// Finding #6: a decoded consensus header whose sub-dag has no headers (hence no leader) must
    /// be rejected at the decode chokepoint, not turned into an output that panics the moment
    /// any `leader()`-derived accessor is touched. `bytes_to_output` is the per-output decode
    /// path used to serve/receive a single output (`request_consensus_output`). Without the
    /// guard this returns `Ok` with a leaderless output that later panics; with it the decode
    /// fails cleanly.
    #[tokio::test]
    async fn test_bytes_to_output_rejects_empty_subdag() {
        use crate::{
            archive::pack::{Pack, DATA_HEADER_BYTES},
            consensus_pack::{bytes_to_output, PackError, PackRecord},
        };
        use std::io::Cursor;

        let temp_dir = TempDir::with_prefix("test_cp_empty_subdag").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();

        // A well-framed header carrying an empty sub-dag: decodable, but leaderless.
        let header = ConsensusHeader {
            parent_hash: Default::default(),
            sub_dag: CommittedSubDag::new_with_headers_for_test(vec![]),
            number: 1,
            extra: Default::default(),
        };
        assert!(header.sub_dag.is_empty(), "the crafted sub-dag must be empty");

        let path = temp_dir.path().join("empty_subdag");
        {
            let mut pack: Pack<PackRecord> =
                Pack::open(&path, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("open pack");
            pack.append(&PackRecord::Consensus(Box::new(header))).expect("append header");
            pack.commit().expect("commit");
        }
        // bytes_to_output uses open_partial (no header) so feed the records past the data header.
        let file_bytes = std::fs::read(&path).expect("read file");
        let records = file_bytes[DATA_HEADER_BYTES..].to_vec();

        let res = bytes_to_output(
            Cursor::new(records),
            PackCompression::ZStd,
            Duration::from_secs(5),
            &committee,
        )
        .await;
        assert!(
            matches!(res, Err(PackError::EmptySubDag)),
            "an empty sub-dag must be rejected as EmptySubDag, got {res:?}"
        );
    }

    /// Finding #6: the same empty sub-dag arriving over an epoch-sync stream must not panic the
    /// (critical) import task. `stream_import` decodes each output through the same chokepoint, so
    /// a hostile empty sub-dag is rejected with `EmptySubDag` before `save_consensus_output`
    /// calls `leader_epoch()`. The output's parent link is the expected genesis parent, so
    /// without the guard the import reaches `leader_epoch()` and this test panics instead of
    /// erroring.
    #[tokio::test]
    async fn test_stream_import_rejects_empty_subdag() {
        use crate::{
            archive::pack::Pack,
            consensus_pack::{EpochMeta, PackError, PackRecord},
        };

        let temp_dir = TempDir::with_prefix("test_cp_import_empty_subdag").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        let source = temp_dir.path().join("peer_stream");
        {
            let mut pack: Pack<PackRecord> =
                Pack::open(&source, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("open peer stream");
            pack.append(&PackRecord::EpochMeta(EpochMeta {
                epoch: 0,
                committee: committee.clone(),
                start_consensus_number: 1,
                genesis_exec_state: previous_epoch.final_state,
                genesis_consensus: previous_epoch.final_consensus,
            }))
            .expect("append meta");
            pack.append(&PackRecord::Consensus(Box::new(ConsensusHeader {
                parent_hash: previous_epoch.final_consensus.hash,
                sub_dag: CommittedSubDag::new_with_headers_for_test(vec![]),
                number: 1,
                extra: Default::default(),
            })))
            .expect("append empty-sub-dag output");
            pack.commit().expect("commit peer stream");
        }

        let target = TempDir::with_prefix("test_cp_import_empty_subdag_out").expect("temp dir");
        let stream = tokio::fs::File::open(&source).await.expect("open peer stream");
        let err = ConsensusPack::stream_import(
            target.path(),
            stream,
            0,
            &previous_epoch,
            ConsensusNumHash::new(1, ConsensusHeaderDigest::default()),
            Duration::from_secs(5),
        )
        .await
        .expect_err("an empty sub-dag must be rejected, not imported");
        assert!(matches!(err, PackError::EmptySubDag), "got {err:?}");
    }

    /// A stream import stops before it drives the filesystem below its free-space floor, with a
    /// local `StorageFull` I/O error (never charged to the peer), and checks again each time the
    /// data log has grown by the check interval.
    #[tokio::test]
    async fn test_stream_import_stops_at_the_free_space_floor() {
        use std::io;

        use std::sync::atomic::AtomicU64;

        use crate::consensus_pack::{DiskFloor, PackError, IMPORT_FREE_CHECK_EVERY};
        let temp_dir = TempDir::with_prefix("test_import_floor").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let previous_epoch = test_previous_epoch(&fixture.committee());
        let is_storage_full = |e: &PackError| matches!(e, PackError::IO(io_err) if io_err.kind() == io::ErrorKind::StorageFull);

        let bytes = peer_stream_bytes(temp_dir.path(), &fixture.committee(), &previous_epoch, &[]);
        let target = TempDir::with_prefix("test_import_floor_dst").expect("temp dir");
        let Err(err) = ConsensusPack::stream_import_with_floor(
            target.path(),
            std::io::Cursor::new(bytes),
            0,
            &previous_epoch,
            ConsensusNumHash::new(1, ConsensusHeaderDigest::default()),
            Duration::from_secs(5),
            u64::MAX,
        )
        .await
        else {
            panic!("an import with no room must stop");
        };
        assert!(is_storage_full(&err), "got {err:?}");
        assert_nothing_imported(&target);

        // A counter of its own, so imports other tests run meanwhile do not change the headroom.
        static IN_FLIGHT: AtomicU64 = AtomicU64::new(0);
        let mut floor = DiskFloor::new(temp_dir.path().to_owned(), u64::MAX, &IN_FLIGHT);
        floor.checked_at = Some(0);
        assert!(floor.check(IMPORT_FREE_CHECK_EVERY - 1).is_ok(), "no check within the interval");
        let err = floor.check(IMPORT_FREE_CHECK_EVERY).expect_err("checked after the interval");
        assert!(is_storage_full(&err), "got {err:?}");
    }

    /// A check passes only with the headroom above the floor that the import's files may still
    /// take before the next check (their preallocated growth steps and the check interval), so
    /// free space never ends up under the floor between two checks. A floor of zero (an operator's
    /// own restore) never stops an import.
    #[test]
    fn test_import_floor_keeps_headroom_for_growth() {
        use std::io;

        use std::sync::atomic::AtomicU64;

        use crate::consensus_pack::{available_space, DiskFloor, PackError, IMPORT_FREE_HEADROOM};
        // A counter of its own: each floor below is the only import in flight.
        static IN_FLIGHT: AtomicU64 = AtomicU64::new(0);
        let temp_dir = TempDir::with_prefix("test_import_floor_headroom").expect("temp dir");
        let dir = temp_dir.path().to_owned();
        let free = available_space(&dir).expect("free space");
        assert!(
            free > 4 * IMPORT_FREE_HEADROOM,
            "the test needs {} bytes free",
            4 * IMPORT_FREE_HEADROOM
        );
        let check = |min_free| DiskFloor::new(dir.clone(), min_free, &IN_FLIGHT).check(0);

        // Above the floor, but by less than the headroom (a margin either way for other writers).
        let err =
            check(free - IMPORT_FREE_HEADROOM / 2).expect_err("too little room above the floor");
        assert!(
            matches!(&err, PackError::IO(e) if e.kind() == io::ErrorKind::StorageFull),
            "got {err:?}"
        );
        check(free - 2 * IMPORT_FREE_HEADROOM).expect("room for the headroom above the floor");
        check(0).expect("no floor");
    }

    /// Several imports can run at once onto one filesystem, so a check needs the headroom once
    /// for each import in flight: a floor that leaves room for one import's growth is short with
    /// three in flight, and has room again once the other two are gone. A floor of zero takes no
    /// slot.
    #[test]
    fn test_import_floor_headroom_scales_with_imports_in_flight() {
        use std::{
            io,
            sync::atomic::{AtomicU64, Ordering},
        };

        use crate::consensus_pack::{available_space, DiskFloor, PackError, IMPORT_FREE_HEADROOM};
        static IN_FLIGHT: AtomicU64 = AtomicU64::new(0);
        let temp_dir = TempDir::with_prefix("test_import_floor_in_flight").expect("temp dir");
        let dir = temp_dir.path().to_owned();
        let free = available_space(&dir).expect("free space");
        assert!(
            free > 4 * IMPORT_FREE_HEADROOM,
            "the test needs {} bytes free",
            4 * IMPORT_FREE_HEADROOM
        );
        // Room for two imports' headroom above the floor (a margin either way for other writers).
        let min_free = free - 2 * IMPORT_FREE_HEADROOM;
        let floor = || DiskFloor::new(dir.clone(), min_free, &IN_FLIGHT);

        let mut first = floor();
        first.check(0).expect("one import in flight has room");
        let second = floor();
        let mut third = floor();
        assert_eq!(IN_FLIGHT.load(Ordering::SeqCst), 3);
        let err = third.check(0).expect_err("three imports in flight need more room");
        assert!(
            matches!(&err, PackError::IO(e) if e.kind() == io::ErrorKind::StorageFull),
            "got {err:?}"
        );
        drop((second, third));
        assert_eq!(IN_FLIGHT.load(Ordering::SeqCst), 1, "a dropped floor releases its slot");
        first.checked_at = None;
        first.check(0).expect("room again with one import in flight");
        drop(first);

        let restore = DiskFloor::new(dir.clone(), 0, &IN_FLIGHT);
        assert_eq!(IN_FLIGHT.load(Ordering::SeqCst), 0, "a floor of zero takes no slot");
        drop(restore);
    }

    /// An import holds its slot among the imports in flight while it runs and releases it when it
    /// fails, so a failed import does not keep shrinking the room later imports get.
    #[tokio::test]
    async fn test_import_slot_is_released_when_an_import_fails() {
        use std::sync::atomic::{AtomicU64, Ordering};

        use tokio::io::AsyncWriteExt as _;

        static IN_FLIGHT: AtomicU64 = AtomicU64::new(0);
        let temp_dir = TempDir::with_prefix("test_import_slot").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let previous_epoch = test_previous_epoch(&fixture.committee());
        // The stream's header and meta only: the import then waits for the outputs.
        let bytes = peer_stream_bytes(temp_dir.path(), &fixture.committee(), &previous_epoch, &[]);
        let (mut peer, stream) = tokio::io::duplex(bytes.len() + 1);
        peer.write_all(&bytes).await.expect("write the stream's start");

        let target = TempDir::with_prefix("test_import_slot_dst").expect("temp dir");
        let path = target.path().to_owned();
        let import = tokio::spawn(async move {
            Inner::stream_import(
                path,
                stream,
                0,
                &previous_epoch,
                ConsensusNumHash::new(1, ConsensusHeaderDigest::default()),
                Duration::from_secs(30),
                None,
                1,
                &IN_FLIGHT,
                (),
            )
            .await
            .map(|_| ())
        });
        let started = std::time::Instant::now();
        while IN_FLIGHT.load(Ordering::SeqCst) == 0 {
            assert!(started.elapsed() < Duration::from_secs(10), "the import never took its slot");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(IN_FLIGHT.load(Ordering::SeqCst), 1);
        // The peer goes away before the final output: the import fails.
        drop(peer);
        import.await.expect("join").expect_err("a stream that ends before its final must fail");
        assert_eq!(IN_FLIGHT.load(Ordering::SeqCst), 0, "a failed import must release its slot");
        assert_nothing_imported(&target);
    }

    /// A streamed import builds a fresh pack strictly in order, so a header whose number does not
    /// advance must be rejected — not accepted-and-ignored. Here two outputs share number 1 with a
    /// valid parent link, so only the number is wrong. Without the advancement check the second is
    /// a silent no-op (`save_consensus_output`'s idempotent `idx < len` path) and an endless
    /// such chain pins the import forever; with it, the second output is
    /// `InvalidConsensusNumber`, so this returns `Err` instead of `Ok`. (Over the peer-import
    /// sync path the requester then charges the peer a Severe penalty.)
    #[tokio::test]
    async fn test_stream_import_rejects_non_advancing_number() {
        use crate::{
            archive::pack::Pack,
            consensus_pack::{EpochMeta, PackError, PackRecord},
        };

        let temp_dir = TempDir::with_prefix("test_cp_non_advancing").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);

        // Two batch-less outputs (a leader header, no payload) that both claim number 1. The
        // second's parent link is the first's digest, so the parent-chain check passes and
        // ONLY the number is wrong.
        let leader_header = Certificate::default().header().clone();
        let header1 = ConsensusHeader {
            parent_hash: previous_epoch.final_consensus.hash,
            sub_dag: CommittedSubDag::new_with_headers_for_test(vec![leader_header.clone()]),
            number: 1,
            extra: Default::default(),
        };
        let header2 = ConsensusHeader {
            parent_hash: header1.digest(),
            sub_dag: CommittedSubDag::new_with_headers_for_test(vec![leader_header]),
            number: 1,
            extra: Default::default(),
        };

        let source = temp_dir.path().join("peer_stream");
        {
            let mut pack: Pack<PackRecord> =
                Pack::open(&source, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("open peer stream");
            pack.append(&PackRecord::EpochMeta(EpochMeta {
                epoch: 0,
                committee: committee.clone(),
                start_consensus_number: 1,
                genesis_exec_state: previous_epoch.final_state,
                genesis_consensus: previous_epoch.final_consensus,
            }))
            .expect("append meta");
            pack.append(&PackRecord::Consensus(Box::new(header1))).expect("append output 1");
            pack.append(&PackRecord::Consensus(Box::new(header2))).expect("append repeat output");
            pack.commit().expect("commit peer stream");
        }

        let target = TempDir::with_prefix("test_cp_non_advancing_out").expect("temp dir");
        let stream = tokio::fs::File::open(&source).await.expect("open peer stream");
        // A final well past output 1, so the import keeps reading after it (it stops at the final).
        let err = ConsensusPack::stream_import(
            target.path(),
            stream,
            0,
            &previous_epoch,
            ConsensusNumHash::new(5, ConsensusHeaderDigest::default()),
            Duration::from_secs(5),
        )
        .await
        .expect_err("a non-advancing consensus number must be rejected, not accepted-and-ignored");
        assert!(matches!(err, PackError::InvalidConsensusNumber(2, 1)), "got {err:?}");
    }

    /// A number that is not the next one is a gap whatever its value: a peer that jumps past
    /// the requester's final is charged like any other gap (`InvalidConsensusNumber`, Severe),
    /// not excused as the requester's stale final (`ConsensusNumberTooHigh`, no penalty). The
    /// stale-final case is still recognised: the NEXT number lying past the final.
    #[tokio::test]
    async fn test_stream_import_charges_a_gap_past_the_final_as_a_gap() {
        use crate::{
            archive::pack::Pack,
            consensus_pack::{EpochMeta, PackError, PackRecord},
        };

        let temp_dir = TempDir::with_prefix("test_cp_gap_past_final").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let leader_header = Certificate::default().header().clone();
        let header1 = ConsensusHeader {
            parent_hash: previous_epoch.final_consensus.hash,
            sub_dag: CommittedSubDag::new_with_headers_for_test(vec![leader_header.clone()]),
            number: 1,
            extra: Default::default(),
        };
        let jumped = ConsensusHeader {
            parent_hash: header1.digest(),
            sub_dag: CommittedSubDag::new_with_headers_for_test(vec![leader_header]),
            number: u64::MAX,
            extra: Default::default(),
        };
        let write_stream = |path: &Path, headers: &[&ConsensusHeader]| {
            let mut pack: Pack<PackRecord> =
                Pack::open(path, 0, false, PackCompression::ZStd, PACK_VERSION)
                    .expect("open peer stream");
            pack.append(&PackRecord::EpochMeta(EpochMeta {
                epoch: 0,
                committee: committee.clone(),
                start_consensus_number: 1,
                genesis_exec_state: previous_epoch.final_state,
                genesis_consensus: previous_epoch.final_consensus,
            }))
            .expect("append meta");
            for header in headers {
                pack.append(&PackRecord::Consensus(Box::new((*header).clone())))
                    .expect("append output");
            }
            pack.commit().expect("commit peer stream");
        };

        // A jump past the final at the second slot: a gap, charged as one.
        let source = temp_dir.path().join("gap_stream");
        write_stream(&source, &[&header1, &jumped]);
        let target = TempDir::with_prefix("test_cp_gap_out").expect("temp dir");
        let stream = tokio::fs::File::open(&source).await.expect("open peer stream");
        let err = ConsensusPack::stream_import(
            target.path(),
            stream,
            0,
            &previous_epoch,
            ConsensusNumHash::new(5, ConsensusHeaderDigest::default()),
            Duration::from_secs(5),
        )
        .await
        .expect_err("a gap past the final is still a gap");
        assert!(matches!(err, PackError::InvalidConsensusNumber(2, u64::MAX)), "got {err:?}");

        // The next number past a stale local final (a dummy `0`): the requester's problem.
        let source = temp_dir.path().join("stale_final_stream");
        write_stream(&source, &[&header1]);
        let target = TempDir::with_prefix("test_cp_stale_out").expect("temp dir");
        let stream = tokio::fs::File::open(&source).await.expect("open peer stream");
        let err = ConsensusPack::stream_import(
            target.path(),
            stream,
            0,
            &previous_epoch,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Duration::from_secs(5),
        )
        .await
        .expect_err("the next number past a stale final stops the import");
        assert!(matches!(err, PackError::ConsensusNumberTooHigh), "got {err:?}");
    }

    /// The records a peer streams for `outputs`: each header, then its batches in digest order.
    fn output_records(outputs: &[ConsensusOutput]) -> Vec<PackRecord> {
        outputs
            .iter()
            .flat_map(|output| {
                std::iter::once(PackRecord::Consensus(Box::new(output.consensus_header())))
                    .chain(batches_by_digest(output).into_values().map(PackRecord::Batch))
            })
            .collect()
    }

    /// The logical bytes of an epoch-0 pack holding the meta for `committee` (linked to
    /// `previous_epoch`) and then `records`, as a peer streams them. Written under `dir`.
    pub(crate) fn peer_stream_bytes(
        dir: &Path,
        committee: &Committee,
        previous_epoch: &EpochRecord,
        records: &[PackRecord],
    ) -> Vec<u8> {
        peer_stream_bytes_with(dir, committee, previous_epoch, records, PackCompression::ZStd)
    }

    /// [`peer_stream_bytes`], with the pack's records stored with `compression`.
    fn peer_stream_bytes_with(
        dir: &Path,
        committee: &Committee,
        previous_epoch: &EpochRecord,
        records: &[PackRecord],
        compression: PackCompression,
    ) -> Vec<u8> {
        let meta = peer_stream_meta(committee, previous_epoch);
        peer_stream_bytes_with_meta(dir, &meta, records, compression, false)
    }

    /// The epoch-0 meta for `committee`, linked to `previous_epoch`, that a peer stream leads with.
    fn peer_stream_meta(committee: &Committee, previous_epoch: &EpochRecord) -> EpochMeta {
        EpochMeta {
            epoch: 0,
            committee: committee.clone(),
            start_consensus_number: 1,
            genesis_exec_state: previous_epoch.final_state,
            genesis_consensus: previous_epoch.final_consensus,
        }
    }

    /// The logical bytes of an epoch-0 pack holding `meta` and then `records`, stored with
    /// `compression`, as a peer streams them. Written under `dir`. With `raw_meta` (and zstd) the
    /// meta is stored as one zstd frame of raw blocks ([`zstd_raw_frame`]), the way a peer can
    /// store any record at about one byte per decoded byte.
    fn peer_stream_bytes_with_meta(
        dir: &Path,
        meta: &EpochMeta,
        records: &[PackRecord],
        compression: PackCompression,
        raw_meta: bool,
    ) -> Vec<u8> {
        let path = dir.join("peer_stream");
        // A fresh file each time: `Pack::open` appends to an existing one.
        let _ = std::fs::remove_file(&path);
        let mut pack: Pack<PackRecord> =
            Pack::open(&path, 0, false, compression, PACK_VERSION).expect("open peer stream");
        let meta = PackRecord::EpochMeta(meta.clone());
        if raw_meta && matches!(compression, PackCompression::ZStd) {
            pack.append_stored(&zstd_raw_frame(&tn_types::encode(&meta))).expect("append raw meta");
        } else {
            pack.append(&meta).expect("append meta");
        }
        for record in records {
            pack.append(record).expect("append record");
        }
        pack.commit().expect("commit peer stream");
        let len = pack.file_len() as usize;
        drop(pack);
        let mut bytes = std::fs::read(&path).expect("read peer stream");
        bytes.truncate(len);
        bytes
    }

    /// Import `bytes` as epoch 0 into a fresh directory, asking for the chain up to the certified
    /// `final_consensus`. Returns the result and the directory, so a test can check what the
    /// import left on disk.
    async fn import_peer_stream(
        bytes: Vec<u8>,
        previous_epoch: &EpochRecord,
        final_consensus: ConsensusNumHash,
    ) -> (Result<ConsensusPack, super::PackError>, TempDir) {
        let target = TempDir::with_prefix("test_peer_import").expect("temp dir");
        let res = ConsensusPack::stream_import(
            target.path(),
            std::io::Cursor::new(bytes),
            0,
            previous_epoch,
            final_consensus,
            Duration::from_secs(5),
        )
        .await;
        (res, target)
    }

    /// A fabricated, parent-linked chain of `outputs` epoch-0 outputs from number 1, each
    /// declaring `batches` distinct batches of one transaction, `tx(number, index)`, as the
    /// records of a header-first pack; and the last output's number and digest.
    pub(crate) fn fabricated_chain(
        committee: &Committee,
        outputs: u64,
        batches: u32,
        tx: impl Fn(u64, u32) -> Vec<u8>,
    ) -> (Vec<PackRecord>, ConsensusNumHash) {
        let author = committee.authorities().first().expect("committee has authorities").id();
        let mut records = Vec::new();
        let mut parent = ConsensusHeaderDigest::default();
        for number in 1..=outputs {
            let mut declared: Vec<Batch> = (0..batches)
                .map(|i| {
                    let nonce = (number as u32) * 1000 + i;
                    Batch::new_for_test(vec![tx(number, i)], ExecHeader::default(), 0, nonce)
                })
                .collect();
            let leader = leader_with_batches(committee, author.clone(), &declared);
            let header = ConsensusHeader {
                parent_hash: parent,
                sub_dag: CommittedSubDag::new(
                    vec![leader.clone()],
                    leader,
                    number,
                    ReputationScores::default(),
                    None,
                    tn_types::EpochSeedChainValue::genesis_placeholder(),
                ),
                number,
                extra: Default::default(),
            };
            parent = header.digest();
            records.push(PackRecord::Consensus(Box::new(header)));
            declared.sort_by_key(|b| b.digest());
            records.extend(declared.into_iter().map(PackRecord::Batch));
        }
        (records, ConsensusNumHash::new(outputs, parent))
    }

    /// `len` bytes no compressor shrinks (xorshift), different for each `seed`.
    pub(crate) fn incompressible(seed: u64, len: usize) -> Vec<u8> {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    }

    /// Feed `bytes` to an import through `peer`, `chunk` bytes at a time, advancing the paused
    /// clock by `step` after each, until `import` finishes (the rest is never sent); then wait for
    /// it in real time (its blocking half runs on a thread of its own) and return its result.
    /// Writes into a small duplex buffer wait for the import to read, so what it has written
    /// keeps up with what was sent. A write fails only once a stopped import dropped the stream.
    pub(crate) async fn drip_into<T: Send + 'static>(
        mut peer: tokio::io::DuplexStream,
        bytes: &[u8],
        chunk: usize,
        step: Duration,
        import: tokio::task::JoinHandle<T>,
    ) -> T {
        use tokio::io::AsyncWriteExt as _;
        for piece in bytes.chunks(chunk) {
            if import.is_finished() || peer.write_all(piece).await.is_err() {
                break;
            }
            settle().await;
            tokio::time::advance(step).await;
            settle().await;
        }
        let result = finish(import).await;
        drop(peer);
        result
    }

    /// Let the runtime's tasks and an import's blocking half (a thread of its own) run a little.
    async fn settle() {
        for _ in 0..4 {
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Wait in real time for `import` to finish (the paused clock does not move meanwhile) and
    /// return its result.
    pub(crate) async fn finish<T: Send + 'static>(import: tokio::task::JoinHandle<T>) -> T {
        let started = std::time::Instant::now();
        while !import.is_finished() {
            assert!(started.elapsed() < Duration::from_secs(60), "the import never finished");
            settle().await;
        }
        import.await.expect("join the import")
    }

    /// A pack is served as the file it is, and every pack writer compresses its records with
    /// zstd, so a stream declared uncompressed is refused before anything is written, as the
    /// sender's bytes. Uncompressed, a fabricated chain of zero batches would import while its
    /// data log grew by a tiny fraction of what was streamed.
    #[tokio::test]
    async fn test_stream_import_refuses_an_uncompressed_stream() {
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let (records, last) = fabricated_chain(&committee, 3, 8, |_, _| vec![0_u8; 999_000]);
        let dir = TempDir::with_prefix("test_import_uncompressed").expect("temp dir");
        let bytes = peer_stream_bytes_with(
            dir.path(),
            &committee,
            &previous_epoch,
            &records,
            PackCompression::None,
        );
        assert!(bytes.len() > 20_000_000, "the stream carries ~24 MB of batches");
        let (res, target) = import_peer_stream(bytes, &previous_epoch, last).await;
        let err = res.expect_err("an uncompressed stream is refused");
        assert!(matches!(err, super::PackError::UndecodableRecord(_)), "got {err:?}");
        assert_nothing_imported(&target);

        // The same chain served as a pack writer stores it imports.
        let bytes = peer_stream_bytes(dir.path(), &committee, &previous_epoch, &records);
        let (res, _target) = import_peer_stream(bytes, &previous_epoch, last).await;
        res.expect("a zstd stream of the chain imports").close().await;
    }

    /// `content` as one zstd frame of raw blocks: stored, not compressed, so the frame is about as
    /// long as its content whatever that content is, and within `stored_bound`.
    fn zstd_raw_frame(content: &[u8]) -> Vec<u8> {
        // the block maximum for the 2^17-byte window declared below
        const BLOCK: usize = 128 * 1024;
        // the magic number, a frame header descriptor with no content size, checksum or
        // dictionary, and a window descriptor of 2^17 bytes (exponent 7, mantissa 0)
        let mut frame = vec![0x28, 0xB5, 0x2F, 0xFD, 0x00, 7 << 3];
        let blocks: Vec<&[u8]> = content.chunks(BLOCK).collect();
        for (index, block) in blocks.iter().enumerate() {
            let last = u32::from(index + 1 == blocks.len());
            // a block header: the last-block flag, block type 0 (raw), and the block's size
            let size = u32::try_from(block.len()).expect("a block fits a u32");
            frame.extend_from_slice(&(last | size << 3).to_le_bytes()[..3]);
            frame.extend_from_slice(block);
        }
        frame
    }

    /// A bootstrap node the way an honest list carries one: a quic multiaddr ending in the `/p2p`
    /// peer id of its ed25519 key, and no RPC endpoint. `seed` makes its key distinct.
    fn honest_bootstrap_node(seed: u32) -> tn_types::P2pNode {
        let mut secret = [0x5A_u8; 32];
        secret[..4].copy_from_slice(&seed.to_le_bytes());
        let network_key: tn_types::NetworkPublicKey =
            tn_types::NetworkKeypair::ed25519_from_bytes(secret)
                .expect("a 32-byte array is a valid ed25519 secret seed")
                .public()
                .clone()
                .into();
        let network_address = tn_types::Multiaddr::empty()
            .with(tn_types::Protocol::Ip4([10, 0, 0, 1].into()))
            .with(tn_types::Protocol::Udp(49_590))
            .with(tn_types::Protocol::QuicV1)
            .with(tn_types::Protocol::P2p(network_key.clone().into()));
        tn_types::P2pNode { network_address, network_key, rpc: None }
    }

    /// A bootstrap node whose multiaddr is one `/dns` name of `name_len` bytes: content of any
    /// size in a single entry, to reach the byte bound without the count bounds.
    fn padded_bootstrap_node(name_len: usize) -> tn_types::P2pNode {
        let name = std::borrow::Cow::Owned("a".repeat(name_len));
        tn_types::P2pNode {
            network_address: tn_types::Multiaddr::empty().with(tn_types::Protocol::Dns(name)),
            ..honest_bootstrap_node(0)
        }
    }

    /// `servers` honest bootstrap servers keyed by fresh BLS keys (no committee seat), each with a
    /// primary and `workers` worker nodes.
    fn honest_bootstrap_servers(
        servers: usize,
        workers: usize,
    ) -> BTreeMap<tn_types::BlsPublicKey, tn_types::BootstrapServer> {
        use rand::{rngs::StdRng, SeedableRng as _};
        let mut rng = StdRng::seed_from_u64(1798);
        let mut seed = 0;
        let mut node = || {
            seed += 1;
            honest_bootstrap_node(seed)
        };
        (0..servers)
            .map(|_| {
                let key = *tn_types::BlsKeypair::generate(&mut rng).public();
                let primary = node();
                (
                    key,
                    tn_types::BootstrapServer::new(primary, (0..workers).map(|_| node()).collect()),
                )
            })
            .collect()
    }

    /// `committee` listing `servers` as its bootstrap servers. The authorities are the same, so
    /// the authenticated key set is too.
    fn with_bootstrap_servers(
        committee: &Committee,
        servers: BTreeMap<tn_types::BlsPublicKey, tn_types::BootstrapServer>,
    ) -> Committee {
        let authorities = committee
            .authorities()
            .into_iter()
            .map(|authority| (*authority.protocol_key(), authority))
            .collect();
        Committee::new_for_test(authorities, committee.epoch(), servers)
    }

    /// Import a one-output chain led by `committee`'s meta (stored as a pack writer stores it),
    /// returning the result.
    async fn import_with_committee(
        committee: &Committee,
    ) -> (Result<ConsensusPack, super::PackError>, TempDir) {
        let previous_epoch = test_previous_epoch(committee);
        let (records, last) = fabricated_chain(committee, 1, 1, |_, _| vec![7_u8; 32]);
        let dir = TempDir::with_prefix("test_import_bootstrap").expect("temp dir");
        let meta = peer_stream_meta(committee, &previous_epoch);
        let bytes =
            peer_stream_bytes_with_meta(dir.path(), &meta, &records, PackCompression::ZStd, false);
        import_peer_stream(bytes, &previous_epoch, last).await
    }

    /// A pack responder can send an `EpochMeta` of up to the 16 MiB record cap, padded through
    /// its committee's bootstrap servers, the one part of the meta nothing authenticates (#1798).
    /// Stored as raw zstd blocks it fits `stored_bound`, so before the bound on the bootstrap
    /// servers it imported, every byte counting toward the responder's rate budget, and every
    /// later open of the pack decoded it again. It is refused before anything is written, as the
    /// sender's bytes, and so is the same meta under a stream declared uncompressed.
    #[tokio::test]
    async fn test_stream_import_refuses_a_16_mib_epoch_meta() {
        use crate::archive::pack_iter::{decompress_checked, stored_bound, MAX_RECORD_SIZE};

        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let (records, last) = fabricated_chain(&committee, 1, 1, |_, _| vec![7_u8; 32]);
        // one server with one node: only the byte bound can refuse it
        let first = *committee.authorities()[0].protocol_key();
        let server = tn_types::BootstrapServer::new(
            padded_bootstrap_node(MAX_RECORD_SIZE as usize - 512 * 1024),
            vec![honest_bootstrap_node(1)],
        );
        let bloated = with_bootstrap_servers(&committee, BTreeMap::from([(first, server)]));
        let meta = peer_stream_meta(&bloated, &previous_epoch);

        // The meta is ~15.5 MiB decoded, stored in about as many bytes, and within the bound
        // that refuses a padded frame.
        let content = tn_types::encode(&PackRecord::EpochMeta(meta.clone()));
        assert!(content.len() > 15 * 1024 * 1024, "a ~16 MiB meta: {}", content.len());
        let frame = zstd_raw_frame(&content);
        assert!(frame.len() > content.len(), "raw blocks store every decoded byte");
        assert!(frame.len() <= stored_bound(content.len()), "raw blocks fit the stored bound");
        let mut decoded = Vec::new();
        assert_eq!(decompress_checked(&frame, &mut decoded).expect("the frame decodes"), content);

        let dir = TempDir::with_prefix("test_import_16_mib_meta").expect("temp dir");
        for (compression, raw_meta) in
            [(PackCompression::ZStd, true), (PackCompression::None, false)]
        {
            let bytes =
                peer_stream_bytes_with_meta(dir.path(), &meta, &records, compression, raw_meta);
            assert!(bytes.len() > content.len(), "the stream carries the whole meta");
            let (res, target) = import_peer_stream(bytes, &previous_epoch, last).await;
            // not `expect_err`: the debug print of an imported pack carries the whole meta
            let Err(err) = res else { panic!("{compression:?}: a ~16 MiB meta imported") };
            assert!(
                matches!(err, super::PackError::UndecodableRecord(_)),
                "{compression:?}: got {err:?}"
            );
            assert_nothing_imported(&target);
        }

        // The same chain behind the committee's own meta imports.
        let bytes = peer_stream_bytes(dir.path(), &committee, &previous_epoch, &records);
        let (res, _target) = import_peer_stream(bytes, &previous_epoch, last).await;
        res.expect("the chain imports behind an honest meta").close().await;
    }

    /// An honest meta at the bounds imports: the most bootstrap servers, each with the most
    /// workers the layout lets an epoch-0 committee carry, and a list of exactly the most bytes.
    /// The count bounds at their extreme also fit the byte bound with honest nodes.
    #[tokio::test]
    async fn test_stream_import_accepts_bootstrap_servers_at_the_bounds() {
        use crate::consensus_pack::{
            MAX_IMPORTED_BOOTSTRAP_BYTES, MAX_IMPORTED_BOOTSTRAP_SERVERS,
            MAX_IMPORTED_BOOTSTRAP_WORKERS,
        };

        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        // the pre-multi-worker layout holds exactly one worker per bootstrap server
        let workers = if tn_types::forks::multi_workers_fork_active(committee.epoch()) {
            MAX_IMPORTED_BOOTSTRAP_WORKERS
        } else {
            1
        };
        let servers = honest_bootstrap_servers(MAX_IMPORTED_BOOTSTRAP_SERVERS, workers);
        let bytes = tn_types::encoded_size(&servers).expect("encodes");
        assert!(bytes <= MAX_IMPORTED_BOOTSTRAP_BYTES, "the counts' extreme takes {bytes} bytes");
        let (res, _target) =
            import_with_committee(&with_bootstrap_servers(&committee, servers)).await;
        let pack = res.expect("the most servers, with the most workers, import");
        assert_eq!(pack.committee().bootstrap_servers().len(), MAX_IMPORTED_BOOTSTRAP_SERVERS);
        pack.close().await;

        // one server padded to exactly the byte bound
        let first = *committee.authorities()[0].protocol_key();
        let padded = |name_len| {
            let server = tn_types::BootstrapServer::new(
                padded_bootstrap_node(name_len),
                vec![honest_bootstrap_node(1)],
            );
            BTreeMap::from([(first, server)])
        };
        let base_len = MAX_IMPORTED_BOOTSTRAP_BYTES - 4096;
        let base = tn_types::encoded_size(&padded(base_len)).expect("encodes");
        let at_bound = padded(base_len + MAX_IMPORTED_BOOTSTRAP_BYTES - base);
        assert_eq!(
            tn_types::encoded_size(&at_bound).expect("encodes"),
            MAX_IMPORTED_BOOTSTRAP_BYTES
        );
        let (res, _target) =
            import_with_committee(&with_bootstrap_servers(&committee, at_bound)).await;
        res.expect("a list of exactly the most bytes imports").close().await;
    }

    /// Past any one bound, an import refuses the meta as the sender's bytes, before anything is
    /// written: one server too many, one worker too many on a server (where the layout can list
    /// more than one), and one byte too many.
    #[tokio::test]
    async fn test_stream_import_refuses_bootstrap_servers_past_the_bounds() {
        use crate::consensus_pack::{
            MAX_IMPORTED_BOOTSTRAP_BYTES, MAX_IMPORTED_BOOTSTRAP_SERVERS,
            MAX_IMPORTED_BOOTSTRAP_WORKERS,
        };

        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let first = *committee.authorities()[0].protocol_key();
        let mut past =
            vec![("servers", honest_bootstrap_servers(MAX_IMPORTED_BOOTSTRAP_SERVERS + 1, 1))];
        if tn_types::forks::multi_workers_fork_active(committee.epoch()) {
            past.push(("workers", honest_bootstrap_servers(1, MAX_IMPORTED_BOOTSTRAP_WORKERS + 1)));
        }
        let padded = |name_len| {
            let server = tn_types::BootstrapServer::new(
                padded_bootstrap_node(name_len),
                vec![honest_bootstrap_node(1)],
            );
            BTreeMap::from([(first, server)])
        };
        let base_len = MAX_IMPORTED_BOOTSTRAP_BYTES - 4096;
        let base = tn_types::encoded_size(&padded(base_len)).expect("encodes");
        let over = padded(base_len + MAX_IMPORTED_BOOTSTRAP_BYTES - base + 1);
        assert_eq!(
            tn_types::encoded_size(&over).expect("encodes"),
            MAX_IMPORTED_BOOTSTRAP_BYTES + 1
        );
        past.push(("bytes", over));

        for (bound, servers) in past {
            let (res, target) =
                import_with_committee(&with_bootstrap_servers(&committee, servers)).await;
            let Err(err) = res else { panic!("{bound}: a meta past the bound imported") };
            assert!(matches!(err, super::PackError::UndecodableRecord(_)), "{bound}: got {err:?}");
            assert_nothing_imported(&target);
        }
    }

    /// The bound is an import's alone: a pack this node already holds opens whatever its meta's
    /// bootstrap servers list, so a pack imported before the bound existed still opens, read only
    /// and for append.
    #[tokio::test]
    async fn test_local_reopen_keeps_a_meta_past_the_bootstrap_bounds() {
        use crate::consensus_pack::MAX_IMPORTED_BOOTSTRAP_SERVERS;

        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let servers = honest_bootstrap_servers(MAX_IMPORTED_BOOTSTRAP_SERVERS + 1, 1);
        let bloated = with_bootstrap_servers(&committee, servers.clone());
        let temp_dir = TempDir::with_prefix("test_reopen_bootstrap").expect("temp dir");

        // A pack whose meta is past the bound, as an import before it could leave one.
        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch.clone(), bloated)
            .expect("open the pack");
        pack.persist().await.expect("persist");
        pack.close().await;

        let pack = ConsensusPack::open_static(temp_dir.path(), 0).expect("opens read only");
        assert_eq!(pack.committee().bootstrap_servers(), servers);
        pack.close().await;
        let pack = ConsensusPack::open_append_exists(temp_dir.path(), 0).expect("opens for append");
        assert_eq!(pack.committee().bootstrap_servers(), servers);
        pack.close().await;
        let pack = ConsensusPack::open_append(temp_dir.path(), previous_epoch, committee)
            .expect("reopens against the chain-derived committee");
        pack.close().await;
    }

    /// The free-space floor keeps one growth step of the execution database free beside a growth
    /// step of the live pack and of a tndb log, plus a margin, so the node's own next growth step
    /// always fits beside an import held at the floor.
    #[test]
    fn test_import_floor_fits_the_stores_growth_steps() {
        use crate::{
            archive::data_file::DEFAULT_MAX_MAP_SIZE,
            consensus_pack::{
                import_min_free, DEFAULT_EXECUTION_GROWTH_STEP, IMPORT_MIN_FREE_BYTES,
            },
        };
        let stores = 2 * DEFAULT_MAX_MAP_SIZE + (256 << 20);
        assert_eq!(DEFAULT_EXECUTION_GROWTH_STEP, 1 << 30, "tn-lmdb's default largest step");
        assert!(IMPORT_MIN_FREE_BYTES >= DEFAULT_EXECUTION_GROWTH_STEP + stores);
        for step in [1 << 20, 64 << 20, 1 << 30, 4 << 30, 16 << 30] {
            assert!(import_min_free(step) >= step + stores, "a {step}-byte step");
        }
        assert_eq!(import_min_free(u64::MAX), u64::MAX, "saturates");
    }

    /// An import must make progress in what it writes, not in what the peer streams: a stream of
    /// records that store to almost nothing is stopped as `ImportStalled` once a progress window
    /// passes with under `IMPORT_MIN_PROGRESS_BYTES` written, however long the stream would have
    /// gone on, and the partial pack is discarded. Without the bound this stream imports in full.
    #[tokio::test(start_paused = true)]
    async fn test_stream_import_stops_when_it_stops_writing() {
        use std::sync::atomic::{AtomicU64, Ordering};

        use crate::consensus_pack::{PackError, IMPORT_PROGRESS_WINDOW};

        static IN_FLIGHT: AtomicU64 = AtomicU64::new(0);
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let (records, last) = fabricated_chain(&committee, 3, 8, |_, _| vec![0_u8; 999_000]);
        let dir = TempDir::with_prefix("test_import_stall").expect("temp dir");
        let bytes = peer_stream_bytes(dir.path(), &committee, &previous_epoch, &records);
        // 64 bytes every 10 s: the whole stream would take longer than two windows.
        let step = Duration::from_secs(10);
        let windows = (bytes.len() as u64).div_ceil(64) * step.as_secs();
        assert!(windows > 2 * IMPORT_PROGRESS_WINDOW.as_secs(), "{} bytes", bytes.len());

        let target = TempDir::with_prefix("test_import_stall_dst").expect("temp dir");
        let (peer, stream) = tokio::io::duplex(64 << 10);
        let path = target.path().to_owned();
        let started = tokio::time::Instant::now();
        let import = tokio::spawn(async move {
            Inner::stream_import(
                path,
                stream,
                0,
                &previous_epoch,
                last,
                Duration::from_secs(3600),
                None,
                1,
                &IN_FLIGHT,
                (),
            )
            .await
            .map(|_| ())
        });
        let err = drip_into(peer, &bytes, 64, step, import)
            .await
            .expect_err("a stream that stores to almost nothing is stopped");
        assert!(matches!(err, PackError::ImportStalled { .. }), "got {err:?}");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= IMPORT_PROGRESS_WINDOW && elapsed < 2 * IMPORT_PROGRESS_WINDOW,
            "stopped after {elapsed:?}"
        );
        assert_nothing_imported(&target);
        assert_eq!(IN_FLIGHT.load(Ordering::SeqCst), 0, "the stopped import released its slot");
    }

    /// An import that writes at least its progress bound in every window goes on past the first
    /// window and completes: about 1 MB of incompressible batches every 30 s, ten times the
    /// bound, for longer than one window.
    #[tokio::test(start_paused = true)]
    async fn test_stream_import_that_keeps_writing_outlasts_the_window() {
        use std::sync::atomic::AtomicU64;

        use crate::consensus_pack::IMPORT_PROGRESS_WINDOW;

        static IN_FLIGHT: AtomicU64 = AtomicU64::new(0);
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let (records, last) = fabricated_chain(&committee, 2, 7, |number, i| {
            incompressible(number * 100 + u64::from(i), 999_000)
        });
        let dir = TempDir::with_prefix("test_import_progress").expect("temp dir");
        let bytes = peer_stream_bytes(dir.path(), &committee, &previous_epoch, &records);

        let target = TempDir::with_prefix("test_import_progress_dst").expect("temp dir");
        let (peer, stream) = tokio::io::duplex(64 << 10);
        let path = target.path().to_owned();
        let started = tokio::time::Instant::now();
        let import = tokio::spawn(async move {
            Inner::stream_import(
                path,
                stream,
                0,
                &previous_epoch,
                last,
                Duration::from_secs(3600),
                None,
                1,
                &IN_FLIGHT,
                (),
            )
            .await
            .map(|(pack, ())| pack)
        });
        // 256 KiB every 7.5 s: about 1 MiB per 30 s.
        let imported = drip_into(peer, &bytes, 256 << 10, Duration::from_millis(7_500), import)
            .await
            .expect("an import that keeps writing completes");
        assert!(started.elapsed() > IMPORT_PROGRESS_WINDOW, "the import outlasted one window");
        drop(imported);
    }

    /// The floor is re-checked on a clock, not only as the import's data log grows: an import
    /// held open while it writes nothing stops with a local `StorageFull` once the free space
    /// falls under the floor plus headroom (here, by two more imports taking their share of the
    /// headroom), within a check interval, and gives its space back. Without the clock this import
    /// would wait on its stream until the record timeout.
    #[tokio::test(start_paused = true)]
    async fn test_stream_import_rechecks_the_floor_on_a_clock() {
        use std::{
            io,
            sync::atomic::{AtomicU64, Ordering},
        };

        use tokio::io::AsyncWriteExt as _;

        use crate::consensus_pack::{
            available_space, PackError, IMPORT_FREE_CHECK_INTERVAL, IMPORT_FREE_HEADROOM,
        };

        static IN_FLIGHT: AtomicU64 = AtomicU64::new(0);
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let dir = TempDir::with_prefix("test_import_floor_clock").expect("temp dir");
        // The stream's header and meta only: the import then waits for the outputs.
        let bytes = peer_stream_bytes(dir.path(), &committee, &previous_epoch, &[]);
        let (mut peer, stream) = tokio::io::duplex(bytes.len() + 1);
        peer.write_all(&bytes).await.expect("write the stream's start");
        let free = available_space(dir.path()).expect("free space");
        assert!(
            free > 4 * IMPORT_FREE_HEADROOM,
            "the test needs {} bytes free",
            4 * IMPORT_FREE_HEADROOM
        );
        // Room for two imports' headroom above the floor (a margin either way for other writers).
        let min_free = free - 2 * IMPORT_FREE_HEADROOM;

        let target = TempDir::with_prefix("test_import_floor_clock_dst").expect("temp dir");
        let path = target.path().to_owned();
        let import = tokio::spawn(async move {
            Inner::stream_import(
                path,
                stream,
                0,
                &previous_epoch,
                ConsensusNumHash::new(1, ConsensusHeaderDigest::default()),
                Duration::from_secs(3600),
                None,
                min_free,
                &IN_FLIGHT,
                (),
            )
            .await
            .map(|_| ())
        });
        // Several checks pass while the import holds (it wrote its meta and waits).
        let started = std::time::Instant::now();
        while target.path().join("epoch-0").join(Inner::DATA_NAME).metadata().is_err() {
            assert!(started.elapsed() < Duration::from_secs(10), "the import never started");
            settle().await;
        }
        for _ in 0..3 {
            tokio::time::advance(IMPORT_FREE_CHECK_INTERVAL).await;
            settle().await;
        }
        assert!(!import.is_finished(), "an import with room keeps going");
        // The free space shrinks under it: two more imports' headroom no longer fits.
        IN_FLIGHT.fetch_add(2, Ordering::SeqCst);
        tokio::time::advance(IMPORT_FREE_CHECK_INTERVAL).await;
        let err = finish(import).await;
        IN_FLIGHT.fetch_sub(2, Ordering::SeqCst);
        drop(peer);
        let err = err.expect_err("the clock's floor check stops the import");
        assert!(
            matches!(&err, PackError::IO(e) if e.kind() == io::ErrorKind::StorageFull),
            "got {err:?}"
        );
        assert_nothing_imported(&target);
        assert_eq!(IN_FLIGHT.load(Ordering::SeqCst), 0, "the stopped import released its slot");
    }

    /// A rejected import leaves no pack behind: its data log was discarded, not sealed in place.
    pub(crate) fn assert_nothing_imported(target: &TempDir) {
        let left = imported_files(target);
        assert!(left.is_empty(), "a rejected import must leave no files behind: {left:?}");
    }

    /// Every file under an import's `epoch-0` directory: its data log and its index files (the
    /// directories that held them may stay).
    fn imported_files(target: &TempDir) -> Vec<std::path::PathBuf> {
        fn walk(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
            let Ok(entries) = std::fs::read_dir(dir) else { return };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, out);
                } else {
                    out.push(path);
                }
            }
        }
        let mut files = Vec::new();
        walk(&target.path().join("epoch-0"), &mut files);
        files
    }

    /// The backward walk: only the final header is authenticated (against the certified record),
    /// so every earlier output is trusted only through the parent links that lead back from it.
    /// An intermediate output replaced by another one (its own parent link intact) breaks the
    /// link from the authentic output after it, and the import fails there with
    /// `InvalidConsensusChain`. An authentic header followed by an altered batch fails at that
    /// batch: its digest is not the next one the header declares (`UnexpectedRecord`).
    #[tokio::test]
    async fn test_stream_import_rejects_an_altered_intermediate_output() {
        use crate::consensus_pack::PackError;

        let temp_dir = TempDir::with_prefix("test_import_backward_walk").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let mut parent = ConsensusHeader::default().digest();
        let outputs: Vec<ConsensusOutput> = (1..=3)
            .map(|number| {
                let output = make_test_output(
                    &committee,
                    number as usize % 4,
                    chain.clone(),
                    number,
                    parent,
                );
                parent = output.digest();
                output
            })
            .collect();
        let certified = ConsensusNumHash::new(3, outputs[2].digest());

        // The authentic chain imports (the control).
        let authentic = peer_stream_bytes(
            temp_dir.path(),
            &committee,
            &previous_epoch,
            &output_records(&outputs),
        );
        let (res, _target) = import_peer_stream(authentic, &previous_epoch, certified).await;
        res.expect("the authentic chain imports").close().await;

        // Output 2 replaced by a different one that still links to output 1.
        let forged = make_test_output(&committee, 0, chain.clone(), 2, outputs[0].digest());
        assert_ne!(forged.digest(), outputs[1].digest(), "the forged output must differ");
        let records = output_records(&[outputs[0].clone(), forged, outputs[2].clone()]);
        let bytes = peer_stream_bytes(temp_dir.path(), &committee, &previous_epoch, &records);
        let (res, target) = import_peer_stream(bytes, &previous_epoch, certified).await;
        let err = res.expect_err("a replaced intermediate output must not import");
        assert!(matches!(err, PackError::InvalidConsensusChain), "got {err:?}");
        assert_nothing_imported(&target);

        // Output 2's header authentic, one of its batches altered.
        let mut records = output_records(&outputs);
        // Records: output 1 is 0..=4 (header and 4 batches), output 2's header is 5.
        let PackRecord::Batch(batch) = &mut records[6] else { panic!("record 6 is a batch") };
        batch.worker_id += 1;
        let bytes = peer_stream_bytes(temp_dir.path(), &committee, &previous_epoch, &records);
        let (res, target) = import_peer_stream(bytes, &previous_epoch, certified).await;
        let err = res.expect_err("an altered intermediate batch must not import");
        assert!(matches!(err, PackError::UnexpectedRecord(_)), "got {err:?}");
        assert_nothing_imported(&target);
    }

    /// A leader certificate for `committee`'s epoch whose payload declares `batches`, authored by
    /// `author`.
    fn leader_with_batches(
        committee: &Committee,
        author: tn_types::AuthorityIdentifier,
        batches: &[Batch],
    ) -> Certificate {
        let mut leader = Certificate::default();
        leader.update_header_author_for_test(author);
        leader.update_header_for_test(
            batches
                .iter()
                .fold(HeaderBuilder::from_header(leader.header()), |builder, batch| {
                    builder.with_payload_batch(batch, 0_u16)
                })
                .build(),
        );
        leader.update_header_epoch_for_test(committee.epoch());
        leader
    }

    /// Output 1 of epoch 0 with `leader` as its only certificate.
    fn header_with_leader(leader: Certificate) -> ConsensusHeader {
        ConsensusHeader {
            parent_hash: Default::default(),
            sub_dag: CommittedSubDag::new(
                vec![leader.clone()],
                leader,
                1,
                ReputationScores::default(),
                None,
                tn_types::EpochSeedChainValue::genesis_placeholder(),
            ),
            number: 1,
            extra: Default::default(),
        }
    }

    /// The import's per-output rejections, each before the offending bytes are written: a header
    /// declaring more batches than any legitimate output (`TooManyBatches`), a batch over the
    /// epoch's byte cap (`BatchTooLarge`), a certificate author outside the epoch's committee
    /// (`UnexpectedRecord`), and a stream that ends cleanly while an output still owes batches
    /// (`MissingBatch`). None leaves a pack behind.
    #[tokio::test]
    async fn test_stream_import_rejects_malformed_outputs() {
        use crate::consensus_pack::PackError;

        let temp_dir = TempDir::with_prefix("test_import_rejections").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let member = committee.authorities().first().expect("committee has authorities").id();
        let reject = |records: Vec<PackRecord>| {
            let bytes = peer_stream_bytes(temp_dir.path(), &committee, &previous_epoch, &records);
            let previous_epoch = previous_epoch.clone();
            async move {
                let final_consensus = ConsensusNumHash::new(3, ConsensusHeaderDigest::default());
                let (res, target) =
                    import_peer_stream(bytes, &previous_epoch, final_consensus).await;
                let err = res.expect_err("a malformed output must not import");
                assert_nothing_imported(&target);
                err
            }
        };

        let wide = make_wide_test_output(
            &committee,
            chain.clone(),
            1,
            ConsensusHeader::default().digest(),
            max_batches_per_output(&committee) + 1,
        );
        let err = reject(vec![PackRecord::Consensus(Box::new(wide.consensus_header()))]).await;
        assert!(matches!(err, PackError::TooManyBatches(_)), "got {err:?}");

        let oversized = Batch::new_for_test(
            vec![vec![0_u8; tn_types::max_batch_size(committee.epoch()) + 1]],
            ExecHeader::default(),
            0,
            committee.epoch(),
        );
        let header = header_with_leader(leader_with_batches(
            &committee,
            member,
            std::slice::from_ref(&oversized),
        ));
        let err =
            reject(vec![PackRecord::Consensus(Box::new(header)), PackRecord::Batch(oversized)])
                .await;
        assert!(matches!(err, PackError::BatchTooLarge { .. }), "got {err:?}");

        let batch = tn_reth::test_utils::batches(chain.clone(), 1).pop().expect("one batch");
        let foreign = tn_types::AuthorityIdentifier::default();
        assert!(committee.authority(&foreign).is_none(), "the author must be foreign");
        let header = header_with_leader(leader_with_batches(
            &committee,
            foreign,
            std::slice::from_ref(&batch),
        ));
        let err =
            reject(vec![PackRecord::Consensus(Box::new(header)), PackRecord::Batch(batch)]).await;
        assert!(
            matches!(&err, PackError::UnexpectedRecord(msg) if msg.contains("not in the epoch")),
            "got {err:?}"
        );

        // Output 1 whole, then output 2's header and only two of its four batches.
        let output1 =
            make_test_output(&committee, 0, chain.clone(), 1, ConsensusHeader::default().digest());
        let output2 = make_test_output(&committee, 1, chain.clone(), 2, output1.digest());
        let mut records = output_records(&[output1, output2]);
        records.truncate(records.len() - 2);
        let err = reject(records).await;
        assert!(matches!(err, PackError::MissingBatch), "got {err:?}");
    }

    /// The import authenticates the final header itself, the moment it is read: a final whose
    /// digest is not the certified one fails before any of its batches is read (here the stream
    /// carries none), and the partial import is discarded rather than sealed.
    #[tokio::test]
    async fn test_stream_import_checks_the_final_before_its_batches() {
        use crate::consensus_pack::PackError;

        let temp_dir = TempDir::with_prefix("test_import_final_check").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let output1 =
            make_test_output(&committee, 0, chain.clone(), 1, ConsensusHeader::default().digest());
        let output2 = make_test_output(&committee, 1, chain.clone(), 2, output1.digest());
        let mut records = output_records(&[output1, output2.clone()]);
        // Output 2's header only: its batches never arrive.
        records.truncate(records.len() - 4);
        let bytes = peer_stream_bytes(temp_dir.path(), &committee, &previous_epoch, &records);

        let certified = ConsensusNumHash::new(2, ConsensusHeaderDigest::default());
        let (res, target) = import_peer_stream(bytes, &previous_epoch, certified).await;
        let err = res.expect_err("a final that is not the certified one must not import");
        assert!(
            matches!(
                err,
                PackError::UnexpectedConsensusDigest { expected, got }
                    if expected == certified.hash && got == output2.digest()
            ),
            "got {err:?}"
        );
        assert_nothing_imported(&target);
    }

    /// An import whose future is dropped part way (a shutdown, or a caller that gives up) is
    /// discarded: its data log and index files are removed, never sealed in place.
    #[tokio::test]
    async fn test_abandoned_stream_import_is_discarded() {
        use tokio::io::AsyncReadExt as _;

        /// A peer that stops sending without closing the stream.
        struct Stalled;
        impl tokio::io::AsyncRead for Stalled {
            fn poll_read(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                _buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Pending
            }
        }

        let temp_dir = TempDir::with_prefix("test_import_abandoned").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let output1 =
            make_test_output(&committee, 0, chain.clone(), 1, ConsensusHeader::default().digest());
        let output2 = make_test_output(&committee, 1, chain.clone(), 2, output1.digest());
        let bytes = peer_stream_bytes(
            temp_dir.path(),
            &committee,
            &previous_epoch,
            &output_records(&[output1, output2]),
        );

        let target = TempDir::with_prefix("test_import_abandoned_dst").expect("temp dir");
        let data = target.path().join("epoch-0").join(Inner::DATA_NAME);
        let import = ConsensusPack::stream_import(
            target.path(),
            std::io::Cursor::new(bytes).chain(Stalled),
            0,
            &previous_epoch,
            ConsensusNumHash::new(5, ConsensusHeaderDigest::default()),
            Duration::from_secs(60),
        );
        // Give up once the import has written its outputs and is waiting for more.
        let written = async {
            while !data.exists() {
                tokio::task::yield_now().await;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        // `select!` drops the import when the wait is over.
        tokio::select! {
            _ = written => {}
            res = import => panic!("a stalled import must not finish: {res:?}"),
        }

        // The import's files go once it notices; it must not leave a sealed log or index behind.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !imported_files(&target).is_empty() && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_nothing_imported(&target);
    }

    /// `batches` forged one-byte-pattern batches of `max_batch_size` each (distinct only by their
    /// `epoch` field), under one epoch-0 header that declares them: a few dozen bytes each on the
    /// wire, a megabyte each to decompress, decode, hash and re-encode.
    fn forged_compressible_stream(
        dir: &Path,
        committee: &Committee,
        previous_epoch: &EpochRecord,
        batches: u32,
    ) -> (Vec<u8>, ConsensusNumHash) {
        let tx = vec![0x5a_u8; tn_types::max_batch_size(committee.epoch())];
        let batches: Vec<Batch> = (0..batches)
            .map(|epoch| Batch::new_for_test(vec![tx.clone()], ExecHeader::default(), 0, epoch))
            .collect();
        let member = committee.authorities().first().expect("committee has authorities").id();
        let header = header_with_leader(leader_with_batches(committee, member, &batches));
        let last = ConsensusNumHash::new(header.number, header.digest());
        let records: Vec<PackRecord> = std::iter::once(PackRecord::Consensus(Box::new(header)))
            .chain(batches_by_digest_list(batches).into_iter().map(PackRecord::Batch))
            .collect();
        (peer_stream_bytes(dir, committee, previous_epoch, &records), last)
    }

    /// `batches` in digest order, as the header-first layout stores an output's batches.
    fn batches_by_digest_list(batches: Vec<Batch>) -> Vec<Batch> {
        batches
            .into_iter()
            .map(|b| (b.digest(), b))
            .collect::<BTreeMap<_, _>>()
            .into_values()
            .collect()
    }

    /// A peer stream of highly compressible batches costs the importer far more CPU than it
    /// costs the peer to send, so the import's CPU work must not run on the caller's async worker:
    /// on a current-thread runtime another task keeps running while it imports.
    #[tokio::test]
    async fn test_stream_import_does_not_starve_the_runtime() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let temp_dir = TempDir::with_prefix("test_import_starve").expect("temp dir");
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let (bytes, last) =
            forged_compressible_stream(temp_dir.path(), &committee, &previous_epoch, 64);
        assert!(bytes.len() < 64 * 1024, "the forged stream is small on the wire");

        let ticks = Arc::new(AtomicU64::new(0));
        let ticker = tokio::spawn({
            let ticks = ticks.clone();
            async move {
                loop {
                    ticks.fetch_add(1, Ordering::Relaxed);
                    tokio::task::yield_now().await;
                }
            }
        });
        tokio::task::yield_now().await;
        let before = ticks.load(Ordering::Relaxed);
        let (res, _target) = import_peer_stream(bytes, &previous_epoch, last).await;
        let during = ticks.load(Ordering::Relaxed) - before;
        ticker.abort();
        res.expect("the forged chain imports (its final is the one asked for)").close().await;
        assert!(during >= 10, "another task ran only {during} times during the import");
    }

    /// The import hashes a batch record's payload instead of re-encoding the decoded batch
    /// (`batch_payload_digest`), so the two must agree for every batch: here over varied batches
    /// (real and one-byte transactions, lengths across the ULEB128 width steps, extreme field
    /// values, a skipped field set), each through the record encode and decode. The premise is
    /// pinned too: bcs refuses a non-canonical encoding of a batch and trailing bytes, so a payload
    /// that decodes is the canonical encoding the digest is defined over.
    #[test]
    fn test_batch_payload_digest_matches_batch_digest() {
        use crate::consensus_pack::{batch_payload_digest, BATCH_RECORD_TAG};

        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let mut batches = tn_reth::test_utils::batches(chain, 4);
        batches.push(Batch::new_for_test(vec![vec![1]], ExecHeader::default(), 0, 0));
        batches.push(Batch::new_for_test(Vec::new(), ExecHeader::default(), 1, 2));
        batches.push(Batch::new_for_test(
            [1, 127, 128, 16_383, 16_384].iter().map(|&len| vec![0xa5; len]).collect(),
            ExecHeader::default(),
            u16::MAX,
            u32::MAX,
        ));
        batches.push(Batch::new_for_test(
            vec![vec![0x5a; tn_types::max_batch_size(0)]],
            ExecHeader::default(),
            3,
            9,
        ));
        let mut odd = Batch::new_for_test(vec![vec![2; 65]], ExecHeader::default(), 7, 11);
        odd.beneficiary = tn_types::Address::repeat_byte(0xee);
        odd.base_fee_per_gas = u64::MAX;
        odd.received_at = Some(42);
        batches.push(odd);
        for batch in batches {
            let payload = tn_types::encode(&PackRecord::Batch(batch.clone()));
            assert_eq!(payload[0], BATCH_RECORD_TAG, "a batch record starts with its tag");
            let PackRecord::Batch(decoded) =
                tn_types::try_decode::<PackRecord>(&payload).expect("the record decodes")
            else {
                panic!("a batch record decodes as a batch");
            };
            assert_eq!(batch_payload_digest(&payload), decoded.digest());
            assert_eq!(decoded.digest(), batch.digest());
        }

        // A transaction count of 1 written as two ULEB128 bytes, and a trailing byte: neither
        // decodes.
        let batch = Batch::new_for_test(vec![vec![7; 3]], ExecHeader::default(), 0, 0);
        let canonical = tn_types::encode(&PackRecord::Batch(batch));
        assert_eq!(canonical[1], 1, "one transaction");
        let mut padded = vec![canonical[0], 0x81, 0x00];
        padded.extend_from_slice(&canonical[2..]);
        assert!(tn_types::try_decode::<PackRecord>(&padded).is_err(), "non-canonical length");
        let mut trailing = canonical;
        trailing.push(0);
        assert!(tn_types::try_decode::<PackRecord>(&trailing).is_err(), "trailing bytes");
    }

    /// Stream the logical bytes (`[0, end)`, without the clean-close sentinel) of the sealed
    /// epoch-0 pack under `dir`, the way a peer serves an epoch.
    async fn epoch0_pack_stream(dir: &Path) -> impl tokio::io::AsyncRead + Unpin {
        use tokio::io::AsyncReadExt as _;
        let data_file = dir.join("epoch-0").join(Inner::DATA_NAME);
        let logical_len = std::fs::metadata(&data_file).expect("meta").len()
            - crate::archive::data_file::SENTINEL_LEN;
        tokio::fs::File::open(&data_file).await.expect("open pack data").take(logical_len)
    }

    /// An imported epoch is written in the current format: a v1 (header-first) peer stream lands
    /// on disk as a v2 pack, so no read of it later has to migrate it, and every output
    /// round-trips unchanged. A v0 (batches-first) source is refused before anything is written —
    /// v0 is only ever migrated on disk — as `InvalidVersion`, which charges the peer no penalty
    /// (an older build's honest bytes).
    #[tokio::test]
    async fn test_stream_import_writes_v2_and_refuses_a_v0_source() {
        for version in [1_u16, PACK_VERSION] {
            let source = TempDir::with_prefix("test_import_v2_src").expect("temp dir");
            let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
            let fixture = CommitteeFixture::builder(MemDatabase::default).build();
            let committee = fixture.committee();
            let previous_epoch = test_previous_epoch(&committee);
            let outputs =
                build_test_pack_version(&source, &committee, &chain, &previous_epoch, 4, version)
                    .await;

            let target = TempDir::with_prefix("test_import_v2_dst").expect("temp dir");
            let imported = ConsensusPack::stream_import(
                target.path(),
                epoch0_pack_stream(source.path()).await,
                0,
                &previous_epoch,
                ConsensusNumHash::new(4, outputs[3].digest()),
                Duration::from_secs(5),
            )
            .await
            .unwrap_or_else(|e| panic!("v{version} source must import, got {e:?}"));
            assert_eq!(imported.version, PACK_VERSION, "v{version} source: handle not v2");
            for expected in &outputs {
                let got = imported.get_consensus_output(expected.number()).await.expect("imported");
                compare_outputs(&got, expected);
            }
            imported.close().await;

            let data_path = target.path().join("epoch-0").join(Inner::DATA_NAME);
            assert_eq!(
                peek_pack_version(&data_path),
                PACK_VERSION,
                "v{version} source: the imported data file must be v2 on disk"
            );
            assert!(
                !ConsensusPack::epoch_is_legacy(target.path(), 0),
                "v{version} source: an import must never be a legacy pack"
            );
            let reopened = ConsensusPack::open_static(target.path(), 0).expect("reopen import");
            for n in 1..=4 {
                reopened.get_consensus_output(n).await.expect("output reads back after reopen");
            }
            reopened.close().await;
        }

        let source = TempDir::with_prefix("test_import_v0_src").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(&source, &committee, &chain, &previous_epoch, 4, 0).await;
        let target = TempDir::with_prefix("test_import_v0_dst").expect("temp dir");
        let Err(err) = ConsensusPack::stream_import(
            target.path(),
            epoch0_pack_stream(source.path()).await,
            0,
            &previous_epoch,
            ConsensusNumHash::new(4, ConsensusHeaderDigest::default()),
            Duration::from_secs(5),
        )
        .await
        else {
            panic!("a v0 source must be refused");
        };
        assert!(matches!(err, super::PackError::InvalidVersion(PACK_VERSION, 0)), "got {err:?}");
        assert!(
            !target.path().join("epoch-0").join(Inner::DATA_NAME).exists(),
            "nothing is written for a refused v0 source"
        );
    }

    /// The v1/v2 import streams each output's batches straight into the pack instead of buffering
    /// the whole output, so the (committee-scaled) per-output decode budget never applies to it:
    /// with that budget forced down to a single byte, a multi-batch epoch still imports.
    #[tokio::test]
    async fn test_stream_import_does_not_buffer_whole_outputs() {
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let v2_source = TempDir::with_prefix("test_import_stream_v2").expect("temp dir");
        let outputs = build_test_pack_version(
            &v2_source,
            &committee,
            &chain,
            &previous_epoch,
            3,
            PACK_VERSION,
        )
        .await;
        {
            let original = ConsensusPack::open_static(v2_source.path(), 0).expect("open source");
            let output = original.get_consensus_output(1).await.expect("source output");
            assert!(
                output.batches().iter().any(|cb| !cb.batches.is_empty()),
                "fixture outputs must carry batches for this test to mean anything"
            );
            original.close().await;
        }

        super::TEST_OUTPUT_BUFFER_BUDGET.with(|c| c.set(Some(1)));
        let streamed = TempDir::with_prefix("test_import_stream_v2_dst").expect("temp dir");
        let streamed_res = ConsensusPack::stream_import(
            streamed.path(),
            epoch0_pack_stream(v2_source.path()).await,
            0,
            &previous_epoch,
            ConsensusNumHash::new(3, outputs[2].digest()),
            Duration::from_secs(5),
        )
        .await;
        // Reset before asserting so a failure doesn't leak the override into other tests on this
        // thread.
        super::TEST_OUTPUT_BUFFER_BUDGET.with(|c| c.set(None));

        let pack = streamed_res.expect("a streamed v2 import must not be bounded by the buffer");
        for n in 1..=3 {
            pack.get_consensus_output(n).await.expect("streamed output reads back");
        }
        pack.close().await;
    }

    /// At the import boundary, bytes the sender produced badly are told apart from a transport
    /// failure. A record that frames but fails its CRC is `UndecodableRecord` (the requester
    /// charges the peer), and so is a stream that ENDS cleanly in the middle of a record (or
    /// before its header): the peer's sync reader only reports a clean end after the peer's own
    /// `End` frame, so the short stream is the sender's. A transport failure mid-record (the
    /// reader errors, e.g. `ConnectionAborted`) is a `ReadError`, never charged.
    #[tokio::test]
    async fn test_stream_import_classifies_bad_bytes_vs_transport_failures() {
        /// A reader that fails the way a dropped connection does.
        struct Aborted;
        impl tokio::io::AsyncRead for Aborted {
            fn poll_read(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                _buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Err(std::io::ErrorKind::ConnectionAborted.into()))
            }
        }

        let source = TempDir::with_prefix("test_import_fault_src").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        build_test_pack_version(&source, &committee, &chain, &previous_epoch, 3, PACK_VERSION)
            .await;
        let data_file = source.path().join("epoch-0").join(Inner::DATA_NAME);
        let mut logical = std::fs::read(&data_file).expect("read pack");
        logical.truncate(logical.len() - crate::archive::data_file::SENTINEL_LEN as usize);
        // Record start offsets: meta, then per output its header and its 4 batches.
        let mut starts = Vec::new();
        {
            let pack =
                Pack::<PackRecord>::open(&data_file, 0, true, PackCompression::ZStd, PACK_VERSION)
                    .expect("open pack");
            let mut iter = pack.raw_iter().expect("iter");
            loop {
                let pos = iter.logical_position();
                match iter.next() {
                    None => break,
                    Some(record) => {
                        record.expect("clean record");
                        starts.push(pos as usize);
                    }
                }
            }
        }
        // A batch record of output 2 (records: 0 meta, 1-5 output 1, 6-10 output 2).
        let batch = starts[8];
        let import = |bytes: Vec<u8>, transport_failure: bool| {
            use tokio::io::AsyncReadExt as _;
            let previous_epoch = previous_epoch.clone();
            async move {
                let target = TempDir::with_prefix("test_import_fault_dst").expect("temp dir");
                let stream: std::pin::Pin<Box<dyn tokio::io::AsyncRead + Send>> =
                    if transport_failure {
                        Box::pin(std::io::Cursor::new(bytes).chain(Aborted))
                    } else {
                        Box::pin(std::io::Cursor::new(bytes))
                    };
                ConsensusPack::stream_import(
                    target.path(),
                    stream,
                    0,
                    &previous_epoch,
                    ConsensusNumHash::new(3, ConsensusHeaderDigest::default()),
                    Duration::from_secs(5),
                )
                .await
                .expect_err("a damaged stream must not import")
            }
        };

        let mut corrupt = logical.clone();
        corrupt[batch + 8] ^= 0xFF;
        let err = import(corrupt, false).await;
        assert!(matches!(err, super::PackError::UndecodableRecord(_)), "CRC-bad record: {err:?}");

        let cut = logical[..batch + 6].to_vec();
        let err = import(cut.clone(), false).await;
        assert!(
            matches!(err, super::PackError::UndecodableRecord(_)),
            "stream ending mid-record: {err:?}"
        );
        let err = import(Vec::new(), false).await;
        assert!(
            matches!(err, super::PackError::UndecodableRecord(_)),
            "stream ending before its header: {err:?}"
        );
        let err = import(cut, true).await;
        assert!(
            matches!(err, super::PackError::ReadError(_)),
            "transport failure mid-record: {err:?}"
        );
    }

    /// PEER PATH: `stream_import` rejects an [`EpochMeta`] whose committee has a single authority
    /// as the sender's undecodable bytes, without panicking and before appending anything.
    ///
    /// No [`Committee`] constructor builds a one-member committee, so the hostile record is written
    /// through test-local shadow types that mirror [`PackRecord::EpochMeta`]'s bcs layout. Two
    /// checks pin the shadow before it is trusted: its encoding equals the real record's byte for
    /// byte, and a well-formed shadow imports far enough to be rejected by `verify_epoch_meta`.
    /// Only the committee's own decode validation can then reject the hostile one.
    #[tokio::test]
    async fn test_stream_import_rejects_single_authority_committee_meta() {
        use std::collections::BTreeMap;

        use serde::{Deserialize, Serialize};
        use tn_types::{Authority, BlockNumHash, BlsPublicKey, BootstrapServer};

        use crate::consensus_pack::{EpochMeta, PackError};

        /// Post-fork wire layout of a [`Committee`]: bcs writes no field names, so only the field
        /// types and their order decide the bytes.
        #[derive(Clone, Debug, Serialize, Deserialize)]
        struct WireCommittee {
            authorities: BTreeMap<BlsPublicKey, Authority>,
            epoch: Epoch,
            bootstrap_servers: BTreeMap<BlsPublicKey, BootstrapServer>,
            num_workers: NonZeroUsize,
        }

        /// Wire layout of an [`EpochMeta`], in its field order.
        #[derive(Debug, Serialize, Deserialize)]
        struct WireEpochMeta {
            epoch: Epoch,
            committee: WireCommittee,
            start_consensus_number: u64,
            genesis_exec_state: BlockNumHash,
            genesis_consensus: ConsensusNumHash,
        }

        /// Wire layout of [`PackRecord`] up to its first variant: bcs tags a variant by its index,
        /// so `EpochMeta` must stay first here as it is there.
        #[derive(Debug, Serialize, Deserialize)]
        enum WirePackRecord {
            EpochMeta(WireEpochMeta),
        }

        /// Write `record` as the only record of an epoch-0 pack, stream-import it into `target`
        /// and return the import's error.
        async fn import_meta(
            target: &Path,
            record: &WirePackRecord,
            previous_epoch: &EpochRecord,
        ) -> PackError {
            let source_dir = TempDir::with_prefix("test_cp_meta_single_src").expect("temp dir");
            let source = source_dir.path().join("peer_stream");
            {
                let mut pack: Pack<WirePackRecord> =
                    Pack::open(&source, 0, false, PackCompression::ZStd, PACK_VERSION)
                        .expect("open peer stream");
                pack.append(record).expect("append meta");
                pack.commit().expect("commit peer stream");
            }
            let stream = tokio::fs::File::open(&source).await.expect("open peer stream");
            ConsensusPack::stream_import(
                target,
                stream,
                0,
                previous_epoch,
                ConsensusNumHash::new(1, ConsensusHeaderDigest::default()),
                Duration::from_secs(5),
            )
            .await
            .expect_err("the meta must not import")
        }

        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        // u32::MAX is past every multi-workers fork point, so the real committee encodes in the
        // post-fork layout the shadow mirrors under any feature set or fork override.
        let real = committee.advance_epoch_for_test(u32::MAX);
        let wire_committee = WireCommittee {
            authorities: real.authorities().into_iter().map(|a| (*a.protocol_key(), a)).collect(),
            epoch: real.epoch(),
            bootstrap_servers: real.bootstrap_servers(),
            num_workers: NonZeroUsize::new(real.number_of_workers()).expect("at least one worker"),
        };
        let wire_meta = |committee: WireCommittee| {
            WirePackRecord::EpochMeta(WireEpochMeta {
                epoch: 0,
                committee,
                start_consensus_number: 1,
                genesis_exec_state: previous_epoch.final_state,
                genesis_consensus: previous_epoch.final_consensus,
            })
        };

        // (1) layout: the shadow encodes byte for byte as the real record.
        let real_meta = PackRecord::EpochMeta(EpochMeta {
            epoch: 0,
            committee: real,
            start_consensus_number: 1,
            genesis_exec_state: previous_epoch.final_state,
            genesis_consensus: previous_epoch.final_consensus,
        });
        assert_eq!(
            tn_types::encode(&wire_meta(wire_committee.clone())),
            tn_types::encode(&real_meta),
            "the shadow types no longer match the PackRecord::EpochMeta wire layout"
        );

        // (2) control: the real decoder reads a well-formed shadow and gets as far as
        // `verify_epoch_meta`, which rejects only the committee's epoch.
        let target = TempDir::with_prefix("test_cp_meta_single_ctl").expect("temp dir");
        let err =
            import_meta(target.path(), &wire_meta(wire_committee.clone()), &previous_epoch).await;
        assert!(matches!(err, PackError::InvalidEpoch(0, _)), "got {err:?}");
        assert!(
            err.to_string().contains(&format!("committee is for epoch {}", u32::MAX)),
            "a different check rejected the control import: {err}"
        );

        // (3) hostile: the same meta with only the first authority. the sender's bytes do not
        // decode, so the import fails as an undecodable record (the requester charges the peer)
        // instead of panicking in the import task.
        let single = WireCommittee {
            authorities: wire_committee.authorities.into_iter().take(1).collect(),
            ..wire_committee
        };
        let target = TempDir::with_prefix("test_cp_meta_single_out").expect("temp dir");
        let err = import_meta(target.path(), &wire_meta(single), &previous_epoch).await;
        let PackError::UndecodableRecord(msg) = &err else {
            panic!("a single-authority meta must be an undecodable record, got {err:?}")
        };
        assert!(
            msg.contains("at least 2 authorities"),
            "a different check rejected the hostile meta: {msg}"
        );

        // rejected before the append: nothing follows the data file's header, if the import got as
        // far as creating the file, so no reader can pick the hostile committee up.
        let data_file = target.path().join("epoch-0").join(Inner::DATA_NAME);
        let appended = data_file.exists()
            && Pack::<PackRecord>::open(&data_file, 0, true, PackCompression::ZStd, PACK_VERSION)
                .expect("reopen the import's data file")
                .record_present_at(DATA_HEADER_BYTES as u64);
        assert!(!appended, "the rejected meta was appended anyway");
    }

    /// The import stops reading at the requested final: outputs a peer streams past it are never
    /// read, so they can neither be imported nor fail an otherwise-valid download.
    #[tokio::test]
    async fn test_stream_import_stops_at_final() {
        let source = TempDir::with_prefix("test_import_final_src").expect("temp dir");
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let committee = fixture.committee();
        let previous_epoch = test_previous_epoch(&committee);
        let outputs =
            build_test_pack_version(&source, &committee, &chain, &previous_epoch, 5, PACK_VERSION)
                .await;

        let target = TempDir::with_prefix("test_import_final_dst").expect("temp dir");
        let pack = ConsensusPack::stream_import(
            target.path(),
            epoch0_pack_stream(source.path()).await,
            0,
            &previous_epoch,
            ConsensusNumHash::new(3, outputs[2].digest()),
            Duration::from_secs(5),
        )
        .await
        .expect("an import must stop cleanly at its final");
        let latest = pack.latest_consensus_header().await.expect("latest").expect("has outputs");
        assert_eq!(latest.number, 3, "the import must end exactly at the requested final");
        assert!(
            !pack.contains_consensus_header_number(4).await.expect("query"),
            "an output past the final must not be imported"
        );
        pack.close().await;
    }

    /// Deterministic BLS seed signature for fork-active fixture headers: the keypair comes
    /// from a seeded rng and BLS signing is deterministic, so the fixture bytes are stable
    /// across runs.
    fn nesting_seed_signature(seed: u64) -> tn_types::BlsSignature {
        use rand::{rngs::StdRng, SeedableRng as _};
        use tn_types::Signer as _;

        let keypair = tn_types::BlsKeypair::generate(&mut StdRng::seed_from_u64(seed));
        keypair.sign(b"pack-nesting-fixture")
    }

    /// A header pinned to `epoch` whose remaining fields all derive from `tag`, giving each
    /// fixture header distinct, fully deterministic bytes.
    fn nesting_header(epoch: tn_types::Epoch, tag: u8) -> tn_types::Header {
        use tn_types::{AuthorityIdentifier, HeaderDigest};

        HeaderBuilder::default()
            .author(AuthorityIdentifier::from_bytes([tag; 32]))
            .round(u32::from(tag))
            .epoch(epoch)
            .created_at(u64::from(tag))
            .parents([HeaderDigest::new([tag; 32])].into_iter().collect())
            .seed_signature(nesting_seed_signature(u64::from(tag)))
            .build()
    }

    /// Tier-1 nesting proof at the pack level (#1032, #1086 PR-1): a [`PackRecord::Consensus`]
    /// whose sub-DAG nests headers of BOTH wire layouts must round-trip byte-exactly through
    /// the pack record codec with deep equality and per-element epoch-gate visibility.
    ///
    /// Under `adiri` the epoch-0 elements are legacy seven-field headers and the `u32::MAX`
    /// element carries `seed_signature`, so the record exercises the legacy→V1 and V1→legacy
    /// visitor hand-offs three levels deep (record → consensus header → sub-DAG → headers);
    /// without `adiri` every element is fork-active and the same record pins the all-V1 path
    /// in the default-feature suite.
    #[test]
    fn test_pack_record_mixed_epoch_sub_dag_round_trip() {
        use crate::consensus_pack::PackRecord;
        use tn_types::{decode, encode, Epoch};

        // Epoch 0 is legacy only under `adiri`; `Epoch::MAX` (far past the `adiri` fork
        // epoch) is fork-active in every build.
        let headers = vec![
            nesting_header(0, 0x11),
            nesting_header(Epoch::MAX, 0x22),
            nesting_header(0, 0x33),
        ];
        let expected_gate: Vec<bool> =
            headers.iter().map(|header| header.seed_signature().is_some()).collect();
        // Anti-vacuity: the sub-DAG genuinely mixes both layouts under `adiri`.
        #[cfg(feature = "adiri")]
        assert_eq!(vec![false, true, false], expected_gate, "adiri epoch 0 must be legacy");
        #[cfg(not(feature = "adiri"))]
        assert_eq!(vec![true, true, true], expected_gate, "non-adiri epochs are all fork-active");

        let consensus = ConsensusHeader {
            parent_hash: ConsensusHeaderDigest::default(),
            sub_dag: CommittedSubDag::new_with_headers_for_test(headers),
            number: 42,
            extra: Default::default(),
        };
        let record = PackRecord::Consensus(Box::new(consensus.clone()));

        // `encode` is exactly the serialization a pack append streams into framing and
        // compression, so a byte round trip here is a byte round trip of the stored record.
        let bytes = encode(&record);
        let decoded: PackRecord = decode(&bytes);
        assert_eq!(
            bytes,
            encode(&decoded),
            "re-encode of the decoded pack record must reproduce the original bytes"
        );

        let decoded_consensus = decoded
            .into_consensus()
            .expect("Consensus record must decode back to the Consensus variant");
        assert_eq!(consensus, decoded_consensus, "pack-record round trip must be deeply equal");
        assert_eq!(
            consensus.digest(),
            decoded_consensus.digest(),
            "consensus header digest must survive the round trip"
        );
        assert_eq!(
            consensus.sub_dag.digest(),
            decoded_consensus.sub_dag.digest(),
            "sub-dag digest must survive the round trip"
        );

        let decoded_gate: Vec<bool> = decoded_consensus
            .sub_dag
            .headers()
            .iter()
            .map(|header| header.seed_signature().is_some())
            .collect();
        assert_eq!(
            expected_gate, decoded_gate,
            "per-element gate visibility must survive the round trip"
        );
    }

    /// Epoch of the frozen pre-fork pack: 406.
    ///
    /// One epoch below `CONSENSUS_REGISTRY_FORK_EPOCH` (407), the documented arming floor of the
    /// multi-workers fork (issue #554), and the same epoch `tn_types`' `LEGACY_FIXTURE_EPOCH`
    /// pins — so the frozen committee vector there and the frozen pack file here describe one wire
    /// moment from opposite ends of the stack.
    ///
    /// One below the floor rather than the floor itself, because the floor is itself a legal fork
    /// epoch: the gate is `>=`, so a fork epoch of 407 would make 407 post-fork and fail the
    /// anti-vacuity assert in `test_golden_legacy_pack_regenerates`. The adiri fork epoch is 570
    /// (floored at 407), so epoch 406 here is pre-fork, and it stays pre-fork under any fork epoch
    /// the floor allows: the embedded [`Committee`] encodes in the legacy single-worker layout. It
    /// is still at or above `SEED_SIGNATURE_FORK_EPOCH` (383), so the nested headers carry
    /// `seed_signature`: exactly the shape of an epoch pack sitting on an adiri node's disk today.
    const LEGACY_PACK_EPOCH: Epoch = 406;

    /// Final consensus number of the epoch before [`LEGACY_PACK_EPOCH`].
    ///
    /// Nonzero on purpose: it keeps the fixture on the `previous_epoch.final_consensus.number + 1`
    /// branch of `Inner::open_append` rather than the epoch-0 special case, so the frozen
    /// `start_consensus_number` is a value the linkage checks can actually disagree with.
    const LEGACY_PACK_PREV_CONSENSUS: u64 = 9_100;

    /// First consensus number in the frozen pack.
    ///
    /// Only the `adiri` lane ever reads it: on a post-fork build the frozen bytes never decode far
    /// enough to have a consensus range at all.
    #[cfg(feature = "adiri")]
    const LEGACY_PACK_FIRST_CONSENSUS: u64 = LEGACY_PACK_PREV_CONSENSUS + 1;

    /// Last consensus number in the frozen pack, which holds two outputs.
    const LEGACY_PACK_LAST_CONSENSUS: u64 = LEGACY_PACK_PREV_CONSENSUS + 2;

    /// FROZEN pre-fork epoch pack: the complete, sealed `epoch-406/data` file (978 bytes) a build
    /// of this crate writes at [`LEGACY_PACK_EPOCH`] on the `adiri` lane — data header, then an
    /// `EpochMeta` record whose [`Committee`] is in the legacy single-worker layout, then two
    /// consensus outputs (header record followed by its batch record, the v1 ordering).
    ///
    /// This is the layout of every consensus pack already on adiri disk: `Committee` is embedded in
    /// `EpochMeta`, the FIRST record of every pack, and bcs is not self-describing. Before the
    /// epoch-gated encoder landed, every adiri node restarting against an existing consensus-db
    /// failed to decode this record and exited 1, and epoch-pack peer sync broke across versions.
    /// The tests below open these exact bytes through every read door in the crate.
    ///
    /// If a test here fails, work out WHICH pin moved before touching this constant:
    ///
    /// - [`LEGACY_PACK_EPOCH`] moving is the one legitimate reason to re-freeze these bytes: the
    ///   epoch is a field of the `EpochMeta`, of every nested header and of every batch, so its
    ///   bytes move with it. Regenerate from `test_golden_legacy_pack_regenerates`, never by hand.
    /// - `tn_types`' `golden_legacy_committee_wire_bytes_pinned` also failing means the committee
    ///   wire layout moved. That is a compatibility break to fix in the encoder, NOT a constant to
    ///   refresh — refreshing it strands every pack already written.
    /// - that pin still passing means the container moved, not the payload: the record framing, the
    ///   crc, the zstd encoder, or the fixture. `test_golden_legacy_pack_regenerates` cross-checks
    ///   the committee bytes inside the frozen container for exactly this reason, so a green
    ///   committee assertion next to a red byte-identity assertion is the "container moved" signal.
    ///
    /// The fixture takes no rng, no clock and no OS-assigned port, so nothing else can move it.
    const GOLDEN_LEGACY_PACK_HEX: &str = "74656c6e6574010091dcabc6ad9363a20100000001000000a9434593aa01000028b52ffd00580d0d0004170096010000026085ae9977dafa1a29bfeecb4ec68ac8b9690e9adfc6757f6fd30dcc0e040d918c7eee1c50cff8f6e749017ebf77fa1d570f9a74ab3abf73a4ab9a2da56e2603e23f75800adc0f0c6cbfb7c9e3b9044fb7f3fbede2ba642ce75e375d5bbf6e8735140260ac7fa63dfc38bbf3712e27a180391bca4ccabf609c5967a0592eff420b6235f3f2b323051cb099acc3969aca310f7ff4191b2d6db43fafc2c9592f7e5f73981107975d3d92b843891e724dbc9f05b5eee5a3b2b1fc782ede8149f30830b8444414010b047f00000191029c41cd032408011220b14a3296426492458270c2e577fdc549b6d67155e5800b0bf96c3f4106b4ae7100a029c602145e9a9f1672b151652377fa8c23fc78ded1add621fe177d33b8ebcd4214009c40e0fcb53429020d03e8f4e471ec73993f9329ad0d76e69cfdfcb08c94aa39fdab28055139b0f6daf33b3fdc294e2bfc1ad914de91f7d6e9f717b4509c047fbc6acc008d2300921000205e8c207a1100b88654650c7403e7886b049c00d2c0070e2df686f8d09a0f642c550918b62b0d7882a193613a78d24e27a71005806fcb4ec500000028b52ffd0058e50500740a02207a017b403bb2f1bcfe223c27bf0d350aa0dc2e7f02f257580d538ac8a36f21223d29010000009601000001000120c0a1c7fd531551d30b3db2802e873b75067059e1d41d433b8e086c0b79143b5e002000309455941aa83bcaa9f33fa21533d526c4b824ef51132c5629a21619f9975befc7fcf1097d590c01356c37ba346bfc2c42203cd4585ccad5b8f09b28c2444dfda62125ab6d4c235efc635ecc10ddf4f447048d2307000833c000bf60980d828607f61b184a03dc39a570361e00000028b52ffd0058ad000060010108019601000014000700031000044e2523027f4c188fe300000028b52ffd0058d50600640c0220e9ef2e767a88948d2c477c097f516a936acdc86a3ea64f290630d28c5030d6e3015237b9c5d795289c9a054ba2761ff631cd622c9d94df6ab749814cede8549d3f02000000960100000200012031a3a82b0b9828c83bafb69afd821c11801ec62cfb6a88b7fed03599e21b507c002000309455941aa83bcaa9f33fa21533d526c4b824ef51132c5629a21619f9975befc7fcf1097d590c01356c37ba346bfc2c42206f9ec6c464377d4f9f935156387873e428662cfe18ef258641136a71aa5cb7da8e2306000833c000bf60980d828607f637033003692185471e00000028b52ffd0058ad000060010108029601000014000700031000044e252302fb1782dc";

    /// Decode [`GOLDEN_LEGACY_PACK_HEX`], failing loudly on a malformed constant.
    fn golden_legacy_pack_bytes() -> Vec<u8> {
        tn_types::hex::decode(GOLDEN_LEGACY_PACK_HEX).expect("frozen hex vector must be valid hex")
    }

    /// Lay the frozen bytes down as a bare `epoch-406/data` file with NO sidecar indexes, and
    /// return its path.
    ///
    /// The strictest shape a read door can be handed: nothing but the pack stream, so whatever it
    /// learns about the epoch it learns by decoding the `EpochMeta` record itself.
    fn write_golden_legacy_data_file(dir: &std::path::Path) -> std::path::PathBuf {
        let base = dir.join(format!("epoch-{LEGACY_PACK_EPOCH}"));
        std::fs::create_dir_all(&base).expect("create pack dir");
        let path = base.join(Inner::DATA_NAME);
        std::fs::write(&path, golden_legacy_pack_bytes()).expect("write frozen data file");
        path
    }

    /// Read a cleanly-closed pack's data file and return its **logical** (served) bytes — the whole
    /// file minus the trailing 8-byte clean-close sentinel a clean close appends. Serving/export is
    /// bounded to exactly this range, so this is the byte-for-byte view a pre-fork peer receives;
    /// the on-disk sentinel is never served. The frozen `GOLDEN_LEGACY_PACK_HEX` fixture is the
    /// wire format, so byte-identity assertions compare against this logical view.
    #[cfg(feature = "adiri")]
    fn read_logical_data_file(dir: &std::path::Path) -> Vec<u8> {
        let path = dir.join(format!("epoch-{LEGACY_PACK_EPOCH}")).join(Inner::DATA_NAME);
        let mut whole = std::fs::read(&path).expect("read data file");
        let logical = whole
            .len()
            .checked_sub(crate::archive::data_file::SENTINEL_LEN as usize)
            .expect("a cleanly-closed pack must carry the clean-close sentinel");
        whole.truncate(logical);
        whole
    }

    /// Deterministic BLS keypair for fixture slot `slot`.
    ///
    /// A fixed scalar rather than a seeded rng, so the derived public key — and with it the
    /// `authorities` map order and every frozen byte above — survives `rand` and `blst` bumps as
    /// well as reruns. The leading bytes stay zero, which keeps the scalar nonzero and far below
    /// the BLS12-381 group order, the only two values `blst` rejects.
    #[cfg(feature = "adiri")]
    fn legacy_pack_bls_keypair(slot: u8) -> tn_types::BlsKeypair {
        let mut scalar = [0_u8; 32];
        scalar[30] = slot;
        scalar[31] = 0x2A;
        tn_types::BlsKeypair::from_bytes(&scalar)
            .expect("fixture bls scalar is a valid private key")
    }

    /// A fixture [`P2pNode`](tn_types::P2pNode) from a fixed ed25519 seed and port.
    ///
    /// ed25519 secret keys *are* 32-byte seeds, so a fixed seed yields a fixed public key with no
    /// rng in the path, and the multiaddr comes from a literal rather than an OS-assigned port.
    /// `rpc` stays `None`: the `Some` arm needs a `url::Url`, which this crate does not depend on,
    /// and `tn_types`' frozen committee vectors already pin both arms.
    #[cfg(feature = "adiri")]
    fn legacy_pack_p2p_node(tag: u8, slot: u8, port: u16) -> tn_types::P2pNode {
        let mut seed = [0_u8; 32];
        seed[0] = tag;
        seed[1] = slot;
        tn_types::P2pNode {
            network_address: format!("/ip4/127.0.0.1/udp/{port}/quic-v1")
                .parse()
                .expect("fixture multiaddr parses"),
            network_key: tn_types::NetworkKeypair::ed25519_from_bytes(seed)
                .expect("a 32-byte array is a valid ed25519 secret seed")
                .public()
                .clone()
                .into(),
            rpc: None,
        }
    }

    /// The frozen pack's committee: two authorities, each with a single-worker bootstrap server.
    ///
    /// Two is the minimum — `Committee::new` (builder) and `CommitteeInner::validate` (decode)
    /// both refuse a committee of one — and the point of the fixture is the wire layout, not the
    /// quorum math, so it stays at the minimum to keep the frozen vector small. One worker per
    /// server is the only shape the legacy layout can express at all.
    #[cfg(feature = "adiri")]
    fn legacy_pack_committee() -> Committee {
        use std::collections::BTreeMap;

        use tn_types::{Address, Authority, BootstrapServer};

        let mut authorities = BTreeMap::new();
        let mut bootstrap_servers = BTreeMap::new();
        for slot in 0..2_u8 {
            let key = *legacy_pack_bls_keypair(slot).public();
            authorities.insert(key, Authority::new_for_test(key, Address::repeat_byte(slot + 1)));
            bootstrap_servers.insert(
                key,
                BootstrapServer::new(
                    legacy_pack_p2p_node(0xB0, slot, 40_000 + u16::from(slot)),
                    vec![legacy_pack_p2p_node(0xC0, slot, 41_000 + u16::from(slot))],
                ),
            );
        }
        Committee::new_for_test(authorities, LEGACY_PACK_EPOCH, bootstrap_servers)
    }

    /// The previous epoch's record the frozen pack links to.
    ///
    /// Every field here is frozen INTO the pack: `open_append` copies `final_state` and
    /// `final_consensus` into the `EpochMeta` and derives `start_consensus_number` from them, and
    /// `verify_epoch_meta` re-checks all three plus the committee key set on every import and
    /// validation. Feeding this record to those doors therefore pins the meta's fields, not just
    /// its committee.
    #[cfg(feature = "adiri")]
    fn legacy_pack_previous_epoch(committee: &Committee) -> EpochRecord {
        EpochRecord {
            epoch: LEGACY_PACK_EPOCH - 1,
            committee: committee.bls_keys().iter().copied().collect(),
            next_committee: committee.bls_keys().iter().copied().collect(),
            final_state: tn_types::BlockNumHash::new(4_242, tn_types::B256::repeat_byte(0x5E)),
            final_consensus: ConsensusNumHash::new(
                LEGACY_PACK_PREV_CONSENSUS,
                ConsensusHeaderDigest::from([0x7A_u8; 32]),
            ),
            ..Default::default()
        }
    }

    /// One fully deterministic output for the frozen pack: a single-certificate sub-DAG whose
    /// leader header references exactly one batch.
    ///
    /// `tag` seeds every value that distinguishes one fixture output from another (round,
    /// `created_at`, the batch's payload bytes, and which authority authors it), so the two outputs
    /// differ in every hashed field while neither reaches for a clock or an rng. The seed signature
    /// is a real BLS signature over a fixed message: BLS signing takes no nonce, so it is
    /// reproducible, and it is on the wire at this epoch because the seed-signature fork is active
    /// here.
    #[cfg(feature = "adiri")]
    fn legacy_pack_output(
        committee: &Committee,
        number: u64,
        parent: ConsensusHeaderDigest,
        tag: u8,
    ) -> ConsensusOutput {
        use tn_types::Signer as _;

        let batch =
            Batch::new_for_test(vec![vec![tag; 8]], ExecHeader::default(), 0, LEGACY_PACK_EPOCH);
        let authorities = committee.authorities();
        let authority = authorities
            .get(usize::from(tag) % authorities.len())
            .expect("modulo keeps the index in range");
        let seed_signature = legacy_pack_bls_keypair(0xF0).sign(b"pack-fixture-seed");
        let header = HeaderBuilder::default()
            .author(authority.id())
            .round(u32::from(tag))
            .epoch(LEGACY_PACK_EPOCH)
            .created_at(u64::from(tag))
            .seed_signature(seed_signature)
            .with_payload_batch(&batch, 0_u16)
            .build();
        let mut leader = Certificate::default();
        leader.update_header_for_test(header);
        let sub_dag = CommittedSubDag::new(
            vec![leader.clone()],
            leader,
            u64::from(tag),
            ReputationScores::default(),
            None,
            tn_types::EpochSeedChainValue::genesis_placeholder(),
        );
        let batch_digests: VecDeque<BlockHash> = [batch.digest()].into_iter().collect();
        ConsensusOutput::new(
            sub_dag,
            parent,
            number,
            false,
            batch_digests,
            vec![CertifiedBatch { address: authority.execution_address(), batches: vec![batch] }],
        )
    }

    /// The frozen pack's two outputs, chained: the first parents off the previous epoch's final
    /// consensus header, the second off the first. Tags 1 and 2 land on different authorities, so
    /// both committee members author one output and the decoder's author lookup is exercised for
    /// each.
    #[cfg(feature = "adiri")]
    fn legacy_pack_outputs(committee: &Committee, previous: &EpochRecord) -> Vec<ConsensusOutput> {
        let mut parent = previous.final_consensus.hash;
        let mut outputs = Vec::new();
        for (number, tag) in (previous.final_consensus.number + 1..).zip([1_u8, 2]) {
            let output = legacy_pack_output(committee, number, parent, tag);
            parent = output.digest();
            outputs.push(output);
        }
        outputs
    }

    /// Write the fixture pack through the normal write path (`save_consensus_output`) into `dir`,
    /// pinned to the pre-fork data-file version, and return the resulting `data` file bytes.
    ///
    /// On the `adiri` lane at [`LEGACY_PACK_EPOCH`] the gated encoder emits the legacy committee
    /// layout, which `tn_types`' differentials prove is byte-identical to the pre-#554 derive. A
    /// pack this writes at that epoch therefore IS a pre-fork pack, byte for byte — which is what
    /// makes freezing its output a fixture of history rather than of this build. The version is
    /// pinned to v1 explicitly: `open_append` now stamps the current `PACK_VERSION` (v2, which adds
    /// the clean-close sentinel) into fresh files, so regenerating through the version-pinning door
    /// keeps the fixture a faithful pre-sentinel artifact.
    #[cfg(feature = "adiri")]
    async fn write_legacy_pack(dir: &std::path::Path) -> Vec<u8> {
        let committee = legacy_pack_committee();
        let previous_epoch = legacy_pack_previous_epoch(&committee);
        let pack =
            ConsensusPack::open_append_version(dir, previous_epoch.clone(), committee.clone(), 1)
                .expect("open fixture pack for append");
        for output in legacy_pack_outputs(&committee, &previous_epoch) {
            pack.save_consensus_output(output).await.expect("save fixture output");
        }
        pack.persist().await.expect("persist fixture pack");
        drop(pack);
        // Return the logical (served) bytes — the frozen fixture is the wire format, without the
        // on-disk clean-close sentinel.
        read_logical_data_file(dir)
    }

    /// Materialize a complete pack directory (data file plus sidecar indexes) in `dir` FROM the
    /// frozen bytes, by feeding them to `stream_import` the way a peer stream arrives.
    ///
    /// `stream_import` is the only path that builds a pack's indexes from a record stream, so it is
    /// how the doors that need sidecars (`open_static`, and reading outputs back through
    /// `open_append_exists` / `open_append`) get an on-disk pack whose records are provably the
    /// frozen records — asserted here, so every caller inherits the guarantee. The import writes
    /// the current (v2) format, so only the data header differs from the frozen v1 bytes.
    #[cfg(feature = "adiri")]
    async fn import_golden_legacy_pack(dir: &std::path::Path) {
        let frozen = golden_legacy_pack_bytes();
        let source = dir.join("peer_stream");
        std::fs::write(&source, &frozen).expect("write peer stream");
        let committee = legacy_pack_committee();
        let previous_epoch = legacy_pack_previous_epoch(&committee);
        let stream = tokio::fs::File::open(&source).await.expect("open peer stream");
        // The frozen pack's last header: the final the import authenticates.
        let last = crate::archive::pack_iter::PackIter::<PackRecord, _>::open(
            std::io::BufReader::new(File::open(&source).expect("open frozen pack")),
            LEGACY_PACK_EPOCH as u64,
            frozen.len() as u64,
        )
        .expect("the frozen pack iterates")
        .filter_map(|record| match record.expect("a frozen record") {
            PackRecord::Consensus(header) => Some(header.digest()),
            _ => None,
        })
        .last()
        .expect("the frozen pack has outputs");
        let pack = ConsensusPack::stream_import(
            dir,
            stream,
            LEGACY_PACK_EPOCH,
            &previous_epoch,
            ConsensusNumHash::new(LEGACY_PACK_LAST_CONSENSUS, last),
            Duration::from_secs(5),
        )
        .await
        .expect("stream import of the frozen pre-fork pack");
        pack.persist().await.expect("persist imported pack");
        drop(pack);
        assert_frozen_records_as_v2(dir, "stream import");
    }

    /// Assert the pack under `dir` holds the frozen fixture's records byte for byte (so the legacy
    /// committee layout inside the meta, and every header and batch, are exactly as frozen) under a
    /// current-format (v2) data header. The import and the writable doors store v2 (v2 is the only
    /// writable format); the records are carried over unchanged.
    #[cfg(feature = "adiri")]
    fn assert_frozen_records_as_v2(dir: &std::path::Path, what: &str) {
        use crate::archive::pack::DATA_HEADER_BYTES;

        let on_disk = read_logical_data_file(dir);
        let frozen = golden_legacy_pack_bytes();
        assert_eq!(
            tn_types::hex::encode(&on_disk[DATA_HEADER_BYTES..]),
            tn_types::hex::encode(&frozen[DATA_HEADER_BYTES..]),
            "{what}: the frozen pre-fork records were rewritten"
        );
        let data_path = dir.join(format!("epoch-{LEGACY_PACK_EPOCH}")).join(Inner::DATA_NAME);
        let version = Pack::<PackRecord>::open(
            &data_path,
            LEGACY_PACK_EPOCH as u64,
            true,
            PackCompression::ZStd,
            PACK_VERSION,
        )
        .expect("open data read-only")
        .version();
        assert_eq!(version, PACK_VERSION, "{what}: the pack must be stored in the current format");
    }

    /// Assert `pack`'s handle-level committee is the frozen pre-fork committee, in the legacy
    /// single-worker shape.
    ///
    /// `Committee`'s `PartialEq` deliberately ignores bootstrap servers, so the map is compared
    /// separately — without that a pack whose bootstrap hints decoded to something else entirely
    /// would compare equal.
    #[cfg(feature = "adiri")]
    fn assert_legacy_pack_committee(pack: &ConsensusPack) {
        let expected = legacy_pack_committee();
        assert_eq!(pack.epoch(), LEGACY_PACK_EPOCH, "pack epoch moved");
        assert_eq!(pack.committee().epoch(), LEGACY_PACK_EPOCH, "meta committee epoch moved");
        assert_eq!(pack.committee().size(), 2, "meta committee authority count moved");
        assert_eq!(
            pack.committee().number_of_workers(),
            1,
            "the legacy layout carries no worker count, so it must decode as single-worker"
        );
        assert_eq!(pack.committee().bootstrap_servers().len(), 2, "bootstrap server count moved");
        assert!(
            pack.committee().bootstrap_servers().values().all(|server| server.num_workers() == 1),
            "the legacy layout holds exactly one worker per bootstrap server"
        );
        assert_eq!(*pack.committee(), expected, "the meta holds a different committee");
        assert_eq!(
            pack.committee().bootstrap_servers(),
            expected.bootstrap_servers(),
            "the meta holds different bootstrap servers"
        );
    }

    /// Read both frozen outputs back through `pack` and compare them to the fixture, and confirm
    /// the frozen `start_consensus_number` by rejecting the number just below it.
    #[cfg(feature = "adiri")]
    async fn assert_legacy_pack_outputs(pack: &ConsensusPack) {
        let committee = legacy_pack_committee();
        let previous_epoch = legacy_pack_previous_epoch(&committee);
        let expected = legacy_pack_outputs(&committee, &previous_epoch);
        for output in &expected {
            let read_back = pack.get_consensus_output(output.number()).await.unwrap_or_else(|e| {
                panic!("read output {} from the frozen pack: {e}", output.number())
            });
            compare_outputs(&read_back, output);
        }
        assert!(
            pack.get_consensus_output(LEGACY_PACK_PREV_CONSENSUS).await.is_err(),
            "a number below the frozen start_consensus_number must be rejected"
        );
        assert!(
            !pack
                .contains_consensus_header_number(LEGACY_PACK_PREV_CONSENSUS)
                .await
                .expect("query the frozen pack"),
            "the frozen pack must not claim the previous epoch's final consensus number"
        );
        assert!(
            pack.contains_consensus_header_number(LEGACY_PACK_LAST_CONSENSUS)
                .await
                .expect("query the frozen pack"),
            "the frozen pack must claim its own last consensus number"
        );
    }

    /// ANCHOR (adiri): the frozen pre-fork pack is exactly what this build's normal write path
    /// produces at [`LEGACY_PACK_EPOCH`], so the fixture cannot drift away from the encoder it is
    /// meant to hold still.
    ///
    /// Also the anti-vacuity check for the whole group: it asserts the two gates that decide the
    /// frozen layout, so a stray `TN_MULTI_WORKERS_FORK_EPOCH` in the environment (or a fork epoch
    /// moved below its 407 floor) fails here with a diagnosis instead of downstream as an
    /// unexplained byte diff.
    #[cfg(feature = "adiri")]
    #[tokio::test]
    async fn test_golden_legacy_pack_regenerates() {
        use tn_types::{encode, forks};

        assert!(
            !forks::multi_workers_fork_active(LEGACY_PACK_EPOCH),
            "epoch {LEGACY_PACK_EPOCH} must be PRE-fork for the frozen pack to be a legacy-layout \
             pack; is TN_MULTI_WORKERS_FORK_EPOCH set in the environment, or has the fork epoch \
             been moved below its 407 floor?"
        );
        assert!(
            forks::seed_signature_active(LEGACY_PACK_EPOCH),
            "epoch {LEGACY_PACK_EPOCH} must be seed-signature-active for the frozen headers to \
             carry seed_signature; is TN_SEED_SIGNATURE_FORK_EPOCH set in the environment?"
        );

        let first = TempDir::with_prefix("golden_legacy_pack_a").expect("temp dir");
        let bytes = write_legacy_pack(first.path()).await;
        assert_eq!(
            tn_types::hex::encode(&bytes),
            GOLDEN_LEGACY_PACK_HEX,
            "the pre-fork write path diverged from the frozen pack"
        );

        // a second, independent write of the same fixture must produce the same file: no rng,
        // clock or OS-assigned port leaked into the fixture
        let second = TempDir::with_prefix("golden_legacy_pack_b").expect("temp dir");
        assert_eq!(
            write_legacy_pack(second.path()).await,
            bytes,
            "the fixture pack is not reproducible"
        );

        // Cross-check the committee bytes INSIDE the frozen container. This separates the two ways
        // the byte-identity assertion above can fail: if this still passes, the container moved
        // (framing, crc, zstd) and not the committee wire layout.
        let pack = ConsensusPack::open_append_exists(first.path(), LEGACY_PACK_EPOCH)
            .expect("reopen the pack just written");
        assert_eq!(
            tn_types::hex::encode(encode(pack.committee())),
            tn_types::hex::encode(encode(&legacy_pack_committee())),
            "the committee stored in the frozen pack is not the legacy-layout fixture committee"
        );
        assert_legacy_pack_committee(&pack);
    }

    /// DOOR 1 (adiri): warm restart — `open_append_exists`, the door that exited 1 in production.
    ///
    /// Driven twice over the same frozen bytes: first as a bare `data` file with no sidecar
    /// indexes, which is the strictest form (everything the door knows about the epoch it decodes
    /// out of the `EpochMeta` record itself), then over a full pack directory, where the frozen
    /// outputs must also read back. v2 is the only writable format, so the writable door migrates
    /// the frozen v1 pack to v2; the migration must carry every record over byte for byte.
    #[cfg(feature = "adiri")]
    #[tokio::test]
    async fn test_golden_legacy_pack_opens_append_exists() {
        let bare = TempDir::with_prefix("golden_legacy_warm_bare").expect("temp dir");
        write_golden_legacy_data_file(bare.path());
        {
            let pack = ConsensusPack::open_append_exists(bare.path(), LEGACY_PACK_EPOCH)
                .expect("warm restart against a bare frozen pre-fork data file");
            // The frozen fixture is a v1 (pre-sentinel) pack; the writable door migrates it to the
            // current format before appending anything.
            assert_eq!(pack.version, PACK_VERSION, "a warm restart must migrate the v1 pack to v2");
            assert!(!pack.is_static(), "a warm-restart handle is writable");
            assert_legacy_pack_committee(&pack);
            pack.persist().await.expect("persist");
        }
        assert_frozen_records_as_v2(bare.path(), "warm restart");

        let full = TempDir::with_prefix("golden_legacy_warm_full").expect("temp dir");
        import_golden_legacy_pack(full.path()).await;
        let pack = ConsensusPack::open_append_exists(full.path(), LEGACY_PACK_EPOCH)
            .expect("warm restart against a complete frozen pre-fork pack");
        assert_legacy_pack_committee(&pack);
        assert_legacy_pack_outputs(&pack).await;
    }

    /// DOOR 2 (adiri): historical reads — `open_static` over the frozen bytes.
    #[cfg(feature = "adiri")]
    #[tokio::test]
    async fn test_golden_legacy_pack_opens_static() {
        let dir = TempDir::with_prefix("golden_legacy_static").expect("temp dir");
        import_golden_legacy_pack(dir.path()).await;

        let pack = ConsensusPack::open_static(dir.path(), LEGACY_PACK_EPOCH)
            .expect("read-only open of the frozen pre-fork pack");
        assert!(pack.is_static(), "open_static must yield a read-only handle");
        assert_legacy_pack_committee(&pack);
        assert_legacy_pack_outputs(&pack).await;
    }

    /// DOOR 3 (adiri): peer epoch sync — `stream_import` of the frozen bytes.
    ///
    /// The load-bearing assertion is record identity: importing and then serving a pre-fork pack
    /// must leave the meta record (with its legacy committee layout) and every output exactly as it
    /// arrived. The import stores them under a v2 data header, the only writable format.
    #[cfg(feature = "adiri")]
    #[tokio::test]
    async fn test_golden_legacy_pack_stream_imports() {
        let dir = TempDir::with_prefix("golden_legacy_import").expect("temp dir");
        // asserts the imported data file holds the frozen records under a v2 header
        import_golden_legacy_pack(dir.path()).await;

        let committee = legacy_pack_committee();
        let previous_epoch = legacy_pack_previous_epoch(&committee);
        let expected = legacy_pack_outputs(&committee, &previous_epoch);
        let pack = ConsensusPack::open_append_exists(dir.path(), LEGACY_PACK_EPOCH)
            .expect("reopen the imported pack");
        assert_legacy_pack_committee(&pack);
        assert_legacy_pack_outputs(&pack).await;

        // serving: the bytes handed to a peer decode back to the same outputs under the pack's own
        // (legacy-layout) committee
        for output in &expected {
            let served = pack
                .get_consensus_output_bytes(output.number())
                .await
                .expect("serve a frozen output to a peer");
            let decoded = pack.decode_output(served).await.expect("peer-side decode");
            compare_outputs(&decoded, output);
        }
        pack.persist().await.expect("persist after serving");
        drop(pack);

        assert_frozen_records_as_v2(dir.path(), "import then serve");
    }

    /// DOOR 4 (adiri): the meta-compare arm of `open_append`.
    ///
    /// Reopening a pre-fork pack with the same committee takes the compare branch — the meta this
    /// build constructs must equal the one decoded off disk — so it must succeed WITHOUT appending
    /// a second `EpochMeta` record. The file length and bytes are unchanged.
    #[cfg(feature = "adiri")]
    #[tokio::test]
    async fn test_golden_legacy_pack_reopens_append_without_duplicate_meta() {
        let dir = TempDir::with_prefix("golden_legacy_reappend").expect("temp dir");
        import_golden_legacy_pack(dir.path()).await;
        let data_file =
            dir.path().join(format!("epoch-{LEGACY_PACK_EPOCH}")).join(Inner::DATA_NAME);
        let len_before = std::fs::metadata(&data_file).expect("stat data file").len();

        let committee = legacy_pack_committee();
        let previous_epoch = legacy_pack_previous_epoch(&committee);
        {
            let pack =
                ConsensusPack::open_append(dir.path(), previous_epoch.clone(), committee.clone())
                    .expect("reopen the frozen pre-fork pack for append with the same committee");
            assert_legacy_pack_committee(&pack);
            assert_legacy_pack_outputs(&pack).await;
            pack.persist().await.expect("persist");
        }

        assert_eq!(
            std::fs::metadata(&data_file).expect("stat data file").len(),
            len_before,
            "open_append grew a pre-fork pack, so it appended a duplicate EpochMeta"
        );
        assert_frozen_records_as_v2(dir.path(), "reopen for append");

        // A validation pass proves the file still holds exactly one EpochMeta: a second one is
        // reported as an EpochMetaMismatch issue.
        let report = crate::pack_validate::validate_pack_file(
            &data_file,
            LEGACY_PACK_EPOCH,
            Some(&previous_epoch),
        )
        .expect("validate after reopen");
        assert_eq!(
            report.verdict,
            crate::pack_validate::Verdict::Valid,
            "reopened pre-fork pack no longer validates: {:?}",
            report.issues
        );
    }

    /// DOOR 5 (adiri): the offline validator — `validate_pack_file` over the bare frozen bytes.
    ///
    /// Run with the previous epoch's record so the full `verify_epoch_meta` linkage executes: this
    /// is what pins the frozen meta's `start_consensus_number`, `genesis_exec_state`,
    /// `genesis_consensus` and committee key set, not just its committee layout.
    #[cfg(feature = "adiri")]
    #[test]
    fn test_golden_legacy_pack_validates() {
        use crate::pack_validate::{validate_pack_file, Verdict};

        let dir = TempDir::with_prefix("golden_legacy_validate").expect("temp dir");
        let data_file = write_golden_legacy_data_file(dir.path());
        let previous_epoch = legacy_pack_previous_epoch(&legacy_pack_committee());

        let report = validate_pack_file(&data_file, LEGACY_PACK_EPOCH, Some(&previous_epoch))
            .expect("validate the frozen pre-fork pack");
        assert_eq!(
            report.verdict,
            Verdict::Valid,
            "the frozen pre-fork pack must validate clean: {:?}",
            report.issues
        );
        assert_eq!(report.epoch, LEGACY_PACK_EPOCH);
        assert_eq!(
            report.start_consensus_number, LEGACY_PACK_FIRST_CONSENSUS,
            "frozen start_consensus_number moved"
        );
        assert_eq!(report.consensus_count, 2, "frozen consensus record count moved");
        assert_eq!(report.batch_count, 2, "frozen batch record count moved");
        assert_eq!(report.first_consensus_number, Some(LEGACY_PACK_FIRST_CONSENSUS));
        assert_eq!(report.last_consensus_number, Some(LEGACY_PACK_LAST_CONSENSUS));
    }

    /// PIN (non-adiri): the frozen pre-fork bytes are indecodable in a build whose multi-workers
    /// gate is active from genesis, and every read door says so loudly.
    ///
    /// This documents the build-gate contract at the storage layer rather than a gap: no non-adiri
    /// network carries pre-fork packs, so mainnet's gate is active at every epoch and the legacy
    /// layout is unreadable there BY DESIGN. What matters is that it fails with an error instead of
    /// decoding into a plausible-looking committee — a silent misparse of the first record of every
    /// pack is how a node ends up verifying consensus against the wrong validator set.
    #[cfg(not(feature = "adiri"))]
    #[tokio::test]
    async fn test_golden_legacy_pack_rejected_without_adiri() {
        assert!(
            tn_types::forks::multi_workers_fork_active(LEGACY_PACK_EPOCH),
            "a non-adiri build must be post-fork at every epoch, epoch {LEGACY_PACK_EPOCH} included"
        );

        let dir = TempDir::with_prefix("golden_legacy_non_adiri").expect("temp dir");
        let data_file = write_golden_legacy_data_file(dir.path());

        // the warm-restart door: the pack is a pre-v2 format, so this door first tries to migrate
        // it up to v2 — but the legacy-layout meta cannot decode on a post-fork build, so
        // the migration reports the pack corrupt (re-sync) and the open fails loudly rather
        // than misparsing the committee. (Before the pre-v2 pack was opened directly and
        // failed with `EpochLoad`; either way the meta-decode failure is surfaced, never
        // silently accepted.)
        let warm = ConsensusPack::open_append_exists(dir.path(), LEGACY_PACK_EPOCH);
        assert!(
            matches!(
                warm,
                Err(super::PackError::CorruptPack(_)) | Err(super::PackError::EpochLoad(_))
            ),
            "expected the legacy-layout meta to fail decoding, got {:?}",
            warm.map(|pack| pack.epoch())
        );

        // The offline validator reports the same failure rather than a clean pack. Anti-vacuity:
        // the failure must NOT be an open error — the frozen container (data header, framing) is
        // well formed on every lane, and only the legacy-layout record inside it is unreadable
        // here. Without that the assertion would also pass on a garbage constant.
        let validated =
            crate::pack_validate::validate_pack_file(&data_file, LEGACY_PACK_EPOCH, None);
        match validated {
            Err(super::PackError::Open(e)) => {
                panic!("the frozen pack container must open on any lane, got open error {e}")
            }
            Err(_) => {}
            Ok(report) => panic!(
                "the offline validator must reject legacy-layout bytes on a post-fork build, got \
                 {:?}",
                report.verdict
            ),
        }

        // The peer-sync door: the stream's header reads, and its first record, the legacy-layout
        // meta, fails to decode. Pinned to that decode failure: the default previous record and
        // final digest would fail the import later anyway (a meta that decoded fails
        // `verify_epoch_meta`), so a bare `is_err()` would pass whatever the meta decode did. No
        // free-space floor, so the result does not depend on the disk the test runs on.
        let source = dir.path().join("peer_stream");
        std::fs::write(&source, golden_legacy_pack_bytes()).expect("write peer stream");
        let stream = tokio::fs::File::open(&source).await.expect("open peer stream");
        let imported = TempDir::with_prefix("golden_legacy_non_adiri_import").expect("temp dir");
        let import = ConsensusPack::stream_import_with_floor(
            imported.path(),
            stream,
            LEGACY_PACK_EPOCH,
            &EpochRecord::default(),
            ConsensusNumHash::new(LEGACY_PACK_LAST_CONSENSUS, ConsensusHeaderDigest::default()),
            Duration::from_secs(5),
            0,
        )
        .await;
        assert!(
            matches!(
                import,
                Err(super::PackError::UndecodableRecord(ref m)) if m.starts_with("deserialize value")
            ),
            "peer sync must reject the legacy-layout meta as undecodable on a post-fork build, got \
             {:?}",
            import.map(|pack| pack.epoch())
        );
    }
}
