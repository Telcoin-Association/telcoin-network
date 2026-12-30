//! Snapshot export and restore for reth's EVM state.
//!
//! This module has two sides. The export side ([`PinnedStateView`]) streams a state-only dump out
//! of a live node into an [exec state pack](tn_storage::exec_state_pack); the restore side
//! ([`SnapshotRestorer`]) rebuilds that pack into a fresh datadir. The
//! [restore documentation](SnapshotRestorer) covers the rebuild algorithm; the rest of these module
//! docs describe the export side.
//!
//! # Export: pinned, read-consistent view over reth's EVM state
//!
//! [`RethEnv::pin_state_view`] opens a single reth read-only database provider on the reth
//! database ([`RethDbEnv`]) and calls `disable_long_read_transaction_safety()` on its transaction.
//! Both backends enforce a read transaction timeout (`--db.read-transaction-timeout`, MDBX's five
//! minutes by default) so that a forgotten reader cannot stall page reuse: MDBX aborts a reader
//! past it, tn-lmdb marks it, and either way its later calls fail with `ReadTransactionTimeout`. A
//! full-state export can easily run longer than that. Disabling the guard exempts *only this one
//! transaction*: it does not touch any env-wide configuration, so other readers and the writer
//! keep their normal safety limits. A long export holds back page reuse while it runs, and on
//! tn-lmdb the adapter (`tn_lmdb_reth`) logs a long-reader warning, at most once a minute, while a
//! reader has held a superseded snapshot for over a minute.
//!
//! The returned [`PinnedStateView`] owns the provider (whose transaction itself keeps the database
//! environment alive) and is [`Send`], so an uploader can move it into a background task and stream
//! the export off the hot path.
//!
//! # Both storage layouts export the same pack
//!
//! The pack holds plain addresses and plain storage slots. In reth's storage v1 layout the export
//! walks the plain state tables. Storage v2 keeps no plain state, only the hashed tables, so the
//! export takes the plain keys from the history indices instead: `AccountsHistory` is keyed by
//! plain address and `StoragesHistory` by plain `(address, slot)` (TN-0112), and every key that
//! holds state has a history shard (see [`PinnedStateView::export_state_pack`]). It then reads each
//! key's current value through reth's latest state provider, which hashes the key. Both layouts
//! emit the same accounts and slots in the same order, so the same state gives the same pack
//! bytes.
//!
//! # Storage format is the exec state pack (not JSONL)
//!
//! [`PinnedStateView::export_state_pack`] writes an [`ExecStatePackWriter`]: the caller-supplied
//! state root and block header(s), then one
//! [`ExecStateAccount`](tn_storage::exec_state_pack::ExecStateAccount) per account. The pack is a
//! compact, CRC32- and zstd-framed binary artifact (see `tn_storage::exec_state_pack`) — it
//! does not go through reth's private JSONL `init_from_state_dump` path at all. The restore side
//! rebuilds state from the pack directly using reth's *public* state-insertion and trie building
//! blocks.
//!
//! # Why the state root is not recomputed on export
//!
//! [`PinnedStateView::export_state_pack`] takes the expected state root as a parameter and simply
//! records it. It deliberately does not recompute the root from the pinned transaction: a from-tx
//! recompute on a live database just re-reads the already-cached trie tables and proves nothing
//! about the state rows we actually stream. The restore side is the real check — it rebuilds
//! the trie from scratch out of the accounts in the pack and hard-fails on any mismatch.
//!
//! # Trust boundary: what restore verifies, and what it trusts
//!
//! Restore proves internal consistency, not provenance. It verifies that the pack's accounts
//! rebuild from scratch to both the pack's declared state root and `header(B).state_root`, that
//! the header window is contiguous by block number, hash-linked from each header to its
//! predecessor, and tipped by a header matching the claimed `final_state` number and hash, and
//! (in [`SnapshotRestorer::finish`]) that the reconstructed tip matches `final_state`. It does
//! NOT verify that `final_state` itself belongs to the canonical chain: no consensus provenance
//! or signature check happens in this module, so `final_state` is the trusted input here: a
//! restore against a forged window that is internally consistent and tipped by the claimed final
//! block would succeed. Callers are expected to supply a `final_state` they have verified: `tn db
//! load-state` pins it to an epoch record checked against that epoch's super-quorum certificate.
//! Because a header hash commits to every field of its header, including `parent_hash`, the
//! linkage walk carries such a caller's guarantee from the tip down through the whole window.
//! Genesis is never taken from the snapshot; it always comes from the local chain spec, which
//! remains the trust root.
//!
//! The linkage walk's own consumer set has narrowed: nothing in the restore reads the CONTENT of a
//! window header below `B` any more. The entry-readiness precondition is a single pinned state read
//! at `B` (no prior-epoch header scan), so the `BLOCKHASH` opcode — which resolves ancestor hashes
//! for blocks inside the window — is now the sole consumer of the sub-`B` headers. They are still
//! scaffolded with real hashes and still walked for linkage: `BLOCKHASH` returning a hash that does
//! not belong to the chain the tip commits to would diverge execution from the fleet.

use crate::{
    error::{TnRethError, TnRethResult},
    traits::TelcoinNode,
    RethConfig, RethDatabaseT, RethDb, RethDbEnv, RethEnv,
};
use alloy::consensus::constants::KECCAK_EMPTY;
use eyre::{eyre, WrapErr as _};
use reth_db::{
    cursor::DbCursorRO,
    table::Table,
    tables::{
        AccountsHistory, AccountsTrie, BlockBodyIndices, Bytecodes, HashedAccounts, HashedStorages,
        HeaderNumbers, PlainAccountState, PlainStorageState, StoragesHistory, StoragesTrie,
    },
    transaction::{DbTx, DbTxMut},
};
use reth_primitives_traits::{Account, StorageEntry};
use reth_provider::{
    AccountReader, BlockWriter, ChainStateBlockWriter, DBProvider, DatabaseProvider,
    DatabaseProviderFactory, HashingWriter, HistoryWriter, LatestStateProviderRef, ProviderError,
    PruneCheckpointWriter, StageCheckpointWriter, StateProvider, StateWriter,
    StaticFileProviderFactory, StaticFileSegment, StaticFileWriter, StorageSettingsCache,
    TrieWriter,
};
use reth_prune_types::{PruneCheckpoint, PruneMode, PruneSegment};
use reth_revm::{
    bytecode::Bytecode,
    db::states::{PlainStorageChangeset, StateChangeset},
};
use reth_stages_types::{StageCheckpoint, StageId};
use reth_trie::{IntermediateStateRootState, StateRoot, StateRootProgress};
use reth_trie_db::DatabaseStateRoot;
use std::{iter::Peekable, path::Path};
use tn_storage::exec_state_pack::{
    ExecStateAccountMeta, ExecStatePackReader, ExecStatePackWriter, ExecStateStats, StateEntry,
    BLOCKHASH_ANCESTORS, STORAGE_CHUNK_SLOTS,
};
use tn_types::{
    gas_accumulator::{entry_fee_for_worker, GasAccumulator},
    Address, BlockBody, BlockNumHash, Bytes, ExecHeader, SealedBlock, SealedHeader, TaskManager,
    WorkerId, B256, U256,
};
use tracing::{debug, info};

/// The pinned read-only transaction type of the reth database — with long-read safety disabled.
type PinnedTx = <RethDbEnv as RethDatabaseT>::TX;

/// The pinned read-only database provider: [`PinnedTx`] plus the storage layout it reads.
type PinnedProvider = DatabaseProvider<PinnedTx, TelcoinNode>;

/// Emit a scaffold-progress log every this many blocks. The chain scaffold's cost scales with chain
/// height (not state size), so on a mature chain the header/body loops churn through millions of
/// static-file writes; periodic logging makes a long scaffold observable instead of silent.
const SCAFFOLD_LOG_INTERVAL: u64 = 500_000;

/// A read-consistent view of reth's EVM state pinned to the tip at open time.
///
/// Wraps a single reth read-only database provider whose transaction has been exempted from the
/// read transaction timeout (see the module docs). The view reads only database-resident
/// tables: the plain state tables under storage v1, the history indices and hashed state tables
/// under storage v2, and `Bytecodes`, `HeaderNumbers` and `BlockBodyIndices` in both. The provider
/// is kept for its storage layout and its latest state reads; nothing the view reads lives in
/// static files.
///
/// The transaction keeps its MVCC snapshot for as long as this value lives, so callers should drop
/// it promptly once the export finishes to let the database reclaim retained pages.
pub struct PinnedStateView {
    /// The pinned read-only provider. `Send`, and self-sufficient for keeping the env alive.
    provider: PinnedProvider,
}

impl PinnedStateView {
    /// Sanity-check that the pin observes the boundary tip the caller expects.
    ///
    /// Performs two point reads against the pinned transaction: `HeaderNumbers[expected.hash]` must
    /// equal `expected.number`, and the highest key in `BlockBodyIndices` (the last executed block)
    /// must also equal `expected.number`. Returns `Ok(false)` on any mismatch so the caller can
    /// skip a stale or unexpected snapshot rather than shipping the wrong state; `Ok(true)` only
    /// when both reads agree with `expected`.
    pub fn verify_tip(&self, expected: BlockNumHash) -> TnRethResult<bool> {
        let tx = self.provider.tx_ref();
        // the header hash must resolve to the expected number
        match tx.get::<HeaderNumbers>(expected.hash).map_err(ProviderError::from)? {
            Some(number) if number == expected.number => {}
            _ => return Ok(false),
        }

        // the highest block-body-indices key is the last executed block, i.e. the pinned tip
        let mut cursor = tx.cursor_read::<BlockBodyIndices>().map_err(ProviderError::from)?;
        match cursor.last().map_err(ProviderError::from)? {
            Some((number, _)) if number == expected.number => Ok(true),
            _ => Ok(false),
        }
    }

    /// Stream the full EVM state at the pinned view into an exec state pack in `out_dir`.
    ///
    /// The pack records the caller-supplied `state_root` and `headers` (snapshot header first, then
    /// recent ancestors — the snapshot header's `state_root` must equal `state_root`), followed by
    /// one account each, emitted in ascending plain address order, each with its storage in
    /// ascending plain slot order. Accounts and their storage are produced by a merge join of an
    /// account source and a storage source keyed by plain address, walked in lockstep so each is
    /// scanned once (`export_plain_state`); bytecode is resolved with one `Bytecodes` point read
    /// per contract account against the pinned transaction. Zero-valued storage slots are omitted
    /// (an absent slot is already zero in the trie, so keeping a zeroed row would only bloat the
    /// pack). Only plain keys and values are written — the restore side rebuilds the hashed,
    /// history, and trie tables itself.
    ///
    /// # Sources by storage layout
    ///
    /// - **v1**: the `PlainAccountState` and dup-sorted `PlainStorageState` cursors.
    /// - **v2** (no plain state): the plain keys come from the history indices, and each value from
    ///   reth's latest state provider, which reads `HashedAccounts`/`HashedStorages` by the key's
    ///   hash. `AccountsHistory` yields every address with a shard and `StoragesHistory` every
    ///   `(address, slot)` with a shard (both keyed plain, TN-0112, in the same order as the plain
    ///   tables); an address or slot that no longer holds state (an account emptied away, a slot
    ///   set back to zero) reads as absent and is skipped, exactly as v1 has no row for it.
    ///
    /// The v2 walk is complete because every key that holds state has a history shard. Genesis
    /// writes one for each allocated account and slot (`insert_genesis_history`). A block writes
    /// one for each account whose info its reverts change and each slot its reverts list
    /// (`HistoryTransitions::from_reverts`, TN-0111): an account the block creates, even with no
    /// storage, reverts to "absent", and every slot a block sets is in the account's storage
    /// revert. A snapshot restore writes one for each account and slot it imports
    /// ([`SnapshotRestorer::import_state`]). Validators are archive nodes and never prune history
    /// (`ensure_archive_mode`). `snapshot_export_is_identical_in_both_storage_layouts` exports the
    /// same chain from a v1 and a v2 datadir and compares the bytes. Were a key ever missing from
    /// the history, the pack's accounts would hash to another root than the one it records, and
    /// the restore refuses it ([`SnapshotRestorer::import_state`]): never a silently short pack.
    ///
    /// # Memory profile
    ///
    /// Mirrors the bound [`SnapshotRestorer::import_state`] documents for the opposite direction:
    /// at most one account header, one [`STORAGE_CHUNK_SLOTS`]-bounded storage chunk buffer
    /// (~4 MiB), and one account's bytecode are resident at a time. Storage streams from the
    /// cursor into per-chunk buffers flushed as they fill, so a whale account's storage is never
    /// fully materialized, and bytecode is re-read per contract account instead of memoized, so
    /// nothing this function allocates scales with a single account's slot count or with the
    /// number of distinct bytecodes in state.
    ///
    /// Returns the [`ExecStateStats`] the writer accumulated.
    pub fn export_state_pack(
        &self,
        state_root: B256,
        headers: &[ExecHeader],
        out_dir: &Path,
    ) -> TnRethResult<ExecStateStats> {
        let tx = self.provider.tx_ref();
        let mut writer = ExecStatePackWriter::create(out_dir, state_root, headers)
            .map_err(|e| TnRethError::Snapshot(format!("failed to create state pack: {e}")))?;

        // one point read per contract account, deliberately NOT memoized: a memo would retain
        // every distinct bytecode until the walk ends, so exporter memory would scale with the
        // number of contracts in state. The read hits the already-open pinned transaction that is
        // walking the state anyway.
        let resolve_code = move |address: Address, hash: B256| {
            tx.get::<Bytecodes>(hash)
                .map_err(ProviderError::from)?
                .ok_or_else(|| {
                    TnRethError::Snapshot(format!(
                        "bytecode {hash} referenced by account {address} is missing from the \
                         Bytecodes table"
                    ))
                })
                .map(|bytecode| bytecode.original_bytes())
        };

        if self.provider.cached_storage_settings().use_hashed_state() {
            // storage v2: plain keys from the history indices, values from the hashed state
            let state = LatestStateProviderRef::new(&self.provider);
            let addresses = distinct_keys(
                cursor_rows(tx.cursor_read::<AccountsHistory>().map_err(ProviderError::from)?)
                    .map(|row| row.map(|(key, _)| key.key)),
            );
            let accounts = addresses.filter_map(|address| {
                address
                    .and_then(|address| {
                        Ok(state.basic_account(&address)?.map(|account| (address, account)))
                    })
                    .transpose()
            });
            let slot_keys = distinct_keys(
                cursor_rows(tx.cursor_read::<StoragesHistory>().map_err(ProviderError::from)?)
                    .map(|row| row.map(|(key, _)| (key.address, key.sharded_key.key))),
            );
            let slots = slot_keys.filter_map(|key| {
                key.and_then(|(address, slot)| {
                    Ok(state
                        .storage(address, slot)?
                        .map(|value| (address, StorageEntry { key: slot, value })))
                })
                .transpose()
            });
            export_plain_state(accounts, slots, resolve_code, &mut writer)?;
        } else {
            // storage v1: both plain tables are keyed by address in the same order, so a single
            // forward pass over each suffices
            let accounts =
                cursor_rows(tx.cursor_read::<PlainAccountState>().map_err(ProviderError::from)?);
            let slots = cursor_rows(
                tx.cursor_dup_read::<PlainStorageState>().map_err(ProviderError::from)?,
            );
            export_plain_state(accounts, slots, resolve_code, &mut writer)?;
        }

        writer
            .finish()
            .map_err(|e| TnRethError::Snapshot(format!("failed to finish state pack: {e}")))
    }
}

/// Every row of `cursor`'s table in key order (a dup-sorted table's duplicates included): `first()`
/// seeds the walk and `next()` advances it.
fn cursor_rows<T: Table>(
    mut cursor: impl DbCursorRO<T>,
) -> impl Iterator<Item = TnRethResult<(T::Key, T::Value)>> {
    let mut started = false;
    std::iter::from_fn(move || {
        let step = if started {
            cursor.next()
        } else {
            started = true;
            cursor.first()
        };
        step.map_err(ProviderError::from).map_err(TnRethError::from).transpose()
    })
}

/// `keys` with consecutive repeats dropped: one key per run of history shards, which share their
/// key and differ only in the shard's highest block. Errors pass through.
fn distinct_keys<K: Copy + PartialEq>(
    keys: impl Iterator<Item = TnRethResult<K>>,
) -> impl Iterator<Item = TnRethResult<K>> {
    let mut previous = None;
    keys.filter(move |key| match key {
        Ok(key) if previous == Some(*key) => false,
        Ok(key) => {
            previous = Some(*key);
            true
        }
        Err(_) => true,
    })
}

/// Sink for the streamed export walk: one header per account followed by that account's bounded
/// storage chunks.
///
/// [`ExecStatePackWriter`] is the production sink; tests substitute a recording sink to observe
/// the exporter's chunk cadence — that storage is flushed per chunk as the cursor drains, never
/// materialized whole.
trait StatePackSink {
    /// Begin a new account: record its header (address, nonce, balance, and any bytecode).
    fn account_header(
        &mut self,
        address: Address,
        nonce: u64,
        balance: U256,
        code: Option<Bytes>,
    ) -> TnRethResult<()>;

    /// Append one bounded chunk (at most [`STORAGE_CHUNK_SLOTS`] slots) of the current account's
    /// storage. `address` identifies the account for error context only.
    fn storage_chunk(&mut self, address: Address, slots: Vec<(B256, B256)>) -> TnRethResult<()>;
}

impl StatePackSink for ExecStatePackWriter {
    fn account_header(
        &mut self,
        address: Address,
        nonce: u64,
        balance: U256,
        code: Option<Bytes>,
    ) -> TnRethResult<()> {
        self.append_account_header(address, nonce, balance, code)
            .map_err(|e| TnRethError::Snapshot(format!("failed to append account {address}: {e}")))
    }

    fn storage_chunk(&mut self, address: Address, slots: Vec<(B256, B256)>) -> TnRethResult<()> {
        self.append_storage_chunk_owned(slots).map_err(|e| {
            TnRethError::Snapshot(format!(
                "failed to append storage chunk for account {address}: {e}"
            ))
        })
    }
}

/// Merge-join walk over accounts and storage rows keyed by plain address and slot, streaming each
/// account into `sink` as one header plus [`STORAGE_CHUNK_SLOTS`]-bounded storage chunks.
///
/// Both sources must yield rows in ascending address order (the cursor order of
/// `PlainAccountState` / `PlainStorageState`, and of the history indices storage v2 walks instead;
/// see [`PinnedStateView::export_state_pack`]); storage rows must additionally arrive in strictly
/// ascending slot-key order within each account, which [`stream_account_slots`] verifies rather
/// than assumes since the pack's deterministic chunk layout depends on it. Storage rows for
/// addresses with no account row (a db inconsistency in v1, an account no longer in state in v2)
/// contribute no account and are dropped; zero-valued slots are elided. `resolve_code` is invoked
/// once per contract account (any account whose `bytecode_hash` is set and is not
/// [`KECCAK_EMPTY`]); resolved bytes are handed straight to the sink and never retained here.
///
/// # Memory profile
///
/// At most one account header, one storage chunk buffer (at most [`STORAGE_CHUNK_SLOTS`] slots),
/// and one resolved bytecode are live at a time; no allocation is sized by a single account's
/// slot count or by the number of distinct bytecodes.
fn export_plain_state<A, S, C, W>(
    mut accounts: A,
    slots: S,
    mut resolve_code: C,
    sink: &mut W,
) -> TnRethResult<()>
where
    A: Iterator<Item = TnRethResult<(Address, Account)>>,
    S: Iterator<Item = TnRethResult<(Address, StorageEntry)>>,
    C: FnMut(Address, B256) -> TnRethResult<Bytes>,
    W: StatePackSink,
{
    let mut slots = slots.peekable();
    accounts.try_for_each(|row| {
        let (address, account) = row?;
        let code = account
            .bytecode_hash
            .filter(|hash| *hash != KECCAK_EMPTY)
            .map(|hash| resolve_code(address, hash))
            .transpose()?;
        sink.account_header(address, account.nonce, account.balance, code)?;
        stream_account_slots(&mut slots, address, sink)
    })
}

/// Drain `slots` of every row at or before `address` — rows for earlier addresses are orphans the
/// merge join drops — and stream the kept slots into `sink` in [`STORAGE_CHUNK_SLOTS`]-bounded
/// chunks, flushing each chunk as soon as it fills. Rows for addresses after `address` are left
/// un-consumed for the next account.
///
/// Slot keys must arrive in strictly ascending order (the dup-sort invariant of
/// `PlainStorageState`, and the key order of `StoragesHistory`); a violation is reported as an
/// error rather than silently re-sorted, because chunk contents and boundaries — and therefore the
/// pack's bytes — depend on that order.
fn stream_account_slots<S, W>(
    slots: &mut Peekable<S>,
    address: Address,
    sink: &mut W,
) -> TnRethResult<()>
where
    S: Iterator<Item = TnRethResult<(Address, StorageEntry)>>,
    W: StatePackSink,
{
    // pull every row that is not a known row for a LATER address (errors are pulled too, so they
    // propagate out of the fold below); keep this account's non-zero slots, dropping orphans and
    // zero-valued rows
    let mut rows = std::iter::from_fn(|| {
        slots.next_if(|row| !row.as_ref().is_ok_and(|(row_address, _)| *row_address > address))
    })
    .filter_map(|row| {
        row.map(|(row_address, entry)| {
            (row_address == address && !entry.value.is_zero())
                .then(|| (entry.key, B256::from(entry.value.to_be_bytes::<32>())))
        })
        .transpose()
    });

    let (last_chunk, _) =
        rows.try_fold((Vec::new(), None::<B256>), |(mut chunk, previous), row| {
            let (key, value) = row?;
            previous.is_none_or(|prev| prev < key).then_some(()).ok_or_else(|| {
                TnRethError::Snapshot(format!(
                    "the storage source yielded out-of-order slot {key} for account \
                     {address}: not strictly above the preceding slot"
                ))
            })?;
            chunk.push((key, value));
            let chunk = if chunk.len() == STORAGE_CHUNK_SLOTS {
                sink.storage_chunk(address, chunk)?;
                Vec::new()
            } else {
                chunk
            };
            Ok::<_, TnRethError>((chunk, Some(key)))
        })?;
    if last_chunk.is_empty() {
        Ok(())
    } else {
        sink.storage_chunk(address, last_chunk)
    }
}

impl std::fmt::Debug for PinnedStateView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedStateView").finish_non_exhaustive()
    }
}

impl RethEnv {
    /// Open a read-only database provider pinned to the current tip for snapshot export.
    ///
    /// Its transaction is exempted from the read transaction timeout (see the module docs) so a
    /// full-state export can run past it, on either backend. The returned [`PinnedStateView`] is
    /// `Send` and self-contained, ready to be handed to a background task.
    pub fn pin_state_view(&self) -> TnRethResult<PinnedStateView> {
        // one RO transaction, exempted from the read transaction timeout. The view keeps the
        // provider around it for the storage layout and the latest state reads; every table it
        // reads lives in the db
        let provider = self
            .blockchain_provider()
            .database_provider_ro()?
            .disable_long_read_transaction_safety();
        Ok(PinnedStateView { provider })
    }
}

/// Rebuilds a state-only snapshot into a fresh, empty datadir.
///
/// The restore side is the inverse of [`PinnedStateView`]: it takes the exec state pack produced by
/// [`PinnedStateView::export_state_pack`] plus a contiguous window of real headers ending at the
/// snapshot's final block `B`, and reconstructs enough of the reth database that the node can
/// resume at `B` from consensus. It restores STATE only — the pre-`B` block bodies, receipts, and
/// transaction history are never shipped (the node does not re-execute them; it follows consensus
/// forward from `B`).
///
/// # Why restore does not use reth's `init_from_state_dump`
///
/// reth's `init_from_state_dump` is private and JSONL-only. Instead,
/// [`import_state`](Self::import_state) streams the pack's accounts through reth's *public*
/// state-insertion building blocks ([`StateWriter::write_state_changes`] for plain state and
/// bytecode, [`HashingWriter`] for the hashed tables, [`HistoryWriter`] for the history indices)
/// one account header and one bounded storage chunk at a time, then recomputes the state root from
/// scratch with [`StateRoot`] — the same hashed/history tables and the same from-scratch check
/// `init_from_state_dump` performs internally, without the JSONL parser.
///
/// # Why this reimplements reth's `setup_without_evm`
///
/// reth ships `reth_cli_commands::init_state::setup_without_evm`, which does almost exactly what
/// [`import_chain_scaffold`](Self::import_chain_scaffold) does, but it is unusable here for two
/// reasons: it fills every dummy header below the tip with a `B256::ZERO` hash, which would break
/// the `BLOCKHASH` opcode for blocks inside the shipped window; and pulling it in drags the whole
/// `reth-cli-commands` dependency tree. So the scaffold is reimplemented with real hashes for the
/// window headers and zero-hash dummies only strictly below it.
///
/// # Epoch-boundary requirement (validated, not assumed)
///
/// Snapshots are taken at epoch boundaries: `B` must be the block that closed an epoch. The
/// restored node's first epoch entry seeds its worker count and per-worker base fees from ONE
/// pinned state read at the previous epoch's closing block — which, for a restored node, is `B`
/// itself — and its accumulator catchup scans forward from the entered epoch's first block
/// (`B + 1`). [`entry_readiness_precondition`](Self::entry_readiness_precondition) VALIDATES this
/// shape against the imported state instead of trusting the operator: a mid-epoch `B` would pin
/// the fee read to a block the close-time write path never touched and leave catchup a scan range
/// whose earlier blocks the snapshot omitted.
///
/// # Restore algorithm
///
/// A full restore drives the methods in order:
///
/// 1. [`open`](Self::open) builds the provider factory from the local config and REFUSES a datadir
///    that already holds chain data (restore never overwrites, and genesis — the trust root —
///    always comes from the local chain spec, never the snapshot).
/// 2. [`import_chain_scaffold`](Self::import_chain_scaffold) clears the genesis alloc from the
///    state tables and writes a header-only chain up to `B` (real hashes in the window, zero-hash
///    dummies below it), so the state import has a real `header(B)` to check its recomputed root
///    against. It first records the restored-state floor marker (= `B`, the window's final block,
///    the only block whose state the restore imports), so every later env over this datadir refuses
///    pinned state reads below `B`.
/// 3. [`import_state`](Self::import_state) streams the pack's accounts into reth's state tables one
///    account header and one bounded storage chunk at a time, recomputes the state root from
///    scratch, and hard-fails on any mismatch with `header(B).state_root`.
/// 4. [`entry_readiness_precondition`](Self::entry_readiness_precondition) verifies `B` is an
///    epoch-closing block and that the imported state at `B` can seed the node's first epoch entry
///    (worker count and per-worker base fees from one pinned read).
/// 5. [`finish`](Self::finish) persists the finalized/safe markers at `B` and sanity-checks the
///    reconstructed tip.
#[derive(Debug)]
pub struct SnapshotRestorer {
    /// The execution environment opened over the (initially empty) restore datadir.
    ///
    /// Built once in [`SnapshotRestorer::open`]; its in-memory canonical state stays empty for the
    /// life of the restore (nothing is committed through the canonical path), so every read falls
    /// through to the committed database tip — which is exactly what the post-import
    /// entry-readiness reads at block `B` need.
    reth_env: RethEnv,
}

/// Check that `window` is a header window `SnapshotRestorer::import_chain_scaffold` can scaffold up
/// to `final_state` (block `B`): not empty, `B` above genesis, its tip block `B` with
/// `final_state`'s hash, not including genesis, starting at or below the EVM `BLOCKHASH` lookback's
/// floor, contiguous and parent-hash linked. The scaffold runs it first; `db load-state
/// --verify-only` runs it on a bundle before the restore would.
pub fn check_scaffold_window(
    window: &[SealedHeader],
    final_state: BlockNumHash,
) -> eyre::Result<()> {
    let header_b = window
        .last()
        .ok_or_else(|| eyre!("snapshot restore: cannot scaffold an empty header window"))?;
    let b = final_state.number;

    // cheap invariant checks. `scaffold_window` only normalizes, and the pack-vs-record check sees
    // the tip alone, so the scaffold makes these itself: a mis-shaped window would silently
    // corrupt it
    if b == 0 {
        return Err(eyre!("snapshot restore: cannot scaffold at genesis (block 0)"));
    }
    if header_b.number != b || header_b.hash() != final_state.hash {
        return Err(eyre!(
            "snapshot restore: window tip {}:{} does not match final_state {b}:{}",
            header_b.number,
            header_b.hash(),
            final_state.hash
        ));
    }
    let window_start = window[0].number;
    if window_start == 0 {
        return Err(eyre!("snapshot restore: window must not include genesis (block 0)"));
    }
    // defense-in-depth floor (issue #1174): every block below `window_start` is scaffolded
    // with a zero hash, so a window that does not cover the EVM `BLOCKHASH` lookback below
    // the tip (or reach block 1) would let the first post-restore block read a zero hash
    // inside its lookback and fork this node's state root off the fleet. The honest
    // exporter always ships this window (`gather_headers` in `tn-node`); only a truncated
    // or corrupted pack fails here.
    let floor = b.saturating_sub(BLOCKHASH_ANCESTORS - 1).max(1);
    (window_start <= floor).then_some(()).ok_or_else(|| {
        eyre!(
            "snapshot restore: window start {window_start} does not cover the BLOCKHASH \
             lookback (need <= {floor} for tip {b})"
        )
    })?;
    for (i, header) in window.iter().enumerate() {
        let expected = window_start + i as u64;
        if header.number != expected {
            return Err(eyre!(
                "snapshot restore: window is not contiguous at index {i}: expected block \
                 {expected}, got {}",
                header.number
            ));
        }
    }
    // parent-hash linkage. `final_state.hash` is pinned upstream to the certificate-verified
    // `EpochRecord.final_state`, and a header hash commits to every field of that header,
    // including its `parent_hash`. Walking the links therefore carries the certificate's
    // coverage from the tip down through every ancestor this scaffold writes, instead of
    // trusting the bundle's producer for them. Number contiguity alone accepts a header that
    // sits at the right height with arbitrary ancestry.
    window.iter().zip(window.iter().skip(1)).try_for_each(|(parent, child)| {
        (child.parent_hash == parent.hash()).then_some(()).ok_or_else(|| {
            eyre!(
                "snapshot restore: window is not hash-linked at block {}: parent_hash {} does \
                 not match block {}'s hash {}",
                child.number,
                child.parent_hash,
                parent.number,
                parent.hash()
            )
        })
    })?;
    Ok(())
}

impl SnapshotRestorer {
    /// Open a restorer over an empty datadir, refusing any datadir that already holds chain data.
    ///
    /// Builds the [`RethEnv`] the same way the node does (which initializes genesis from the local
    /// chain spec), then refuses to continue if the canonical tip is above genesis. `init_genesis`
    /// is non-destructive — it early-returns when a matching genesis is already present and errors
    /// on a genesis mismatch — so running it before this emptiness check can never overwrite chain
    /// data; the datadir is untouched at the point this refuses.
    ///
    /// Must be called from within a tokio runtime (the provider factory captures the current
    /// runtime handle).
    pub fn open(
        reth_config: &RethConfig,
        db: RethDb,
        task_manager: &TaskManager,
    ) -> eyre::Result<Self> {
        let reth_env =
            RethEnv::new(reth_config, task_manager, db, None, GasAccumulator::default())?;

        // a fresh or genesis-only datadir sits at block 0; any higher tip means the datadir
        // already holds chain data that restore must not clobber.
        let tip = reth_env.last_block_number()?;
        if tip > 0 {
            return Err(eyre!(
                "refusing to restore into a non-empty datadir: canonical tip is block {tip} \
                 (restore requires an empty datadir)"
            ));
        }

        Ok(Self { reth_env })
    }

    /// Write a header-only chain scaffold up to the snapshot's final block `B`.
    ///
    /// Account and storage history checkpoints make reth reject state reads below `B`, including
    /// RPC reads that bypass the restored-state floor on [`RethEnv`]. Window headers remain
    /// available for block lookups and `BLOCKHASH`.
    ///
    /// `window` is a contiguous, ascending, parent-hash-linked run of the real headers that end at
    /// `final_state` (block `B`); it must not include genesis, and it must cover the EVM
    /// `BLOCKHASH` lookback: its first block must be at or below
    /// `max(1, B - ([`BLOCKHASH_ANCESTORS`] - 1))`. Those properties are re-checked here
    /// ([`check_scaffold_window`], before anything is written) rather than assumed, so every caller
    /// of this `pub` API gets them. This method, run once before
    /// [`import_state`](Self::import_state):
    ///
    /// - Clears the genesis alloc from `PlainAccountState`, `PlainStorageState`, `HashedAccounts`,
    ///   `HashedStorages`, `AccountsTrie`, and `StoragesTrie` (the plain tables are already empty
    ///   under storage v2). `init_genesis` (run in [`open`](Self::open)) wrote the genesis alloc
    ///   into these tables, but the pack OMITS zero-valued storage slots; a genesis slot later
    ///   zeroed on-chain would otherwise survive the import and diverge the recomputed state root.
    ///   `Bytecodes` and the genesis header are deliberately kept.
    /// - Appends headers `1..=B-1` to the Headers static file: the real header (with its real hash)
    ///   for every block inside `window`, and a zero-hash dummy for every block below it. Real
    ///   hashes inside the window keep `BLOCKHASH` resolvable.
    /// - Advances the transactions/receipts/senders static-file segments to `B-1`, inserts block
    ///   `B` itself with an empty body (advancing headers, transactions and senders to `B`), and
    ///   advances receipts to `B` — mirroring reth's own dummy-chain shaping so the segments stay
    ///   internally consistent. Under storage v2 it also advances the account and storage changeset
    ///   segments to `B` with an empty changeset per block: every static-file segment then ends at
    ///   the stage checkpoints, which the startup consistency check (`check_consistency` in
    ///   `RethEnv::new`) requires.
    /// - Writes `HeaderNumbers` (hash → number) for every window header so `BLOCKHASH` resolves by
    ///   hash, and sets every stage checkpoint to `B`.
    /// - Writes the datadir's restored-state floor marker (= `B`, the window's final block) BEFORE
    ///   any of the above commits, so pinned state reads below `B` are refused for the life of this
    ///   datadir (`read_only_state_db` in `env/mod.rs`).
    ///
    /// Static files are committed BEFORE the database provider, as a persist commits them: a
    /// crash between the two leaves static files at `B` beside a database still at genesis (every
    /// stage checkpoint at 0, the `Finish` one [`open`](Self::open) reads included). The next
    /// start's consistency check (`check_consistency` in `RethEnv::new`) prunes static files ahead
    /// of the database's checkpoints, so the next `open` finds a genesis-only datadir and the
    /// restore runs again, rewriting the floor marker. The other order would leave the database
    /// ahead of the static files, which that check cannot heal and the start refuses.
    pub fn import_chain_scaffold(
        &self,
        window: &[SealedHeader],
        final_state: BlockNumHash,
    ) -> eyre::Result<()> {
        check_scaffold_window(window, final_state)?;
        // the window is not empty (checked), and its tip is block B
        let b = final_state.number;
        let window_start = window[0].number;
        let header_b = &window[window.len() - 1];

        // persist the restored-state floor (= block B, the ONLY block whose state the restore
        // imports) BEFORE any chain data commits: a crash cannot produce a restored datadir
        // without its floor. The floor is B and not the window's first block because window
        // headers below B resolve by hash (their HeaderNumbers rows are written below) yet carry
        // no state — a pin there would silently read every account as "never written" — while
        // blocks below the window already fail loudly on an unresolvable hash
        self.reth_env.write_restored_state_floor(b)?;

        info!(
            target: "tn::reth",
            blocks = b,
            "snapshot restore: writing header-only chain scaffold up to block {b}"
        );

        let provider_rw = self.reth_env.blockchain_provider().database_provider_rw()?;

        // Reth compares the requested block plus one with the checkpoint plus one. The checkpoint
        // must therefore be B, not B - 1, to refuse every state read below the restored state.
        // These availability markers share the scaffold transaction and do not enable pruning.
        [PruneSegment::AccountHistory, PruneSegment::StorageHistory].into_iter().try_for_each(
            |segment| {
                provider_rw.save_prune_checkpoint(
                    segment,
                    PruneCheckpoint {
                        block_number: Some(b),
                        tx_number: None,
                        prune_mode: PruneMode::Before(b.saturating_add(1)),
                    },
                )
            },
        )?;

        // drop the genesis alloc so an on-chain-zeroed genesis slot cannot survive the import
        {
            let tx = provider_rw.tx_ref();
            tx.clear::<PlainAccountState>()?;
            tx.clear::<PlainStorageState>()?;
            tx.clear::<HashedAccounts>()?;
            tx.clear::<HashedStorages>()?;
            tx.clear::<AccountsTrie>()?;
            tx.clear::<StoragesTrie>()?;
        }

        let sf = provider_rw.static_file_provider();

        // resolve the real header for a block number inside the window, if any
        let header_at = |number: u64| -> Option<&SealedHeader> {
            (window_start..=b).contains(&number).then(|| &window[(number - window_start) as usize])
        };

        // headers 1..=B-1: real headers with real hashes inside the window, zero-hash dummies below
        // it. the lookback floor enforced above keeps every dummy strictly below the `BLOCKHASH`
        // reach of all post-restore blocks, so a zero hash there is inert.
        {
            let mut headers_writer = sf.latest_writer(StaticFileSegment::Headers)?;
            for number in 1..b {
                match header_at(number) {
                    Some(header) => {
                        headers_writer.append_header(header.header(), &header.hash())?
                    }
                    None => {
                        let dummy = ExecHeader { number, ..Default::default() };
                        headers_writer.append_header(&dummy, &B256::ZERO)?;
                    }
                }
                if number.is_multiple_of(SCAFFOLD_LOG_INTERVAL) {
                    info!(
                        target: "tn::reth",
                        block = number,
                        total = b,
                        "snapshot restore: scaffolding headers"
                    );
                }
            }
        }

        // advance the body-bearing segments to B-1 so insert_block(B) and the receipt increment
        // below land on the right block. only touch segments that exist (senders live in the db
        // under storage v1 and in a static file under v2; a missing segment is skipped here).
        for segment in [
            StaticFileSegment::Transactions,
            StaticFileSegment::Receipts,
            StaticFileSegment::TransactionSenders,
        ] {
            if sf.get_highest_static_file_block(segment).is_none() {
                continue;
            }
            let mut writer = sf.latest_writer(segment)?;
            for number in 1..b {
                writer.increment_block(number)?;
                if number.is_multiple_of(SCAFFOLD_LOG_INTERVAL) {
                    info!(
                        target: "tn::reth",
                        ?segment,
                        block = number,
                        total = b,
                        "snapshot restore: advancing body segments"
                    );
                }
            }
        }

        // block B: the real header with an empty body. advances headers and transactions to B and
        // writes HeaderNumbers[hash_B]=B and BlockBodyIndices[B].
        let sealed_b: SealedBlock =
            SealedBlock::from_sealed_parts(header_b.clone(), BlockBody::default());
        let block_b = sealed_b
            .try_recover()
            .map_err(|e| eyre!("snapshot restore: failed to recover scaffold block {b}: {e:?}"))?;
        provider_rw.insert_block(&block_b)?;

        // receipts to B (insert_block skips receipts in blocks-only mode)
        if sf.get_highest_static_file_block(StaticFileSegment::Receipts).is_some() {
            sf.latest_writer(StaticFileSegment::Receipts)?.increment_block(b)?;
        }

        // the changesets to B: blocks-only mode skips them too. they are static-file segments
        // only under storage v2 (v1 keeps them in the db, and genesis writes no segment for them).
        // each block gets an empty changeset, as the import writes none for B (see `import_state`)
        for segment in [StaticFileSegment::AccountChangeSets, StaticFileSegment::StorageChangeSets]
        {
            if sf.get_highest_static_file_block(segment).is_none() {
                continue;
            }
            let mut writer = sf.latest_writer(segment)?;
            for number in 1..=b {
                writer.increment_block(number)?;
                if number.is_multiple_of(SCAFFOLD_LOG_INTERVAL) {
                    info!(
                        target: "tn::reth",
                        ?segment,
                        block = number,
                        total = b,
                        "snapshot restore: advancing changeset segments"
                    );
                }
            }
        }

        // HeaderNumbers for every window header so BLOCKHASH resolves by hash (insert_block
        // already covered block B; the rest are written here)
        {
            let tx = provider_rw.tx_ref();
            for header in window {
                tx.put::<HeaderNumbers>(header.hash(), header.number)?;
            }
        }

        // set every stage checkpoint to B so the datadir is shaped like a normally-synced one
        for stage in StageId::ALL {
            provider_rw.save_stage_checkpoint(stage, StageCheckpoint::new(b))?;
        }

        // static files first, then the db: a crash between them is healed at the next start (see
        // the doc comment)
        sf.commit()?;
        provider_rw.commit()?;

        info!(target: "tn::reth", blocks = b, "snapshot restore: chain scaffold written");
        Ok(())
    }

    /// Import the pack's accounts into the scaffolded datadir and return the recomputed state root.
    ///
    /// Drives the pack's chunked read stream ([`ExecStatePackReader::next_entry`]): each
    /// [`StateEntry::Account`] writes one account header (`PlainAccountState`, `HashedAccounts`,
    /// `AccountsHistory`, and its `Bytecodes` row) and each [`StateEntry::Storage`] writes one
    /// bounded slot chunk (`PlainStorageState`, `HashedStorages`, `StoragesHistory`) for the
    /// current account. Plain state and bytecode go through
    /// [`StateWriter::write_state_changes`], the hashed tables through [`HashingWriter`], and
    /// the history indices through [`HistoryWriter`] — the same hashed/history/plain rows
    /// reth's private `dump_state` writes, but never the `AccountChangeSets`/
    /// `StorageChangeSets` those helpers also fabricate (see the change-set section).
    ///
    /// The datadir's storage layout decides the plain rows. Under storage v1 they are written;
    /// storage v2 keeps no plain state, so only the hashed tables, the history indices and
    /// `Bytecodes` are written (`write_state_changes` itself skips the plain tables there). The
    /// history indices are keyed by plain address and plain slot in both layouts (TN-0112), so a
    /// pack from either layout restores into either. The state
    /// root is then recomputed FROM SCRATCH with [`StateRoot::from_tx`], driven incrementally
    /// via [`StateRoot::root_with_progress`] so the in-flight `TrieUpdates` are flushed to disk
    /// as they accumulate rather than pinned in RAM. The import hard-fails unless
    /// the recomputed root equals both the pack's declared root and `header(B).state_root` (written
    /// by [`import_chain_scaffold`](Self::import_chain_scaffold)). No JSONL, no ETL.
    ///
    /// # Memory profile
    ///
    /// At most one account header plus one `STORAGE_CHUNK_SLOTS`-bounded storage chunk is resident
    /// at a time — a whale account's storage is never fully materialized, unlike
    /// [`ExecStatePackReader::next_account`] (which reassembles it into one `Vec`) or the reth
    /// `write_state`/`insert_state` path (which builds a whole-account `BundleState`). The
    /// trie-update flushing bounds the recompute's memory the same way.
    ///
    /// # Why the block-`B` change sets are skipped
    ///
    /// `insert_state` (and every reth `write_state` variant) records a per-block revert into
    /// `AccountChangeSets`/`StorageChangeSets`, and there is no public reth API that writes plain
    /// state per storage chunk WITHOUT also bundling those change sets and materializing the whole
    /// account. This import deliberately writes neither table for block `B`. That is sound because
    /// those rows would be fictional anyway (the scaffold fabricates "all state created at `B`"
    /// over dummy blocks) and nothing a snapshot-bootstrapped node does ever reads them: the
    /// state root is recomputed from the HASHED tables (not change sets); the node never
    /// unwinds a persisted canonical block (`TN reorgs are impossible`) and restore finalizes
    /// `B`, so `B` and below are never rolled back; every registry/fee read pins the canonical
    /// tip (`= B`), which reth serves from a `LatestStateProvider` (the current state, no
    /// change-set read); and the node runs archive mode with the pruner fully disabled, so a
    /// historical read below `B` resolves through `HistoryInfo::NotYetWritten` (the
    /// single-`[B]` history index + absent prune boundary) rather than a change-set lookup.
    /// Blocks executed forward from `B` write their change sets normally through `save_blocks`.
    ///
    /// # Ascending-address invariant
    ///
    /// The exporter ([`PinnedStateView::export_state_pack`]) emits accounts in strictly ascending,
    /// unique address order (it walks the `PlainAccountState` cursor, or `AccountsHistory` under
    /// storage v2). The per-account
    /// [`HashingWriter::insert_storage_for_hashing`] MERGES a chunk's slots into any existing
    /// `HashedStorages` dup-list for the address, so re-visiting an address across the stream would
    /// silently fold two accounts' storage together; the per-account/per-chunk history-index writes
    /// likewise assume each `(address, slot)` sharded key is touched once. This method verifies the
    /// ordering explicitly and returns a clear error on any violation, turning a corrupt, crafted,
    /// or out-of-order pack into a loud failure instead of silent state corruption.
    pub fn import_state(&self, reader: &mut ExecStatePackReader) -> eyre::Result<B256> {
        let expected_root = reader.meta().state_root;
        let b = reader.meta().block_number;

        let provider = self.reth_env.blockchain_provider().database_provider_rw()?;

        // drive the pack's chunked read stream, writing one account header or one bounded storage
        // chunk at a time. only the current chunk (and one header) is ever resident, so a whale
        // account's storage is never fully materialized. the ascending-address check enforces the
        // unique-address assumption the per-account HashedStorages merge and history-index writes
        // rely on.
        let mut current: Option<Address> = None;
        let mut prev_address: Option<Address> = None;

        while let Some(entry) = reader.next_entry() {
            match entry? {
                StateEntry::Account(meta) => {
                    let address = meta.address;

                    // strictly ascending, unique addresses: the exporter guarantees this, so a
                    // violation means the pack is corrupt or was not produced by the exporter.
                    if let Some(prev) = prev_address {
                        if address <= prev {
                            return Err(eyre!(
                                "snapshot restore: pack accounts are not in strictly ascending \
                                 address order at {address}; the pack is corrupt or was not \
                                 produced by the exporter"
                            ));
                        }
                    }
                    prev_address = Some(address);
                    current = Some(address);

                    Self::write_account_header(&provider, &meta, b)?;
                }
                StateEntry::Storage(chunk) => {
                    // a Storage record can only follow an Account record; the pack layout
                    // guarantees this, but guard so a malformed pack fails loudly here rather than
                    // silently dropping storage.
                    let address = current.ok_or_else(|| {
                        eyre!(
                            "snapshot restore: pack has a storage chunk before any account; the \
                             pack is corrupt or was not produced by the exporter"
                        )
                    })?;
                    Self::write_storage_chunk(&provider, address, chunk, b)?;
                }
            }
        }

        // recompute the state root from scratch out of the just-written hashed state and persist
        // the trie nodes. the scaffold cleared the trie tables, so this is a full rebuild with no
        // prefix sets. drive it incrementally: `root_with_progress` yields the trie updates in
        // batches, which are written and released each iteration so they are never all pinned in
        // RAM, resuming from the returned intermediate state until it completes.
        let root = {
            let tx = provider.tx_ref();
            let mut intermediate: Option<IntermediateStateRootState> = None;
            loop {
                let computer = StateRoot::from_tx(tx).with_intermediate_state(intermediate.take());
                match computer
                    .root_with_progress()
                    .map_err(|e| eyre!("snapshot restore: state root computation failed: {e}"))?
                {
                    StateRootProgress::Progress(state, _, updates) => {
                        provider.write_trie_updates(updates)?;
                        intermediate = Some(*state);
                    }
                    StateRootProgress::Complete(root, _, updates) => {
                        provider.write_trie_updates(updates)?;
                        break root;
                    }
                }
            }
        };

        // authoritative check: the recomputed root must match the pack's declared root and the
        // scaffolded header(B). a mismatch means the shipped accounts do not hash to the claimed
        // state.
        if root != expected_root {
            return Err(eyre!(
                "snapshot restore: recomputed state root {root} does not match the pack's declared \
                 root {expected_root}"
            ));
        }
        let header_b = self.reth_env.sealed_header_by_number(b)?.ok_or_else(|| {
            eyre!("snapshot restore: no scaffolded header at block {b} to check the state root")
        })?;
        if header_b.state_root != root {
            return Err(eyre!(
                "snapshot restore: recomputed state root {root} does not match header({b}) \
                 state_root {}",
                header_b.state_root
            ));
        }

        provider.commit()?;
        Ok(root)
    }

    /// Restore-side driver for [`check_entry_readiness`]: resolves the snapshot's final block `B`
    /// from `final_state` and verifies the imported state at it can seed the restored node's first
    /// epoch entry.
    ///
    /// Must run AFTER [`import_state`](Self::import_state), since the check reads contract state at
    /// `B`, and before [`finish`](Self::finish). Failure handling is deliberately stricter than the
    /// live node's: both [`StateReadError`](crate::error::StateReadError) classes fail the restore,
    /// including `ChainGlobal` failures a running fleet may fail open on — a restoring node has no
    /// fleet to stay in lockstep with, so strictness is free.
    pub fn entry_readiness_precondition(&self, final_state: BlockNumHash) -> eyre::Result<()> {
        let b = final_state.number;
        let header_b = self.reth_env.sealed_header_by_hash(final_state.hash)?.ok_or_else(|| {
            eyre!(
                "snapshot restore: no header for final block {b} ({}) to check entry readiness \
                 against (run the precondition after the scaffold and state import)",
                final_state.hash
            )
        })?;
        if header_b.number != b {
            return Err(eyre!(
                "snapshot restore: final block hash {} resolves to block {}, expected {b}",
                final_state.hash,
                header_b.number
            ));
        }

        check_entry_readiness(&self.reth_env, &header_b)
    }

    /// Persist the finalized/safe markers at `B` and sanity-check the reconstructed tip.
    ///
    /// The restored node reads these markers on startup to place its finalized/safe blocks (the
    /// node persists them the same way after finalizing a block), so the restore is not
    /// complete until they point at `B`. After committing them, this verifies the persisted tip
    /// and its hash match `final_state`; a mismatch means the scaffold or import produced a
    /// chain other than the one the snapshot claimed.
    pub fn finish(self, final_state: BlockNumHash) -> eyre::Result<()> {
        let b = final_state.number;

        {
            let provider = self.reth_env.blockchain_provider().database_provider_rw()?;
            provider.save_finalized_block_number(b)?;
            provider.save_safe_block_number(b)?;
            provider.commit()?;
        }

        let tip = self.reth_env.last_block_number()?;
        if tip != b {
            return Err(eyre!("snapshot restore: reconstructed tip is block {tip}, expected {b}"));
        }
        let sealed = self.reth_env.sealed_header_by_number(b)?.ok_or_else(|| {
            eyre!("snapshot restore: no sealed header at final block {b} after restore")
        })?;
        if sealed.hash() != final_state.hash {
            return Err(eyre!(
                "snapshot restore: reconstructed block {b} has hash {}, expected {}",
                sealed.hash(),
                final_state.hash
            ));
        }

        Ok(())
    }

    /// Write one account header (nonce/balance/code) into the plain, hashed, history, and bytecode
    /// tables at block `b`, WITHOUT any change-set row.
    ///
    /// This is the account-only half of what reth's `insert_state` + `insert_genesis_hashes` +
    /// `insert_history` write for a single account: `write_state_changes` upserts
    /// `PlainAccountState` (storage v1 only) and (via `contracts`) `Bytecodes` but no
    /// `AccountChangeSets`;
    /// `insert_account_for_hashing` upserts `HashedAccounts`; `insert_account_history_index`
    /// appends the single `[b]` transition to `AccountsHistory`. The account's storage arrives
    /// separately as [`Self::write_storage_chunk`] calls, so this never touches storage.
    fn write_account_header<Provider>(
        provider: &Provider,
        meta: &ExecStateAccountMeta,
        b: u64,
    ) -> eyre::Result<()>
    where
        Provider: StateWriter + HashingWriter + HistoryWriter,
    {
        // resolve the bytecode hash once and reuse it across the plain account row, the hashed
        // account row, and the Bytecodes entry, mirroring reth's genesis-account handling. an empty
        // code slice is treated as no code (hash left None) so the account keeps KECCAK_EMPTY.
        let (bytecode_hash, contracts) = match &meta.code {
            Some(code) if !code.is_empty() => {
                let bytecode = Bytecode::new_raw_checked(code.clone()).map_err(|e| {
                    eyre!("snapshot restore: invalid bytecode for account {}: {e}", meta.address)
                })?;
                let hash = bytecode.hash_slow();
                (Some(hash), vec![(hash, bytecode)])
            }
            _ => (None, Vec::new()),
        };
        let account = Account { nonce: meta.nonce, balance: meta.balance, bytecode_hash };

        // plain account (storage v1 only) + bytecode: `write_state_changes` writes NO change sets.
        provider.write_state_changes(StateChangeset {
            accounts: vec![(meta.address, Some(account.into()))],
            storage: Vec::new(),
            contracts,
        })?;
        // hashed account row
        provider.insert_account_for_hashing([(meta.address, Some(account))])?;
        // single history transition at block `b`
        provider.insert_account_history_index([(meta.address, [b])])?;

        Ok(())
    }

    /// Write one bounded storage chunk for `address` into the plain, hashed, and history tables at
    /// block `b`, WITHOUT any change-set row.
    ///
    /// `chunk` is a slice of the account's `(slot, value)` pairs (at most `STORAGE_CHUNK_SLOTS`),
    /// already ascending by slot and free of zero values (the exporter filters them). This is the
    /// storage half of reth's `insert_state`/`insert_genesis_hashes`/`insert_history`:
    /// `write_state_changes` upserts `PlainStorageState` (no `StorageChangeSets`; skipped under
    /// storage v2, which has no plain state);
    /// `insert_storage_for_hashing` MERGES the chunk into the address's `HashedStorages` dup-list;
    /// `insert_storage_history_index` appends the single `[b]` transition per slot to
    /// `StoragesHistory`. Merging is why the caller must never re-visit an address (see the
    /// ascending-address invariant on [`import_state`](Self::import_state)).
    fn write_storage_chunk<Provider>(
        provider: &Provider,
        address: Address,
        chunk: Vec<(B256, B256)>,
        b: u64,
    ) -> eyre::Result<()>
    where
        Provider: StateWriter + HashingWriter + HistoryWriter + StorageSettingsCache,
    {
        if chunk.is_empty() {
            return Ok(());
        }

        // plain storage (storage v1 only; v2 has no plain state and `write_state_changes` would
        // drop the rows): upserts PlainStorageState (values are U256; the exporter already dropped
        // zero-valued slots) and writes NO change sets. `wipe_storage` is false — the scaffold
        // cleared the tables, so there is nothing to wipe and every account is visited once.
        if !provider.cached_storage_settings().use_hashed_state() {
            let plain_storage: Vec<(U256, U256)> = chunk
                .iter()
                .map(|(slot, value)| (U256::from_be_bytes(slot.0), U256::from_be_bytes(value.0)))
                .collect();
            provider.write_state_changes(StateChangeset {
                accounts: Vec::new(),
                storage: vec![PlainStorageChangeset {
                    address,
                    wipe_storage: false,
                    storage: plain_storage,
                }],
                contracts: Vec::new(),
            })?;
        }

        // hashed storage: merges this chunk's slots into the address's existing dup-list.
        let hashed_entries = chunk
            .iter()
            .map(|(slot, value)| StorageEntry { key: *slot, value: U256::from_be_bytes(value.0) });
        provider.insert_storage_for_hashing([(address, hashed_entries)])?;

        // storage history: one `[b]` transition per slot, keyed by (address, plain slot) in both
        // storage layouts (TN-0112).
        let history = chunk.iter().map(|(slot, _)| ((address, *slot), [b]));
        provider.insert_storage_history_index(history)?;

        Ok(())
    }
}

/// Verify the state at `header_b` — the snapshot's final block `B` — can seed a restored node's
/// first epoch entry: ONE pinned state read, no prior-epoch headers.
///
/// At epoch entry the node reads the entered epoch's worker count and per-worker base fees from ONE
/// pinned block: the previous epoch's closing block, whose own system call recorded each `Eip1559`
/// worker's next-epoch fee in its `WorkerConfigs.data` word (`read_base_fees_for_entered_epoch` in
/// `tn_node::manager`, one row per worker through [`entry_fee_for_worker`]). A restored node pins
/// that first entry read to `B`, so this precondition re-issues the same reads against the
/// post-import state and fails on anything the entry would trip over. Three checks:
///
/// 1. **`B` closed an epoch.** The `ConsensusRegistry` at `B` must report the entered epoch
///    beginning at `B.number + 1` — `concludeEpoch` runs INSIDE a closing block, so only an
///    epoch-closing block satisfies this. This check upgrades "snapshots are taken at epoch
///    boundaries" from a scaffold assumption to a VALIDATED requirement: with a mid-epoch final
///    block, the restored node's entry would pin its fee read to a block the close-time write path
///    never touched (a wrong-block-pinned fee), and its accumulator catchup would scan the entered
///    epoch's range from a start below `B` whose blocks the snapshot omitted — either way the
///    rebuilt per-worker state diverges from the fleet and forks the state root once the node
///    produces.
/// 2. **Fee readiness.** The `WorkerConfigs` read at `B` must succeed, and every `Eip1559` row's
///    `data` word must pass [`entry_fee_for_worker`]. A word wider than `u64` (only reachable
///    through a foreign governance write) fails HERE — naming the worker and word — instead of
///    halting the node at its first epoch entry later. `Static` rows keep their fee in the config's
///    value and ignore `data` entirely, so a garbage word on a `Static` row is accepted by design.
/// 3. **At least one worker.** A zero-worker count cannot seed any entry. Unlike (1) and (2) this
///    one is unreachable through any in-repo path — see the comment at the check itself for the
///    searches that establish that, and for why it is kept anyway.
///
/// Shared by the restore side ([`SnapshotRestorer::entry_readiness_precondition`]) and the export
/// side (which runs it against a candidate bundle's anchor block before writing the pack) — one
/// implementation, no drift.
pub fn check_entry_readiness(reth_env: &RethEnv, header_b: &SealedHeader) -> eyre::Result<()> {
    let b = header_b.number;

    // (1) B must be an epoch-closing block: concludeEpoch runs inside the closing block, so the
    // registry pinned at B already reports the entered epoch, and that epoch's first block must be
    // the very next one.
    let (entered, epoch_info) = reth_env.get_current_epoch_info_at_header(header_b).wrap_err(
        "snapshot restore: reading the registry epoch record at the snapshot's final block",
    )?;
    if epoch_info.blockHeight != b + 1 {
        return Err(eyre!(
            "snapshot restore: final block {b} is not an epoch-closing block — the registry \
             at this block reports epoch {entered} with first block {}, expected {} — \
             snapshots must end at an epoch boundary (the block that closed the previous \
             epoch), or the restored node's epoch entry and catchup would run against a \
             mid-epoch state",
            epoch_info.blockHeight,
            b + 1
        ));
    }

    // (2)+(3) the entry fee read must succeed for every worker
    let (num_workers, entries) = reth_env
        .get_worker_fee_configs_at_block(header_b.hash())
        .wrap_err("snapshot restore: reading WorkerConfigs at the snapshot's final block")?;
    // (3) UNREACHABLE BY CONSTRUCTION, and therefore deliberately untested: there is no honest
    // fixture for this branch, only one that pokes storage the contract would never write.
    // `numWorkers` has exactly two writers and both floor it at 1 — `WorkerConfigs.sol`'s
    // constructor and `setNumWorkers`, each opening with `revert NumWorkersBelowMinimum()` on
    // zero. `rg -n 'numWorkers\s*=[^=]' tn-contracts/src/` returns only those two assignments, so
    // that pair is exhaustive. Upstream of the contract, `GenesisArgs::parse_worker_fee_configs`
    // rejects an empty config list, and a reverted constructor fails genesis creation outright
    // (`ensure_pre_genesis_create_success`, pinned by
    // `genesis_ceremony_rejects_empty_worker_configs`) instead of committing runtime code over
    // empty storage — the one state that would read back as zero here. An absent contract is a
    // different failure that never reaches this line: `decode_worker_fee_configs` cannot decode
    // empty return data and errors out of the read above. Kept regardless, because a snapshot
    // pack's provenance is outside restore's trust boundary: if a hand-built genesis or a
    // future contract revision ever does produce zero, it must name itself here rather than
    // surface later as an empty accumulator at epoch entry.
    if num_workers == 0 {
        return Err(eyre!(
            "snapshot restore: WorkerConfigs at final block {b} reports zero workers; the \
             restored node cannot enter epoch {entered} without at least one worker"
        ));
    }
    for (worker_id, entry) in entries.iter().enumerate() {
        entry_fee_for_worker(worker_id as WorkerId, entry).map_err(|e| {
            eyre!(
                "snapshot restore: epoch {entered}'s entry base fee is unreadable at the \
                 final block {b}: {e}"
            )
        })?;
    }

    debug!(
        target: "tn::reth",
        entered,
        final_block = b,
        num_workers,
        "snapshot restore: entry-readiness precondition satisfied"
    );
    Ok(())
}

// The canonical worker-attribution helper lives in `tn-types` (one implementation shared with
// `tn_node`'s epoch-entry read — no drift). Re-exported so in-crate consumers and tests keep
// referring to it via the `tn_reth::snapshot::` path.
pub use tn_types::gas_accumulator::worker_id_from_header;

#[cfg(test)]
mod tests {
    use super::{
        check_scaffold_window, export_plain_state, eyre, worker_id_from_header, PinnedStateView,
        SnapshotRestorer, StateEntry, StatePackSink, BLOCKHASH_ANCESTORS, KECCAK_EMPTY,
    };
    use crate::{
        error::{RestoredStateFloorError, TnRethError, TnRethResult},
        payload::TNPayload,
        system_calls::WorkerConfigs,
        test_utils::{
            consensus_output_for_tests, create_committee_from_state,
            execute_payload_and_update_canonical_chain, governance_owner_factory,
            read_worker_config_entries_at, test_genesis_with_consensus_registry_and_workers,
        },
        MaybePlatformPath, RethChainSpec, RethConfig, RethDb, RethEnv,
    };
    use alloy::{eips::eip7685::EMPTY_REQUESTS_HASH, primitives::aliases::U184};
    use reth_db::{
        cursor::{DbCursorRW, DbDupCursorRO},
        tables::{HashedAccounts, HashedStorages, PlainAccountState, PlainStorageState},
        transaction::{DbTx, DbTxMut},
    };
    use reth_node_core::{args::DatadirArgs, node_config::NodeConfig};
    use reth_primitives_traits::{Account, StorageEntry};
    use reth_provider::{
        AccountReader, ChangeSetReader, DBProvider, DatabaseProviderFactory, StateProvider,
        StorageChangeSetReader, StorageSettingsCache as _,
    };
    use std::{cell::Cell, collections::BTreeMap, path::Path, rc::Rc, sync::Arc};
    use tempfile::TempDir;
    use tn_config::WORKER_CONFIGS_ADDRESS;
    use tn_storage::exec_state_pack::{
        ExecStateAccount, ExecStatePackReader, ExecStatePackWriter, STORAGE_CHUNK_SLOTS,
    };
    use tn_types::{
        gas_accumulator::{
            entry_fee_for_worker, next_base_fee_for_config, GasAccumulator, RewardsCounter,
            WorkerFeeConfig,
        },
        keccak256, test_genesis, Address, BlockNumHash, Bytes, ExecHeader, GenesisAccount,
        SealedHeader, SolCall as _, TaskManager, B256, EMPTY_WITHDRAWALS, MIN_PROTOCOL_BASE_FEE,
        U256,
    };

    /// Compile-time proof that a pinned view can be moved into a background upload task.
    fn assert_send<T: Send>() {}

    /// A 32-byte storage word holding the integer `n`.
    fn word(n: u64) -> B256 {
        B256::from(U256::from(n).to_be_bytes::<32>())
    }

    /// Some non-trivial contract bytecode (`PUSH1 0 PUSH1 0 STOP`).
    const CODE: &[u8] = &[0x60, 0x00, 0x60, 0x00, 0x00];

    /// Directly upsert a single `(address, slot)` storage row so tests can plant rows that genesis
    /// init would not (notably a zero-valued slot, which `insert_state` treats as a no-op change).
    fn upsert_storage(
        reth_env: &RethEnv,
        address: Address,
        slot: B256,
        value: U256,
    ) -> eyre::Result<()> {
        let provider = reth_env.blockchain_provider().database_provider_rw()?;
        {
            let tx = provider.tx_ref();
            let mut cursor = tx.cursor_dup_write::<PlainStorageState>()?;
            cursor.upsert(address, &StorageEntry::new(slot, value))?;
        }
        provider.commit()?;
        Ok(())
    }

    /// Collect every account out of a pack into a map for assertions.
    fn read_pack_accounts(dir: &Path) -> BTreeMap<Address, GenesisAccount> {
        let mut reader = ExecStatePackReader::open(dir).expect("open pack");
        reader
            .accounts()
            .map(|a| a.expect("account"))
            .map(|a: ExecStateAccount| (a.address, a.account))
            .collect()
    }

    /// One recorded [`StatePackSink`] call from [`RecordingSink`].
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum SinkEvent {
        /// An account header, with any resolved code.
        Header(Address, Option<Bytes>),
        /// A storage chunk: its slots, stamped with the source-pull count at the moment it was
        /// emitted.
        Chunk { address: Address, slots: Vec<(B256, B256)>, pulls_at_emit: usize },
    }

    /// A [`StatePackSink`] double that records every call, stamping each chunk with how many
    /// storage rows had been pulled from the source when the chunk arrived. The stamp is the
    /// working-set observable: a streaming exporter emits its first chunk after roughly
    /// `STORAGE_CHUNK_SLOTS` pulls, while one that materializes an account's storage before
    /// writing emits it only after ALL of the account's rows were pulled.
    #[derive(Default)]
    struct RecordingSink {
        /// Every sink call, in order.
        events: Vec<SinkEvent>,
        /// Shared pull counter, incremented by [`counted_rows`] as the walk drains the source.
        pulls: Rc<Cell<usize>>,
    }

    impl StatePackSink for RecordingSink {
        fn account_header(
            &mut self,
            address: Address,
            _nonce: u64,
            _balance: U256,
            code: Option<Bytes>,
        ) -> TnRethResult<()> {
            self.events.push(SinkEvent::Header(address, code));
            Ok(())
        }

        fn storage_chunk(
            &mut self,
            address: Address,
            slots: Vec<(B256, B256)>,
        ) -> TnRethResult<()> {
            self.events.push(SinkEvent::Chunk { address, slots, pulls_at_emit: self.pulls.get() });
            Ok(())
        }
    }

    /// Wrap fixture storage rows with a sink's shared pull counter (pass a clone of its `pulls`)
    /// so each emitted chunk is stamped with how many rows had been drained when it was flushed.
    fn counted_rows(
        rows: Vec<TnRethResult<(Address, StorageEntry)>>,
        pulls: Rc<Cell<usize>>,
    ) -> impl Iterator<Item = TnRethResult<(Address, StorageEntry)>> {
        rows.into_iter().inspect(move |_| pulls.set(pulls.get() + 1))
    }

    /// Code resolver for fixtures with no contract accounts: any call is a fixture violation.
    fn no_code_expected(_address: Address, _hash: B256) -> TnRethResult<Bytes> {
        Err(TnRethError::Snapshot("fixture expects no bytecode resolution".to_string()))
    }

    /// A plain-state account row with no code.
    fn plain_account(nonce: u64, balance: u64) -> Account {
        Account { nonce, balance: U256::from(balance), bytecode_hash: None }
    }

    /// The exporter must stream a multi-chunk account: every chunk bounded by
    /// `STORAGE_CHUNK_SLOTS` and emitted as soon as it fills — NOT after the whole account has
    /// been drained. The `pulls_at_emit` stamps are the working-set proof: an exporter that
    /// materializes the account first pulls all `total` rows before its first chunk, which this
    /// test rejects (confirmed by mutation: reverting `stream_account_slots` to collect-then-emit
    /// fails the first `pulls_at_emit` assertion).
    #[test]
    fn export_streams_whale_storage_without_materializing() -> eyre::Result<()> {
        let whale = Address::from([0x0d; 20]);
        let extra = 7usize;
        let total = 2 * STORAGE_CHUNK_SLOTS + extra;

        // ascending slot keys with value = index + 1 (never zero, so nothing is elided)
        let rows: Vec<TnRethResult<(Address, StorageEntry)>> = (0..total)
            .map(|i| Ok((whale, StorageEntry::new(word(i as u64), U256::from(i as u64 + 1)))))
            .collect();
        let expected_slots = |range: std::ops::Range<usize>| {
            range.map(|i| (word(i as u64), word(i as u64 + 1))).collect::<Vec<_>>()
        };

        let mut sink = RecordingSink::default();
        let slots = counted_rows(rows, sink.pulls.clone());
        let accounts = std::iter::once(Ok((whale, plain_account(3, 9))));
        export_plain_state(accounts, slots, no_code_expected, &mut sink)?;

        assert_eq!(sink.events.len(), 4);
        assert_eq!(sink.events[0], SinkEvent::Header(whale, None));
        assert_eq!(
            sink.events[1],
            SinkEvent::Chunk {
                address: whale,
                slots: expected_slots(0..STORAGE_CHUNK_SLOTS),
                pulls_at_emit: STORAGE_CHUNK_SLOTS,
            }
        );
        assert_eq!(
            sink.events[2],
            SinkEvent::Chunk {
                address: whale,
                slots: expected_slots(STORAGE_CHUNK_SLOTS..2 * STORAGE_CHUNK_SLOTS),
                pulls_at_emit: 2 * STORAGE_CHUNK_SLOTS,
            }
        );
        assert_eq!(
            sink.events[3],
            SinkEvent::Chunk {
                address: whale,
                slots: expected_slots(2 * STORAGE_CHUNK_SLOTS..total),
                pulls_at_emit: total,
            }
        );
        Ok(())
    }

    /// Bytecode is resolved exactly once per contract account — never memoized across the walk —
    /// so exporter memory cannot scale with the number of distinct bytecodes in state. Two
    /// contracts sharing one code hash cost two point reads; an EOA and an account whose hash is
    /// `KECCAK_EMPTY` cost none.
    #[test]
    fn export_resolves_bytecode_per_contract_account_without_memo() -> eyre::Result<()> {
        let eoa = Address::from([0x0a; 20]);
        let contract = Address::from([0x0c; 20]);
        let contract_twin = Address::from([0x0d; 20]);
        let empty_hash = Address::from([0x0e; 20]);
        let code = Bytes::from_static(CODE);
        let code_hash = keccak256(&code);

        let accounts: Vec<TnRethResult<(Address, Account)>> = vec![
            Ok((eoa, plain_account(7, 1_000))),
            Ok((contract, Account { bytecode_hash: Some(code_hash), ..plain_account(1, 42) })),
            Ok((contract_twin, Account { bytecode_hash: Some(code_hash), ..plain_account(2, 84) })),
            Ok((empty_hash, Account { bytecode_hash: Some(KECCAK_EMPTY), ..plain_account(3, 5) })),
        ];

        let reads = Rc::new(Cell::new(0usize));
        let resolve = {
            let reads = reads.clone();
            let code = code.clone();
            move |_address: Address, hash: B256| -> TnRethResult<Bytes> {
                reads.set(reads.get() + 1);
                assert_eq!(hash, code_hash);
                Ok(code.clone())
            }
        };

        let mut sink = RecordingSink::default();
        export_plain_state(accounts.into_iter(), std::iter::empty(), resolve, &mut sink)?;

        // one point read per contract account: shared code is re-read, not retained
        assert_eq!(reads.get(), 2);
        assert_eq!(
            sink.events,
            vec![
                SinkEvent::Header(eoa, None),
                SinkEvent::Header(contract, Some(code.clone())),
                SinkEvent::Header(contract_twin, Some(code)),
                SinkEvent::Header(empty_hash, None),
            ]
        );
        Ok(())
    }

    /// The pack's chunk layout is deterministic only if slots arrive in ascending key order, so
    /// the exporter verifies the cursor's dup-sort invariant instead of assuming it: out-of-order
    /// and duplicate slot keys are both reported as errors, never silently re-sorted.
    #[test]
    fn export_rejects_out_of_order_and_duplicate_storage_slots() {
        let whale = Address::from([0x0d; 20]);
        let account_rows = || std::iter::once(Ok((whale, plain_account(0, 1))));

        let out_of_order: Vec<TnRethResult<(Address, StorageEntry)>> = vec![
            Ok((whale, StorageEntry::new(word(5), U256::from(1u64)))),
            Ok((whale, StorageEntry::new(word(4), U256::from(2u64)))),
        ];
        let mut sink = RecordingSink::default();
        let err = export_plain_state(
            account_rows(),
            out_of_order.into_iter(),
            no_code_expected,
            &mut sink,
        )
        .expect_err("out-of-order slots must be rejected");
        assert!(err.to_string().contains("out-of-order"), "unexpected error: {err}");

        // duplicate keys violate strict ascent the same way (MDBX dup-sort keys are unique)
        let duplicate: Vec<TnRethResult<(Address, StorageEntry)>> = vec![
            Ok((whale, StorageEntry::new(word(4), U256::from(1u64)))),
            Ok((whale, StorageEntry::new(word(4), U256::from(2u64)))),
        ];
        let mut sink = RecordingSink::default();
        let err =
            export_plain_state(account_rows(), duplicate.into_iter(), no_code_expected, &mut sink)
                .expect_err("duplicate slots must be rejected");
        assert!(err.to_string().contains("out-of-order"), "unexpected error: {err}");
    }

    /// The merge join preserves the old loop's semantics: storage rows for addresses with no
    /// plain-account row (before the first account, between accounts) are consumed and dropped,
    /// zero-valued slots are elided, and each account's chunk carries exactly its own non-zero
    /// slots. The final chunk of each account flushes only once the terminating row (or source
    /// end) has been observed, hence the `pulls_at_emit` stamps.
    #[test]
    fn export_drops_orphaned_rows_and_zero_slots() -> eyre::Result<()> {
        let first = Address::from([0x0a; 20]);
        let second = Address::from([0x0c; 20]);

        let rows: Vec<TnRethResult<(Address, StorageEntry)>> = vec![
            // orphan: storage for an address before any plain-account row
            Ok((Address::from([0x01; 20]), StorageEntry::new(word(1), U256::from(1u64)))),
            Ok((first, StorageEntry::new(word(1), U256::from(11u64)))),
            // zero-valued: an absent slot is already zero in the trie, so it is elided
            Ok((first, StorageEntry::new(word(2), U256::ZERO))),
            Ok((first, StorageEntry::new(word(3), U256::from(33u64)))),
            // orphan: storage for an address strictly between the two account rows
            Ok((Address::from([0x0b; 20]), StorageEntry::new(word(1), U256::from(2u64)))),
            Ok((second, StorageEntry::new(word(7), U256::from(77u64)))),
        ];
        let accounts: Vec<TnRethResult<(Address, Account)>> =
            vec![Ok((first, plain_account(1, 5))), Ok((second, plain_account(2, 6)))];

        let mut sink = RecordingSink::default();
        let slots = counted_rows(rows, sink.pulls.clone());
        export_plain_state(accounts.into_iter(), slots, no_code_expected, &mut sink)?;

        assert_eq!(
            sink.events,
            vec![
                SinkEvent::Header(first, None),
                // flushed after peeking row 5 (the between-accounts orphan) terminated the run
                SinkEvent::Chunk {
                    address: first,
                    slots: vec![(word(1), word(11)), (word(3), word(33))],
                    pulls_at_emit: 5,
                },
                SinkEvent::Header(second, None),
                SinkEvent::Chunk {
                    address: second,
                    slots: vec![(word(7), word(77))],
                    pulls_at_emit: 6,
                },
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn export_roundtrips_accounts_storage_and_code() -> eyre::Result<()> {
        let eoa = Address::from([0x0a; 20]);
        let contract = Address::from([0x0c; 20]);
        // shares the same code as `contract`, exercising the bytecode memo
        let contract_twin = Address::from([0x0d; 20]);
        let code: Bytes = Bytes::from_static(CODE);

        let (slot_a, slot_b, slot_zero) =
            (B256::from([0x01; 32]), B256::from([0x02; 32]), B256::from([0x03; 32]));

        let genesis = test_genesis().extend_accounts([
            (
                eoa,
                GenesisAccount {
                    nonce: Some(7),
                    balance: U256::from(1_000u64),
                    code: None,
                    storage: None,
                    private_key: None,
                },
            ),
            (
                contract,
                GenesisAccount {
                    nonce: Some(1),
                    balance: U256::from(42u64),
                    code: Some(code.clone()),
                    // slot_b listed before slot_a to prove output is sorted by slot, not insertion
                    storage: Some(BTreeMap::from([(slot_b, word(222)), (slot_a, word(111))])),
                    private_key: None,
                },
            ),
            (
                contract_twin,
                GenesisAccount {
                    nonce: Some(2),
                    balance: U256::from(84u64),
                    code: Some(code.clone()),
                    storage: Some(BTreeMap::from([(slot_a, word(999))])),
                    private_key: None,
                },
            ),
        ]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let tmp_dir = TempDir::new()?;
        let task_manager = TaskManager::new("Snapshot Export Test");
        let reth_env =
            RethEnv::new_for_temp_chain(chain.clone(), tmp_dir.path(), &task_manager, None)?;

        // plant a zero-valued slot on `contract`; genesis would not persist one
        upsert_storage(&reth_env, contract, slot_zero, U256::ZERO)?;

        // export at the genuine genesis root, embedding the genesis header (its state_root matches)
        let genesis_header = reth_env.sealed_header_by_number(0)?.expect("genesis header");
        let state_root = genesis_header.state_root;
        let pack_dir = TempDir::new()?;
        let view = reth_env.pin_state_view()?;
        let stats = view.export_state_pack(
            state_root,
            &[genesis_header.header().clone()],
            pack_dir.path(),
        )?;

        // the pack records the root and the snapshot header
        let reader_meta = ExecStatePackReader::open(pack_dir.path())?;
        assert_eq!(reader_meta.meta().state_root, state_root);
        assert_eq!(reader_meta.snapshot_header().number, 0);
        drop(reader_meta);

        let accounts = read_pack_accounts(pack_dir.path());

        // eoa round-trips: balance and nonce preserved, no code, no storage
        let eoa_account = accounts.get(&eoa).expect("eoa exported");
        assert_eq!(eoa_account.balance, U256::from(1_000u64));
        assert_eq!(eoa_account.nonce, Some(7));
        assert_eq!(eoa_account.code, None);
        assert_eq!(eoa_account.storage, None);

        // contract round-trips: code, balance, nonce, and only the non-zero slots (sorted)
        let contract_account = accounts.get(&contract).expect("contract exported");
        assert_eq!(contract_account.balance, U256::from(42u64));
        assert_eq!(contract_account.nonce, Some(1));
        assert_eq!(contract_account.code, Some(code.clone()));
        assert_eq!(
            contract_account.storage,
            Some(BTreeMap::from([(slot_a, word(111)), (slot_b, word(222))])),
            "the zero slot must be omitted; the rest survive"
        );

        // twin shares bytecode with `contract`: the memo resolves it to the same code
        let twin_account = accounts.get(&contract_twin).expect("twin exported");
        assert_eq!(twin_account.code, Some(code.clone()));

        // stats are self-consistent with the exported accounts
        assert_eq!(stats.account_count as usize, accounts.len());
        let total_slots: u64 =
            accounts.values().map(|a| a.storage.as_ref().map_or(0, |s| s.len()) as u64).sum();
        assert_eq!(stats.storage_slots, total_slots);
        let total_codes: Vec<Bytes> = accounts.values().filter_map(|a| a.code.clone()).collect();
        assert_eq!(stats.bytecodes as usize, total_codes.len());

        Ok(())
    }

    #[tokio::test]
    async fn verify_tip_matches_only_the_real_tip() -> eyre::Result<()> {
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let tmp_dir = TempDir::new()?;
        let task_manager = TaskManager::new("Snapshot Verify Tip Test");
        let reth_env =
            RethEnv::new_for_temp_chain(chain.clone(), tmp_dir.path(), &task_manager, None)?;

        // a fresh temp chain sits at genesis (block 0)
        let genesis_hash = reth_env.sealed_header_by_number(0)?.expect("genesis header").hash();
        let view = reth_env.pin_state_view()?;

        assert!(view.verify_tip(BlockNumHash::new(0, genesis_hash))?, "real tip matches");
        assert!(
            !view.verify_tip(BlockNumHash::new(0, B256::repeat_byte(0xff)))?,
            "wrong hash is rejected"
        );
        assert!(
            !view.verify_tip(BlockNumHash::new(999, genesis_hash))?,
            "wrong number is rejected"
        );

        Ok(())
    }

    #[test]
    fn pinned_state_view_is_send() {
        // the uploader moves the view into a background task, so it must be Send
        assert_send::<PinnedStateView>();
    }

    /// Build the `(RethConfig, RethDb)` pair a [`SnapshotRestorer`] needs over a temp datadir,
    /// mirroring how `RethEnv::new_for_temp_chain` shapes a node config.
    fn temp_config_and_db(
        chain: Arc<RethChainSpec>,
        path: &Path,
    ) -> eyre::Result<(RethConfig, RethDb)> {
        let node_config = NodeConfig {
            datadir: DatadirArgs {
                datadir: MaybePlatformPath::from(path.to_path_buf()),
                static_files_path: None,
                rocksdb_path: None,
                pprof_dumps_path: None,
            },
            chain,
            ..NodeConfig::default()
        };
        // RethConfig's constructor from a bare NodeConfig is crate-private, but this test module is
        // a descendant of the crate root, so it is in scope.
        let reth_config = RethConfig::from_node_config(node_config);
        let db = RethEnv::new_database(&reth_config, path)?;
        Ok((reth_config, db))
    }

    /// A sealed header for a synthetic window block: `state_root` is set to the snapshot's exported
    /// root so the import's from-scratch recompute matches. The optional post-London fields carry
    /// the values every real TN block sets (see the header assembly in `evm/block.rs`) — the full
    /// contiguous suffix keeps the header RLP round-trippable through the pack, and the blob-gas
    /// fields let an EVM pinned to this header (the entry-readiness precondition reads contract
    /// state at the final block) pass header validation.
    fn synthetic_header(number: u64, parent: B256, state_root: B256) -> SealedHeader {
        let header = ExecHeader {
            number,
            parent_hash: parent,
            state_root,
            base_fee_per_gas: Some(MIN_PROTOCOL_BASE_FEE),
            withdrawals_root: Some(EMPTY_WITHDRAWALS),
            parent_beacon_block_root: Some(B256::ZERO),
            blob_gas_used: Some(0),
            excess_blob_gas: Some(0),
            requests_hash: Some(EMPTY_REQUESTS_HASH),
            ..Default::default()
        };
        SealedHeader::seal_slow(header)
    }

    /// Export the source's plain state into a pack, embedding `headers` (snapshot header first).
    fn export_pack(source: &RethEnv, state_root: B256, headers: &[ExecHeader], dir: &Path) {
        source
            .pin_state_view()
            .expect("pin")
            .export_state_pack(state_root, headers, dir)
            .expect("export pack");
    }

    #[tokio::test]
    async fn restore_roundtrips_state_from_export() -> eyre::Result<()> {
        let eoa = Address::from([0x0a; 20]);
        let contract = Address::from([0x0c; 20]);
        let code: Bytes = Bytes::from_static(CODE);
        let (slot_a, slot_b) = (B256::from([0x01; 32]), B256::from([0x02; 32]));

        let genesis = test_genesis().extend_accounts([
            (
                eoa,
                GenesisAccount {
                    nonce: Some(7),
                    balance: U256::from(1_000u64),
                    code: None,
                    storage: None,
                    private_key: None,
                },
            ),
            (
                contract,
                GenesisAccount {
                    nonce: Some(1),
                    balance: U256::from(42u64),
                    code: Some(code.clone()),
                    storage: Some(BTreeMap::from([(slot_a, word(111)), (slot_b, word(222))])),
                    private_key: None,
                },
            ),
        ]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());

        // source: export the genesis state at its real root
        let src_dir = TempDir::new()?;
        let src_tm = TaskManager::new("Restore Roundtrip Source");
        let source = RethEnv::new_for_temp_chain(chain.clone(), src_dir.path(), &src_tm, None)?;
        let genesis_header = source.sealed_header_by_number(0)?.expect("genesis header");
        let state_root = genesis_header.state_root;

        // a contiguous window of real headers ending at block B, all pinning the exported root
        // (empty blocks 1..=3 keep the state equal to genesis, so header(B).state_root == root)
        let b = 3u64;
        let h1 = synthetic_header(1, genesis_header.hash(), state_root);
        let h2 = synthetic_header(2, h1.hash(), state_root);
        let h3 = synthetic_header(3, h2.hash(), state_root);
        let window = vec![h1.clone(), h2.clone(), h3.clone()];
        let final_state = BlockNumHash::new(b, h3.hash());

        // export embeds the window headers, snapshot (tip) header first
        let pack_dir = TempDir::new()?;
        export_pack(
            &source,
            state_root,
            &[h3.header().clone(), h2.header().clone(), h1.header().clone()],
            pack_dir.path(),
        );

        // destination: restore into a fresh datadir with the same genesis
        let dst_dir = TempDir::new()?;
        let dst_tm = TaskManager::new("Restore Roundtrip Dest");
        let (reth_config, db) = temp_config_and_db(chain.clone(), dst_dir.path())?;

        let restorer = SnapshotRestorer::open(&reth_config, db.clone(), &dst_tm)?;
        restorer.import_chain_scaffold(&window, final_state)?;
        let mut reader = ExecStatePackReader::open(pack_dir.path())?;
        let root = restorer.import_state(&mut reader)?;
        assert_eq!(root, state_root, "recomputed root must equal header(B).state_root");
        restorer.finish(final_state)?;

        // read the restored state back through a fresh env over the destination datadir
        let reader = RethEnv::new(&reth_config, &dst_tm, db, None, GasAccumulator::default())?;
        assert_eq!(reader.last_block_number()?, b);
        assert_eq!(
            reader.sealed_header_by_number(b)?.expect("tip header").hash(),
            final_state.hash,
            "block_hash(B) must match the snapshot's final block"
        );

        let state = reader.latest()?;
        assert_eq!(state.account_balance(&eoa)?, Some(U256::from(1_000u64)));
        assert_eq!(state.basic_account(&eoa)?.expect("eoa restored").nonce, 7);
        assert_eq!(state.storage(contract, slot_a)?, Some(U256::from(111u64)));
        assert_eq!(state.storage(contract, slot_b)?, Some(U256::from(222u64)));
        assert_eq!(
            state.account_code(&contract)?.map(|c| c.original_bytes()),
            Some(code),
            "deployed code must round-trip"
        );

        Ok(())
    }

    #[tokio::test]
    async fn restore_clears_genesis_zeroed_slots() -> eyre::Result<()> {
        let contract = Address::from([0x0c; 20]);
        let code: Bytes = Bytes::from_static(CODE);
        let slot_a = B256::from([0x01; 32]);
        // nonzero in the genesis alloc, but zeroed on-chain by block B (so the pack omits it)
        let slot_s = B256::from([0x05; 32]);

        // source genesis holds the block-B shape (WITHOUT slot_s); its root is the pack's root
        let source_genesis = test_genesis().extend_accounts([(
            contract,
            GenesisAccount {
                nonce: Some(1),
                balance: U256::from(42u64),
                code: Some(code.clone()),
                storage: Some(BTreeMap::from([(slot_a, word(111))])),
                private_key: None,
            },
        )]);
        let source_chain: Arc<RethChainSpec> = Arc::new(source_genesis.into());
        let src_dir = TempDir::new()?;
        let src_tm = TaskManager::new("Genesis Zeroed Slot Source");
        let source =
            RethEnv::new_for_temp_chain(source_chain.clone(), src_dir.path(), &src_tm, None)?;
        let root_without_s = source.sealed_header_by_number(0)?.expect("genesis").state_root;

        let b = 1u64;
        let dest_genesis = test_genesis().extend_accounts([(
            contract,
            GenesisAccount {
                nonce: Some(1),
                balance: U256::from(42u64),
                code: Some(code.clone()),
                storage: Some(BTreeMap::from([(slot_a, word(111)), (slot_s, word(999))])),
                private_key: None,
            },
        )]);
        let dest_chain: Arc<RethChainSpec> = Arc::new(dest_genesis.into());
        let parent = dest_chain.sealed_genesis_header().hash();
        let header_b = synthetic_header(b, parent, root_without_s);
        let window = vec![header_b.clone()];
        let final_state = BlockNumHash::new(b, header_b.hash());

        // export the source (slot_s-free) state, embedding header_b (state_root == root_without_s)
        let pack_dir = TempDir::new()?;
        export_pack(&source, root_without_s, &[header_b.header().clone()], pack_dir.path());

        // destination genesis holds slot_s nonzero: init_genesis writes it, and the scaffold must
        // clear it or it would survive the import (the pack omits it) and diverge the root
        let dst_dir = TempDir::new()?;
        let dst_tm = TaskManager::new("Genesis Zeroed Slot Dest");
        let (reth_config, db) = temp_config_and_db(dest_chain.clone(), dst_dir.path())?;

        let restorer = SnapshotRestorer::open(&reth_config, db.clone(), &dst_tm)?;
        restorer.import_chain_scaffold(&window, final_state)?;
        // import succeeds ONLY because the scaffold cleared slot_s: otherwise the recompute would
        // see {slot_a, slot_s} and fail the root check against root_without_s.
        let mut reader = ExecStatePackReader::open(pack_dir.path())?;
        let root = restorer.import_state(&mut reader)?;
        assert_eq!(root, root_without_s);
        restorer.finish(final_state)?;

        let reader = RethEnv::new(&reth_config, &dst_tm, db, None, GasAccumulator::default())?;
        let state = reader.latest()?;
        assert!(
            state.storage(contract, slot_s)?.unwrap_or_default().is_zero(),
            "the genesis-zeroed slot must read as zero after restore"
        );
        assert_eq!(
            state.storage(contract, slot_a)?,
            Some(U256::from(111u64)),
            "the surviving slot must still be present"
        );

        Ok(())
    }

    #[tokio::test]
    async fn import_rejects_truncated_pack() -> eyre::Result<()> {
        // A valid pack whose `state_data` file is then truncated on disk so the trailing records
        // (the End footer and part of the account run) are lost. meta + headers at the front
        // survive, so the reader opens, but the restore must reject the damaged stream rather than
        // import a partial, footerless state.
        let a = Address::from([0x0a; 20]);
        let b_addr = Address::from([0x0b; 20]);
        let contract = Address::from([0x0c; 20]);
        let code: Bytes = Bytes::from_static(CODE);
        let genesis = test_genesis().extend_accounts([
            (
                a,
                GenesisAccount {
                    nonce: Some(1),
                    balance: U256::from(100u64),
                    code: None,
                    storage: None,
                    private_key: None,
                },
            ),
            (
                b_addr,
                GenesisAccount {
                    nonce: Some(2),
                    balance: U256::from(200u64),
                    code: None,
                    storage: None,
                    private_key: None,
                },
            ),
            (
                contract,
                GenesisAccount {
                    nonce: Some(3),
                    balance: U256::from(300u64),
                    code: Some(code.clone()),
                    storage: Some(BTreeMap::from([(B256::from([0x01; 32]), word(111))])),
                    private_key: None,
                },
            ),
        ]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());

        let src_dir = TempDir::new()?;
        let src_tm = TaskManager::new("Truncated Pack Source");
        let source = RethEnv::new_for_temp_chain(chain.clone(), src_dir.path(), &src_tm, None)?;
        let genesis_header = source.sealed_header_by_number(0)?.expect("genesis header");
        let state_root = genesis_header.state_root;

        let b = 1u64;
        let header_b = synthetic_header(b, genesis_header.hash(), state_root);
        let window = vec![header_b.clone()];
        let final_state = BlockNumHash::new(b, header_b.hash());

        let pack_dir = TempDir::new()?;
        export_pack(&source, state_root, &[header_b.header().clone()], pack_dir.path());

        // Corrupt the pack: drop the tail of the `state_data` stream (the End footer and part of
        // the account run). The meta + header records at the front are untouched.
        let data_path = pack_dir.path().join("state_data");
        let len = std::fs::metadata(&data_path)?.len();
        assert!(len > 24, "pack data should be larger than the truncation amount");
        std::fs::OpenOptions::new().write(true).open(&data_path)?.set_len(len - 24)?;

        let dst_dir = TempDir::new()?;
        let dst_tm = TaskManager::new("Truncated Pack Dest");
        let (reth_config, db) = temp_config_and_db(chain.clone(), dst_dir.path())?;
        let restorer = SnapshotRestorer::open(&reth_config, db, &dst_tm)?;
        restorer.import_chain_scaffold(&window, final_state)?;
        let mut reader = ExecStatePackReader::open(pack_dir.path())?;
        let err = restorer
            .import_state(&mut reader)
            .expect_err("a truncated pack must be rejected, not imported as partial state");
        // MissingFooter / CorruptPack / a CRC or short-read error are all acceptable — the point is
        // the restore fails loudly instead of committing a partial state.
        assert!(!err.to_string().is_empty(), "expected a descriptive error");

        Ok(())
    }

    #[test]
    fn worker_id_mask_matches_header_encoding() {
        // the payload builder writes `batch_index << 16 | worker_id` into difficulty; only the
        // low 16 bits attribute the worker
        let header = SealedHeader::seal_slow(ExecHeader {
            number: 5,
            difficulty: U256::from((7u64 << 16) | 3),
            ..Default::default()
        });
        assert_eq!(worker_id_from_header(&header), 3);
    }

    #[tokio::test]
    async fn open_refuses_non_empty_datadir() -> eyre::Result<()> {
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let dir = TempDir::new()?;
        let tm = TaskManager::new("Refuse Non-Empty");
        let (reth_config, db) = temp_config_and_db(chain.clone(), dir.path())?;

        // scaffold one block so the datadir holds chain data above genesis
        let genesis_header = chain.sealed_genesis_header();
        let header_b = synthetic_header(1, genesis_header.hash(), genesis_header.state_root);
        let window = vec![header_b.clone()];
        let final_state = BlockNumHash::new(1, header_b.hash());
        {
            let restorer = SnapshotRestorer::open(&reth_config, db.clone(), &tm)?;
            restorer.import_chain_scaffold(&window, final_state)?;
        }

        // a second open over the now-populated datadir must refuse rather than overwrite
        let err = SnapshotRestorer::open(&reth_config, db, &tm)
            .expect_err("open must refuse a datadir that already holds chain data");
        assert!(err.to_string().contains("non-empty"), "unexpected error: {err}");

        Ok(())
    }

    /// Block-number contiguity alone accepts a window whose headers carry the right heights but
    /// descend from different ancestors, so the scaffold also walks the parent-hash links. The
    /// break sits in the middle of the window and the header above it re-links to the mutated
    /// header, so only a per-pair walk catches it; checking the ends of the window would not.
    #[tokio::test]
    async fn import_rejects_a_window_that_is_not_hash_linked() -> eyre::Result<()> {
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let genesis_header = chain.sealed_genesis_header();
        let state_root = genesis_header.state_root;

        // scaffold a 3-block window into a fresh datadir; `linked` decides whether block 2
        // descends from block 1 or from a stranger. every other check the scaffold makes
        // (non-empty, non-genesis, number contiguity, tip vs `final_state`) passes either way, so
        // the two runs differ in the parent-hash link and nothing else.
        let run = |linked: bool| -> eyre::Result<()> {
            let h1 = synthetic_header(1, genesis_header.hash(), state_root);
            let h2_parent = if linked { h1.hash() } else { B256::repeat_byte(0xee) };
            let h2 = synthetic_header(2, h2_parent, state_root);
            let h3 = synthetic_header(3, h2.hash(), state_root);
            let window = vec![h1, h2, h3.clone()];
            let final_state = BlockNumHash::new(3, h3.hash());

            let dir = TempDir::new()?;
            let tm = TaskManager::new("Window Linkage");
            let (reth_config, db) = temp_config_and_db(chain.clone(), dir.path())?;
            let restorer = SnapshotRestorer::open(&reth_config, db, &tm)?;
            restorer.import_chain_scaffold(&window, final_state)
        };

        // positive control: the same fixture, honestly linked, is accepted, so the rejection
        // below is attributable to the broken link rather than to the synthetic headers
        run(true)?;

        let err = run(false).expect_err("a window that is not hash-linked must be rejected");
        assert!(
            err.to_string().contains("not hash-linked at block 2"),
            "expected a parent-hash linkage rejection, got: {err:?}"
        );

        Ok(())
    }

    /// `check_scaffold_window`, which the scaffold and `db load-state --verify-only` run, accepts a
    /// contiguous, hash-linked window ending at the final state and refuses one with a gap, a
    /// broken parent link or another tip, with the scaffold's own texts.
    #[test]
    fn check_scaffold_window_refuses_a_gap_and_a_broken_link() {
        let state_root = B256::repeat_byte(0x11);
        let h1 = synthetic_header(1, B256::repeat_byte(0xaa), state_root);
        let h2 = synthetic_header(2, h1.hash(), state_root);
        let h3 = synthetic_header(3, h2.hash(), state_root);
        let final_state = BlockNumHash::new(3, h3.hash());
        check_scaffold_window(&[h1.clone(), h2.clone(), h3.clone()], final_state)
            .expect("a linked, contiguous window");

        let err = check_scaffold_window(&[h1.clone(), h3.clone()], final_state)
            .expect_err("a gap at block 2");
        assert!(err.to_string().contains("not contiguous at index 1"), "{err}");

        let stranger = synthetic_header(2, B256::repeat_byte(0xee), state_root);
        let h3_on_stranger = synthetic_header(3, stranger.hash(), state_root);
        let err = check_scaffold_window(
            &[h1.clone(), stranger, h3_on_stranger.clone()],
            BlockNumHash::new(3, h3_on_stranger.hash()),
        )
        .expect_err("block 2 does not descend from block 1");
        assert!(err.to_string().contains("not hash-linked at block 2"), "{err}");

        let err = check_scaffold_window(&[h1, h2, h3], BlockNumHash::new(3, B256::ZERO))
            .expect_err("another final state");
        assert!(err.to_string().contains("does not match final_state"), "{err}");
        let err = check_scaffold_window(&[], final_state).expect_err("no window");
        assert!(err.to_string().contains("empty header window"), "{err}");
    }

    /// The scaffold writes a zero-hash dummy for every block below the window, so a window that
    /// does not cover the EVM `BLOCKHASH` lookback would let the first post-restore block
    /// (`B + 1`) read a zero hash inside its 256-block lookback and fork this node's state root
    /// off the fleet (issue #1174). Boundary pair at tip 300: a window starting exactly at the
    /// floor (45 = 300 - 255) is accepted, and one starting a single block higher is refused.
    #[tokio::test]
    async fn import_rejects_a_window_short_of_the_blockhash_lookback() -> eyre::Result<()> {
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let genesis_header = chain.sealed_genesis_header();
        let state_root = genesis_header.state_root;

        let b = 300u64;
        let run = |start: u64| -> eyre::Result<()> {
            // a hash-linked, contiguous run start..=b. the parent hash of the first window
            // header points below the window and is deliberately arbitrary: the scaffold's
            // linkage walk only checks pairs inside the window
            let window: Vec<SealedHeader> = std::iter::successors(
                Some(synthetic_header(start, B256::repeat_byte(0xaa), state_root)),
                |parent| {
                    (parent.number < b)
                        .then(|| synthetic_header(parent.number + 1, parent.hash(), state_root))
                },
            )
            .collect();
            let tip = window.last().ok_or_else(|| eyre!("window is never empty"))?;
            let final_state = BlockNumHash::new(b, tip.hash());

            let dir = TempDir::new()?;
            let tm = TaskManager::new("Window Lookback Floor");
            let (reth_config, db) = temp_config_and_db(chain.clone(), dir.path())?;
            let restorer = SnapshotRestorer::open(&reth_config, db, &tm)?;
            restorer.import_chain_scaffold(&window, final_state)
        };

        // positive control: a window covering exactly the lookback floor is accepted, so the
        // rejection below is attributable to the missing coverage rather than to the fixture
        run(b - (BLOCKHASH_ANCESTORS - 1))?;

        let err = run(b - (BLOCKHASH_ANCESTORS - 1) + 1)
            .expect_err("a window short of the BLOCKHASH lookback must be rejected");
        assert!(
            err.to_string().contains("does not cover the BLOCKHASH lookback"),
            "expected a lookback-floor rejection, got: {err:?}"
        );

        Ok(())
    }

    /// Several slots more than the exporter packs into a single storage record, so the whale
    /// account below is emitted across MANY [`STORAGE_CHUNK_SLOTS`]-bounded storage chunks and the
    /// streaming import must write each chunk without ever materializing the whole account. Only a
    /// few chunks past the boundary to keep the heavy multi-slot env cheap.
    const MULTI_CHUNK_SLOTS: u64 = 4 * STORAGE_CHUNK_SLOTS as u64 + 7;

    /// Import a pack containing a WHALE account whose storage spans many storage chunks and prove
    /// the streaming, per-chunk import is exactly correct.
    ///
    /// The source holds several accounts in ascending address order plus one contract (`big`) with
    /// `MULTI_CHUNK_SLOTS` slots — several times the pack's per-record `STORAGE_CHUNK_SLOTS` bound,
    /// so the pack emits `big` as one account header followed by many `Storage` chunks and the
    /// import writes them one chunk at a time (never holding the whole account). The import must:
    ///
    /// - recompute the SAME root the pack declares (the dual hard-fail check passes) — this is the
    ///   byte-exact equivalence proof: the declared root came from the source node's genuine trie
    ///   built by a full-account write, so matching it proves the streamed hashed state is
    ///   identical to a whole-account import;
    /// - read every account back intact — balances, code, and multiple storage slots INCLUDING a
    ///   probe slot deep past the first storage chunk;
    /// - leave `AccountChangeSets`/`StorageChangeSets` EMPTY (the deliberate skip that lets the
    ///   storage stream per chunk); and
    /// - populate the hashed and plain tables with the same rows a whole-account import would (spot
    ///   checked against the source's keccak256 keys).
    #[tokio::test]
    async fn import_streams_whale_storage_in_chunks() -> eyre::Result<()> {
        let code: Bytes = Bytes::from_static(CODE);

        // several accounts in ascending address order, spanning many storage chunks for `big`
        let eoa_a = Address::from([0x0a; 20]);
        let eoa_b = Address::from([0x0b; 20]);
        let contract = Address::from([0x0c; 20]);
        let big = Address::from([0x0d; 20]);
        let eoa_e = Address::from([0x0e; 20]);
        let eoa_f = Address::from([0x0f; 20]);
        let (slot_a, slot_b) = (B256::from([0x01; 32]), B256::from([0x02; 32]));

        // a probe slot deep inside the whale's storage (past several chunk boundaries), to prove
        // the per-chunk writes round-trip a slot far beyond the first storage record
        let probe_slot = word(MULTI_CHUNK_SLOTS - 7);
        // well above every `word(i + 1)` filler below, so the probe value is unambiguous
        let probe_value = word(0x7_0000_0000);

        // build the whale's storage: MULTI_CHUNK_SLOTS non-zero slots keyed by index, with the
        // probe slot carrying a distinctive value
        let big_storage: BTreeMap<B256, B256> = (0..MULTI_CHUNK_SLOTS)
            .map(|i| {
                let slot = word(i);
                let value = if slot == probe_slot { probe_value } else { word(i + 1) };
                (slot, value)
            })
            .collect();

        let genesis = test_genesis().extend_accounts([
            (
                eoa_a,
                GenesisAccount {
                    nonce: Some(1),
                    balance: U256::from(100u64),
                    code: None,
                    storage: None,
                    private_key: None,
                },
            ),
            (
                eoa_b,
                GenesisAccount {
                    nonce: Some(2),
                    balance: U256::from(200u64),
                    code: None,
                    storage: None,
                    private_key: None,
                },
            ),
            (
                contract,
                GenesisAccount {
                    nonce: Some(3),
                    balance: U256::from(300u64),
                    code: Some(code.clone()),
                    storage: Some(BTreeMap::from([(slot_a, word(111)), (slot_b, word(222))])),
                    private_key: None,
                },
            ),
            (
                big,
                GenesisAccount {
                    nonce: Some(4),
                    balance: U256::from(400u64),
                    code: Some(code.clone()),
                    storage: Some(big_storage),
                    private_key: None,
                },
            ),
            (
                eoa_e,
                GenesisAccount {
                    nonce: Some(5),
                    balance: U256::from(500u64),
                    code: None,
                    storage: None,
                    private_key: None,
                },
            ),
            (
                eoa_f,
                GenesisAccount {
                    nonce: Some(6),
                    balance: U256::from(600u64),
                    code: None,
                    storage: None,
                    private_key: None,
                },
            ),
        ]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());

        // source: export the genesis state at its real root
        let src_dir = TempDir::new()?;
        let src_tm = TaskManager::new("Whale Import Source");
        let source = RethEnv::new_for_temp_chain(chain.clone(), src_dir.path(), &src_tm, None)?;
        let genesis_header = source.sealed_header_by_number(0)?.expect("genesis header");
        let state_root = genesis_header.state_root;

        // sanity: the pack really does emit `big` across more than one storage chunk (otherwise the
        // whale test would not exercise the per-chunk path at all)
        let b = 1u64;
        let h1 = synthetic_header(b, genesis_header.hash(), state_root);
        let window = vec![h1.clone()];
        let final_state = BlockNumHash::new(b, h1.hash());
        let pack_dir = TempDir::new()?;
        export_pack(&source, state_root, &[h1.header().clone()], pack_dir.path());
        {
            let mut reader = ExecStatePackReader::open(pack_dir.path())?;
            let mut big_chunks = 0usize;
            let mut in_big = false;
            while let Some(entry) = reader.next_entry() {
                match entry? {
                    StateEntry::Account(meta) => in_big = meta.address == big,
                    StateEntry::Storage(_) => {
                        if in_big {
                            big_chunks += 1;
                        }
                    }
                }
            }
            assert!(
                big_chunks > 1,
                "the whale account must span more than one storage chunk (got {big_chunks})"
            );
        }

        // restore: single streaming import (the per-entry path never materializes the whole whale)
        let dst_dir = TempDir::new()?;
        let dst_tm = TaskManager::new("Whale Import Dest");
        let (dst_config, dst_db) = temp_config_and_db(chain.clone(), dst_dir.path())?;
        let root = {
            let restorer = SnapshotRestorer::open(&dst_config, dst_db.clone(), &dst_tm)?;
            restorer.import_chain_scaffold(&window, final_state)?;
            let mut reader = ExecStatePackReader::open(pack_dir.path())?;
            let root = restorer.import_state(&mut reader)?;
            restorer.finish(final_state)?;
            root
        };
        // matching the pack's declared root proves the streamed state is byte-exactly what a
        // full-account import produces
        assert_eq!(
            root, state_root,
            "streaming import must recompute the pack's declared (genuine full-trie) root"
        );

        // open a fresh env over the restored datadir for both the table-level assertions and the
        // state readback
        let reader =
            RethEnv::new(&dst_config, &dst_tm, dst_db.clone(), None, GasAccumulator::default())?;

        // change sets at block B MUST be empty: the skip is what lets storage stream per chunk.
        // genesis (block 0) legitimately keeps its own change sets (init_genesis wrote them and the
        // scaffold does not clear those tables), so this checks block B specifically rather than
        // global emptiness — and confirms block 0 still has change sets, proving the test measures
        // the right thing and the import, not the scaffold, is the differentiator.
        {
            let provider = reader.blockchain_provider().database_provider_ro()?;
            let tx = provider.tx_ref();

            assert!(
                !provider.account_block_changeset(0)?.is_empty(),
                "genesis account change sets should still be present (only block B is skipped)"
            );
            assert!(
                provider.account_block_changeset(b)?.is_empty(),
                "import must write NO account change sets for block B"
            );
            assert!(
                provider.storage_changeset(b)?.is_empty(),
                "import must write NO storage change sets for block B"
            );

            // the state tables, in contrast, are fully populated: the hashed ones in both storage
            // layouts, the plain ones in v1 only (v2 keeps no plain state). the exact storage-row
            // count also includes `test_genesis`'s own system-contract slots (dumped by the
            // exporter), so assert a floor of the whale slots and the contract's two slots, and in
            // v1 that plain and hashed hold the same number of rows.
            assert!(tx.entries::<HashedAccounts>()? >= 6, "hashed accounts must be populated");
            let hashed_storage_rows = tx.entries::<HashedStorages>()?;
            assert!(
                hashed_storage_rows >= MULTI_CHUNK_SLOTS as usize + 2,
                "hashed storage must hold at least the whale slots plus the contract's two slots \
                 (got {hashed_storage_rows})"
            );
            if provider.cached_storage_settings().is_v2() {
                assert_eq!(tx.entries::<PlainAccountState>()?, 0, "v2 writes no plain accounts");
                assert_eq!(tx.entries::<PlainStorageState>()?, 0, "v2 writes no plain storage");
            } else {
                assert!(
                    tx.entries::<PlainAccountState>()? >= 6,
                    "plain accounts must be populated"
                );
                assert_eq!(
                    tx.entries::<PlainStorageState>()?,
                    hashed_storage_rows,
                    "plain storage rows must match hashed storage rows exactly"
                );
            }

            // spot-check the hashed tables directly: the whale's deep probe slot lives under
            // keccak256(address)/keccak256(slot) with its value, exactly as a whole-account import
            // would write it
            let hashed_addr = keccak256(big);
            let hashed_slot = keccak256(probe_slot);
            let mut cursor = tx.cursor_dup_read::<HashedStorages>()?;
            let entry = cursor
                .seek_by_key_subkey(hashed_addr, hashed_slot)?
                .filter(|e| e.key == hashed_slot)
                .expect("whale probe slot must be present in HashedStorages");
            assert_eq!(
                entry.value,
                U256::from_be_bytes(probe_value.0),
                "hashed storage value for the deep probe slot must match"
            );
        }

        // read the state back: balances, code, and deep storage slots intact
        assert_eq!(reader.last_block_number()?, b);
        let state = reader.latest()?;
        assert_eq!(state.account_balance(&eoa_a)?, Some(U256::from(100u64)));
        assert_eq!(state.account_balance(&eoa_f)?, Some(U256::from(600u64)));
        assert_eq!(state.basic_account(&big)?.expect("whale restored").nonce, 4);
        assert_eq!(
            state.account_code(&big)?.map(|c| c.original_bytes()),
            Some(code.clone()),
            "whale code must round-trip"
        );
        assert_eq!(state.storage(contract, slot_a)?, Some(U256::from(111u64)));
        assert_eq!(state.storage(contract, slot_b)?, Some(U256::from(222u64)));
        assert_eq!(
            state.storage(big, word(0))?,
            Some(U256::from(1u64)),
            "the whale's first slot (first chunk) must survive"
        );
        assert_eq!(
            state.storage(big, probe_slot)?,
            Some(U256::from_be_bytes(probe_value.0)),
            "a slot several chunks deep must survive the per-chunk import"
        );
        assert_eq!(
            state.storage(big, word(MULTI_CHUNK_SLOTS - 1))?,
            Some(U256::from(MULTI_CHUNK_SLOTS)),
            "the whale's last slot (last chunk) must survive"
        );

        Ok(())
    }

    /// A pack whose accounts are NOT in strictly ascending address order is rejected with a clear
    /// error before any state root is computed.
    ///
    /// The exporter can never emit such a pack, so this crafts one directly with the writer
    /// (two accounts in descending address order) to prove the guard turns a corrupt or
    /// hand-crafted pack into a loud, specific failure rather than a cryptic MDBX append_dup error.
    #[tokio::test]
    async fn import_rejects_out_of_order_pack() -> eyre::Result<()> {
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());

        // a fresh source only to obtain a real genesis root/header for the window + pack meta
        let src_dir = TempDir::new()?;
        let src_tm = TaskManager::new("Out Of Order Source");
        let source = RethEnv::new_for_temp_chain(chain.clone(), src_dir.path(), &src_tm, None)?;
        let genesis_header = source.sealed_header_by_number(0)?.expect("genesis header");
        let state_root = genesis_header.state_root;

        let b = 1u64;
        let h1 = synthetic_header(b, genesis_header.hash(), state_root);
        let window = vec![h1.clone()];
        let final_state = BlockNumHash::new(b, h1.hash());

        // hand-write a corrupt pack: the snapshot header pins the exported root (so `create`
        // accepts it), then two accounts appended in DESCENDING address order.
        let pack_dir = TempDir::new()?;
        let higher = Address::from([0xcc; 20]);
        let lower = Address::from([0x11; 20]);
        {
            let mut writer =
                ExecStatePackWriter::create(pack_dir.path(), state_root, &[h1.header().clone()])?;
            let acct = |address: Address| ExecStateAccount {
                address,
                account: GenesisAccount {
                    nonce: Some(1),
                    balance: U256::from(1u64),
                    code: None,
                    storage: None,
                    private_key: None,
                },
            };
            writer.append_account(&acct(higher))?;
            writer.append_account(&acct(lower))?;
            writer.finish()?;
        }

        let dst_dir = TempDir::new()?;
        let dst_tm = TaskManager::new("Out Of Order Dest");
        let (reth_config, db) = temp_config_and_db(chain.clone(), dst_dir.path())?;
        let restorer = SnapshotRestorer::open(&reth_config, db, &dst_tm)?;
        restorer.import_chain_scaffold(&window, final_state)?;
        let mut reader = ExecStatePackReader::open(pack_dir.path())?;

        let err = restorer
            .import_state(&mut reader)
            .expect_err("a descending-address pack must be rejected");
        assert!(
            err.to_string().contains("strictly ascending address order"),
            "expected an ascending-order rejection, got: {err:?}"
        );

        Ok(())
    }

    /// Drive the restore pipeline through the state import (open → scaffold → import) over a
    /// fresh datadir, returning the restorer ready for the entry-readiness precondition.
    fn restore_through_import(
        chain: Arc<RethChainSpec>,
        dst_dir: &Path,
        task_manager: &TaskManager,
        window: &[SealedHeader],
        final_state: BlockNumHash,
        pack_dir: &Path,
    ) -> eyre::Result<SnapshotRestorer> {
        let (reth_config, db) = temp_config_and_db(chain, dst_dir)?;
        let restorer = SnapshotRestorer::open(&reth_config, db, task_manager)?;
        restorer.import_chain_scaffold(window, final_state)?;
        let mut reader = ExecStatePackReader::open(pack_dir)?;
        restorer.import_state(&mut reader)?;
        Ok(restorer)
    }

    /// RPC's provider refuses missing pre-snapshot state and reconstructs later history without
    /// losing the real header window, unchanged accounts, or changes written after restore.
    #[tokio::test]
    async fn restored_rpc_history_respects_snapshot_floor() -> eyre::Result<()> {
        use reth_db::{
            models::{AccountBeforeTx, BlockNumberAddress},
            tables::{AccountChangeSets, StorageChangeSets},
        };
        use reth_provider::{
            BlockHashReader, BlockNumReader, BlockWriter, HistoryWriter, ProviderError,
            StageCheckpointWriter, StateProviderFactory, StaticFileProviderFactory,
            StaticFileSegment, StaticFileWriter,
        };
        use reth_stages_types::{StageCheckpoint, StageId};
        use tn_types::{BlockBody, SealedBlock};

        let unchanged = Address::from([0xaa; 20]);
        let contract = Address::from([0xcc; 20]);
        let created_later = Address::from([0xdd; 20]);
        let absent = Address::from([0xee; 20]);
        let slot = word(1);
        let genesis = test_genesis().extend_accounts([
            (unchanged, GenesisAccount { balance: U256::from(7), ..Default::default() }),
            (
                contract,
                GenesisAccount {
                    balance: U256::from(42),
                    code: Some(Bytes::from_static(CODE)),
                    storage: Some(BTreeMap::from([(slot, word(111))])),
                    ..Default::default()
                },
            ),
        ]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let src_dir = TempDir::new()?;
        let src_tm = TaskManager::new("RPC History Source");
        let source = RethEnv::new_for_temp_chain(chain.clone(), src_dir.path(), &src_tm, None)?;
        let state_root = source
            .sealed_header_by_number(0)?
            .ok_or_else(|| eyre!("missing genesis header"))?
            .state_root;
        let b = 300u64;
        let first = b.saturating_sub(BLOCKHASH_ANCESTORS - 1);
        let window: Vec<_> = std::iter::successors(
            Some(synthetic_header(first, B256::ZERO, state_root)),
            |header| {
                (header.number < b)
                    .then(|| synthetic_header(header.number + 1, header.hash(), state_root))
            },
        )
        .collect();
        let tip = window.last().ok_or_else(|| eyre!("missing snapshot header"))?;
        let final_state = BlockNumHash::new(b, tip.hash());
        let headers: Vec<_> = window.iter().rev().map(|header| header.header().clone()).collect();
        let pack_dir = TempDir::new()?;
        export_pack(&source, state_root, &headers, pack_dir.path());

        let dst_dir = TempDir::new()?;
        let dst_tm = TaskManager::new("RPC History Restored");
        // v1: the persisted execution below is modelled with storage v1's tables (plain state and
        // the database change sets). The floor itself is the env's, the same in both layouts.
        let (reth_config, db) = temp_config_and_db(chain, dst_dir.path())?;
        let reth_config = reth_config.with_new_datadir_layout(crate::StorageLayout::V1);
        let restorer = SnapshotRestorer::open(&reth_config, db.clone(), &dst_tm)?;
        restorer.import_chain_scaffold(&window, final_state)?;
        let mut pack = ExecStatePackReader::open(pack_dir.path())?;
        assert_eq!(restorer.import_state(&mut pack)?, state_root);
        restorer.finish(final_state)?;
        let restored =
            RethEnv::new(&reth_config, &dst_tm, db.clone(), None, GasAccumulator::default())?;

        // Cover B as the latest state before advancing the chain.
        {
            let state = restored.blockchain_provider().history_by_block_number(b)?;
            assert_eq!(state.account_balance(&unchanged)?, Some(U256::from(7)));
            assert_eq!(state.account_balance(&contract)?, Some(U256::from(42)));
            assert_eq!(state.storage(contract, slot)?, Some(U256::from(111)));
            assert_eq!(
                state.account_code(&contract)?.map(|code| code.original_bytes()),
                Some(Bytes::from_static(CODE))
            );
        }

        // Model persisted execution at k with actual before-values for a changed contract and an
        // account first created after B. The unchanged account retains only its imported history.
        let k = b + 3;
        let provider_rw = restored.blockchain_provider().database_provider_rw()?;
        let old_account = provider_rw
            .tx_ref()
            .get::<PlainAccountState>(contract)?
            .ok_or_else(|| eyre!("missing restored contract"))?;
        let new_account = Account { balance: U256::from(99), ..old_account };
        provider_rw.tx_ref().put::<PlainAccountState>(contract, new_account)?;
        provider_rw.tx_ref().put::<AccountChangeSets>(
            k,
            AccountBeforeTx { address: contract, info: Some(old_account) },
        )?;
        provider_rw.tx_ref().put::<PlainAccountState>(created_later, new_account)?;
        provider_rw
            .tx_ref()
            .put::<AccountChangeSets>(k, AccountBeforeTx { address: created_later, info: None })?;
        provider_rw.insert_account_history_index([(contract, [k]), (created_later, [k])])?;
        // PlainStorageState is DupSort, so an upsert alone adds a second entry for the slot and
        // reads still return the imported value. Remove that entry first, as reth's writer does.
        {
            let mut storage = provider_rw.tx_ref().cursor_dup_write::<PlainStorageState>()?;
            storage
                .seek_by_key_subkey(contract, slot)?
                .filter(|entry| entry.key == slot)
                .map(|_| storage.delete_current())
                .transpose()?;
            storage.upsert(contract, &StorageEntry::new(slot, U256::from(222)))?;
        }
        provider_rw.tx_ref().put::<StorageChangeSets>(
            BlockNumberAddress((k, contract)),
            StorageEntry::new(slot, U256::from(111)),
        )?;
        provider_rw.insert_storage_history_index([((contract, slot), [k])])?;

        std::iter::successors(
            Some(synthetic_header(b + 1, final_state.hash, state_root)),
            |header| {
                (header.number < k)
                    .then(|| synthetic_header(header.number + 1, header.hash(), state_root))
            },
        )
        .try_for_each(|header| -> eyre::Result<()> {
            let sealed: SealedBlock = SealedBlock::from_sealed_parts(header, BlockBody::default());
            let block = sealed
                .try_recover()
                .map_err(|error| eyre!("cannot recover test block: {error:?}"))?;
            provider_rw.insert_block(&block)?;
            Ok(())
        })?;
        StageId::ALL.into_iter().try_for_each(|stage| {
            provider_rw.save_stage_checkpoint(stage, StageCheckpoint::new(k))
        })?;
        let static_files = provider_rw.static_file_provider();
        if static_files.get_highest_static_file_block(StaticFileSegment::Receipts).is_some() {
            let mut receipts = static_files.latest_writer(StaticFileSegment::Receipts)?;
            (b + 1..=k).try_for_each(|number| receipts.increment_block(number))?;
        }
        static_files.commit()?;
        provider_rw.commit()?;
        drop(restored);
        let restored = RethEnv::new(&reth_config, &dst_tm, db, None, GasAccumulator::default())?;
        let provider = restored.blockchain_provider();

        [0, first, b.saturating_sub(2), b.saturating_sub(1)].into_iter().try_for_each(
            |number| -> eyre::Result<()> {
                let state = provider.history_by_block_number(number)?;
                assert!(
                    matches!(
                        state.basic_account(&contract),
                        Err(ProviderError::StateAtBlockPruned(_))
                    ),
                    "account read at {number} must fail"
                );
                assert!(
                    matches!(
                        state.storage(contract, slot),
                        Err(ProviderError::StateAtBlockPruned(_))
                    ),
                    "storage read at {number} must fail"
                );
                assert!(state.account_code(&contract).is_err(), "code read at {number} must fail");
                assert!(
                    state.basic_account(&absent).is_err(),
                    "absent account at {number} must fail"
                );
                let hash =
                    provider.block_hash(number)?.ok_or_else(|| eyre!("missing block hash"))?;
                assert!(
                    provider.history_by_block_hash(hash)?.basic_account(&contract).is_err(),
                    "by-hash read at {number} must fail"
                );
                Ok(())
            },
        )?;
        [b, b + 1, b + 2].into_iter().try_for_each(|number| -> eyre::Result<()> {
            let state = provider.history_by_block_number(number)?;
            assert_eq!(state.account_balance(&unchanged)?, Some(U256::from(7)));
            assert_eq!(state.account_balance(&contract)?, Some(U256::from(42)));
            assert_eq!(state.storage(contract, slot)?, Some(U256::from(111)));
            assert_eq!(
                state.account_code(&contract)?.map(|code| code.original_bytes()),
                Some(Bytes::from_static(CODE))
            );
            assert_eq!(state.basic_account(&created_later)?, None);
            assert_eq!(state.basic_account(&absent)?, None);
            // With a history checkpoint, reth falls back to plain state for an unindexed slot
            // and returns zero when that slot is absent.
            assert_eq!(state.storage(contract, word(2))?, Some(U256::ZERO));
            Ok(())
        })?;
        let latest = provider.history_by_block_number(k)?;
        assert_eq!(latest.account_balance(&contract)?, Some(U256::from(99)));
        assert_eq!(latest.account_balance(&created_later)?, Some(U256::from(99)));
        assert_eq!(latest.storage(contract, slot)?, Some(U256::from(222)));

        // Historical EVM BLOCKHASH and header lookups retain every real window header.
        let state = provider.history_by_block_number(b)?;
        window.iter().try_for_each(|header| -> eyre::Result<()> {
            assert_eq!(state.block_hash(header.number)?, Some(header.hash()));
            assert_eq!(provider.block_number(header.hash())?, Some(header.number));
            Ok(())
        })?;
        Ok(())
    }

    /// A genuine epoch-boundary snapshot passes the entry-readiness precondition end to end: the
    /// final block `B` closed epoch 0 (so the registry at `B` reports epoch 1 beginning at
    /// `B + 1`), and `B`'s own system call recorded the EIP-1559 worker's next-epoch base fee in
    /// its `WorkerConfigs.data` word — one state read at `B` seeds the restored node's first
    /// entry, no prior-epoch headers required.
    #[tokio::test]
    async fn entry_readiness_accepts_epoch_boundary_snapshot() -> eyre::Result<()> {
        const TARGET_GAS: u64 = 1_000_000;
        // twice the floor stays above it after a full one-eighth fall; the 1_000_000 keeps the fee
        // move thousands of wei wide at the 7 wei adiri floor
        const START_FEE: u64 = 2 * MIN_PROTOCOL_BASE_FEE + 1_000_000;
        const EPOCH_GAS: u64 = 1_500_000;

        let genesis = test_genesis_with_consensus_registry_and_workers(5, vec![(0u8, TARGET_GAS)]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());

        // source: a moved fee and mid-epoch gas so the close records a non-trivial word
        let src_dir = TempDir::new()?;
        let src_tm = TaskManager::new("Entry Readiness Accept Source");
        let acc = GasAccumulator::new(1);
        acc.base_fee(0).set_base_fee(START_FEE);
        acc.inc_block(0, EPOCH_GAS, 30_000_000);
        let source =
            RethEnv::new_for_temp_chain(chain.clone(), src_dir.path(), &src_tm, Some(acc))?;

        // block 1 closes epoch 0: concludeEpoch seats epoch 1 and records worker 0's fee
        let consensus_output = consensus_output_for_tests(2, 0, 1, true);
        let payload = TNPayload::new_for_test(chain.sealed_genesis_header(), &consensus_output);
        let block = execute_payload_and_update_canonical_chain(&source, payload, vec![])?;
        let closing = block.recovered_block.clone_sealed_header();

        // fixture guard: the close wrote a genuine fee word (oracle value, away from MIN)
        let expected = next_base_fee_for_config(
            WorkerFeeConfig::Eip1559 { target_gas: TARGET_GAS },
            START_FEE,
            EPOCH_GAS,
        );
        assert_ne!(expected, MIN_PROTOCOL_BASE_FEE, "fixture fee must not pin at MIN");
        let (num_workers, entries) = read_worker_config_entries_at(&source, closing.hash())?;
        assert_eq!(num_workers, 1);
        assert_eq!(
            entries[0].data,
            U184::from(expected),
            "the closing block must record worker 0's next-epoch fee"
        );

        // export the boundary state; the closing block is the snapshot's final block B
        let final_state = BlockNumHash::new(closing.number, closing.hash());
        let pack_dir = TempDir::new()?;
        export_pack(&source, closing.state_root, &[closing.header().clone()], pack_dir.path());

        let dst_dir = TempDir::new()?;
        let dst_tm = TaskManager::new("Entry Readiness Accept Dest");
        let restorer = restore_through_import(
            chain.clone(),
            dst_dir.path(),
            &dst_tm,
            std::slice::from_ref(&closing),
            final_state,
            pack_dir.path(),
        )?;
        restorer.entry_readiness_precondition(final_state)?;
        restorer.finish(final_state)?;

        // a fresh env over the restored datadir loads the floor the scaffold persisted (= the
        // snapshot's final block `B`; this single-header window IS `B`)
        use crate::error::StateReadError;
        let (dst_config, dst_db) = temp_config_and_db(chain.clone(), dst_dir.path())?;
        let marker = std::fs::read_to_string(RethEnv::restored_state_floor_path(&dst_config.0))?;
        assert_eq!(
            marker.trim(),
            closing.number.to_string(),
            "the floor marker must hold the snapshot's final block"
        );
        let restored = RethEnv::new(&dst_config, &dst_tm, dst_db, None, GasAccumulator::default())?;

        // below the floor: genesis still resolves in this datadir (its header was kept), but its
        // state was cleared by the scaffold — the floor refuses the pin before any state is read,
        // classified node-local so callers retry or halt rather than fail open
        let err = restored
            .get_current_epoch_info_at_header(&chain.sealed_genesis_header())
            .expect_err("a pinned read below the restored window must be refused");
        assert!(
            matches!(&err, StateReadError::Provider(_)),
            "the floor refusal must be node-local: {err:?}"
        );
        assert!(
            err.to_string().contains("below this datadir's restored-state floor"),
            "the refusal must name the restored floor, got: {err}"
        );

        // positive control: the SAME reader at the snapshot's final block still answers — the
        // floor admits `B` and the imported state seeds the entered epoch
        let (epoch, _info) = restored.get_current_epoch_info_at_header(&closing)?;
        assert_eq!(epoch, 1, "the closing block must still read as the entered epoch");

        // #1136: `read_contract_at_block` builds its state through `read_only_state_db` without
        // passing `pinned_state_and_env`: the floor must refuse it all the same. Genesis
        // resolves in this datadir, so before the chokepoint check this read returned Ok with
        // every account "never written" instead of an error
        use crate::error::EvmReadError;
        let err = restored
            .read_contract_at_block(
                chain.sealed_genesis_header().hash(),
                Address::from_slice(&[0xdd; 20]),
                Bytes::default(),
            )
            .expect_err("a contract read pinned below the floor must be refused");
        assert!(
            matches!(&err, EvmReadError::Internal(_)),
            "the floor refusal must be an internal node fault, not a revert: {err:?}"
        );
        assert!(
            err.to_string().contains("below this datadir's restored-state floor"),
            "the contract-read refusal must name the restored floor, got: {err}"
        );

        // positive control for the same path: pinned AT the floor the read is admitted and
        // reaches the EVM (a codeless address answers with empty output, not a refusal)
        let output = restored
            .read_contract_at_block(
                closing.hash(),
                Address::from_slice(&[0xdd; 20]),
                Bytes::default(),
            )
            .expect("a contract read pinned at the floor must be admitted");
        assert!(output.is_empty(), "a codeless address must return empty output");

        Ok(())
    }

    /// An epoch close executed on a restored datadir replays. The datadir is restored at block 1,
    /// which closed epoch 0, then executes block 2, which closes epoch 1 over the imported state,
    /// and block 3 above it. The replay executes over the state at the floor, and its
    /// stored-state check reads the state after block 2 from history: the import stored no
    /// changes for block 1 but a history entry at block 1 for each key it imported, so a key
    /// block 2 left alone reads as its imported value.
    #[tokio::test]
    async fn replay_epoch_close_on_a_restored_datadir() -> eyre::Result<()> {
        let genesis = test_genesis_with_consensus_registry_and_workers(5, vec![(0u8, 30_000_000)]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let src_dir = TempDir::new()?;
        let src_tm = TaskManager::new("Replay Restored Source");
        let source = RethEnv::new_for_temp_chain(chain.clone(), src_dir.path(), &src_tm, None)?;
        let payload = TNPayload::new_for_test(
            chain.sealed_genesis_header(),
            &consensus_output_for_tests(2, 0, 1, true),
        );
        let snapshot = execute_payload_and_update_canonical_chain(&source, payload, vec![])?
            .recovered_block
            .clone_sealed_header();

        let final_state = BlockNumHash::new(snapshot.number, snapshot.hash());
        let pack_dir = TempDir::new()?;
        export_pack(&source, snapshot.state_root, &[snapshot.header().clone()], pack_dir.path());
        let dst_dir = TempDir::new()?;
        let dst_tm = TaskManager::new("Replay Restored Dest");
        restore_through_import(
            chain.clone(),
            dst_dir.path(),
            &dst_tm,
            std::slice::from_ref(&snapshot),
            final_state,
            pack_dir.path(),
        )?
        .finish(final_state)?;
        let (dst_config, dst_db) = temp_config_and_db(chain, dst_dir.path())?;
        let restored = RethEnv::new(&dst_config, &dst_tm, dst_db, None, GasAccumulator::new(1))?;
        assert_eq!(restored.restored_state_floor(), Some(snapshot.number));

        let payload = TNPayload::new_for_test(snapshot, &consensus_output_for_tests(2, 1, 2, true));
        let closing = execute_payload_and_update_canonical_chain(&restored, payload, vec![])?
            .recovered_block
            .clone_sealed_header();
        let payload =
            TNPayload::new_for_test(closing.clone(), &consensus_output_for_tests(2, 2, 3, false));
        execute_payload_and_update_canonical_chain(&restored, payload, vec![])?;
        assert_eq!(restored.last_block_number()?, closing.number + 1, "the close is not the tip");

        let traces = restored.replay_epoch_close(closing.hash())?;
        let labels: Vec<&str> = traces.iter().map(|trace| trace.label).collect();
        assert_eq!(
            labels,
            ["apply_incentives", "apply_slashes", "conclude_epoch", "record_base_fees"],
            "the restored node's close replays"
        );

        Ok(())
    }

    /// The snapshot block of a restored datadir is refused with the restored-state floor error,
    /// as this datadir's limit. The restore stores it with an empty body while its header commits
    /// to the leader counts the close paid, so a withdrawals check run first would refuse it as
    /// the block's fault; its parent is below the floor, which is the real cause.
    #[tokio::test]
    async fn replay_epoch_close_of_the_snapshot_block_is_refused_at_the_floor() -> eyre::Result<()>
    {
        let genesis = test_genesis_with_consensus_registry_and_workers(5, vec![(0u8, 30_000_000)]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let src_dir = TempDir::new()?;
        let src_tm = TaskManager::new("Replay Snapshot Block Source");
        let counter = RewardsCounter::default();
        let acc = GasAccumulator::new_with_rewards(1, counter.clone());
        let source =
            RethEnv::new_for_temp_chain(chain.clone(), src_dir.path(), &src_tm, Some(acc))?;

        // two leaders counted, so the close pays them and its header commits to withdrawals
        let committee =
            create_committee_from_state(source.epoch_state_from_canonical_tip()?).await?;
        counter.set_committee(committee.clone());
        for authority in committee.authorities().iter().take(2) {
            counter.inc_leader_count(&authority.id());
        }
        let payload = TNPayload::new_for_test(
            chain.sealed_genesis_header(),
            &consensus_output_for_tests(2, 0, 1, true),
        );
        let snapshot = execute_payload_and_update_canonical_chain(&source, payload, vec![])?
            .recovered_block
            .clone_sealed_header();
        assert_ne!(snapshot.withdrawals_root, Some(EMPTY_WITHDRAWALS), "the close paid leaders");

        let final_state = BlockNumHash::new(snapshot.number, snapshot.hash());
        let pack_dir = TempDir::new()?;
        export_pack(&source, snapshot.state_root, &[snapshot.header().clone()], pack_dir.path());
        let dst_dir = TempDir::new()?;
        let dst_tm = TaskManager::new("Replay Snapshot Block Dest");
        restore_through_import(
            chain.clone(),
            dst_dir.path(),
            &dst_tm,
            std::slice::from_ref(&snapshot),
            final_state,
            pack_dir.path(),
        )?
        .finish(final_state)?;
        let (dst_config, dst_db) = temp_config_and_db(chain, dst_dir.path())?;
        let restored = RethEnv::new(&dst_config, &dst_tm, dst_db, None, GasAccumulator::new(1))?;
        assert_eq!(restored.restored_state_floor(), Some(snapshot.number));

        match restored.replay_epoch_close(snapshot.hash()) {
            Err(TnRethError::Provider(err)) => {
                let refusal = err
                    .downcast_other_ref::<RestoredStateFloorError>()
                    .ok_or_else(|| eyre!("not a floor refusal: {err:?}"))?;
                assert_eq!(
                    refusal.to_string(),
                    RestoredStateFloorError::new(snapshot.number - 1, snapshot.number).to_string(),
                    "refused at the parent"
                );
            }
            other => panic!("expected the floor refusal, got {other:?}"),
        }

        Ok(())
    }

    /// `real_header_floor` derives the guaranteed-real header bound from the floor marker:
    /// no marker => 0 (every header is real down to genesis), marker `B` =>
    /// `max(1, B - (BLOCKHASH_ANCESTORS - 1))`, the bound backward header walks must not cross
    /// on a restored datadir (issue #1321). The mature-chain (non-clamped) arm is exercised here
    /// with a hand-written marker; the clamped arm is covered by the scaffold test below.
    #[tokio::test]
    async fn real_header_floor_derives_from_the_floor_marker() -> eyre::Result<()> {
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let dir = TempDir::new()?;
        let tm = TaskManager::new("Real Header Floor");
        let (reth_config, db) = temp_config_and_db(chain.clone(), dir.path())?;
        let env = RethEnv::new(&reth_config, &tm, db, None, GasAccumulator::default())?;
        assert_eq!(
            env.real_header_floor(),
            0,
            "a normally-synced datadir must let backward walks reach genesis"
        );
        drop(env);

        // a mature restored chain: the marker sits far above the lookback window, so the bound
        // is `B - (BLOCKHASH_ANCESTORS - 1)`, not the genesis clamp
        std::fs::write(RethEnv::restored_state_floor_path(&reth_config.0), "100000\n")?;
        let (reth_config, db) = temp_config_and_db(chain, dir.path())?;
        let env = RethEnv::new(&reth_config, &tm, db, None, GasAccumulator::default())?;
        assert_eq!(env.real_header_floor(), 100_000 - (BLOCKHASH_ANCESTORS - 1));

        Ok(())
    }

    /// The scaffold persists the restored-state floor marker as the snapshot's FINAL block `B` —
    /// not the window's first block, because window headers below `B` resolve by hash yet carry
    /// no state — before any chain data commits, and a fresh env over the datadir refuses pinned
    /// reads below `B` BEFORE attempting to resolve the pinned hash.
    #[tokio::test]
    async fn scaffold_persists_restored_state_floor_and_env_refuses_below_it() -> eyre::Result<()> {
        use crate::error::StateReadError;
        use tn_types::CanonicalExecutionReader;

        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let dst_dir = TempDir::new()?;
        let tm = TaskManager::new("Restored Floor Scaffold");
        let (reth_config, db) = temp_config_and_db(chain.clone(), dst_dir.path())?;
        let restorer = SnapshotRestorer::open(&reth_config, db, &tm)?;

        // a full window down to block 1: the lookback floor (issue #1174) requires a tip-5
        // window to reach block 1 (the zero-hash placeholder path for a window that starts
        // above block 1 is covered by `import_rejects_a_window_short_of_the_blockhash_lookback`).
        // h1's parent (genesis) lies outside the window; linkage is only checked between
        // window members
        let h1 = synthetic_header(1, B256::from([0x11; 32]), B256::ZERO);
        let h2 = synthetic_header(2, h1.hash(), B256::ZERO);
        let h3 = synthetic_header(3, h2.hash(), B256::ZERO);
        let h4 = synthetic_header(4, h3.hash(), B256::ZERO);
        let h5 = synthetic_header(5, h4.hash(), B256::ZERO);
        let window = vec![h1, h2, h3.clone(), h4, h5.clone()];
        restorer.import_chain_scaffold(&window, BlockNumHash::new(5, h5.hash()))?;
        drop(restorer);

        // the marker holds the final block (5), not the window start (1)
        let marker = std::fs::read_to_string(RethEnv::restored_state_floor_path(&reth_config.0))?;
        assert_eq!(marker.trim(), "5", "the floor marker must hold the snapshot's final block");

        let (reth_config, db) = temp_config_and_db(chain, dst_dir.path())?;
        let env = RethEnv::new(&reth_config, &tm, db, None, GasAccumulator::default())?;

        // the real-header bound derives from the marker: max(1, B - (BLOCKHASH_ANCESTORS - 1)),
        // here clamped to block 1 (B = 5 sits inside the lookback). Backward header walks stop
        // there instead of reading scaffold dummies (issue #1321)
        assert_eq!(
            env.real_header_floor(),
            1,
            "a restored env must bound backward header walks at the guaranteed-real floor"
        );

        // below the floor: refused up front, before the (unresolvable) pin hash matters
        let phantom =
            SealedHeader::new(ExecHeader { number: 2, ..Default::default() }, B256::random());
        let err = env
            .get_current_epoch_info_at_header(&phantom)
            .expect_err("a pinned read below the floor must be refused");
        assert!(
            matches!(&err, StateReadError::Provider(_)),
            "the floor refusal must be node-local: {err:?}"
        );
        assert!(
            err.to_string().contains("below this datadir's restored-state floor"),
            "the refusal must name the restored floor, got: {err}"
        );

        // window interior, REAL hash: blocks in [window start, B) resolve by hash (their
        // HeaderNumbers rows are written by the scaffold) but carry no state — the silent
        // empty-read class from #1105 — so the floor must refuse them too
        let err = env
            .get_current_epoch_info_at_header(&h3)
            .expect_err("a pinned read inside the window but below B must be refused");
        assert!(
            err.to_string().contains("below this datadir's restored-state floor"),
            "the window-interior refusal must come from the floor, got: {err}"
        );

        // #1136: the same window-interior pin through `read_contract_at_block`, which does not
        // pass `pinned_state_and_env`: the chokepoint in `read_only_state_db` must refuse it too
        use crate::error::EvmReadError;
        let err = env
            .read_contract_at_block(h3.hash(), Address::from_slice(&[0xdd; 20]), Bytes::default())
            .expect_err("a contract read pinned inside the window but below B must be refused");
        assert!(
            matches!(&err, EvmReadError::Internal(_)),
            "the floor refusal must be an internal node fault, not a revert: {err:?}"
        );
        assert!(
            err.to_string().contains("below this datadir's restored-state floor"),
            "the contract-read refusal must come from the floor, got: {err}"
        );

        // admit-side control for the same path: a contract read pinned AT the floor (real hash
        // `h5`) must not be the floor's refusal, whatever else this scaffold-only datadir does
        // with the read
        let at_floor_read = env.read_contract_at_block(
            h5.hash(),
            Address::from_slice(&[0xdd; 20]),
            Bytes::default(),
        );
        assert!(
            at_floor_read.as_ref().err().is_none_or(|e| !e
                .to_string()
                .contains("below this datadir's restored-state floor")),
            "the floor must not refuse a contract read at the floor itself, got: {at_floor_read:?}"
        );

        // boundary control: AT the floor (= B) the guard admits the pin — this read then fails
        // on the unresolvable random hash instead, with reth's provider message, not the floor's
        let at_floor =
            SealedHeader::new(ExecHeader { number: 5, ..Default::default() }, B256::random());
        let err = env
            .get_current_epoch_info_at_header(&at_floor)
            .expect_err("a random pin hash must not resolve");
        assert!(
            !err.to_string().contains("below this datadir's restored-state floor"),
            "the floor must not refuse a pin at the floor itself, got: {err}"
        );

        // #1323: the CanonicalExecutionReader DB fallback (consensus `wait_for_execution`) must
        // refuse the whole scaffold region below the floor. Below `B` it attests no block — not
        // even a window-interior height whose header carries a real hash, and certainly not a
        // zero-hash dummy that would otherwise read back as its own `B256::ZERO`. So a peer's
        // header referencing a scaffold `latest_execution_block` can never clear the execution
        // check on a restored node, which is what let the poison certify network-wide. At the
        // floor the reader answers truthfully from the DB.
        assert_eq!(
            env.canonical_execution_hash(2),
            None,
            "a below-floor height must never be attested as canonical execution"
        );
        assert_eq!(
            env.canonical_execution_hash(3),
            None,
            "a window-interior height below B must never be attested as canonical execution"
        );
        assert_eq!(
            env.canonical_execution_hash(5),
            Some(h5.hash()),
            "the block at the floor must resolve to its real canonical execution hash"
        );

        Ok(())
    }

    /// A snapshot whose final block did NOT close an epoch is refused, and the error names the
    /// boundary requirement: block 1 here is a mid-epoch-0 block, so the registry at `B` still
    /// reports epoch 0 with first block 0 — not an entered epoch beginning at `B + 1`.
    #[tokio::test]
    async fn entry_readiness_rejects_non_boundary_final_block() -> eyre::Result<()> {
        let genesis = test_genesis_with_consensus_registry_and_workers(5, vec![(0u8, 1_000_000)]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());

        let src_dir = TempDir::new()?;
        let src_tm = TaskManager::new("Entry Readiness Non Boundary Source");
        let source = RethEnv::new_for_temp_chain(chain.clone(), src_dir.path(), &src_tm, None)?;

        // block 1 stays mid-epoch: no concludeEpoch, no boundary
        let consensus_output = consensus_output_for_tests(2, 0, 1, false);
        let payload = TNPayload::new_for_test(chain.sealed_genesis_header(), &consensus_output);
        let block = execute_payload_and_update_canonical_chain(&source, payload, vec![])?;
        let mid_epoch = block.recovered_block.clone_sealed_header();

        let final_state = BlockNumHash::new(mid_epoch.number, mid_epoch.hash());
        let pack_dir = TempDir::new()?;
        export_pack(&source, mid_epoch.state_root, &[mid_epoch.header().clone()], pack_dir.path());

        let dst_dir = TempDir::new()?;
        let dst_tm = TaskManager::new("Entry Readiness Non Boundary Dest");
        let restorer = restore_through_import(
            chain,
            dst_dir.path(),
            &dst_tm,
            &[mid_epoch],
            final_state,
            pack_dir.path(),
        )?;

        let err = restorer
            .entry_readiness_precondition(final_state)
            .expect_err("a mid-epoch final block must fail the restore");
        assert!(
            err.to_string().contains("not an epoch-closing block"),
            "error must name the boundary requirement: {err}"
        );

        Ok(())
    }

    /// An EIP-1559 row whose `data` word was governance-poisoned above `u64::MAX` fails the
    /// RESTORE (not the node's first epoch entry later), naming the worker and the oversized
    /// word.
    ///
    /// A genuine close always rewrites every EIP-1559 row's word last (the boundary system calls
    /// run in `finish`, after user transactions), so the poison lands in a follow-up block and
    /// ships under a forged-but-self-consistent boundary header: number 1 — keeping the
    /// registry's `blockHeight == B + 1` boundary claim intact — over the poisoned block's real
    /// state root. Header provenance is outside restore's trust boundary (see the module docs),
    /// so the WORD check is what catches this shape.
    #[tokio::test]
    async fn entry_readiness_rejects_poisoned_eip1559_data_word() -> eyre::Result<()> {
        const TARGET_GAS: u64 = 1_000_000;
        let poison = U184::from((u64::MAX as u128) + 1);

        let genesis = test_genesis_with_consensus_registry_and_workers(5, vec![(0u8, TARGET_GAS)]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let src_dir = TempDir::new()?;
        let src_tm = TaskManager::new("Entry Readiness Poison Source");
        let source = RethEnv::new_for_temp_chain(chain.clone(), src_dir.path(), &src_tm, None)?;

        // block 1 closes epoch 0 (the close itself records a sane word for worker 0)
        let consensus_output = consensus_output_for_tests(2, 0, 1, true);
        let payload = TNPayload::new_for_test(chain.sealed_genesis_header(), &consensus_output);
        let block1 = execute_payload_and_update_canonical_chain(&source, payload, vec![])?;
        let closing = block1.recovered_block.clone_sealed_header();

        // block 2 (mid-epoch-1): the owner rewrites worker 0's row with an oversized data word;
        // no close runs here, so nothing rewrites it back
        let mut governance = governance_owner_factory();
        let poison_tx = governance.create_eip1559_encoded(
            chain.clone(),
            None,
            u128::from(MIN_PROTOCOL_BASE_FEE) * 2,
            Some(WORKER_CONFIGS_ADDRESS),
            U256::ZERO,
            WorkerConfigs::setWorkerConfigCall {
                workerId: 0,
                strategy: 0,
                value: TARGET_GAS,
                data: poison,
            }
            .abi_encode()
            .into(),
        );
        let consensus_output = consensus_output_for_tests(2, 1, 2, false);
        let payload = TNPayload::new_for_test(closing.clone(), &consensus_output);
        let block2 = execute_payload_and_update_canonical_chain(&source, payload, vec![poison_tx])?;
        let poisoned = block2.recovered_block.clone_sealed_header();

        // fixture guard: the oversized word stuck on an EIP-1559 row
        let (_, entries) = read_worker_config_entries_at(&source, poisoned.hash())?;
        assert_eq!(entries[0].data, poison, "the owner tx must land the oversized word");
        assert!(
            matches!(entries[0].config, WorkerFeeConfig::Eip1559 { .. }),
            "the poisoned row must still decode as EIP-1559"
        );

        // forge a self-consistent boundary header over the poisoned state: number 1 (so the
        // registry's blockHeight 2 still reads as B + 1) with block 2's real state root
        let forged = synthetic_header(1, chain.sealed_genesis_header().hash(), poisoned.state_root);
        let final_state = BlockNumHash::new(forged.number, forged.hash());
        let pack_dir = TempDir::new()?;
        export_pack(&source, poisoned.state_root, &[forged.header().clone()], pack_dir.path());

        let dst_dir = TempDir::new()?;
        let dst_tm = TaskManager::new("Entry Readiness Poison Dest");
        let restorer = restore_through_import(
            chain,
            dst_dir.path(),
            &dst_tm,
            &[forged],
            final_state,
            pack_dir.path(),
        )?;

        let err = restorer
            .entry_readiness_precondition(final_state)
            .expect_err("a poisoned EIP-1559 data word must fail the restore");
        let msg = err.to_string();
        assert!(msg.contains("worker 0"), "error must name the worker: {msg}");
        assert!(msg.contains("exceeds u64::MAX"), "error must name the oversized word: {msg}");

        Ok(())
    }

    /// An EIP-1559 row whose `data` word is ZERO passes the restore, and the production
    /// interpretation seam prices the entered epoch at exactly `MIN_PROTOCOL_BASE_FEE`: the
    /// default-feature pin of the zero-word -> MIN mapping (`entry_fee_for_worker`) that the
    /// adiri pre-fork close relies on for every live epoch entry (#1122).
    ///
    /// A genuine close always rewrites every EIP-1559 row's word LAST (the boundary system calls
    /// run in `finish`, after user transactions), and it records at least the protocol floor, so
    /// a zero can only reach a boundary read through the same ordering exploit the poison test
    /// uses: block 1 genuinely closes epoch 0 (recording a nonzero word, the fixture sentinel
    /// that keeps the zero-assert below from passing vacuously), block 2 carries the governance
    /// owner's `setWorkerConfig` write landing the zero, and the snapshot ships under a
    /// forged-but-self-consistent boundary header: number 1, keeping the registry's
    /// `blockHeight == B + 1` boundary claim intact, over block 2's real state root. Header
    /// provenance is outside restore's trust boundary (see the module docs), so readiness must
    /// judge the WORD, and a zero word is acceptable by decision: it reads as the protocol
    /// minimum, never as an error.
    #[tokio::test]
    async fn entry_readiness_accepts_a_zero_word_eip1559_row_at_the_min_fee() -> eyre::Result<()> {
        const TARGET_GAS: u64 = 1_000_000;

        let genesis = test_genesis_with_consensus_registry_and_workers(1, vec![(0u8, TARGET_GAS)]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let src_dir = TempDir::new()?;
        let src_tm = TaskManager::new("Entry Readiness Zero Word Source");
        let source = RethEnv::new_for_temp_chain(chain.clone(), src_dir.path(), &src_tm, None)?;

        // block 1 closes epoch 0: a real close over the fresh registry
        let consensus_output = consensus_output_for_tests(2, 0, 1, true);
        let payload = TNPayload::new_for_test(chain.sealed_genesis_header(), &consensus_output);
        let block1 = execute_payload_and_update_canonical_chain(&source, payload, vec![])?;
        let closing = block1.recovered_block.clone_sealed_header();

        // fixture sentinel: the close always records at least the protocol floor, never zero,
        // so the zero asserted below can only come from the governance write
        let (_, entries) = read_worker_config_entries_at(&source, closing.hash())?;
        assert!(
            !entries[0].data.is_zero(),
            "fixture: the close must record a nonzero word, or the zero-word assert is vacuous"
        );

        // block 2 (mid-epoch-1): the owner rewrites worker 0's row with a ZERO data word; no
        // close runs here, so nothing rewrites it back
        let mut governance = governance_owner_factory();
        let zero_tx = governance.create_eip1559_encoded(
            chain.clone(),
            None,
            u128::from(MIN_PROTOCOL_BASE_FEE) * 2,
            Some(WORKER_CONFIGS_ADDRESS),
            U256::ZERO,
            WorkerConfigs::setWorkerConfigCall {
                workerId: 0,
                strategy: 0,
                value: TARGET_GAS,
                data: U184::ZERO,
            }
            .abi_encode()
            .into(),
        );
        let consensus_output = consensus_output_for_tests(2, 1, 2, false);
        let payload = TNPayload::new_for_test(closing.clone(), &consensus_output);
        let block2 = execute_payload_and_update_canonical_chain(&source, payload, vec![zero_tx])?;
        let zeroed = block2.recovered_block.clone_sealed_header();

        // positive controls: the zero word stuck on an EIP-1559 row, and the production seam
        // floors it to the protocol minimum (the default-feature fee pin)
        let (num_workers, entries) = read_worker_config_entries_at(&source, zeroed.hash())?;
        assert_eq!(num_workers, 1);
        assert_eq!(
            entries[0].config,
            WorkerFeeConfig::Eip1559 { target_gas: TARGET_GAS },
            "the zeroed row must still decode as EIP-1559"
        );
        assert_eq!(entries[0].data, U184::ZERO, "the owner tx must land the zero word");
        assert_eq!(
            entry_fee_for_worker(0, &entries[0]),
            Ok(MIN_PROTOCOL_BASE_FEE),
            "a zero word must price the entered epoch at the protocol minimum"
        );

        // forge a self-consistent boundary header over the zero-word state: number 1 (so the
        // registry's blockHeight 2 still reads as B + 1) with block 2's real state root
        let forged = synthetic_header(1, chain.sealed_genesis_header().hash(), zeroed.state_root);
        let final_state = BlockNumHash::new(forged.number, forged.hash());
        let pack_dir = TempDir::new()?;
        export_pack(&source, zeroed.state_root, &[forged.header().clone()], pack_dir.path());

        let dst_dir = TempDir::new()?;
        let dst_tm = TaskManager::new("Entry Readiness Zero Word Dest");
        let restorer = restore_through_import(
            chain,
            dst_dir.path(),
            &dst_tm,
            &[forged],
            final_state,
            pack_dir.path(),
        )?;
        restorer.entry_readiness_precondition(final_state)?;
        restorer.finish(final_state)?;

        Ok(())
    }

    /// A `Static` row's garbage `data` word is ACCEPTED: the fee lives in the config's value and
    /// the entry read never consults `data` for `Static` rows, so the precondition is
    /// deliberately non-strict here. The garbage rides the closing block itself — user
    /// transactions execute before the boundary system calls in `finish`, and the close never
    /// writes `Static` rows, so the word survives to `B` on a GENUINE boundary.
    #[tokio::test]
    async fn entry_readiness_accepts_static_worker_with_garbage_data() -> eyre::Result<()> {
        const STATIC_FEE: u64 = 777;
        let garbage = U184::MAX;

        let genesis = test_genesis_with_consensus_registry_and_workers(5, vec![(1u8, STATIC_FEE)]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let src_dir = TempDir::new()?;
        let src_tm = TaskManager::new("Entry Readiness Static Source");
        let source = RethEnv::new_for_temp_chain(chain.clone(), src_dir.path(), &src_tm, None)?;

        // the owner writes the garbage word in the closing block; the all-Static close records
        // nothing, so the word is still there when concludeEpoch seals the boundary
        let mut governance = governance_owner_factory();
        let garbage_tx = governance.create_eip1559_encoded(
            chain.clone(),
            None,
            u128::from(MIN_PROTOCOL_BASE_FEE) * 2,
            Some(WORKER_CONFIGS_ADDRESS),
            U256::ZERO,
            WorkerConfigs::setWorkerConfigCall {
                workerId: 0,
                strategy: 1,
                value: STATIC_FEE,
                data: garbage,
            }
            .abi_encode()
            .into(),
        );
        let consensus_output = consensus_output_for_tests(2, 0, 1, true);
        let payload = TNPayload::new_for_test(chain.sealed_genesis_header(), &consensus_output);
        let block = execute_payload_and_update_canonical_chain(&source, payload, vec![garbage_tx])?;
        let closing = block.recovered_block.clone_sealed_header();

        // fixture guards: B is a genuine boundary AND the static row carries the garbage word
        let (num_workers, entries) = read_worker_config_entries_at(&source, closing.hash())?;
        assert_eq!(num_workers, 1);
        assert_eq!(entries[0].config, WorkerFeeConfig::Static { fee: STATIC_FEE });
        assert_eq!(
            entries[0].data, garbage,
            "the garbage word must survive the close on a Static row"
        );

        let final_state = BlockNumHash::new(closing.number, closing.hash());
        let pack_dir = TempDir::new()?;
        export_pack(&source, closing.state_root, &[closing.header().clone()], pack_dir.path());

        let dst_dir = TempDir::new()?;
        let dst_tm = TaskManager::new("Entry Readiness Static Dest");
        let restorer = restore_through_import(
            chain,
            dst_dir.path(),
            &dst_tm,
            &[closing],
            final_state,
            pack_dir.path(),
        )?;

        // accepted: data is ignored for Static rows
        restorer.entry_readiness_precondition(final_state)?;
        restorer.finish(final_state)?;

        Ok(())
    }
}
