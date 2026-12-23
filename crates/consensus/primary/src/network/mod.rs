//! Primary Receiver Handler is the entrypoint for peer network requests.
//!
//! This module includes implementations for when the primary receives network
//! requests from it's own workers and other primaries.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use crate::{
    error::{PrimaryNetworkError, PrimaryNetworkResult},
    proposer::OurDigestMessage,
    state_sync::StateSynchronizer,
    ConsensusBus, ConsensusBusApp,
};
use futures::{
    AsyncRead, AsyncWrite, AsyncWriteExt as _, FutureExt as _, StreamExt as _, TryStreamExt as _,
};
use handler::RequestHandler;
pub use message::{MissingCertificatesRequest, PrimaryRequest, PrimaryResponse};
use message::{PrimaryGossip, PrimaryRPCError};
use parking_lot::Mutex;
use rand::{seq::SliceRandom as _, Rng};
use sync_codec::{SyncRateBound, SyncServeMeter, SyncServeSpeed};
use tn_config::ConsensusConfig;
use tn_network_libp2p::{
    error::NetworkError,
    read_frame,
    types::{
        GossipPayload, GossipValidation, IntoResponse as _, NetworkCommand, NetworkEvent,
        NetworkHandle, NetworkResponseMessage, NetworkResult,
    },
    write_frame, AdmissionShed, DenyReason, HoldBudget, HoldLease, PeerSlot, PeerSlots, PeerTier,
    Penalty, PrimarySyncRequest, ReservedPeers, ReservedPool, ResponseChannel, ServiceClass,
    Stream, StreamError, SyncFrame, SyncFrameError,
};
use tn_network_types::{WorkerOthersBatchMessage, WorkerOwnBatchMessage, WorkerToPrimaryClient};
use tn_storage::{
    consensus::{ConsensusChain, ConsensusChainError},
    consensus_pack::PackError,
    epoch_records::EpochRecordValidation,
    PayloadStore,
};
use tn_types::{
    encode, BlsPublicKey, BlsSignature, Certificate, ConsensusHeaderDigest, ConsensusOutput,
    ConsensusResult, Database, Epoch, EpochCertificate, EpochDigest, EpochRecord, EpochVote,
    Header, HeaderDigest, Round, TaskError, TaskSpawner, TnReceiver, TnSender, Vote, WorkerId,
};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};
use tracing::{debug, info, warn};
pub(crate) mod gap_policy;
pub mod handler;
mod message;
mod sync_codec;

#[cfg(test)]
#[path = "../tests/network_tests.rs"]
mod network_tests;

/// Convenience type for Primary network.
pub(crate) type Req = PrimaryRequest;
/// Convenience type for Primary network.
pub(crate) type Res = PrimaryResponse;

/// Public share of each inbound sync serve class.
///
/// The primary serves inbound sync requests from one serve pool per class (epoch pack, missing
/// certificates, consensus output; see `SyncServePools`), so a flood of one class cannot
/// starve another. Any peer may take one of these permits. Each pool also holds
/// `COMMITTEE_RESERVED_SYNC_STREAMS` permits per committee key, and only that key of the
/// current or the next committee may take them. A serve permit is held only while its request
/// is served, never during the opening read (see `MAX_CONCURRENT_OPENING_READS`).
pub const MAX_CONCURRENT_EPOCH_STREAMS: usize = 5;

/// Reserve of each committee key in each inbound sync serve class.
///
/// Each serve pool holds this many permits for each key of the current or the next committee,
/// on top of its public share ([`MAX_CONCURRENT_EPOCH_STREAMS`]). Only that key may take them,
/// and no other key can take from its reserve. So peers outside the committee that fill the
/// public share, and committee keys that hold streams without progress, cannot stop a different
/// committee key from catching up (issue #1750). The per-peer cap
/// ([`MAX_PENDING_REQUESTS_PER_PEER`], 2) lets a committee key open one more stream from the
/// public share. See GHSA-9h5w-9282-pc3g.
pub(crate) const COMMITTEE_RESERVED_SYNC_STREAMS: usize = 1;

/// Public share of the opening-read budget for inbound sync streams.
///
/// A permit is held only while the responder waits up to [`opening_read_bound`] (1 s public,
/// 5 s committee) for the opening request frame of a stream. It is released as soon as that
/// read ends, whatever its result, so no serve, control write or close holds it. In the worst
/// case this many opening reads (plus the reserve of each committee key) are in flight, each
/// bounded by [`MAX_SYNC_REQUEST_FRAME_SIZE`].
pub(crate) const MAX_CONCURRENT_OPENING_READS: usize = 8;

/// Reserve of each committee key in the opening-read budget for inbound sync streams.
///
/// The budget holds this many permits for each key of the current or the next committee, on top
/// of its public share ([`MAX_CONCURRENT_OPENING_READS`]). Only that key may take them, and no
/// other key can take from its reserve. So silent streams from peers outside the committee, and
/// committee keys that hold streams without progress, cannot stop a different committee key from
/// sending its request and catching up (issue #1750). The per-peer cap
/// ([`MAX_PENDING_REQUESTS_PER_PEER`], 2) lets a committee key open one more stream from the
/// public share.
pub(crate) const COMMITTEE_RESERVED_OPENING_READS: usize = 1;

/// Maximum number of concurrent `EpochRecord` request-response serves across all peers.
///
/// The `EpochRecord` request-response arm is reachable by any peer whose identity resolves
/// (not committee membership), and each serve does real work: a database lookup. A record
/// without its certificate is answered as unavailable at once (no wait), so a permit is held only
/// for the lookup and the response. Without a bound a peer could spawn unbounded concurrent,
/// penalty-free serve tasks. A dedicated semaphore (separate from `MAX_CONCURRENT_EPOCH_STREAMS`
/// so an epoch-record flood and the stream-serving paths never starve one another) caps the
/// concurrent serve count. See GHSA-vc2r-9cp2-w74j.
pub const MAX_CONCURRENT_EPOCH_RECORD_REQUESTS: usize = 5;

/// Hard cap on the number of distinct pending consensus results tracked in the
/// handler's `consensus_certs` signature-tally map at any time.
///
/// `consensus_certs` is a transient tally that is wiped wholesale the moment any
/// consensus result reaches quorum, so under honest operation only a handful of
/// entries (typically one, for the next consensus number) are ever live at once.
/// Capping the map bounds its memory against a gossip flood of validly-signed but
/// non-quorum `ConsensusResult`s from Byzantine committee members: no matter how
/// many members collude, they cannot grow the map past this cap. See the
/// `PrimaryGossip::Consensus` handler and GHSA-2r5c-c4h7-gp5h.
pub(crate) const MAX_CONSENSUS_CERTS: usize = 20;

/// Hard cap on the number of distinct epoch votes deduplicated at ingress.
///
/// The handler's `epoch_votes_seen` map records one entry per `(author, epoch, epoch-record
/// hash)` once a vote's signature has verified, so a replayed or flooded vote is dropped before the
/// next (expensive) BLS verify. Sized well above a single committee's worth of votes across a
/// few candidate epoch records. Eviction is least-recently-seen, so an over-flood only costs
/// redundant verifies (never a dropped honest vote — the collector dedups per signer). See the
/// `PrimaryGossip::EpochVote` handler and issue #898.
pub(crate) const MAX_EPOCH_VOTES: usize = 1024;

/// Maximum number of distinct in-flight `consensus_certs` tallies any single committee member
/// may be a signer of for one consensus number at a time. An honest validator signs exactly one
/// hash per consensus number, so a signer present in this many distinct live tallies for the same
/// number is equivocating; its further fresh digests for that number are dropped. Per
/// `(signer, number)`, not per signer. See the handler and GHSA-pvhw-9pmg-q2hg.
pub(crate) const MAX_TALLIES_PER_SIGNER_PER_NUMBER: usize = 2;
/// Maximum number of concurrent pending batch requests from a single peer.
///
/// Prevents a single malicious peer from filling all global slots.
pub const MAX_PENDING_REQUESTS_PER_PEER: usize = 2;

/// Maximum number of gossip messages from a single peer in signature verification at once
/// (#1772).
///
/// The honest peak per author is one certificate per round plus a consensus result and an
/// epoch vote. Four leaves headroom for a burst after a reconnect.
pub const MAX_PENDING_GOSSIP_PER_PEER: usize = 4;

/// How long this node ignores gossip from an author after its first strike in an epoch (#1772).
///
/// A strike is a fault of the strike class ([`PrimaryNetworkError::strikes_gossip_author`]), for
/// example a certificate whose aggregate signature fails. It counts only for a frame that the
/// author delivered itself while the ticket was pending (see [`gossip_author_to_strike`]). A
/// forged certificate is dropped at the first hop and honest nodes never relay it, so the
/// forger's own delivery is still struck. The gossipsub envelope is signed, so the author is
/// accountable. Each further strike in the epoch doubles the hold, up to
/// [`GOSSIP_AUTHOR_COOLDOWN_MAX`].
///
/// The peer manager exempts committee keys from every penalty (`docs/src/network/peers.md`, test
/// `committee_members_are_exempt_from_all_penalties`). The `Fatal` is then recorded with
/// `outcome=exempt`, and this local cooldown is the cost that the author pays. The slots are
/// rebuilt with the primary network each epoch, which clears the strikes.
pub(crate) const GOSSIP_AUTHOR_COOLDOWN_BASE: Duration = Duration::from_secs(10);

/// Upper bound on the gossip cooldown of an author after repeated strikes in one epoch (#1772).
///
/// See [`GOSSIP_AUTHOR_COOLDOWN_BASE`].
pub(crate) const GOSSIP_AUTHOR_COOLDOWN_MAX: Duration = Duration::from_secs(160);

/// Guard for one gossip message in signature verification (#1772).
///
/// It holds a per-peer slot, or a permit from the shared bucket for gossip whose author and
/// relayer are both unresolved. Dropping the guard frees the slot.
pub(crate) enum GossipSlot {
    /// A slot keyed by the author, or by the relayer when the author is unresolved.
    Peer {
        /// The per-peer slot. It frees on drop.
        ///
        /// Boxed: the slot is far larger than the shared permit (clippy `large_enum_variant`).
        _slot: Box<PeerSlot>,
    },
    /// A permit from the shared bucket for gossip with no resolved author or relayer.
    Shared {
        /// The shared permit. It returns to the bucket on drop.
        _permit: OwnedSemaphorePermit,
    },
}

/// Per-peer bound on gossip in signature verification (#1772).
///
/// A message takes a slot keyed by its author when the author is resolved, else by its relayer.
/// Gossip with neither identity resolved shares one bucket with the same cap.
///
/// An author struck for a fault of the strike class
/// ([`PrimaryNetworkError::strikes_gossip_author`]) gets no slot for a cooldown that starts at
/// [`GOSSIP_AUTHOR_COOLDOWN_BASE`] and doubles per strike up to [`GOSSIP_AUTHOR_COOLDOWN_MAX`].
/// The strike applies only to a frame that the author delivered itself while the ticket was
/// pending (see [`gossip_author_to_strike`]).
#[derive(Clone, Debug)]
pub(crate) struct GossipSlots {
    /// Slots keyed by the author or relayer BLS key.
    peers: PeerSlots,
    /// Shared bucket for gossip whose author and relayer are both unresolved.
    unresolved: Arc<Semaphore>,
    /// Cooldowns of struck authors. The slots are rebuilt each epoch, which clears them.
    cooldowns: Arc<Mutex<HashMap<BlsPublicKey, AuthorCooldown>>>,
}

/// The gossip cooldown of one struck author in this epoch (#1772).
#[derive(Clone, Copy, Debug)]
struct AuthorCooldown {
    /// Strikes against the author in this epoch.
    strikes: u32,
    /// The author's gossip gets no slot until this instant.
    until: Instant,
}

impl GossipSlots {
    /// Create the slots with `cap` messages per peer and `cap` messages in the shared bucket.
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            peers: PeerSlots::new(cap),
            unresolved: Arc::new(Semaphore::new(cap)),
            cooldowns: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Take a slot for gossip from `author`, else `relayer`, else the shared bucket.
    ///
    /// Returns `None` when that peer or the shared bucket is at the cap, or when `author` is in a
    /// cooldown.
    pub(crate) fn take(
        &self,
        author: Option<BlsPublicKey>,
        relayer: Option<BlsPublicKey>,
    ) -> Option<GossipSlot> {
        self.take_at(author, relayer, Instant::now())
    }

    /// [`Self::take`] at the instant `now`.
    fn take_at(
        &self,
        author: Option<BlsPublicKey>,
        relayer: Option<BlsPublicKey>,
        now: Instant,
    ) -> Option<GossipSlot> {
        let cooling = author
            .and_then(|a| self.cooldowns.lock().get(&a).copied())
            .is_some_and(|c| c.until > now);
        if cooling {
            return None;
        }
        author.or(relayer).map_or_else(
            || {
                Arc::clone(&self.unresolved)
                    .try_acquire_owned()
                    .ok()
                    .map(|permit| GossipSlot::Shared { _permit: permit })
            },
            |peer| self.peers.try_take(peer).map(|slot| GossipSlot::Peer { _slot: Box::new(slot) }),
        )
    }

    /// Strike `author` for a fault of the strike class on its own delivery (#1772).
    ///
    /// The caller picks the author with [`gossip_author_to_strike`]: the fault is one where
    /// [`PrimaryNetworkError::strikes_gossip_author`] holds, and the author delivered the frame
    /// itself while the ticket was pending.
    ///
    /// Its gossip gets no slot for [`GOSSIP_AUTHOR_COOLDOWN_BASE`], doubled for each earlier
    /// strike in this epoch, up to [`GOSSIP_AUTHOR_COOLDOWN_MAX`].
    pub(crate) fn strike(&self, author: BlsPublicKey) {
        self.strike_at(author, Instant::now())
    }

    /// [`Self::strike`] at the instant `now`.
    fn strike_at(&self, author: BlsPublicKey, now: Instant) {
        let mut guard = self.cooldowns.lock();
        let strikes = guard.get(&author).map_or(1, |c| c.strikes.saturating_add(1));
        let hold = GOSSIP_AUTHOR_COOLDOWN_BASE
            .saturating_mul(1u32 << strikes.saturating_sub(1).min(4))
            .min(GOSSIP_AUTHOR_COOLDOWN_MAX);
        guard.insert(author, AuthorCooldown { strikes, until: now + hold });
    }

    /// The end of the cooldown of `author`, if it was struck in this epoch.
    #[cfg(test)]
    pub(crate) fn cooldown_until(&self, author: &BlsPublicKey) -> Option<Instant> {
        self.cooldowns.lock().get(author).map(|c| c.until)
    }

    /// Admit one gossip message for signature verification.
    ///
    /// Returns `None` when no slot is free. The ticket then drops and reports `Ignore`.
    pub(crate) fn admit(
        &self,
        validation: GossipValidation<Req, Res>,
        author: Option<BlsPublicKey>,
        relayer: Option<BlsPublicKey>,
    ) -> Option<PendingGossip> {
        self.take(author, relayer).map(|slot| PendingGossip::new(validation, slot))
    }
}

/// The author that a failed gossip message strikes, if any (#1772).
///
/// This is the same by-author rule that the network layer applies on its reject path
/// (GHSA-vw36): any peer that once held the frame can deliver it again. The author is struck
/// only for a fault of the strike class ([`PrimaryNetworkError::strikes_gossip_author`]) on a
/// frame that the author delivered itself while the ticket was pending. A relayed forged frame
/// is still rejected and never forwarded, but it strikes no one. A frame whose ticket was
/// already settled (a fault after Accept) strikes no one.
pub(crate) fn gossip_author_to_strike(
    e: &PrimaryNetworkError,
    was_pending: bool,
    author: Option<BlsPublicKey>,
    relayer: Option<BlsPublicKey>,
) -> Option<BlsPublicKey> {
    author.filter(|a| was_pending && relayer == Some(*a) && e.strikes_gossip_author())
}

/// One gossip message in signature verification: its verdict ticket and its slot (#1772).
pub(crate) struct PendingGossip {
    /// The deferred verdict ticket for gossipsub.
    validation: GossipValidation<Req, Res>,
    /// The verification slot. The first verdict frees it, so downstream work does not hold it.
    slot: Option<GossipSlot>,
}

impl PendingGossip {
    /// Pair a ticket with the slot it was admitted under.
    pub(crate) fn new(validation: GossipValidation<Req, Res>, slot: GossipSlot) -> Self {
        Self { validation, slot: Some(slot) }
    }

    /// A message with no ticket to report and no slot, for direct handler calls in tests.
    #[cfg(test)]
    pub(crate) fn detached() -> Self {
        Self { validation: GossipValidation::detached(), slot: None }
    }

    /// Free the slot and report `Accept`, so gossipsub forwards the message.
    ///
    /// Call it right after the signature check and before any downstream work.
    pub(crate) async fn accept(&mut self) {
        drop(self.slot.take());
        self.validation.accept().await;
    }

    /// Free the slot and report `Reject`, so gossipsub drops the message as invalid.
    pub(crate) async fn reject(&mut self) {
        drop(self.slot.take());
        self.validation.reject().await;
    }

    /// Whether the ticket still waits for a verdict.
    pub(crate) fn is_pending(&self) -> bool {
        self.validation.is_pending()
    }

    /// Settle the ticket after the handler failed with `e`.
    ///
    /// An author content fault reports `Reject` while the ticket is pending. Any other error
    /// drops the ticket, which reports `Ignore`.
    pub(crate) async fn settle_error(mut self, e: &crate::error::PrimaryNetworkError) {
        if e.is_author_content_fault() && self.is_pending() {
            self.reject().await;
        }
    }
}

/// Maximum number of concurrent shed tasks for denied inbound sync streams.
///
/// A denied stream still gets a short-lived task that writes a `Deny` frame:
/// [`DenyReason::Busy`] for the per-peer stream cap or the opening hold budget, and
/// [`DenyReason::AtCapacity`] for a full opening-read pool, so the requester fails fast
/// instead of waiting out a timeout. Without a budget on that spawn, a burst of opened substreams
/// beyond the admission caps fans out to one task each, bounded only by the
/// stream behavior's per-peer inbound rate limit (#1308). Past this budget the
/// stream is dropped without spawning (the requester sees a reset and retries
/// elsewhere). Admitted tasks are bounded by the opening-read budget
/// ([`MAX_CONCURRENT_OPENING_READS`]), the serve pools ([`SyncServePools`]) and the per-peer
/// cap ([`MAX_PENDING_REQUESTS_PER_PEER`]), so the primary's total sync-task fan-out stays
/// bounded by those budgets plus this many shed tasks.
pub(crate) const MAX_CONCURRENT_SHED_TASKS: usize = 8;

/// Longest peer-supplied error text, in characters, that a vote request keeps.
///
/// A voter chooses the text of its error responses, bounded only by the RPC message size, and
/// the requester logs it and hands it to the certifier, which retries until the proposal is
/// superseded. Clipping keeps a Byzantine voter from turning each response into a megabyte-long
/// log line.
const MAX_PEER_ERROR_LEN: usize = 256;

/// Timeout for the responder's first sync frame (`Ack`/`Deny`) after the epoch-pack or
/// consensus-output request frame is written. A peer that negotiated the sync protocol but
/// does not answer (a pre-cutover node that registered the protocol but reads the stream on
/// the legacy digest path) trips this, and the probe is a failed one: the peer is marked for
/// the fetched epoch, so later walks of that epoch probe it last, and the probe moves on to
/// the next peer.
const SYNC_ACK_TIMEOUT: Duration = Duration::from_secs(5);

/// Overall bound on reading a streamed missing-certificates response, on top of the
/// per-frame timeout. Without it a Byzantine peer that `Ack`s and then drips a tiny
/// valid `Data` frame just inside the per-frame timeout could keep the requester's
/// read loop (and its open substream) alive far longer than any honest transfer;
/// this caps the whole post-`Ack` read so such a peer is dropped and the fan-out
/// moves on. Comfortably covers a realistic catch-up response (a few MiB) while
/// keeping an abandoned per-peer fetch task's lifetime in the same ballpark as the
/// legacy request-response path's network timeout; a peer too slow to finish in this
/// window is treated as failed and another peer (or the legacy path) is tried.
const MISSING_CERTS_RESPONSE_TIMEOUT: Duration = Duration::from_secs(30);

/// Upper bound on the opening read of a committee-tier inbound sync stream, and on each control
/// write (`Ack`, `Deny`, `End`, malformed `Err`) and the close. A peer that opens a sync stream
/// but never sends its request, or applies receive backpressure and stops reading, cannot hold
/// an admission slot indefinitely. Public-tier openings use the shorter
/// [`PUBLIC_SYNC_REQUEST_READ_TIMEOUT`].
const SYNC_REQUEST_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// Upper bound on the opening read of a public-tier sync stream.
///
/// A public opening request is small (an epoch number, or one bitmap per authority for a
/// missing-certificates request), so one second is ample on a working link. A public opening
/// that uses more than half of this bound is charged `Penalty::Mild` whatever frame it carried,
/// so a peer cannot sit on an opening permit for most of the window at no cost
/// (GHSA-vr4r-x9mm-6x9g). Committee peers keep [`SYNC_REQUEST_READ_TIMEOUT`].
const PUBLIC_SYNC_REQUEST_READ_TIMEOUT: Duration = Duration::from_secs(1);

/// How long after its request write a requester ranks a [`DenyReason::Busy`] first frame as a
/// prompt `Busy` (GHSA-2fh9-q846-r7vw). An honest responder decides `Busy` at once when it cannot
/// serve, so its answer usually arrives within about one round trip. Without this bound a peer
/// could wait for almost all of [`SYNC_ACK_TIMEOUT`] on every probe, answer `Busy`, and keep the
/// busy rank, ahead of every peer that answered late.
///
/// A `Busy` that arrives later ranks with the failure-marked peers on the later walks of the
/// epoch ([`BusyAnswer::Late`]), but it is not a failed probe: the peer keeps its preference and
/// its rate bound. One second does not cover every honest answer: the window starts at the
/// requester's own write into a lazily opened stream, so it also spans the round trip, queueing
/// behind this requester's own bulk streams on the same connection, loss recovery and the
/// responder's event loop. An honest `Busy` that arrives late therefore costs its server only its
/// place in the probe order.
///
/// The same window bounds the other answers that leave no failure mark: a protocol rejection, a
/// clean close or a reset on the first read of a consensus-output exchange, and a rejection of
/// a partial epoch-pack request, count as "does not serve this" only within it, and later as a
/// failed probe (`late_no_answer`).
const SYNC_BUSY_DENY_WINDOW: Duration = PUBLIC_SYNC_REQUEST_READ_TIMEOUT;

/// Fixed, size-independent wall-clock cap on one public-tier epoch-pack serve.
///
/// This bounds how long one public serve permit can be held, not how fast the pack streams.
/// A serve that runs past it is cut, classed as a stall and charged. It is its own constant,
/// not the consensus-output pack timeout in `handler.rs`, which bounds a much smaller message.
/// It is not scaled by pack length. It is the unit the per-key epoch-pack hold budget leases
/// against (see [`PUBLIC_EPOCH_PACK_SERVE_HOLD_WINDOW`]), so it must be fixed, and the
/// pack-length-scaled deadline of the serve (`sync_codec::pack_serve_deadline`) already bounds
/// the serve from inside. A public requester whose pack cannot finish inside this bound at its
/// read rate is cut and charged, by every responder alike. So a public requester must read a
/// pack of L bytes at no less than L/200 s on each stream, and a consensus output of L bytes at
/// no less than L/60 s ([`PUBLIC_SYNC_SERVE_TIMEOUT`]). Pack records are capped at 16 MiB, so the
/// largest output needs about 273 KiB/s, the requester's own target rate. Leasing by pack length
/// is a follow-up, because the length is known only inside the handler (GHSA-jr9x-f54c-2qh5).
pub(crate) const PUBLIC_EPOCH_PACK_SERVE_TIMEOUT: Duration = Duration::from_secs(200);

/// The window one public key's epoch-pack serve hold budget refills over.
///
/// In each window a public key may hold epoch-pack serve permits for one
/// [`PUBLIC_EPOCH_PACK_SERVE_TIMEOUT`]: one full serve, or several short ones. A key is leased
/// serve time only while it has a full [`PUBLIC_EPOCH_PACK_SERVE_TIMEOUT`] of this budget left,
/// so an admitted serve can always run to its limit inside the budget and a fresh key gets one
/// full hold per refill, not two. A key with less than that left is refused with `Deny(Busy)`
/// and not charged, like a full pool's `Deny(AtCapacity)`, until its charge has
/// leaked. Five times the hold, the ratio of the worker batch-serve budget (60 s per 300 s): one
/// key can hold the public share of the class for at most 1/6 of the time (a hold of H is followed
/// by 5H of refusal), so filling the [`MAX_CONCURRENT_EPOCH_STREAMS`] public permits needs 30 keys
/// that are each refused for 5/6 of the time, instead of 3 keys with no limit (GHSA-jr9x-f54c-2qh5;
/// the worker precedent is GHSA-pg7j-w22m-3qj5).
///
/// The residual: in all three serve classes the hold equals the budget, so a hold of H is
/// followed by 5H of refusal and a key holds a class at most 1/6 of the time. About 30 public keys
/// per class (five public permits times six) keep the public share of a class busy on one
/// primary. The same 30 keys cover all three classes: a key is then busy 1/6 of the time in each
/// class and 1/2 in total, so the one-serve-per-key cap does not bind. The opening pool takes
/// about 240 keys in steady state and about 120 in a ledger's first 300 s window (see
/// [`PUBLIC_OPENING_HOLD_BUDGET`]). The ledgers belong to each primary, so the same keys do this
/// on every primary. The budgets raise the cost from 7 keys to about 30; they cannot close the
/// vector while keys cost nothing.
pub(crate) const PUBLIC_EPOCH_PACK_SERVE_HOLD_WINDOW: Duration = Duration::from_secs(1000);

/// Upper bound on one public-tier missing-certificates or consensus-output serve.
///
/// Both responses are small next to an epoch pack: a requester gives up a missing-certificates
/// read after 30 s (`MISSING_CERTS_RESPONSE_TIMEOUT`), and one consensus output is a single
/// pack. A public requester must read a consensus output of L bytes at no less than L/60 s.
/// Pack records are capped at 16 MiB, so the largest output needs about 273 KiB/s, the
/// requester's own target rate (`SYNC_TARGET_MIN_BYTES` per 30 s). A serve that runs past it is
/// dropped, classed [`SyncServeOutcome::Stalled`] and charged [`Penalty::Mild`], so a slow
/// public reader cannot hold a serve permit of these classes for the whole serve timeout at no
/// cost. It is also the hold time a public key is leased per serve of these classes, and its
/// hold budget per [`PUBLIC_SYNC_SERVE_HOLD_WINDOW`] in each class (GHSA-jr9x-f54c-2qh5).
/// Committee serves keep their own bounds only.
pub(crate) const PUBLIC_SYNC_SERVE_TIMEOUT: Duration = Duration::from_secs(60);

/// The window one public key's missing-certificates and consensus-output serve hold budgets
/// refill over.
///
/// Each of the two classes has a budget of its own, one [`PUBLIC_SYNC_SERVE_TIMEOUT`] per
/// window, leased the same way as the epoch-pack budget (see
/// [`PUBLIC_EPOCH_PACK_SERVE_HOLD_WINDOW`]). The same 300 s the peer score decays over
/// (`ScoreConfig::score_halflife`) and the worker batch-serve budget refills over, five times
/// the hold (GHSA-jr9x-f54c-2qh5).
pub(crate) const PUBLIC_SYNC_SERVE_HOLD_WINDOW: Duration = Duration::from_secs(300);

/// The number of sync serves one public key may hold on a primary at a time, across all three
/// serve classes.
///
/// The per-peer stream cap ([`MAX_PENDING_REQUESTS_PER_PEER`], 2) still lets a public key hold a
/// second stream in its opening phase; a second serve, in any class, is refused with
/// `Deny(Busy)`, uncharged. Committee keys keep the stream cap (GHSA-jr9x-f54c-2qh5).
pub(crate) const PUBLIC_SYNC_SERVES_PER_PEER: usize = 1;

/// The opening-read hold time one public key may use per [`PUBLIC_OPENING_HOLD_WINDOW`].
///
/// The outbound sync open is lazy: the request frame travels with the protocol proposal, so it
/// is already buffered when the responder starts its opening read. An honest opening therefore
/// holds its permit for about the responder's local read time, not a round trip, and this budget
/// meters slow openers only. A public key is leased opening time only while it has a full
/// [`PUBLIC_SYNC_REQUEST_READ_TIMEOUT`] of this budget left, and the time its opening read took
/// is charged when that read ends. A key outside the budget takes the shed path, uncharged, and
/// is answered `Deny(Busy)` where the shed path writes a frame. So a key that sits on an opening
/// permit for just under half the read bound, below the late charge, gets about twenty such
/// openings per window instead of an unbounded number, and filling the
/// [`MAX_CONCURRENT_OPENING_READS`] public share needs about 240 keys in steady state and about
/// 120 in the first 300 s window after each restart, instead of 4 (GHSA-jr9x-f54c-2qh5, after the
/// worker fix GHSA-pg7j-w22m-3qj5; the opening-phase residual of GHSA-vr4r-x9mm-6x9g).
pub(crate) const PUBLIC_OPENING_HOLD_BUDGET: Duration = Duration::from_secs(10);

/// The window [`PUBLIC_OPENING_HOLD_BUDGET`] refills over.
///
/// The same 300 s as [`PUBLIC_SYNC_SERVE_HOLD_WINDOW`], on a budget of its own, so openings
/// never draw down the serve time of an honest key.
pub(crate) const PUBLIC_OPENING_HOLD_WINDOW: Duration = Duration::from_secs(300);

/// Deadline for writing and flushing the opening request frame on the requester side.
///
/// It tracks the public opening-read bound: a responder drops a public opening that does not
/// arrive within [`PUBLIC_SYNC_REQUEST_READ_TIMEOUT`] and charges one that arrives in the
/// second half of it, so a requester that cannot flush the frame inside the same window gives
/// up instead of holding a responder opening permit.
const SYNC_REQUEST_WRITE_TIMEOUT: Duration = PUBLIC_SYNC_REQUEST_READ_TIMEOUT;

/// How long a peer's epoch-pack transfer into this node's import may run, from the transfer's
/// start, on every exchange in which this node is a public-tier requester or the serving peer is
/// not staked (`PrimaryNetworkHandle::epoch_pack_transfer_deadline`). A transfer that outlives it
/// stops as `PackError::ImportDeadline`, charged Mild, and the walk moves on to the next peer.
///
/// It is [`PUBLIC_EPOCH_PACK_SERVE_TIMEOUT`] (200 s), the longest an honest responder lets a
/// public-tier serve run, plus one `SYNC_RATE_WINDOW` (30 s, in `sync_codec`) of slack for the
/// stream's latency and the import's work on its last records. The reader bounds a transfer's rate
/// and the import its progress, neither its length, and the import authenticates only the final
/// output: without this, a peer that keeps those bounds holds the epoch's only import for as long
/// as it keeps sending, and execution stops at the first missing output.
///
/// A committee-tier requester served by a staked peer gets no deadline: honest responders bound
/// that serve by pack length only (`sync_codec::pack_serve_deadline`), so a fixed cut would fail
/// an honest large pack. An honest unstaked peer's serve to a committee-tier requester that would
/// take longer than this is cut, and the walk tries the next peer.
const EPOCH_PACK_TRANSFER_DEADLINE: Duration =
    PUBLIC_EPOCH_PACK_SERVE_TIMEOUT.saturating_add(Duration::from_secs(30));

/// Bound on the opening `Req` frame of an inbound sync stream (and on the tiny
/// best-effort control writes that follow). The `EpochPack` request is a few bytes,
/// but a `MissingCertificates` request carries one skip-round bitmap per committee
/// authority, so this is sized well above the per-pack-chunk bound to admit a large
/// (but still bounded) request. An oversized request is rejected at read, after
/// which the requester simply falls back to the legacy path, so this is a safety
/// bound rather than a hard compatibility limit.
const MAX_SYNC_REQUEST_FRAME_SIZE: usize = 4 * 1024 * 1024;

/// Every `SYNC_PREFERENCE_EXPLORE_EVERY`-th probe walk is an exploration walk
/// (`PrimaryNetworkHandle::exploration_walk`, #1787): it probes the holder of the probe-first
/// preference (`last_sync_server`) last, behind every other peer, marked peers included
/// (`order_probe_peers`), and the first peer that serves it at the target takes the preference
/// and bumps the slot's generation (`record_sync_served`, `SyncPreference`).
///
/// The serve rule alone never displaces a holder that serves at exactly the target rate. On an
/// exploration walk any other peer that serves at the target takes the slot, and the generation
/// bump fences every walk that started under the old holder, so a serve by the old holder that
/// completes afterwards does not put it back. The holder keeps the slot through an exploration
/// walk only when no other peer serves that walk at the target. Once per
/// `SYNC_PREFERENCE_EXPLORE_EVERY` walks an honest fast holder is probed last and may yield the
/// slot to another peer that serves at the target. A peer cut at the target on
/// an exploration walk is marked for the epoch and sorts behind the fresh peers afterwards, so
/// each slow peer costs that at most once per epoch.
pub(crate) const SYNC_PREFERENCE_EXPLORE_EVERY: u64 = 16;

/// How many distinct staked peers one probe walk must see cut at the target rate before the
/// requester concludes that its own link, not the peers, is below the target (Gap 4 of #1787).
/// The walk stops its target pass at that cut, reads the rest of the walk at the floor, and sets
/// the floor-only verdict (`LinkSpeed::floor_only_until`) for `FLOOR_ONLY_TTL`, so the later
/// walks in that time read every peer at the floor. One cut is one slow peer; two in one walk
/// are the requester's own link.
///
/// Only a cut of a staked peer counts (`PrimaryNetworkHandle::staked_peers`, the current and
/// the next committee), so identities that cost nothing cannot make the verdict
/// (GHSA-h352-9822-hjqg). A cut of any other peer still marks that peer slow for the epoch and
/// still gets the floor re-probe of `walk_with_floor_fallback`.
///
/// After the stop, a committee-tier requester reads the peers not yet probed at the floor first
/// and then the cut peers. The cost is about two target-cut probes, around one
/// `SYNC_RATE_WINDOW` each on a slow link, once per `FLOOR_ONLY_TTL`. A public-tier requester
/// reads only the peers not yet probed at the floor. It does not probe again a peer that this
/// walk cut, because the responder's hold budget refuses that probe with `Deny(Busy)` for about
/// five times the cut's hold. It reads that peer at the floor in a later walk
/// (`PrimaryNetworkHandle::walk_with_floor_fallback`).
const LINK_BELOW_TARGET_CUTS: usize = 2;

/// How long a floor-only verdict lasts (`LinkSpeed::floor_only_until`, GHSA-h352-9822-hjqg).
///
/// The verdict does not last for the node epoch. When it ends, the next walk reads fresh peers
/// at the target again, and two staked cuts in one walk set it again. Ten minutes is twenty
/// `SYNC_RATE_WINDOW`s, so a node whose link is really below the target pays about two
/// target-cut windows in twenty (10%) to check it again, and a wrong verdict lasts at most ten
/// minutes. A serve at the target ends the verdict at once (`LinkSpeed::note_target_serve`).
const FLOOR_ONLY_TTL: Duration = Duration::from_secs(10 * 60);

/// How recent a serve at the target must be to block a floor-only verdict
/// (`LinkSpeed::conclude_below_target`, GHSA-h352-9822-hjqg).
///
/// A peer that served this node at the target rate shows that the link can carry the target, so
/// cuts in a later walk inside this window are slow peers, not a slow link. The window has the
/// length of `FLOOR_ONLY_TTL`: a serve that ends a verdict also blocks a new one for the same
/// time.
const FLOOR_ONLY_EVIDENCE_WINDOW: Duration = FLOOR_ONLY_TTL;

/// When a peer's [`DenyReason::Busy`] answer to a probe arrived, measured from the request
/// write against [`SYNC_BUSY_DENY_WINDOW`] (GHSA-2fh9-q846-r7vw). `epoch_sync_busy` keeps the
/// worse answer per (peer, epoch), so a later prompt `Busy` does not lift a late one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum BusyAnswer {
    /// Within the window: the peer ranks after the fresh peers and before the marked ones.
    Prompt,
    /// After the window: the peer ranks with the failure-marked peers, with no failure mark.
    Late,
}

/// The outcome of an epoch-pack fetch attempt over the typed sync protocol.
enum EpochPackAttempt {
    /// The peer served and the pack was imported into the consensus chain.
    Imported,
    /// The peer did not answer the sync exchange; cache it unsyncable this epoch
    /// and skip it on later probes (it must upgrade to be syncable again). For a partial
    /// request this is only a rejection within `SYNC_BUSY_DENY_WINDOW`, and it caches nothing; a
    /// later rejection of a partial request is `Failed`.
    Unsupported,
    /// The responder is serving this key or the key's hold budget is spent; retry later. No
    /// failure mark, but the peer is marked busy for the epoch with the [`BusyAnswer`], so later
    /// walks of that epoch probe it after every fresh peer, and after every peer that answered
    /// in time when it answered late.
    Busy(BusyAnswer),
    /// The peer answered but the exchange failed; try the next peer.
    Failed(NetworkError),
}

/// The outcome of a single-consensus-output fetch attempt over the typed sync
/// protocol.
///
/// Mirrors [`EpochPackAttempt`] but carries the fully decoded, header-hash-verified
/// output on success: the exchange stream-decodes the reassembled pack bytes and
/// verifies the header digest against the requested hash BEFORE buffering batches, so
/// only a verified output ever reaches the caller (a wrong-hash peer becomes `Failed`
/// and the probe falls through to the next peer instead of wedging the walk).
enum ConsensusOutputAttempt {
    /// The peer served a header-hash-verified output.
    Fetched(ConsensusOutput),
    /// The peer rejected the protocol, or closed or reset the stream, within
    /// `SYNC_BUSY_DENY_WINDOW` of the request write. Unlike a full-pack `Unsupported`
    /// this is NOT cached unsyncable, because a peer that speaks `/tn-primary-sync`
    /// but cannot decode this newer `ConsensusOutput` variant still serves full epoch
    /// packs and must not be hidden from the full-pack path. The same answer after the window
    /// is `Failed`.
    Unsupported,
    /// The responder is serving this key or the key's hold budget is spent; retry later. No
    /// failure mark, but the peer is marked busy for the epoch with the [`BusyAnswer`], so later
    /// walks of that epoch probe it after every fresh peer, and after every peer that answered
    /// in time when it answered late.
    Busy(BusyAnswer),
    /// The peer answered but the exchange failed; try the next peer.
    Failed(NetworkError),
}

/// One epoch-pack fetch over the typed sync protocol, as threaded unchanged
/// through every per-peer probe (`request_epoch_pack_sync` down to the stream
/// exchange). Bundles what the exchange needs so each probe hop takes the peer
/// plus this instead of six loose parameters.
#[derive(Clone, Copy)]
struct EpochPackSyncRequest<'a> {
    /// The epoch whose pack is requested.
    epoch: Epoch,
    /// `None` requests the full pack; `Some(n)` requests a verifiable prefix
    /// stopping after consensus number `n`.
    last_consensus_number: Option<u64>,
    /// Record of the epoch being fetched; the streamed pack verifies against it.
    epoch_record: &'a EpochRecord,
    /// The preceding epoch's record, anchoring verification.
    previous_epoch: &'a EpochRecord,
    /// Destination chain the served pack imports into.
    consensus_chain: &'a ConsensusChain,
    /// Timeout applied when importing the streamed records.
    record_timeout: Duration,
}

/// One single-consensus-output fetch over the typed sync protocol, threaded through
/// each per-peer probe (`request_consensus_output` down to the stream exchange).
/// Bundles what the exchange needs — the destination chain (for the epoch committee)
/// and the already-verified header hash — so the reassembled bytes are stream-decoded
/// and header-hash-verified in place instead of round-tripping an unverified `Vec<u8>`
/// back to the caller.
#[derive(Clone, Copy)]
struct ConsensusOutputSyncRequest<'a> {
    /// Consensus number requested.
    number: u64,
    /// Epoch that `number` falls in; selects the committee for decoding.
    epoch: Epoch,
    /// The already-verified header digest for `number` (from validated gossip or a
    /// verified descendant's `parent_hash`). The decoded header MUST hash to this.
    expected_hash: ConsensusHeaderDigest,
    /// Chain holding the epoch's committee, used to stream-decode and verify.
    consensus_chain: &'a ConsensusChain,
}

/// The verdict of one sync probe, as `walk_probes` folds it (#1787).
enum ProbeVerdict<T> {
    /// The peer served; the walk stops here.
    Served(T),
    /// The reader cut this peer for falling below the target bound
    /// (`SyncServeMeter::cut_at_target`), so the peer is worth a floor retry in the same walk
    /// (`walk_with_floor_fallback`).
    CutAtTarget,
    /// Any other failure, a busy peer, or a peer that did not answer the sync protocol.
    Missed,
}

/// The outcome of one pass of `walk_probes` over a probe plan (#1787).
enum WalkOutcome<T> {
    /// A peer served; no peer past it was probed.
    Served(T),
    /// No peer served.
    Unserved {
        /// The peers the reader cut for falling below the target bound in this pass, in probe
        /// order; `walk_with_floor_fallback` probes them again at the floor.
        cut_at_target: Vec<BlsPublicKey>,
    },
    /// The pass stopped at the second distinct staked peer the reader cut at the target
    /// (`LINK_BELOW_TARGET_CUTS`): two staked peers below the target in one walk mean the
    /// requester's own link is below it, so no further peer was read at the target (Gap 4 of
    /// #1787, GHSA-h352-9822-hjqg).
    LinkBelowTarget {
        /// The peers cut at the target, staked or not, in probe order.
        cut_at_target: Vec<BlsPublicKey>,
        /// The peers of the plan past the second cut, not probed in this pass, in plan order.
        unprobed: Vec<BlsPublicKey>,
    },
}

/// Why `walk_probes` stopped before the end of its plan: the `Err` of its fold (#1787).
enum WalkStop<T> {
    /// A peer served.
    Served(T),
    /// A second distinct staked peer was cut at the target; `next` indexes the first plan entry
    /// not probed.
    LinkBelowTarget {
        /// The peers cut at the target, staked or not, in probe order.
        cut_at_target: Vec<BlsPublicKey>,
        /// Index into the plan of the first entry not probed.
        next: usize,
    },
}

/// RAII guard for one admitted in-flight request holding a global concurrency permit
/// and a per-peer in-flight slot.
///
/// Holds a semaphore permit and counts toward the peer's entry in a per-peer in-flight
/// counter. Dropping it releases the global slot and decrements the per-peer count, so a
/// finished or aborted request frees capacity again. Used by the `EpochRecord`
/// request-response path ([`try_admit_epoch_record`]); the inbound sync path admits with
/// [`PeerSlots`] and [`ReservedPool`] instead.
#[derive(Debug)]
pub(crate) struct PeerSlotPermit {
    /// Global concurrency permit, released on drop.
    _permit: OwnedSemaphorePermit,
    /// Shared per-peer in-flight counter, decremented on drop.
    peers: Arc<Mutex<HashMap<BlsPublicKey, usize>>>,
    /// The peer whose count this permit holds.
    peer: BlsPublicKey,
}

impl Drop for PeerSlotPermit {
    fn drop(&mut self) {
        let mut peers = self.peers.lock();
        if let Some(count) = peers.get_mut(&self.peer) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                peers.remove(&self.peer);
            }
        }
    }
}

/// Try to reserve a slot in the bounded shed-task budget.
///
/// Returns `None` when [`MAX_CONCURRENT_SHED_TASKS`] shed tasks are already in
/// flight; the caller then drops the stream without spawning. Dropping the
/// permit frees the slot for the next denied stream.
fn try_admit_shed(semaphore: &Arc<Semaphore>) -> Option<OwnedSemaphorePermit> {
    semaphore.clone().try_acquire_owned().ok()
}

/// Try to admit one `EpochRecord` request-response serve for `peer`.
///
/// Acquires a global permit from the dedicated epoch-record semaphore and admits only while the
/// peer has fewer than [`MAX_PENDING_REQUESTS_PER_PEER`] in-flight epoch-record serves. Returns
/// `None` (shedding the global permit) when either cap is hit, so the caller sheds the request
/// without spawning work. The returned [`PeerSlotPermit`] is held for the serve's lifetime and
/// frees both caps on drop. This path has its own semaphore and counter, separate from the
/// inbound sync budgets, so it neither consults nor contends them.
pub(crate) fn try_admit_epoch_record(
    semaphore: &Arc<Semaphore>,
    peers: &Arc<Mutex<HashMap<BlsPublicKey, usize>>>,
    peer: BlsPublicKey,
) -> Option<PeerSlotPermit> {
    let permit = semaphore.clone().try_acquire_owned().ok()?;
    let mut guard = peers.lock();
    let count = guard.get(&peer).copied().unwrap_or(0);
    (count < MAX_PENDING_REQUESTS_PER_PEER).then(|| {
        *guard.entry(peer).or_insert(0) += 1;
        PeerSlotPermit { _permit: permit, peers: peers.clone(), peer }
    })
}

/// The serve class of an inbound sync request. Each class has its own serve pool in
/// [`SyncServePools`], so a flood of one class cannot starve another class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SyncClass {
    /// A full or a partial epoch pack (`EpochPack` or `EpochPackPartial`).
    EpochPack,
    /// The certificates that a lagging peer is missing (`MissingCertificates`).
    MissingCertificates,
    /// One consensus output (`ConsensusOutput`).
    ConsensusOutput,
}

impl SyncClass {
    /// The serve class of `request`. A partial epoch pack shares the class of the full pack.
    pub(crate) fn of(request: &PrimarySyncRequest) -> Self {
        match request {
            PrimarySyncRequest::EpochPack { .. } | PrimarySyncRequest::EpochPackPartial { .. } => {
                Self::EpochPack
            }
            PrimarySyncRequest::MissingCertificates { .. } => Self::MissingCertificates,
            PrimarySyncRequest::ConsensusOutput { .. } => Self::ConsensusOutput,
        }
    }

    /// The wall-clock bound on one public-tier serve of this class:
    /// [`PUBLIC_EPOCH_PACK_SERVE_TIMEOUT`] for an epoch pack and [`PUBLIC_SYNC_SERVE_TIMEOUT`] for
    /// the two smaller classes. It is also the hold time a public key is leased per serve of the
    /// class, and the whole hold budget of the key in the class per
    /// [`Self::public_serve_hold_window`] (GHSA-jr9x-f54c-2qh5).
    pub(crate) fn public_serve_bound(self) -> Duration {
        match self {
            Self::EpochPack => PUBLIC_EPOCH_PACK_SERVE_TIMEOUT,
            Self::MissingCertificates | Self::ConsensusOutput => PUBLIC_SYNC_SERVE_TIMEOUT,
        }
    }

    /// The window the serve hold budget of a public key in this class refills over, five times
    /// [`Self::public_serve_bound`]: [`PUBLIC_EPOCH_PACK_SERVE_HOLD_WINDOW`] for an epoch pack and
    /// [`PUBLIC_SYNC_SERVE_HOLD_WINDOW`] for the two smaller classes.
    pub(crate) fn public_serve_hold_window(self) -> Duration {
        match self {
            Self::EpochPack => PUBLIC_EPOCH_PACK_SERVE_HOLD_WINDOW,
            Self::MissingCertificates | Self::ConsensusOutput => PUBLIC_SYNC_SERVE_HOLD_WINDOW,
        }
    }
}

/// The serve budgets of one [`SyncClass`]: its pool and the hold budget of its public serves.
#[derive(Clone, Debug)]
struct ClassServeBudget {
    /// The pool: [`MAX_CONCURRENT_EPOCH_STREAMS`] public permits plus
    /// [`COMMITTEE_RESERVED_SYNC_STREAMS`] permits per committee key, which only that key may
    /// take.
    pool: ReservedPool,
    /// The serve hold time each public key has used in this class, capped at
    /// [`SyncClass::public_serve_bound`] per [`SyncClass::public_serve_hold_window`].
    public_hold: HoldBudget,
}

impl ClassServeBudget {
    /// The budgets of `class` at the sizes the live network uses. The hold budget of a public key
    /// is one public serve bound of the class, and a key is leased only while it has all of it
    /// left.
    fn new(class: SyncClass) -> Self {
        let bound = class.public_serve_bound();
        Self {
            pool: ReservedPool::new(MAX_CONCURRENT_EPOCH_STREAMS, COMMITTEE_RESERVED_SYNC_STREAMS),
            public_hold: HoldBudget::new(bound, bound, class.public_serve_hold_window()),
        }
    }
}

/// The serve budgets of the inbound sync path: for each [`SyncClass`] one [`ReservedPool`] and
/// one public hold budget, and one per-key public serve cap shared by every class.
///
/// Each pool has [`MAX_CONCURRENT_EPOCH_STREAMS`] public permits plus
/// [`COMMITTEE_RESERVED_SYNC_STREAMS`] permits per committee key, which only that key may take.
/// A public key may hold [`PUBLIC_SYNC_SERVES_PER_PEER`] serve at a time across every class, and
/// in each class serve permits for [`SyncClass::public_serve_bound`] per
/// [`SyncClass::public_serve_hold_window`] (GHSA-jr9x-f54c-2qh5). A committee key takes no serve
/// slot and no hold budget. A clone shares the same permits, slots and books.
#[derive(Clone, Debug)]
pub(crate) struct SyncServePools {
    /// The budgets for full and partial epoch-pack serves.
    epoch_pack: ClassServeBudget,
    /// The budgets for missing-certificates serves.
    missing_certificates: ClassServeBudget,
    /// The budgets for consensus-output serves.
    consensus_output: ClassServeBudget,
    /// The number of serves each public key has in flight across every class, capped at
    /// [`PUBLIC_SYNC_SERVES_PER_PEER`].
    public_serves: PeerSlots,
}

impl SyncServePools {
    /// Create the serve budgets: for each class a pool with its public share and a reserve per
    /// committee key, and a public hold budget; plus the per-key public serve cap.
    pub(crate) fn new() -> Self {
        Self {
            epoch_pack: ClassServeBudget::new(SyncClass::EpochPack),
            missing_certificates: ClassServeBudget::new(SyncClass::MissingCertificates),
            consensus_output: ClassServeBudget::new(SyncClass::ConsensusOutput),
            public_serves: PeerSlots::new(PUBLIC_SYNC_SERVES_PER_PEER),
        }
    }

    /// The budgets of `class`.
    fn budget(&self, class: SyncClass) -> &ClassServeBudget {
        match class {
            SyncClass::EpochPack => &self.epoch_pack,
            SyncClass::MissingCertificates => &self.missing_certificates,
            SyncClass::ConsensusOutput => &self.consensus_output,
        }
    }

    /// The pool that serves requests of `class`.
    pub(crate) fn pool(&self, class: SyncClass) -> &ReservedPool {
        &self.budget(class).pool
    }

    /// The serve hold budget of public keys in `class`.
    pub(crate) fn public_hold(&self, class: SyncClass) -> &HoldBudget {
        &self.budget(class).public_hold
    }

    /// Try to take every grant a serve of `class` for `peer` of `tier` needs, without waiting.
    ///
    /// A committee serve takes its pool permit only, from its own reserve first and then from the
    /// public share: no per-key serve slot, no lease and no hold budget. A public serve takes, in
    /// this order, its per-key serve slot (shared by every class), a lease from its hold budget in
    /// `class` and a permit from the public share of `class`; a grant taken before a refusal is
    /// released on drop.
    fn try_grant(
        &self,
        class: SyncClass,
        peer: &BlsPublicKey,
        tier: PeerTier,
        now: tokio::time::Instant,
    ) -> Result<ServeGrant, ServeRefusal> {
        match tier {
            PeerTier::Committee => self
                .pool(class)
                .try_acquire(peer, tier)
                .map(ServeGrant::Committee)
                .ok_or(ServeRefusal::PoolFull),
            PeerTier::Public => self
                .public_serves
                .try_take(*peer)
                .ok_or(ServeRefusal::PeerCap)
                .and_then(|slot| {
                    self.public_hold(class)
                        .try_lease(*peer, now)
                        .ok_or(ServeRefusal::HoldBudget)
                        .map(|lease| (lease, slot))
                })
                .and_then(|(lease, slot)| {
                    self.pool(class).try_acquire(peer, tier).ok_or(ServeRefusal::PoolFull).map(
                        |permit| {
                            ServeGrant::Public(Box::new(PublicServeGrant { lease, permit, slot }))
                        },
                    )
                }),
        }
    }
}

/// The grants one admitted public sync serve holds, declared in release order so an aborted task
/// drops them the same way `ServeGrant::release` does: the lease books its charge before the pool
/// permit and the per-key serve slot free.
#[derive(Debug)]
struct PublicServeGrant {
    /// The hold-budget lease of the serve's class, which charges the held time when it drops.
    lease: HoldLease,
    /// The pool permit of the serve's class.
    permit: OwnedSemaphorePermit,
    /// The per-key serve slot, shared by every class.
    slot: PeerSlot,
}

/// The grants one admitted sync serve holds until it ends.
#[derive(Debug)]
enum ServeGrant {
    /// A committee serve holds its pool permit only.
    Committee(OwnedSemaphorePermit),
    /// A public serve also holds its per-key serve slot and its hold-budget lease. Boxed: the
    /// public grants are far larger than a lone permit.
    Public(Box<PublicServeGrant>),
}

impl ServeGrant {
    /// Release every grant: the lease first, so its charge is on the books before the pool permit
    /// and the per-key serve slot free and a second stream of the key cannot pass `try_lease`
    /// against books that miss the hold just ended; then the permit, then the slot.
    fn release(self) {
        match self {
            Self::Committee(permit) => drop(permit),
            Self::Public(grant) => {
                let PublicServeGrant { lease, permit, slot } = *grant;
                drop(lease);
                drop(permit);
                drop(slot);
            }
        }
    }
}

/// Why a sync serve was refused. Each refusal answers `Deny` on the wire with the reason that
/// [`Self::deny_reason`] gives: a full pool answers [`DenyReason::AtCapacity`], and the per-key
/// serve cap and the hold budget answer [`DenyReason::Busy`]. A requester treats a prompt
/// `Busy` as "retry later" and does not mark the server as failed; a `Busy` that arrives after
/// `SYNC_BUSY_DENY_WINDOW` is a failed probe. Only a late opening is charged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ServeRefusal {
    /// No pool permit of the class that the peer may take is free.
    PoolFull,
    /// The public key already holds [`PUBLIC_SYNC_SERVES_PER_PEER`] serves.
    PeerCap,
    /// The public key has less than one public serve bound of the class left in its hold budget.
    HoldBudget,
}

impl ServeRefusal {
    /// The reason that the `Deny` answer to this refusal carries. A full pool answers
    /// [`DenyReason::AtCapacity`]. The per-key serve cap and the hold budget answer
    /// [`DenyReason::Busy`]: the key must wait, and the server is healthy.
    fn deny_reason(self) -> DenyReason {
        match self {
            Self::PoolFull => DenyReason::AtCapacity,
            Self::PeerCap | Self::HoldBudget => DenyReason::Busy,
        }
    }
}

/// How an inbound sync serve ended, as the admission layer sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SyncServeOutcome {
    /// The serve finished without an error. A `Deny(Unavailable)` answer is a completed serve.
    Completed,
    /// The serve ran out of time: a write to the requester timed out, the requester read below
    /// the throughput floor or past the epoch-pack deadline, the whole serve timed out, or a
    /// public-tier serve outlived its fixed public cut: [`PUBLIC_EPOCH_PACK_SERVE_TIMEOUT`]
    /// (200 s) for an epoch pack, and [`PUBLIC_SYNC_SERVE_TIMEOUT`] (60 s) for missing
    /// certificates and for consensus output. It also covers
    /// a requester that stopped or closed the stream during the serve (a reset or not-connected
    /// write error), the same set the worker uses. Only this outcome earns a penalty, and only a
    /// public-tier peer pays it.
    Stalled,
    /// The serve failed for a different reason (a local error or a malformed request). No
    /// penalty.
    Failed,
}

impl SyncServeOutcome {
    /// Classify the result of a serve. A [`PrimaryNetworkError::Timeout`] error (the whole-serve
    /// timeout) and a [`PrimaryNetworkError::StdIo`] error of kind
    /// [`std::io::ErrorKind::TimedOut`] (a write timeout, a missed floor or a missed deadline),
    /// [`std::io::ErrorKind::ConnectionReset`] or [`std::io::ErrorKind::NotConnected`] (the
    /// requester stopped or closed the stream) are [`Self::Stalled`]; a different error is
    /// [`Self::Failed`].
    pub(crate) fn of(served: &PrimaryNetworkResult<()>) -> Self {
        served.as_ref().map_or_else(
            |error| {
                let stalled = matches!(error, PrimaryNetworkError::Timeout(_))
                    || matches!(
                        error,
                        PrimaryNetworkError::StdIo(io) if matches!(
                            io.kind(),
                            std::io::ErrorKind::TimedOut
                                | std::io::ErrorKind::ConnectionReset
                                | std::io::ErrorKind::NotConnected
                        )
                    );
                if stalled {
                    Self::Stalled
                } else {
                    Self::Failed
                }
            },
            |&()| Self::Completed,
        )
    }
}

/// The wall-clock bound the admission layer puts on one serve, by tier and class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ServeHoldLimit {
    /// The serve runs under its own bounds only (a fixed whole-serve timeout, or the throughput
    /// floor and the deadline derived from it).
    Unbounded,
    /// The serve is dropped after this long and reported as [`SyncServeOutcome::Stalled`].
    Bounded(Duration),
}

impl ServeHoldLimit {
    /// The limit for a serve of `class` to a peer of `tier`: a public-tier serve is bounded by the
    /// public serve bound of its class ([`SyncClass::public_serve_bound`]:
    /// [`PUBLIC_EPOCH_PACK_SERVE_TIMEOUT`] for an epoch pack, [`PUBLIC_SYNC_SERVE_TIMEOUT`] for the
    /// two smaller classes); a committee-tier serve keeps its own bounds.
    fn of(tier: PeerTier, class: SyncClass) -> Self {
        match tier {
            PeerTier::Committee => Self::Unbounded,
            PeerTier::Public => Self::Bounded(class.public_serve_bound()),
        }
    }

    /// Run `serve` under this limit. A serve cut at the limit is dropped, which resets the stream
    /// for the requester, and is reported as [`SyncServeOutcome::Stalled`].
    async fn run<Fut: Future<Output = SyncServeOutcome>>(self, serve: Fut) -> SyncServeOutcome {
        match self {
            Self::Unbounded => serve.await,
            Self::Bounded(limit) => {
                tokio::time::timeout(limit, serve).await.unwrap_or(SyncServeOutcome::Stalled)
            }
        }
    }
}

/// The budgets that admit the opening phase of one inbound sync stream.
///
/// A clone shares the same slots, permits and books.
#[derive(Clone, Debug)]
pub(crate) struct OpeningAdmission {
    /// The per-peer in-flight stream cap ([`MAX_PENDING_REQUESTS_PER_PEER`]), held through both
    /// phases.
    slots: PeerSlots,
    /// The opening-read pool: [`MAX_CONCURRENT_OPENING_READS`] public permits plus
    /// [`COMMITTEE_RESERVED_OPENING_READS`] permits per committee key, which only that key may
    /// take.
    pool: ReservedPool,
    /// The opening-read hold time each public key has used, capped at
    /// [`PUBLIC_OPENING_HOLD_BUDGET`] per [`PUBLIC_OPENING_HOLD_WINDOW`].
    public_hold: HoldBudget,
}

impl OpeningAdmission {
    /// The budgets at the sizes the live network uses.
    pub(crate) fn new() -> Self {
        Self {
            slots: PeerSlots::new(MAX_PENDING_REQUESTS_PER_PEER),
            pool: ReservedPool::new(MAX_CONCURRENT_OPENING_READS, COMMITTEE_RESERVED_OPENING_READS),
            public_hold: HoldBudget::new(
                PUBLIC_SYNC_REQUEST_READ_TIMEOUT,
                PUBLIC_OPENING_HOLD_BUDGET,
                PUBLIC_OPENING_HOLD_WINDOW,
            ),
        }
    }

    /// Try to take the opening-read grants for `peer` of `tier`, without waiting.
    ///
    /// A committee opening takes its pool permit only. A public opening takes its hold lease,
    /// then its pool permit, so a key outside its budget never holds a permit. A refusal gives
    /// the reason the shed path answers: [`DenyReason::Busy`] when a public key is outside its
    /// opening hold budget, and [`DenyReason::AtCapacity`] when no opening-read permit of `tier`
    /// is free. A lease taken before a refusal is released on drop.
    fn try_grant(
        &self,
        peer: &BlsPublicKey,
        tier: PeerTier,
        now: tokio::time::Instant,
    ) -> Result<OpeningGrant, DenyReason> {
        match tier {
            PeerTier::Committee => self
                .pool
                .try_acquire(peer, tier)
                .map(OpeningGrant::Committee)
                .ok_or(DenyReason::AtCapacity),
            PeerTier::Public => {
                self.public_hold.try_lease(*peer, now).ok_or(DenyReason::Busy).and_then(|lease| {
                    self.pool.try_acquire(peer, tier).ok_or(DenyReason::AtCapacity).map(|permit| {
                        OpeningGrant::Public(Box::new(PublicOpeningGrant { lease, permit }))
                    })
                })
            }
        }
    }
}

/// The inbound sync ledgers of one node: the opening admission (`OpeningAdmission`) and the
/// serve budgets (`SyncServePools`) of the primary network.
///
/// Build one per node process with [`Self::new`] and pass a clone to the network of each epoch
/// ([`PrimaryNetwork::new`]). A clone shares the same slots, permits and books, so the ledgers
/// survive epoch changes: the public hold budgets and the per-key serve cap are booked across
/// epochs, and an epoch boundary does not refill the budget of any key. The committee set that
/// picks the tier of a peer is still captured per epoch, when the network is built.
#[derive(Clone, Debug)]
pub struct PrimarySyncLedgers {
    /// The opening-phase admission of inbound sync streams.
    admission: OpeningAdmission,
    /// The serve budgets of inbound sync requests.
    serve: SyncServePools,
}

impl PrimarySyncLedgers {
    /// Create the ledgers at the sizes the live network uses. Call it once per node process.
    pub fn new() -> Self {
        Self { admission: OpeningAdmission::new(), serve: SyncServePools::new() }
    }
}

impl Default for PrimarySyncLedgers {
    fn default() -> Self {
        Self::new()
    }
}

/// The opening-read grants one admitted stream holds while it reads its request frame.
#[derive(Debug)]
enum OpeningGrant {
    /// A committee opening holds its pool permit only.
    Committee(OwnedSemaphorePermit),
    /// A public opening also holds its hold-budget lease, which charges the read time when it
    /// drops. Boxed: the lease is far larger than a lone permit.
    Public(Box<PublicOpeningGrant>),
}

/// The grants one admitted public opening holds, declared in release order so an aborted task
/// drops them the same way `OpeningGrant::release` does: the lease books its charge before the
/// permit frees.
#[derive(Debug)]
struct PublicOpeningGrant {
    /// The hold-budget lease, which charges the read time when it drops.
    lease: HoldLease,
    /// The pool permit.
    permit: OwnedSemaphorePermit,
}

impl OpeningGrant {
    /// Release every grant: the lease first, so its charge is on the books before the permit
    /// frees, then the permit.
    fn release(self) {
        match self {
            Self::Committee(permit) => drop(permit),
            Self::Public(grant) => {
                let PublicOpeningGrant { lease, permit } = *grant;
                drop(lease);
                drop(permit);
            }
        }
    }
}

/// The grants that admit one inbound sync stream, taken before its task is spawned.
///
/// Fields drop in declaration order, so the opening grant releases before the per-peer slot.
#[derive(Debug)]
pub(crate) struct SyncAdmission {
    /// The peer that opened the stream.
    peer: BlsPublicKey,
    /// The admission tier of the peer.
    tier: PeerTier,
    /// The opening-read grants (the pool permit, and for a public peer the hold lease it was
    /// taken under), released lease first as soon as the opening read ends, whatever its result.
    opening: OpeningGrant,
    /// The per-peer slot, held for the whole life of the task.
    slot: PeerSlot,
}

/// Try to admit the opening phase of one inbound sync stream for `peer`.
///
/// Takes a per-peer slot first, so a peer at [`MAX_PENDING_REQUESTS_PER_PEER`] never holds a pool
/// permit, then for a public peer a lease from its opening hold budget, then an opening-read
/// permit for `tier`. A committee peer draws on its own reserve before the public share; a public
/// peer draws only on the public share. A refused stream takes the shed path, uncharged, and a
/// grant taken before the refusal is released on drop. The shed answer is [`DenyReason::Busy`]
/// for the per-peer stream cap or the opening hold budget, and [`DenyReason::AtCapacity`] for a
/// full opening-read pool.
fn try_admit_opening(
    opening: &OpeningAdmission,
    peer: BlsPublicKey,
    tier: PeerTier,
) -> OpeningDecision {
    let now = tokio::time::Instant::now();
    opening
        .slots
        .try_take(peer)
        .ok_or(DenyReason::Busy)
        .and_then(|slot| {
            opening.try_grant(&peer, tier, now).map(|opening| SyncAdmission {
                peer,
                tier,
                opening,
                slot,
            })
        })
        .map_or_else(OpeningDecision::Shed, |admission| OpeningDecision::Admit(Box::new(admission)))
}

/// What the opening admission decided for one inbound sync stream.
#[derive(Debug)]
enum OpeningDecision {
    /// The stream holds its per-peer slot and its opening-read grants. Boxed: the grants are
    /// several hundred bytes, the shed reason one.
    Admit(Box<SyncAdmission>),
    /// The stream takes the shed path and is answered `Deny` with this reason:
    /// [`DenyReason::Busy`] for the per-peer stream cap or the opening hold budget, and
    /// [`DenyReason::AtCapacity`] for a full opening-read pool.
    Shed(DenyReason),
}

#[cfg(test)]
impl OpeningDecision {
    /// The admission, or `None` for a shed stream.
    fn admitted(self) -> Option<SyncAdmission> {
        match self {
            Self::Admit(admission) => Some(*admission),
            Self::Shed(_) => None,
        }
    }

    /// The reason a shed stream is answered, or `None` for an admitted stream.
    fn shed_reason(self) -> Option<DenyReason> {
        match self {
            Self::Admit(_) => None,
            Self::Shed(reason) => Some(reason),
        }
    }
}

/// The next step for an admitted sync stream once its opening read ends.
#[derive(Debug)]
enum SyncOpening {
    /// No frame arrived within [`opening_read_bound`] for the peer's tier.
    Silent,
    /// The opening frame could not be read (oversized, undecodable or a reset stream).
    Unreadable,
    /// The opening frame was not `Req`.
    Unexpected,
    /// The request of this class was refused its serve grants for the peer's tier, for this
    /// reason.
    AtCapacity(SyncClass, ServeRefusal),
    /// The request holds the serve grants for its class.
    Admitted {
        /// The request to serve.
        request: PrimarySyncRequest,
        /// The serve class of the request.
        class: SyncClass,
        /// The serve grants, held only while the serve runs and released lease first.
        grant: ServeGrant,
    },
}

impl SyncOpening {
    /// Classify a readable opening frame and, for a `Req`, try to take the serve grants of its
    /// class for `peer`, a peer of `tier`, at `now` ([`SyncServePools`]). A committee-tier `peer`
    /// takes a permit from its own reserve first and then from the public share, and no serve
    /// slot or lease. A public-tier `peer` also takes its one serve slot and a lease from its hold
    /// budget in the class.
    fn of_frame(
        frame: SyncFrame<PrimarySyncRequest>,
        pools: &SyncServePools,
        peer: &BlsPublicKey,
        tier: PeerTier,
        now: tokio::time::Instant,
    ) -> Self {
        match frame {
            SyncFrame::Req(request) => {
                let class = SyncClass::of(&request);
                pools.try_grant(class, peer, tier, now).map_or_else(
                    |refusal| Self::AtCapacity(class, refusal),
                    |grant| Self::Admitted { request, class, grant },
                )
            }
            SyncFrame::Ack
            | SyncFrame::Deny(_)
            | SyncFrame::Data(_)
            | SyncFrame::End
            | SyncFrame::Err(_) => Self::Unexpected,
        }
    }
}

/// Opening-read bound for a peer tier: public peers get [`PUBLIC_SYNC_REQUEST_READ_TIMEOUT`],
/// committee peers keep [`SYNC_REQUEST_READ_TIMEOUT`].
fn opening_read_bound(tier: PeerTier) -> Duration {
    match tier {
        PeerTier::Committee => SYNC_REQUEST_READ_TIMEOUT,
        PeerTier::Public => PUBLIC_SYNC_REQUEST_READ_TIMEOUT,
    }
}

/// Drive one admitted inbound sync stream: read the opening request, take the serve grants for
/// its class, and serve it.
///
/// The per-peer slot is held for the whole task. The opening read is bounded by
/// [`opening_read_bound`] for the peer's tier. The opening-read grants (the permit, and for a
/// public peer the opening hold lease) are released as soon as the opening read ends, whatever
/// its result, lease first so the read time is booked before the permit frees, and no serve,
/// control write or close holds them. The serve grants are held only while `serve` runs: a pool
/// permit of the request's class, and for a public peer the key's one serve slot and a lease
/// from its hold budget in the class ([`SyncServePools`]). They are released lease first too. A
/// public-tier serve runs for at most the public serve bound of its class
/// ([`SyncClass::public_serve_bound`]). A public-tier peer is charged [`Penalty::Mild`] for a
/// `Silent`, `Unreadable` or `Unexpected` opening, for a public opening that arrives in the
/// second half of its bound (charged Mild whether it is then admitted or refused), for a serve
/// that reports [`SyncServeOutcome::Stalled`], and for a serve cut at that limit. A prompt
/// `Deny` answer with the refusal's reason is not charged, whatever refused the serve: a full
/// pool answers [`DenyReason::AtCapacity`], and the per-key serve cap or the hold budget answers
/// [`DenyReason::Busy`]. An honest peer gets it when the public share of a class is full or its
/// own key must wait, and it no longer holds a serve grant. The late charge is sent once the stream
/// holds no serve grant: after the serve for an admitted request, and after the deny for a
/// refused one, so the deny is not held back while the charge waits on the command channel.
pub(crate) async fn admit_and_serve_sync_stream<S, F, Fut>(
    mut stream: S,
    admission: SyncAdmission,
    serve_pools: SyncServePools,
    network_handle: PrimaryNetworkHandle,
    serve: F,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    F: FnOnce(S, PrimarySyncRequest) -> Fut + Send,
    Fut: Future<Output = SyncServeOutcome> + Send,
{
    let SyncAdmission { peer, tier, slot: _slot, opening } = admission;
    let (mut decode_buffer, mut decompress_buffer) = (Vec::new(), Vec::new());
    let read_bound = opening_read_bound(tier);
    let opened = tokio::time::Instant::now();
    let step = tokio::time::timeout(
        read_bound,
        read_frame::<_, PrimarySyncRequest>(
            &mut stream,
            &mut decode_buffer,
            &mut decompress_buffer,
            MAX_SYNC_REQUEST_FRAME_SIZE,
        ),
    )
    .await
    .map_or(SyncOpening::Silent, |read| {
        read.map_or_else(
            |e| {
                warn!(target: "primary::network", %peer, ?tier, ?e, "unreadable sync request frame");
                SyncOpening::Unreadable
            },
            |frame| {
                let now = tokio::time::Instant::now();
                SyncOpening::of_frame(frame, &serve_pools, &peer, tier, now)
            },
        )
    });
    let elapsed = opened.elapsed();
    let late = elapsed > read_bound / 2;
    // the opening read has ended: book its hold and release its permit, lease first, before any
    // serve, penalty, write or close
    opening.release();
    match step {
        SyncOpening::Silent => {
            warn!(target: "primary::network", %peer, ?tier, "no sync request before timeout");
            charge_public_peer(&network_handle, peer, tier).await;
            let _ = tokio::time::timeout(SYNC_REQUEST_READ_TIMEOUT, stream.close()).await;
        }
        SyncOpening::Unreadable => {
            charge_public_peer(&network_handle, peer, tier).await;
            let _ = tokio::time::timeout(SYNC_REQUEST_READ_TIMEOUT, stream.close()).await;
        }
        SyncOpening::Unexpected => {
            warn!(target: "primary::network", %peer, ?tier, "unexpected opening sync frame");
            charge_public_peer(&network_handle, peer, tier).await;
            write_control_frame_and_close(&mut stream, SyncFrame::Err(SyncFrameError::Malformed))
                .await;
        }
        SyncOpening::AtCapacity(class, refusal) => {
            debug!(target: "primary::network", %peer, ?class, ?refusal, ?tier, "sync serve refused");
            // the deny goes out first: the charge waits for room on the swarm command channel,
            // and a requester ranks a `Busy` that reaches it late behind the peers that answered
            // in time (GHSA-2fh9-q846-r7vw). the refused stream holds no serve permit either way
            write_control_frame_and_close(&mut stream, SyncFrame::Deny(refusal.deny_reason()))
                .await;
            // a refusal is free only when the request was prompt
            if late {
                warn!(
                    target: "primary::network", %peer, ?tier, ?elapsed, "late sync request opening"
                );
                charge_public_peer(&network_handle, peer, tier).await;
            }
        }
        SyncOpening::Admitted { request, class, grant } => {
            let outcome = ServeHoldLimit::of(tier, class).run(serve(stream, request)).await;
            // book the serve hold and free the serve grants, lease first, before any penalty send
            // so a stall cannot hold them
            grant.release();
            match outcome {
                SyncServeOutcome::Stalled => {
                    warn!(target: "primary::network", %peer, ?class, ?tier, "sync serve stalled");
                    charge_public_peer(&network_handle, peer, tier).await;
                }
                SyncServeOutcome::Completed | SyncServeOutcome::Failed => {}
            }
            // a request that used more than half of the opening bound is charged on top of the
            // serve outcome, so a late opening never pays less than a silent one
            if late {
                warn!(
                    target: "primary::network", %peer, ?tier, ?elapsed, "late sync request opening"
                );
                charge_public_peer(&network_handle, peer, tier).await;
            }
        }
    }
}

/// Charge a public-tier peer [`Penalty::Mild`] for holding a sync budget without progress: a
/// `Silent`, `Unreadable` or `Unexpected` opening, a public opening that arrives in the second
/// half of its bound (whether it is then admitted or refused), or a
/// [`SyncServeOutcome::Stalled`] serve (a write timeout, a missed floor or deadline, the
/// whole-serve timeout, a reset or closed stream, or a public-tier serve cut at the public serve
/// bound of its class: [`PUBLIC_EPOCH_PACK_SERVE_TIMEOUT`] for an epoch pack and
/// [`PUBLIC_SYNC_SERVE_TIMEOUT`] for the two smaller classes). A prompt `Deny`
/// answer with the refusal's reason (`AtCapacity` for a full pool, `Busy` for the per-key serve
/// cap or the hold budget) is not charged. A committee-tier peer is never charged. Fifty mild
/// penalties reach the default ban threshold.
async fn charge_public_peer(handle: &PrimaryNetworkHandle, peer: BlsPublicKey, tier: PeerTier) {
    match tier {
        PeerTier::Public => handle.report_penalty(peer, Penalty::Mild).await,
        PeerTier::Committee => {}
    }
}

/// Best-effort write of one control frame (`Deny` or `Err`), then a close. The write and the
/// close share one [`SYNC_REQUEST_READ_TIMEOUT`] bound, so a peer that never reads cannot pin the
/// task and the budgets that it holds.
async fn write_control_frame_and_close<S: AsyncWrite + Unpin + Send>(
    stream: &mut S,
    frame: SyncFrame<PrimarySyncRequest>,
) {
    let (mut encode_buffer, mut compressed_buffer) = (Vec::new(), Vec::new());
    let _ = tokio::time::timeout(SYNC_REQUEST_READ_TIMEOUT, async {
        let _ = write_frame(
            &mut *stream,
            &frame,
            &mut encode_buffer,
            &mut compressed_buffer,
            MAX_SYNC_REQUEST_FRAME_SIZE,
        )
        .await;
        let _ = stream.close().await;
    })
    .await;
}

/// Serve one inbound sync request through the matching request-handler path.
///
/// `EpochPack` and `EpochPackPartial` stream the full pack or its verifiable prefix,
/// `MissingCertificates` streams the matching certificates, and `ConsensusOutput` streams one
/// output's raw bytes, each as `Ack` + `Data`* + `End`.
async fn serve_sync_request<DB: Database>(
    handler: &RequestHandler<DB>,
    peer: BlsPublicKey,
    stream: Stream,
    request: PrimarySyncRequest,
    consensus_chain: &ConsensusChain,
) -> SyncServeOutcome {
    match request {
        PrimarySyncRequest::EpochPack { epoch } => {
            handler.process_sync_epoch_pack_stream(peer, stream, epoch, None, consensus_chain).await
        }
        PrimarySyncRequest::EpochPackPartial { epoch, last_consensus_number } => {
            handler
                .process_sync_epoch_pack_stream(
                    peer,
                    stream,
                    epoch,
                    Some(last_consensus_number),
                    consensus_chain,
                )
                .await
        }
        PrimarySyncRequest::MissingCertificates { exclusive_lower_bound, skip_rounds } => {
            handler
                .process_sync_missing_certs_stream(peer, stream, exclusive_lower_bound, skip_rounds)
                .await
        }
        PrimarySyncRequest::ConsensusOutput { number } => {
            handler.process_sync_consensus_output_stream(peer, stream, number).await
        }
    }
}

/// The probe-first sync preference behind a generation fence (#1787).
///
/// `peer` is the last peer that served at the target rate. `generation` counts the
/// displacements of the slot: a serve on an exploration walk and a rotation clear each bump it
/// (`displace`). A probe walk reads both when it starts, and its serve records its peer only
/// while the generation it read is still current ([`PrimaryNetworkHandle::record_sync_served`]),
/// so a walk that started under the old holder, or before the rotation, cannot put the old
/// holder back after it was displaced.
#[derive(Clone, Copy, Debug, Default)]
struct SyncPreference {
    /// The last peer that served at the target rate, if any.
    peer: Option<BlsPublicKey>,
    /// Bumped by every exploration serve and every rotation clear.
    generation: u64,
}

impl SyncPreference {
    /// Move the slot to `peer` and fence every walk that started under the old holder.
    fn displace(&mut self, peer: Option<BlsPublicKey>) {
        self.peer = peer;
        self.generation = self.generation.wrapping_add(1);
    }
}

/// What this node knows about the speed of its own sync link (GHSA-h352-9822-hjqg): when a peer
/// last served it at the target rate, and until when the walks read every peer at the floor.
#[derive(Debug, Default)]
struct LinkSpeed {
    /// When a peer last served a full pack, a partial pack or a verified consensus output at the
    /// target rate ([`SyncServeSpeed::Target`]). It shows that the link can carry the target.
    last_target_serve: Option<tokio::time::Instant>,
    /// The floor-only verdict: until this instant the walks plan every peer at the floor and
    /// read nothing at the target. `None` when no verdict holds.
    floor_only_until: Option<tokio::time::Instant>,
}

impl LinkSpeed {
    /// Whether the floor-only verdict holds at `now`.
    fn floor_only(&self, now: tokio::time::Instant) -> bool {
        self.floor_only_until.is_some_and(|until| now < until)
    }

    /// Record a serve at the target rate at `now`. The serve shows that the link can carry the
    /// target, so a floor-only verdict ends at once.
    fn note_target_serve(&mut self, now: tokio::time::Instant) {
        self.last_target_serve = Some(now);
        self.floor_only_until = None;
    }

    /// Conclude from the staked target cuts of one walk that the link is below the target, and
    /// set the floor-only verdict until `FLOOR_ONLY_TTL` after `now`. A serve at the target
    /// inside `FLOOR_ONLY_EVIDENCE_WINDOW` before `now` contradicts the cuts, so no verdict is
    /// set. Returns whether the verdict was set.
    fn conclude_below_target(&mut self, now: tokio::time::Instant) -> bool {
        let contradicted = self.last_target_serve.is_some_and(|served| {
            now.saturating_duration_since(served) < FLOOR_ONLY_EVIDENCE_WINDOW
        });
        if !contradicted {
            self.floor_only_until = now.checked_add(FLOOR_ONLY_TTL);
        }
        self.floor_only(now)
    }
}

/// What a probe walk read from the preference slot when it started (#1787), threaded through
/// the `probe_*` functions to [`PrimaryNetworkHandle::record_sync_served`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct ProbeWalk {
    /// The slot generation at walk start; a serve records its peer only while this is current.
    generation: u64,
    /// Whether this is an exploration walk (`exploration_walk`): its target serve takes the slot
    /// unconditionally and bumps the generation.
    explore: bool,
}

/// Primary network specific handle.
#[derive(Clone, Debug)]
pub struct PrimaryNetworkHandle {
    handle: NetworkHandle<Req, Res>,
    /// The genesis chain id, used to namespace gossip topics this handle publishes.
    chain_id: u64,
    /// Per-peer sync-protocol capability for epoch-pack fetch, learned by probing.
    ///
    /// Absent means not yet probed (try the sync protocol); `false` means the peer
    /// did not answer a sync open (a pre-cutover peer that fails negotiation, or one
    /// that negotiated but never `Ack`ed), so it is skipped on later probes this epoch
    /// (full-pack fetch has no legacy fallback); `true` means the peer served (or is
    /// serving) the sync protocol. Cleared each epoch via
    /// [`Self::clear_sync_capability`] so a peer upgraded over the rotation boundary
    /// is re-probed.
    sync_capability: Arc<Mutex<HashMap<BlsPublicKey, bool>>>,
    /// Per-(peer, epoch) marks: a sync probe to the peer for that fetched epoch failed, timed
    /// out, was cut by the reader, or served below the target rate ([`SyncServeSpeed::Slow`]).
    ///
    /// The probe walks shuffle their candidate peers, move every peer marked for the epoch
    /// being fetched to the BACK (`order_probe_peers`), and read a marked peer at the floor
    /// (`probe_bound`): a peer that failed once for an epoch is probed after every fresh peer
    /// (de-prioritised, not skipped) on the retries for that epoch, so a drip or slow peer, or
    /// a Byzantine peer in stable `HashMap` order, cannot stall the front of every attempt.
    ///
    /// A mark is keyed by the peer AND the fetched epoch (#1787), so a walk on another epoch
    /// never overwrites or clears it: a peer slow on epoch 3 stays at the floor for epoch 3
    /// while it is read at the target for epoch 4. The set is cleared at rotation by
    /// [`Self::clear_sync_capability`], so it holds at most one mark per peer for each epoch
    /// probed within one node epoch.
    epoch_sync_failed: Arc<Mutex<HashSet<(BlsPublicKey, Epoch)>>>,
    /// The (peer, epoch) pairs where the peer answered `Busy` to a probe for that epoch, with
    /// when the answer came ([`BusyAnswer`], GHSA-2fh9-q846-r7vw). `order_probe_peers` sorts a
    /// prompt answer after every fresh peer and before every failure-marked peer, and a late one
    /// with the failure-marked peers. Neither is a failure mark: `probe_bound` and the
    /// preference ignore this map. A serve at the target clears the pair and rotation clears the
    /// map, so it holds at most one entry per peer for each epoch probed in one node epoch, like
    /// `epoch_sync_failed`.
    epoch_sync_busy: Arc<Mutex<HashMap<(BlsPublicKey, Epoch), BusyAnswer>>>,
    /// The probe-first preference ([`SyncPreference`]): the last peer that served a full pack, a
    /// partial pack or a verified consensus output at the target rate, behind a generation
    /// fence.
    ///
    /// The probe walks try this peer first unless it is marked for the epoch being fetched, so
    /// the header-by-header output walk returns to the peer that just served instead of
    /// reshuffling across the whole peer set for every number. Set only by a pack import that
    /// returned `Ok` or by a hash-verified output, never by a failed or unanswered probe, and
    /// only by a serve at the target rate ([`SyncServeSpeed::Target`]): a floor-rate serve
    /// never sets it, so the preference cannot be captured by a slow peer.
    ///
    /// A hold is bounded (#1787): every `SYNC_PREFERENCE_EXPLORE_EVERY`-th walk probes the
    /// holder last (`exploration_walk`), so a holder that serves at exactly the target is
    /// displaced by the first other peer that serves that walk at the target, and
    /// [`Self::clear_sync_capability`] drops it at rotation. Each displacement and each
    /// rotation bumps the slot's generation, and a serve records its peer only while the
    /// generation its walk read at its start is still current
    /// ([`Self::record_sync_served`]), so a walk that started under the old holder, or before
    /// the rotation, cannot put the old holder back.
    last_sync_server: Arc<Mutex<SyncPreference>>,
    /// Count of the probe walks started on this handle and its clones: the counter behind
    /// `exploration_walk` (#1787).
    probe_walks: Arc<AtomicU64>,
    /// The speed of this node's own link ([`LinkSpeed`], Gap 4 of #1787): the last serve at the
    /// target rate and the floor-only verdict.
    ///
    /// One probe walk that sees `LINK_BELOW_TARGET_CUTS` distinct staked peers cut at the target
    /// sets the verdict for `FLOOR_ONLY_TTL`, unless a peer served at the target inside
    /// `FLOOR_ONLY_EVIDENCE_WINDOW` (GHSA-h352-9822-hjqg). While it holds,
    /// `walk_with_floor_fallback` plans every peer at the floor and reads nothing at the target.
    /// A serve at the target ends it ([`Self::record_sync_served`]), and so does rotation
    /// ([`Self::clear_sync_capability`]).
    link_speed: Arc<Mutex<LinkSpeed>>,
    /// The staked identities: the keys of the current and the next committee.
    ///
    /// `PrimaryNetwork::new` sets it at each epoch, from the same keys that give a requester the
    /// committee tier (`ReservedPeers`). Only a target cut of a peer in this set counts toward
    /// `LINK_BELOW_TARGET_CUTS`, so identities that are not staked cannot set the floor-only
    /// verdict (GHSA-h352-9822-hjqg). It is empty until the first set, so no cut counts.
    staked_peers: Arc<Mutex<HashSet<BlsPublicKey>>>,
    /// The tier that a responder's admission gives this node as a requester ([`PeerTier`]).
    ///
    /// `PrimaryNetwork::new` sets it at each epoch from this node's own BLS key and the current
    /// and next committee keys, the rule a responder applies (`ReservedPeers::tier`). A
    /// `Committee` requester probes again at the floor, in the same walk, a peer that the walk
    /// cut at the target. A `Public` requester does not, because the responder's hold budget
    /// refuses that probe (`walk_with_floor_fallback`). The default is `Committee`, which keeps
    /// the same-walk re-probe.
    requester_tier: Arc<Mutex<PeerTier>>,
}

// Test-only conversion that defaults the chain id to 0. Gated to tests so the only
// way to build a production handle is `new`, with the genesis chain id supplied
// explicitly: a 0 here would publish on the `-0` topic suffix while validators read
// the real id, a silent gossip mismatch.
#[cfg(test)]
impl From<NetworkHandle<Req, Res>> for PrimaryNetworkHandle {
    fn from(handle: NetworkHandle<Req, Res>) -> Self {
        Self {
            handle,
            chain_id: 0,
            sync_capability: Arc::new(Mutex::new(HashMap::new())),
            epoch_sync_failed: Arc::new(Mutex::new(HashSet::new())),
            epoch_sync_busy: Arc::new(Mutex::new(HashMap::new())),
            last_sync_server: Arc::new(Mutex::new(SyncPreference::default())),
            probe_walks: Arc::new(AtomicU64::new(0)),
            link_speed: Arc::new(Mutex::new(LinkSpeed::default())),
            staked_peers: Arc::new(Mutex::new(HashSet::new())),
            requester_tier: Arc::new(Mutex::new(PeerTier::Committee)),
        }
    }
}

impl PrimaryNetworkHandle {
    /// Create a new instance of Self.
    pub fn new(handle: NetworkHandle<Req, Res>, chain_id: u64) -> Self {
        Self {
            handle,
            chain_id,
            sync_capability: Arc::new(Mutex::new(HashMap::new())),
            epoch_sync_failed: Arc::new(Mutex::new(HashSet::new())),
            epoch_sync_busy: Arc::new(Mutex::new(HashMap::new())),
            last_sync_server: Arc::new(Mutex::new(SyncPreference::default())),
            probe_walks: Arc::new(AtomicU64::new(0)),
            link_speed: Arc::new(Mutex::new(LinkSpeed::default())),
            staked_peers: Arc::new(Mutex::new(HashSet::new())),
            requester_tier: Arc::new(Mutex::new(PeerTier::Committee)),
        }
    }

    //// Convenience method for creating a new Self for tests.
    pub fn new_for_test(sender: mpsc::Sender<NetworkCommand<Req, Res>>) -> Self {
        Self {
            handle: NetworkHandle::new(sender),
            chain_id: 0,
            sync_capability: Arc::new(Mutex::new(HashMap::new())),
            epoch_sync_failed: Arc::new(Mutex::new(HashSet::new())),
            epoch_sync_busy: Arc::new(Mutex::new(HashMap::new())),
            last_sync_server: Arc::new(Mutex::new(SyncPreference::default())),
            probe_walks: Arc::new(AtomicU64::new(0)),
            link_speed: Arc::new(Mutex::new(LinkSpeed::default())),
            staked_peers: Arc::new(Mutex::new(HashSet::new())),
            requester_tier: Arc::new(Mutex::new(PeerTier::Committee)),
        }
    }

    /// Set the tier that a responder's admission gives this node as a requester
    /// (`requester_tier`). `PrimaryNetwork::new` calls it at each epoch.
    pub(crate) fn set_requester_tier(&self, tier: PeerTier) {
        *self.requester_tier.lock() = tier;
    }

    /// The tier that a responder's admission gives this node as a requester (`requester_tier`).
    fn requester_tier(&self) -> PeerTier {
        *self.requester_tier.lock()
    }

    /// Set the staked identities, the keys of the current and the next committee
    /// (`staked_peers`). `PrimaryNetwork::new` calls it at each epoch.
    pub(crate) fn set_staked_peers(&self, peers: HashSet<BlsPublicKey>) {
        *self.staked_peers.lock() = peers;
    }

    /// Whether `peer` is a staked identity (`staked_peers`), so its target cut counts toward
    /// `LINK_BELOW_TARGET_CUTS`.
    fn is_staked(&self, peer: &BlsPublicKey) -> bool {
        self.staked_peers.lock().contains(peer)
    }

    /// The deadline of an epoch-pack transfer from `peer` into this node's import:
    /// [`EPOCH_PACK_TRANSFER_DEADLINE`] when this node is a public-tier requester
    /// (`requester_tier`) or `peer` is not staked (`staked_peers`), and `None` for a
    /// committee-tier requester served by a staked peer, which keeps no length bound.
    fn epoch_pack_transfer_deadline(&self, peer: &BlsPublicKey) -> Option<Duration> {
        let trusted = self.requester_tier() == PeerTier::Committee && self.is_staked(peer);
        (!trusted).then_some(EPOCH_PACK_TRANSFER_DEADLINE)
    }

    /// Whether the floor-only verdict holds now (`link_speed`), so the walks read every peer at
    /// the floor.
    fn floor_only(&self) -> bool {
        self.link_speed.lock().floor_only(tokio::time::Instant::now())
    }

    /// Clear the per-peer epoch-pack sync-capability cache, the per-(peer, epoch) failure and
    /// busy marks, the probe-first preference and the floor-only verdict.
    ///
    /// Called at each epoch boundary: committees rotate and binaries are upgraded there, so a
    /// peer that did not answer the sync protocol last epoch is re-probed for it this epoch.
    /// The preference is dropped at rotation too, and the slot's generation is bumped
    /// (`SyncPreference::displace`), so a serve in flight at the clear, whose walk read the old
    /// generation when it started, does not re-install its peer in the new epoch (#1787).
    /// Within the epoch the holder-last exploration order (`exploration_walk`) displaces a
    /// holder that serves at exactly the target rate. The floor-only verdict (`link_speed`) ends,
    /// so the new epoch's walks read fresh peers at the target again until two distinct staked
    /// peers are cut at the target in one walk. The last serve at the target is kept: it is
    /// evidence about this node's link, not about the epoch.
    pub fn clear_sync_capability(&self) {
        self.sync_capability.lock().clear();
        self.epoch_sync_failed.lock().clear();
        self.epoch_sync_busy.lock().clear();
        self.last_sync_server.lock().displace(None);
        self.link_speed.lock().floor_only_until = None;
    }

    /// Record that `peer` served a full pack, a partial pack or a verified consensus output for
    /// `epoch` at the target rate ([`SyncServeSpeed::Target`]) on `walk`.
    ///
    /// The peer is cached sync-capable and its mark for `epoch` is cleared so a peer that
    /// recovered is no longer de-prioritised for that epoch (a mark for another epoch stays,
    /// #1787). The probe-first preference is fenced by the slot's generation
    /// ([`SyncPreference`]): a serve on an exploration walk takes the slot and bumps the
    /// generation, which fences every walk that started under the old holder; a serve on any
    /// other walk takes the slot only while the generation the walk read at its start is still
    /// current, so a walk older than the last displacement or rotation cannot put its peer
    /// back. The preference lasts until another peer takes it, until `peer` fails a probe
    /// (`forget_sync_server`), or until rotation (`clear_sync_capability`), so a peer that
    /// served once and then stalls does not stay at the front of every later walk.
    ///
    /// The serve shows that this node's link carries the target, so it ends a floor-only verdict
    /// and blocks a new one for `FLOOR_ONLY_EVIDENCE_WINDOW` ([`LinkSpeed`], GHSA-h352-9822-hjqg).
    pub(crate) fn record_sync_served(&self, peer: BlsPublicKey, epoch: Epoch, walk: ProbeWalk) {
        self.sync_capability.lock().insert(peer, true);
        self.epoch_sync_failed.lock().remove(&(peer, epoch));
        self.epoch_sync_busy.lock().remove(&(peer, epoch));
        self.link_speed.lock().note_target_serve(tokio::time::Instant::now());
        let mut preference = self.last_sync_server.lock();
        if walk.explore {
            preference.displace(Some(peer));
        } else if preference.generation == walk.generation {
            preference.peer = Some(peer);
        }
    }

    /// Record that `peer` served a valid pack or a verified output for `epoch`, but below the
    /// target rate ([`SyncServeSpeed::Slow`]).
    ///
    /// The peer stays sync-capable, is marked for `epoch` so it sorts behind every fresh peer
    /// and is read at the floor for the rest of the epoch (`order_probe_peers`,
    /// `probe_bound`), and never holds or keeps the probe-first preference, so a peer that
    /// serves at the floor cannot capture the walk (GHSA-8fj9-xc3h-gmxm). The bookkeeping is
    /// that of `mark_sync_failed`.
    pub(crate) fn record_sync_served_slowly(&self, peer: BlsPublicKey, epoch: Epoch) {
        self.mark_sync_failed(peer, epoch);
    }

    /// Record that a sync exchange with `peer` for `epoch` failed after the peer answered the
    /// protocol (#1787).
    ///
    /// The peer stays sync-capable, is marked for `epoch` so later walks for that epoch probe
    /// it last and at the floor, and loses the probe-first preference (`forget_sync_server`).
    pub(crate) fn mark_sync_failed(&self, peer: BlsPublicKey, epoch: Epoch) {
        self.sync_capability.lock().insert(peer, true);
        self.epoch_sync_failed.lock().insert((peer, epoch));
        self.forget_sync_server(peer);
    }

    /// Record that `peer` answered `Busy` to a probe for `epoch`, and when ([`BusyAnswer`],
    /// GHSA-2fh9-q846-r7vw).
    ///
    /// A `Busy` is not a failure, so the peer keeps its capability, its preference and its rate
    /// bound. It sorts after every fresh peer on the later walks of `epoch`
    /// (`order_probe_peers`), and with the failure-marked peers when the answer was late. The
    /// worse answer is kept: an attacker that alternates late and prompt answers would otherwise
    /// regain the prompt rank on every other walk. A prompt `Busy` still costs a walk its open,
    /// a request write that the peer can stall for up to `SYNC_REQUEST_WRITE_TIMEOUT`, and up to
    /// `SYNC_BUSY_DENY_WINDOW`.
    pub(crate) fn mark_sync_busy(&self, peer: BlsPublicKey, epoch: Epoch, answer: BusyAnswer) {
        self.epoch_sync_busy
            .lock()
            .entry((peer, epoch))
            .and_modify(|kept| *kept = (*kept).max(answer))
            .or_insert(answer);
    }

    /// The rate bound a probe of `peer` for `epoch` reads at (#1787): the floor when `peer` is
    /// marked for `epoch`, the target otherwise. A mark for another epoch does not lower it.
    pub(crate) fn probe_bound(&self, peer: BlsPublicKey, epoch: Epoch) -> SyncRateBound {
        SyncRateBound::for_probe(self.epoch_sync_failed.lock().contains(&(peer, epoch)))
    }

    /// Count one probe walk and report whether it is an exploration walk (#1787): the last
    /// walk of every run of `SYNC_PREFERENCE_EXPLORE_EVERY` probes the holder of the probe-first
    /// preference last in `order_probe_peers`, and its target serve takes the slot and bumps
    /// the generation (`record_sync_served`).
    pub(crate) fn exploration_walk(&self) -> bool {
        self.probe_walks.fetch_add(1, Ordering::Relaxed) % SYNC_PREFERENCE_EXPLORE_EVERY
            == SYNC_PREFERENCE_EXPLORE_EVERY - 1
    }

    /// Forget `peer` as the preferred sync server when it is the one on record. Every probe of
    /// `peer` that does not serve calls this, so a peer that served once and then stalls or fails
    /// does not stay at the front of every later walk. The slot's generation is NOT bumped: a
    /// walk whose preferred peer failed its probe stays current, so it can still record the
    /// next peer that serves it (#1787).
    fn forget_sync_server(&self, peer: BlsPublicKey) {
        let mut preference = self.last_sync_server.lock();
        preference.peer = preference.peer.filter(|recorded| *recorded != peer);
    }

    /// Whether `peer` is cached as not speaking the sync protocol this epoch
    /// (`sync_capability` holds `false`), so the probe walks skip it.
    fn is_known_unsyncable(&self, peer: &BlsPublicKey) -> bool {
        self.sync_capability.lock().get(peer) == Some(&false)
    }

    /// Return a reference to the inner handle.
    pub fn inner_handle(&self) -> &NetworkHandle<PrimaryRequest, PrimaryResponse> {
        &self.handle
    }

    /// Publish a certificate to the consensus network.
    pub async fn publish_certificate(&self, certificate: Certificate) -> NetworkResult<()> {
        let data = encode(&PrimaryGossip::Certificate(Box::new(certificate)));
        self.handle.publish(tn_config::LibP2pConfig::primary_topic(self.chain_id), data).await?;
        Ok(())
    }

    /// Publish a consensus block number and hash of the header.
    #[allow(clippy::too_many_arguments)]
    pub async fn publish_consensus(
        &self,
        epoch: Epoch,
        round: Round,
        consensus_block_num: u64,
        consensus_header_hash: ConsensusHeaderDigest,
        key: BlsPublicKey,
        signature: BlsSignature,
    ) -> NetworkResult<()> {
        let data = encode(&PrimaryGossip::Consensus(Box::new(ConsensusResult {
            epoch,
            round,
            number: consensus_block_num,
            hash: consensus_header_hash,
            validator: key,
            signature,
        })));
        self.handle
            .publish(tn_config::LibP2pConfig::consensus_output_topic(self.chain_id), data)
            .await?;
        Ok(())
    }

    /// Publish a certificate to the consensus network.
    pub async fn publish_epoch_vote(&self, vote: EpochVote) -> NetworkResult<()> {
        let data = encode(&PrimaryGossip::EpochVote(Box::new(vote)));
        self.handle.publish(tn_config::LibP2pConfig::epoch_vote_topic(self.chain_id), data).await?;
        Ok(())
    }

    /// Request a vote for header from the peer.
    /// Can return a response of Vote or MissingParents, other responses will be an error.
    pub async fn request_vote(
        &self,
        peer: BlsPublicKey,
        header: Header,
        parents: Vec<Certificate>,
    ) -> NetworkResult<RequestVoteResult> {
        let header = Arc::new(header);
        let request = PrimaryRequest::Vote { header: header.clone(), parents: parents.clone() };
        let res = self.handle.send_request(request, peer).await?;
        let mut res = res.await??.result;
        let mut tries = 0;
        while let PrimaryResponse::RecoverableError(PrimaryRPCError(s)) = res {
            debug!(
                target: "primary::network",
                %peer,
                error = %clip_peer_error(s),
                "recoverable vote error, retrying"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
            let request = PrimaryRequest::Vote { header: header.clone(), parents: parents.clone() };
            let res_raw = self.handle.send_request(request, peer).await?;
            res = res_raw.await??.result;
            tries += 1;
            if tries > 5 {
                break;
            }
        }
        match res {
            PrimaryResponse::Vote(vote) => Ok(RequestVoteResult::Vote(vote)),
            // still recoverable after the retries above: report it as retryable so the caller
            // backs off and asks again rather than giving up on this peer for the header
            PrimaryResponse::RecoverableError(PrimaryRPCError(s)) => {
                Err(NetworkError::RPCRetryable(clip_peer_error(s)))
            }
            PrimaryResponse::Error(PrimaryRPCError(s)) => {
                Err(NetworkError::RPCError(clip_peer_error(s)))
            }
            PrimaryResponse::MissingParents(parents) => {
                Ok(RequestVoteResult::MissingParents(parents))
            }
            PrimaryResponse::EpochRecord { .. } => Err(NetworkError::RPCError(
                "Got wrong response, not a vote is epoch record!".to_string(),
            )),
            PrimaryResponse::PeerExchange { .. } => Err(NetworkError::RPCError(
                "Got wrong response, not a vote is peer exchange!".to_string(),
            )),
        }
    }

    /// Fetch missing certificates from `peer` over the typed sync protocol.
    ///
    /// Item 7 (#739) cut the certificate fetch fully over to `/tn-primary-sync`: there is
    /// no legacy request-response fallback. The exchange opens a stream, writes the
    /// request in the opening frame, reads the `Ack`, and reassembles the streamed
    /// certificate `Data` frames; any failure (negotiation, shed, transport, or protocol)
    /// returns an error so the staggered fan-out tries the next peer. The exchange is
    /// penalty-exempt, and cancelling this future (the fan-out's cancel-on-first-success)
    /// drops the in-flight substream, resetting it. The returned certificates are
    /// unverified; the caller validates them.
    pub async fn fetch_certificates(
        &self,
        peer: BlsPublicKey,
        request: MissingCertificatesRequest,
    ) -> NetworkResult<Vec<Certificate>> {
        // open the sync stream, flattening the command-channel and stream-open results. A
        // peer that does not advertise the protocol surfaces an error here; with no
        // fallback it is simply a failed peer and the fan-out moves on.
        let mut stream = self.handle.open_stream(peer).await.and_then(|s| s)?;

        // write the request in the opening frame, bounded by `SYNC_REQUEST_WRITE_TIMEOUT` so a
        // peer that grants no receive credit cannot hold this fetch pending for the life of
        // the connection (a cut write is a failed peer and the fan-out moves on)
        let request_frame = SyncFrame::Req(PrimarySyncRequest::MissingCertificates {
            exclusive_lower_bound: request.exclusive_lower_bound,
            skip_rounds: request.skip_rounds.clone(),
        });
        write_sync_request(&mut stream, &request_frame, MAX_SYNC_REQUEST_FRAME_SIZE)
            .await
            .map_err(|e| {
                NetworkError::RPCRetryable(format!(
                    "failed to write missing certificates sync request frame: {e}"
                ))
            })?;

        // read the responder's first frame, bounded by the ack timeout
        let (mut decode_buffer, mut decompress_buffer) = (Vec::new(), Vec::new());
        let first = tokio::time::timeout(
            SYNC_ACK_TIMEOUT,
            read_frame::<_, PrimarySyncRequest>(
                &mut stream,
                &mut decode_buffer,
                &mut decompress_buffer,
                sync_codec::MAX_SYNC_CERT_FRAME_SIZE,
            ),
        )
        .await
        .map_err(|_elapsed| {
            NetworkError::RPCRetryable(
                "timed out awaiting missing certificates sync ack".to_string(),
            )
        })?
        .map_err(|e| {
            NetworkError::RPCRetryable(format!(
                "failed to read missing certificates sync ack frame: {e}"
            ))
        })?;

        match first {
            // accepted: reassemble the streamed certificate `Data` frames under an overall
            // read timeout (on top of the per-frame timeout) so a peer that `Ack`s then
            // drips frames cannot pin the read loop and its substream
            SyncFrame::Ack => tokio::time::timeout(
                MISSING_CERTS_RESPONSE_TIMEOUT,
                sync_codec::read_sync_certificates(&mut stream),
            )
            .await
            .map_err(|_elapsed| {
                NetworkError::RPCRetryable(
                    "timed out reading missing certificates over sync stream".to_string(),
                )
            })?
            .map_err(|e| {
                NetworkError::RPCError(format!(
                    "failed to read missing certificates over sync stream: {e}"
                ))
            }),
            // the responder is serving this key or the key's hold budget is spent: the server is
            // healthy, so log at DEBUG only and let the fan-out try another peer, with no mark
            SyncFrame::Deny(DenyReason::Busy) => {
                debug!(
                    target: "primary::network",
                    %peer,
                    "peer is busy, missing certificates sync request denied"
                );
                Err(NetworkError::RPCRetryable(
                    "missing certificates sync request denied: the server is busy".to_string(),
                ))
            }
            // the responder is shedding load or cannot serve the request: try another peer
            SyncFrame::Deny(reason @ (DenyReason::AtCapacity | DenyReason::Unavailable)) => {
                Err(NetworkError::RPCRetryable(format!(
                    "peer denied missing certificates sync request: {reason:?}"
                )))
            }
            SyncFrame::Err(err) => Err(NetworkError::RPCError(format!(
                "peer aborted missing certificates sync exchange: {err:?}"
            ))),
            // a well-behaved responder never opens with these
            SyncFrame::Req(_) | SyncFrame::Data(_) | SyncFrame::End => Err(
                NetworkError::ProtocolError("unexpected opening sync frame from peer".to_string()),
            ),
        }
    }

    /// Fetch, decode, and header-hash-verify the consensus output for `number` from any
    /// connected peer over the typed `/tn-primary-sync` protocol.
    ///
    /// `expected_hash` is the already-verified header digest for `number` (from validated
    /// gossip or a verified descendant's `parent_hash`); `consensus_chain` supplies the epoch
    /// committee. The v1 pack is header-first, so each per-peer exchange stream-decodes the
    /// reassembled bytes and checks the header digest against `expected_hash` BEFORE buffering
    /// any batch — bounding the unverified buffer to a single header record and returning only
    /// a verified [`ConsensusOutput`]. Probes every connected peer not cached unsyncable, one at a
    /// time, and returns the first VERIFIED output, otherwise `Err` (the caller retries).
    /// The open is lazy, so a successful open proves nothing: the first read carries the
    /// capability signal (`tn_network_libp2p::is_unsupported_protocol`), and a peer is cached
    /// `true` once its first sync frame decodes. A peer that rejects the protocol, or closes or
    /// resets the stream, within `SYNC_BUSY_DENY_WINDOW` is NOT cached (an ambiguous
    /// `Unsupported`; see `ConsensusOutputAttempt`); a later one, or one that sends no first
    /// frame within `SYNC_ACK_TIMEOUT`, is marked for the epoch. A peer that streams a well-formed
    /// but wrong-hash output is penalized (Severe) and skipped, so the probe falls through to
    /// the next peer instead of wedging the caller's retry loop.
    pub async fn request_consensus_output(
        &self,
        number: u64,
        consensus_chain: &ConsensusChain,
        expected_hash: ConsensusHeaderDigest,
    ) -> NetworkResult<ConsensusOutput> {
        let peers = self.handle.connected_peers().await?;
        let epoch = consensus_chain.epochs().number_to_epoch(number);
        if !consensus_chain.contains_decode_epoch(epoch).await {
            // We do not have a pack file for epoch and will not be able to decode so bail now.
            // This should never happen, normally we would downloading consensus for the current
            // pack file, anything else will not be savable and would not make sense.
            // This check will just short circuit early if in an invalid state vs loop
            // over peers continually.
            return Err(NetworkError::RPCError(
                "we do not contain a pack file to decode this consensus output".to_string(),
            ));
        }
        // Resolve the committee-selecting epoch once and bundle the request so every probe hop
        // carries the chain and the verified hash needed to stream-decode + verify in place.
        let request = ConsensusOutputSyncRequest { number, epoch, expected_hash, consensus_chain };
        // Shuffle, put the last peer that served first, or last on an exploration walk
        // (`exploration_walk`), and put the peers marked for this epoch last (same ordering as
        // the full-pack path, `order_probe_peers`). `walk_with_floor_fallback` then probes one
        // peer at a time, each at its own bound (a marked peer at the floor, a fresh one at the
        // target, every peer at the floor once a walk of this node epoch found this node's own
        // link below the target), stops at the first VERIFIED output, and probes the peers the
        // first pass cut at the target again at the floor (#1787). A peer that does not serve
        // loses the preference (`forget_sync_server`), and every probe's opening write is
        // bounded by `SYNC_REQUEST_WRITE_TIMEOUT`. The preference and its generation are read
        // in one statement, whose guard drops before any await, and the failure set's guard
        // drops at the end of the ordering statement, before any probe.
        let SyncPreference { peer: preferred, generation } = *self.last_sync_server.lock();
        let walk = ProbeWalk { generation, explore: self.exploration_walk() };
        let peers = order_probe_peers(
            peers,
            &self.epoch_sync_failed.lock(),
            &self.epoch_sync_busy.lock(),
            epoch,
            preferred,
            walk.explore,
            &mut rand::rng(),
        );
        self.walk_with_floor_fallback(peers, epoch, move |peer, bound| {
            self.probe_consensus_output(peer, request, bound, walk)
        })
        .await
        .ok_or_else(|| {
            NetworkError::RPCError(
                "no peer served the consensus output over the sync protocol".to_string(),
            )
        })
    }

    /// Probe `peer` once for the consensus output `request` names, reading it at `bound`, and
    /// classify the exchange for `walk_probes` (#1787, `settle_consensus_output_probe`).
    async fn probe_consensus_output(
        &self,
        peer: BlsPublicKey,
        request: ConsensusOutputSyncRequest<'_>,
        bound: SyncRateBound,
        walk: ProbeWalk,
    ) -> ProbeVerdict<ConsensusOutput> {
        let ConsensusOutputSyncRequest { number, epoch, .. } = request;
        let meter = SyncServeMeter::default();
        let started = tokio::time::Instant::now();
        let attempt =
            self.sync_consensus_output_from_peer(peer, request, bound, meter.clone()).await;
        self.settle_consensus_output_probe(
            peer,
            (number, epoch),
            walk,
            attempt,
            &meter,
            started.elapsed(),
        )
    }

    /// Classify one finished consensus-output exchange against `peer` for `walk_probes`, and
    /// record what the exchange shows about the peer (`probe_consensus_output`).
    ///
    /// `target` holds the requested number and its epoch; `meter` and `elapsed` measure the
    /// exchange. A serve records the peer by its measured speed for the epoch on `walk`
    /// (`record_sync_served` or `record_sync_served_slowly`) and is `Served`. A peer that
    /// rejected or closed the stream within `SYNC_BUSY_DENY_WINDOW` is NOT cached (an ambiguous
    /// `Unsupported`; see `ConsensusOutputAttempt`) and is `Missed`. A `Busy` is `Missed` with
    /// no failure mark, so the peer keeps its preference, but the peer is marked busy for the
    /// epoch with when it answered (`mark_sync_busy`). A failed exchange, which includes a first
    /// frame that never comes and a late rejection, close or reset (`late_no_answer`), marks
    /// the peer for the epoch (`mark_sync_failed`) and is `CutAtTarget` when the reader cut the
    /// peer for falling below the target bound, else `Missed`.
    fn settle_consensus_output_probe(
        &self,
        peer: BlsPublicKey,
        target: (u64, Epoch),
        walk: ProbeWalk,
        attempt: ConsensusOutputAttempt,
        meter: &SyncServeMeter,
        elapsed: Duration,
    ) -> ProbeVerdict<ConsensusOutput> {
        let (number, epoch) = target;
        match attempt {
            ConsensusOutputAttempt::Fetched(output) => {
                let speed = meter.speed(elapsed);
                match speed {
                    SyncServeSpeed::Target => self.record_sync_served(peer, epoch, walk),
                    SyncServeSpeed::Slow => self.record_sync_served_slowly(peer, epoch),
                }
                debug!(
                    target: "primary::network",
                    %peer,
                    number,
                    bytes = meter.bytes(),
                    elapsed_ms = elapsed.as_millis(),
                    ?speed,
                    "fetched verified consensus output over sync protocol"
                );
                ProbeVerdict::Served(output)
            }
            ConsensusOutputAttempt::Unsupported => {
                // Ambiguous: the peer may serve full epoch packs but not decode
                // this newer `ConsensusOutput` variant, so do NOT cache `false`
                // and hide it from the full-pack path. It did not serve, so it
                // loses the probe-first preference if it held it.
                self.forget_sync_server(peer);
                debug!(
                    target: "primary::network",
                    %peer,
                    number,
                    "peer did not answer consensus output sync; skipping this probe"
                );
                ProbeVerdict::Missed
            }
            ConsensusOutputAttempt::Busy(answer) => {
                // the peer is serving this key or its hold budget is spent: retry later. No
                // failure mark; the preference and the capability stay as they are, but later
                // walks of this epoch probe it after every fresh peer, and a late answer with the
                // failure-marked peers
                self.mark_sync_busy(peer, epoch, answer);
                debug!(
                    target: "primary::network",
                    %peer,
                    number,
                    ?answer,
                    "sync server busy, retry later; skipping this probe"
                );
                ProbeVerdict::Missed
            }
            ConsensusOutputAttempt::Failed(e) => {
                // the peer speaks sync but this exchange failed; keep it
                // sync-capable, mark it for this epoch, drop its probe-first
                // preference, and try the next peer
                self.mark_sync_failed(peer, epoch);
                warn!(
                    target: "primary::network",
                    %peer,
                    number,
                    ?e,
                    "consensus output sync exchange failed; trying next peer"
                );
                if meter.cut_at_target() {
                    ProbeVerdict::CutAtTarget
                } else {
                    ProbeVerdict::Missed
                }
            }
        }
    }

    /// Walk `plan` one peer at a time, reading each peer at its planned bound, and stop at the
    /// first peer that serves, so no peer past it is probed, or at the second distinct staked
    /// peer (`is_staked`) the reader cuts at the target (`LINK_BELOW_TARGET_CUTS`), so no further
    /// peer is read at a bound this node's own link cannot meet (#1787). A cut of a peer that is
    /// not staked never counts (GHSA-h352-9822-hjqg).
    ///
    /// A peer cached unsyncable (`is_known_unsyncable`) is skipped. The check runs as the walk
    /// reaches the peer, so a peer that an earlier probe in the same walk cached unsyncable is
    /// skipped too. Returns the served value, the peers the reader cut at the target in probe
    /// order, or, after the second staked cut, those peers plus the peers of the plan not yet
    /// probed.
    async fn walk_probes<T, F, Fut>(
        &self,
        plan: Vec<(BlsPublicKey, SyncRateBound)>,
        probe: F,
    ) -> WalkOutcome<T>
    where
        F: Fn(BlsPublicKey, SyncRateBound) -> Fut,
        Fut: Future<Output = ProbeVerdict<T>>,
    {
        let walked = futures::stream::iter(plan.iter().copied().enumerate())
            .filter(|(_, (peer, _))| futures::future::ready(!self.is_known_unsyncable(peer)))
            .then(|(index, (peer, bound))| {
                probe(peer, bound).map(move |verdict| match verdict {
                    ProbeVerdict::Served(served) => Err(WalkStop::Served(served)),
                    ProbeVerdict::CutAtTarget => Ok((index, Some(peer))),
                    ProbeVerdict::Missed => Ok((index, None)),
                })
            })
            // `Err` short-circuits the fold: a serve, so no peer past it is probed, or the
            // second distinct staked peer cut at the target, so the rest of the plan is left for a
            // floor pass. `Ok` carries the peers cut at the target so far, in probe order.
            .try_fold(Vec::new(), |cut: Vec<BlsPublicKey>, (index, cut_peer)| {
                let cut_at_target: Vec<BlsPublicKey> = cut
                    .into_iter()
                    .filter(|earlier| Some(*earlier) != cut_peer)
                    .chain(cut_peer)
                    .collect();
                // only the cut of a staked peer counts toward the link verdict, so identities
                // that cost nothing cannot stop the target pass (GHSA-h352-9822-hjqg)
                let staked_cuts = cut_at_target.iter().filter(|peer| self.is_staked(peer)).count();
                futures::future::ready(if staked_cuts < LINK_BELOW_TARGET_CUTS {
                    Ok(cut_at_target)
                } else {
                    Err(WalkStop::LinkBelowTarget { cut_at_target, next: index + 1 })
                })
            })
            .await;
        walked.map_or_else(
            |stop| match stop {
                WalkStop::Served(served) => WalkOutcome::Served(served),
                WalkStop::LinkBelowTarget { cut_at_target, next } => {
                    let unprobed = plan.iter().skip(next).map(|(peer, _)| *peer).collect();
                    WalkOutcome::LinkBelowTarget { cut_at_target, unprobed }
                }
            },
            |cut_at_target| WalkOutcome::Unserved { cut_at_target },
        )
    }

    /// Walk `peers` in the given order with a floor retry (#1787).
    ///
    /// Pass 1 reads every peer at its own bound (`probe_bound`: the floor for a peer marked for
    /// `epoch`, the target otherwise). What pass 2 reads depends on the tier that a responder's
    /// admission gives this node (`requester_tier`).
    ///
    /// A `Committee` requester: when no peer serves, pass 2 probes again, at the floor and with
    /// no sleep, the peers that pass 1 cut at the target, so one peer cut at the target costs the
    /// walk one floor retry rather than a failure.
    ///
    /// A `Public` requester: pass 2 does not probe again a peer that this walk cut at the target,
    /// because the responder's hold budget refuses that probe with `Deny(Busy)` for about five
    /// times the cut's hold. The cut peer keeps its (peer, `epoch`) mark, so a later walk reads it
    /// at the floor. One cut with no serve therefore ends the walk with `None`.
    ///
    /// Two distinct staked peers cut at the target in one pass mean this node's own link, not
    /// the peers, is below the target (Gap 4 of #1787): pass 1 stops at the second staked cut
    /// (`LINK_BELOW_TARGET_CUTS`) and the rest of this walk is read at the floor. A cut of a peer
    /// that is not staked never counts, so identities that cost nothing cannot stop the pass
    /// (GHSA-h352-9822-hjqg). The stop sets the floor-only verdict for `FLOOR_ONLY_TTL`, unless
    /// a peer served at the target inside `FLOOR_ONLY_EVIDENCE_WINDOW` (`LinkSpeed`). While the
    /// verdict holds, every walk plans every peer at the floor and reads nothing at the target.
    /// A `Committee` requester reads the peers not yet probed and then the cut peers, so the
    /// peers that just cut it are read last; a `Public` requester reads only the peers not yet
    /// probed. A serve at the target and rotation (`clear_sync_capability`) end the verdict. A
    /// slow requester therefore pays about two target-cut probes, around one `SYNC_RATE_WINDOW`
    /// each, once per `FLOOR_ONLY_TTL`, and syncs at the floor in between. A floor read that
    /// completes at the target speed takes the preference and one that does not is marked slow,
    /// as for any serve (`probe_consensus_output`, `probe_epoch_pack`). Returns the first served
    /// value, or `None` when no pass serves.
    async fn walk_with_floor_fallback<T, F, Fut>(
        &self,
        peers: Vec<BlsPublicKey>,
        epoch: Epoch,
        probe: F,
    ) -> Option<T>
    where
        F: Fn(BlsPublicKey, SyncRateBound) -> Fut,
        Fut: Future<Output = ProbeVerdict<T>>,
    {
        let floor_only = self.floor_only();
        let requester_tier = self.requester_tier();
        let plan = peers
            .into_iter()
            .map(|peer| {
                let bound =
                    if floor_only { SyncRateBound::Floor } else { self.probe_bound(peer, epoch) };
                (peer, bound)
            })
            .collect();
        match self.walk_probes(plan, &probe).await {
            WalkOutcome::Served(served) => Some(served),
            WalkOutcome::Unserved { cut_at_target } if cut_at_target.is_empty() => None,
            WalkOutcome::Unserved { cut_at_target } => match requester_tier {
                PeerTier::Committee => {
                    info!(
                        target: "primary::network",
                        epoch,
                        peers = cut_at_target.len(),
                        "no peer served at the target rate; probing the peers cut at the \
                         target again at the floor"
                    );
                    self.walk_floor_pass(cut_at_target, &probe).await
                }
                PeerTier::Public => {
                    debug!(
                        target: "primary::network",
                        epoch,
                        peers = cut_at_target.len(),
                        "public requester skips the same-walk floor re-probe; the cut peer \
                         keeps its slow mark"
                    );
                    None
                }
            },
            WalkOutcome::LinkBelowTarget { cut_at_target, unprobed } => {
                let verdict =
                    self.link_speed.lock().conclude_below_target(tokio::time::Instant::now());
                info!(
                    target: "primary::network",
                    epoch,
                    cut = cut_at_target.len(),
                    unprobed = unprobed.len(),
                    floor_only = verdict,
                    "two staked peers cut at the target rate in one walk, so this node's link is \
                     below the target; reading the rest of the walk at the floor"
                );
                // the peers not yet probed come first, so the peers that just cut this walk
                // cannot hold the front of its floor pass (GHSA-h352-9822-hjqg)
                let fresh: Vec<BlsPublicKey> =
                    unprobed.into_iter().filter(|peer| !cut_at_target.contains(peer)).collect();
                let rest: Vec<BlsPublicKey> = match requester_tier {
                    PeerTier::Committee => fresh.into_iter().chain(cut_at_target).collect(),
                    PeerTier::Public => {
                        debug!(
                            target: "primary::network",
                            epoch,
                            cut = cut_at_target.len(),
                            "public requester skips the same-walk floor re-probe of the peers \
                             this walk cut; they keep their slow marks"
                        );
                        fresh
                    }
                };
                self.walk_floor_pass(rest, &probe).await
            }
        }
    }

    /// Read `peers` at the floor, in order, and return the first served value (#1787). A floor
    /// pass has nothing left to retry, so any unserved outcome is `None`.
    async fn walk_floor_pass<T, F, Fut>(&self, peers: Vec<BlsPublicKey>, probe: F) -> Option<T>
    where
        F: Fn(BlsPublicKey, SyncRateBound) -> Fut,
        Fut: Future<Output = ProbeVerdict<T>>,
    {
        let plan = peers.into_iter().map(|peer| (peer, SyncRateBound::Floor)).collect();
        match self.walk_probes(plan, probe).await {
            WalkOutcome::Served(served) => Some(served),
            WalkOutcome::Unserved { .. } | WalkOutcome::LinkBelowTarget { .. } => None,
        }
    }

    /// Run one consensus-output sync exchange against `peer`, flattening the classified
    /// outcome into a single [`ConsensusOutputAttempt`].
    ///
    /// `bound` is the rate the reader (`sync_codec::sync_pack_reader`) holds the peer to and
    /// `meter` counts the bytes it delivers, so the walk can judge the serve's rate.
    async fn sync_consensus_output_from_peer(
        &self,
        peer: BlsPublicKey,
        request: ConsensusOutputSyncRequest<'_>,
        bound: SyncRateBound,
        meter: SyncServeMeter,
    ) -> ConsensusOutputAttempt {
        self.try_sync_consensus_output_exchange(peer, request, bound, meter)
            .await
            .map_or_else(|attempt| attempt, ConsensusOutputAttempt::Fetched)
    }

    /// Open a `/tn-primary-sync` stream, write the consensus-output request in the
    /// opening frame, read the `Ack`, then stream-decode and header-hash-verify the output.
    ///
    /// `Err(ConsensusOutputAttempt::Unsupported)` means the peer did not answer the
    /// protocol: it rejected `/tn-primary-sync`, or it closed or reset the stream with no `Ack`
    /// (e.g. a peer that speaks `/tn-primary-sync` but cannot decode the newer
    /// `ConsensusOutput` variant and shut the stream), within `SYNC_BUSY_DENY_WINDOW` of the
    /// request write; the same answer later is `Failed` (`late_no_answer`). The open is lazy and
    /// proves nothing about the peer: a peer without the protocol fails the first read with an
    /// error that `tn_network_libp2p::is_unsupported_protocol` recognises (an open that fails
    /// with `UpgradeFailed` means the same). `Err(ConsensusOutputAttempt::Busy)` means the peer
    /// is serving this key or the key's hold budget is spent, so the caller retries later with
    /// no failure mark; it carries whether the answer came within `SYNC_BUSY_DENY_WINDOW`.
    /// `Err(ConsensusOutputAttempt::Failed(_))` means a transient or
    /// exchange-level error (including a decode/verification failure, which is also
    /// penalized). A transport I/O error during the open (`UpgradeIo`) is transient rather
    /// than a protocol mismatch, so it maps to `Failed`. `Ok` is always a header-hash-verified
    /// output.
    ///
    /// `bound` is the rate the reader (`sync_codec::sync_pack_reader`) holds the peer to and
    /// `meter` counts the bytes it delivers, so the walk can judge the serve's rate.
    async fn try_sync_consensus_output_exchange(
        &self,
        peer: BlsPublicKey,
        request: ConsensusOutputSyncRequest<'_>,
        bound: SyncRateBound,
        meter: SyncServeMeter,
    ) -> Result<ConsensusOutput, ConsensusOutputAttempt> {
        // open the sync stream, flattening the command-channel and stream-open results.
        // The open is lazy: it returns before the peer confirms the protocol, so a successful
        // open proves nothing about the peer and the first read below carries the capability
        // signal. An `UpgradeFailed` here still means the peer lacks the protocol ->
        // Unsupported; a transient upgrade I/O error or any other open error is not proof
        // the peer lacks sync -> try next.
        let stream = self.handle.open_stream(peer).await.and_then(|s| s).map_err(|e| match () {
            () if matches!(e, NetworkError::Stream(StreamError::UpgradeFailed)) => {
                ConsensusOutputAttempt::Unsupported
            }
            () => ConsensusOutputAttempt::Failed(e),
        })?;
        self.consensus_output_exchange_on(stream, peer, request, bound, meter).await
    }

    /// The consensus-output exchange of [`Self::try_sync_consensus_output_exchange`] on an opened
    /// `stream`: write the request, read and classify the first frame, then stream-decode and
    /// verify the output. Generic over the stream so tests can drive it with a scripted
    /// responder; production passes the libp2p stream.
    async fn consensus_output_exchange_on<S>(
        &self,
        mut stream: S,
        peer: BlsPublicKey,
        request: ConsensusOutputSyncRequest<'_>,
        bound: SyncRateBound,
        meter: SyncServeMeter,
    ) -> Result<ConsensusOutput, ConsensusOutputAttempt>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        // write the request in the opening frame, bounded by `SYNC_REQUEST_WRITE_TIMEOUT`.
        // The lazy open sends the protocol proposal with this frame, so a peer without the
        // protocol fails the first read below, not this write. A write failure or a write
        // still pending at the deadline (a peer that grants no receive credit) is transient
        // -> try next.
        let max_frame = sync_codec::MAX_SYNC_PACK_FRAME_SIZE;
        let req_frame =
            SyncFrame::Req(PrimarySyncRequest::ConsensusOutput { number: request.number });
        write_sync_request(&mut stream, &req_frame, max_frame).await.map_err(|e| {
            ConsensusOutputAttempt::Failed(NetworkError::RPCRetryable(format!(
                "failed to write consensus output sync request frame: {e}"
            )))
        })?;
        // the prompt-`Busy` window (`SYNC_BUSY_DENY_WINDOW`) starts once the request is written
        let waiting = tokio::time::Instant::now();

        // read the responder's first frame. This read carries the capability signal: a
        // peer without the protocol fails it with an error that `is_unsupported_protocol`
        // recognises -> Unsupported (no penalty). A timeout (outer `Err`) means no first frame
        // within `SYNC_ACK_TIMEOUT` -> Failed, so the peer is marked for the epoch and sorts
        // last on later walks (GHSA-2fh9-q846-r7vw); it does not only lose the preference. A
        // clean close or a reset on the read (inner `Err`) is the same Unsupported signal; any
        // other read error is transient -> Failed. The rejection, the close and the reset count
        // as a signal only within `SYNC_BUSY_DENY_WINDOW`: later they are Failed like silence
        // (`late_no_answer`), or a peer could hold every probe for most of `SYNC_ACK_TIMEOUT`,
        // then close, and stay unmarked. A decoded frame proves the peer speaks sync.
        let unanswered = |e: &std::io::Error| {
            late_no_answer(waiting.elapsed(), e)
                .map_or(ConsensusOutputAttempt::Unsupported, ConsensusOutputAttempt::Failed)
        };
        let (mut decode_buffer, mut compressed_buffer) = (Vec::new(), Vec::new());
        let first = tokio::time::timeout(
            SYNC_ACK_TIMEOUT,
            read_frame::<_, PrimarySyncRequest>(
                &mut stream,
                &mut decode_buffer,
                &mut compressed_buffer,
                max_frame,
            ),
        )
        .await
        .map_err(|_elapsed| {
            ConsensusOutputAttempt::Failed(NetworkError::RPCRetryable(
                "timed out reading consensus output sync ack frame".to_string(),
            ))
        })?
        .map_err(|e| match () {
            () if tn_network_libp2p::is_unsupported_protocol(&e) => {
                debug!(
                    target: "primary::network",
                    %peer,
                    number = request.number,
                    "peer rejected the sync protocol on the first read"
                );
                unanswered(&e)
            }
            () if matches!(
                e.kind(),
                std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::BrokenPipe
            ) =>
            {
                unanswered(&e)
            }
            () => ConsensusOutputAttempt::Failed(NetworkError::RPCRetryable(format!(
                "failed to read consensus output sync ack frame: {e}"
            ))),
        })?;
        // the peer answered with a sync frame, so it speaks the protocol
        self.sync_capability.lock().insert(peer, true);

        match first {
            // accepted: stream-decode the reassembled `Data`/`End` frames straight into the
            // pack decoder, verifying the header digest against the requested (already-
            // verified) hash the instant the header record is read — before any batch is
            // buffered. A wrong-hash or malformed output fails here (and is penalized below),
            // so the probe falls through to the next peer instead of returning unverified
            // bytes. An empty stream yields `NotConsensus`, i.e. a miss -> next peer.
            SyncFrame::Ack => {
                let reader = sync_codec::sync_pack_reader(stream, bound, meter);
                match request
                    .consensus_chain
                    .stream_decode_consensus_output(
                        request.epoch,
                        reader,
                        request.expected_hash,
                        sync_codec::SYNC_RECORD_TIMEOUT,
                    )
                    .await
                {
                    Ok(output) => Ok(output),
                    Err(e) => {
                        // A classified protocol/verification violation (a header-digest
                        // mismatch -> Severe) scores the peer down; transient decode/IO errors
                        // carry no penalty. Either way, drop this peer and try the next.
                        if let Some(penalty) = Self::consensus_chain_error_to_penalty(&e) {
                            self.report_penalty(peer, penalty).await;
                        }
                        Err(ConsensusOutputAttempt::Failed(NetworkError::RPCError(format!(
                            "failed to decode/verify consensus output over sync stream: {e}"
                        ))))
                    }
                }
            }
            // sync-capable, but serving this key or out of hold budget: retry later. A late
            // `Busy` ranks with the failure-marked peers, so a peer cannot answer `Busy` near the
            // end of `SYNC_ACK_TIMEOUT` and keep the busy rank (`busy_answer`)
            SyncFrame::Deny(DenyReason::Busy) => {
                Err(ConsensusOutputAttempt::Busy(busy_answer(waiting.elapsed())))
            }
            // sync-capable, but shedding load or lacking the output: try next peer
            SyncFrame::Deny(reason @ (DenyReason::AtCapacity | DenyReason::Unavailable)) => {
                Err(ConsensusOutputAttempt::Failed(NetworkError::RPCRetryable(format!(
                    "peer denied consensus output sync request: {reason:?}"
                ))))
            }
            SyncFrame::Err(err) => Err(ConsensusOutputAttempt::Failed(NetworkError::RPCError(
                format!("peer aborted consensus output sync exchange: {err:?}"),
            ))),
            // a well-behaved responder never opens with these
            SyncFrame::Req(_) | SyncFrame::Data(_) | SyncFrame::End => {
                Err(ConsensusOutputAttempt::Failed(NetworkError::ProtocolError(
                    "unexpected opening sync frame from peer".to_string(),
                )))
            }
        }
    }

    /// Request an epoch record and its certificate from a random peer, up to three times from
    /// three different peers.
    ///
    /// On success it returns the record, its certificate and the BLS key of the peer that served
    /// them: the identity the network resolved for the responding connection.
    /// The caller validates the pair before it uses either, and hands the verdict to
    /// [`Self::penalize_false_epoch_record`].
    ///
    /// The error tells a definitive answer apart from a failed exchange:
    /// - [`NetworkError::RPCError`]: at least one peer answered that it holds no certified record
    ///   for the request ([`PrimaryResponse::unavailable_epoch_record`]) and no peer returned one;
    /// - [`NetworkError::RPCRetryable`]: no peer answered either way. There was no connected peer,
    ///   the request was dropped (a peer between epochs drops inbound primary requests), the
    ///   responder's identity was not resolved yet, or the reply was another error or an unexpected
    ///   response.
    ///
    /// A closed network command channel returns its own error at once.
    pub async fn request_epoch_cert(
        &self,
        epoch: Option<Epoch>,
        hash: Option<EpochDigest>,
    ) -> NetworkResult<(EpochRecord, EpochCertificate, BlsPublicKey)> {
        let request = PrimaryRequest::EpochRecord { epoch, hash };
        let unavailable = PrimaryResponse::unavailable_epoch_record(epoch, hash);
        let mut answered = false;
        // Try up to three times (from three peers) to get consensus.
        // This could be a lot more complicated but this KISS method should work fine.
        for _ in 0..3 {
            let res = self.handle.send_request_any(request.clone()).await?;
            match res.await {
                Ok(Ok(NetworkResponseMessage {
                    peer,
                    result: PrimaryResponse::EpochRecord { record, certificate },
                })) => return Ok((record, certificate, peer)),
                Ok(Ok(NetworkResponseMessage { peer: _, result })) => {
                    answered |= result == unavailable;
                }
                // no peer, a dropped request or an unresolved responder: no answer either way
                Ok(Err(_)) | Err(_) => {}
            }
        }
        if answered {
            Err(NetworkError::RPCError("Peers do not have the epoch record".to_string()))
        } else {
            Err(NetworkError::RPCRetryable("Could not get the epoch record!".to_string()))
        }
    }

    /// Charge `peer` for its answer to [`Self::request_epoch_cert`] when `validation`, this node's
    /// check of that answer, proves that it sent a false record
    /// ([`EpochRecordValidation::is_sender_fault`]). Every other verdict charges nobody.
    ///
    /// Severe, as for the other contents that a peer can only make up
    /// (`consensus_chain_error_to_penalty`). Every caller of [`Self::request_epoch_cert`] takes one
    /// answer per request and asks again on its own schedule, so without a charge a peer could keep
    /// answering with false records at no cost and hold the caller back each time it is asked. The
    /// peer manager charges a committee member nothing, as for every penalty.
    pub async fn penalize_false_epoch_record(
        &self,
        peer: BlsPublicKey,
        validation: &EpochRecordValidation,
    ) {
        if validation.is_sender_fault() {
            self.report_penalty(peer, Penalty::Severe).await;
        }
    }

    /// Report a penalty to the network's peer manager.
    async fn report_penalty(&self, peer: BlsPublicKey, penalty: Penalty) {
        self.handle.report_penalty(peer, penalty).await;
    }

    /// Retrieve the count of connected peers.
    pub async fn connected_peers_count(&self) -> NetworkResult<usize> {
        self.handle.connected_peer_count().await
    }

    /// Attempt to get a complete epoch pack file from any peer over the typed
    /// `/tn-primary-sync` protocol.
    ///
    /// Full-pack fetch is typed-only (no legacy fallback): this returns `Err`, and
    /// the caller retries, when no connected peer successfully serves a pack over
    /// the sync protocol (no peers, all unsupported, or all failed to import). See
    /// [`Self::request_epoch_pack_sync`] for the per-peer probe behavior. The partial
    /// prefix ([`Self::request_partial_epoch_pack`]) reuses the same probe over the
    /// sync protocol but keeps a legacy fallback.
    pub async fn request_epoch_pack(
        &self,
        epoch_record: &EpochRecord,
        previous_epoch: &EpochRecord,
        consensus_chain: &ConsensusChain,
        record_timeout: Duration,
    ) -> NetworkResult<()> {
        self.request_epoch_pack_inner(
            epoch_record,
            previous_epoch,
            consensus_chain,
            None,
            record_timeout,
        )
        .await
    }

    /// Attempt to get a verifiable PREFIX of an epoch's pack file from any peer via stream,
    /// stopping after consensus number `last_consensus_number`.
    ///
    /// Behaves exactly like [`Self::request_epoch_pack`] but negotiates a partial transfer. The
    /// caller must supply an `epoch_record` whose `final_consensus` matches the partial stop point
    /// so the streamed prefix verifies. Used to fetch the in-progress current epoch up to a
    /// known point.
    pub async fn request_partial_epoch_pack(
        &self,
        epoch_record: &EpochRecord,
        previous_epoch: &EpochRecord,
        consensus_chain: &ConsensusChain,
        last_consensus_number: u64,
        record_timeout: Duration,
    ) -> NetworkResult<()> {
        self.request_epoch_pack_inner(
            epoch_record,
            previous_epoch,
            consensus_chain,
            Some(last_consensus_number),
            record_timeout,
        )
        .await
    }

    /// Shared implementation for full ([`Self::request_epoch_pack`]) and partial
    /// ([`Self::request_partial_epoch_pack`]) epoch pack streaming. A full pack
    /// (`last_consensus_number` is `None`) is fetched over the typed sync protocol
    /// only; a partial prefix (`Some`) is fetched over the sync protocol first and
    /// falls back to the legacy stream path for peers that do not yet serve the
    /// `EpochPackPartial` sync variant.
    async fn request_epoch_pack_inner(
        &self,
        epoch_record: &EpochRecord,
        previous_epoch: &EpochRecord,
        consensus_chain: &ConsensusChain,
        last_consensus_number: Option<u64>,
        record_timeout: Duration,
    ) -> NetworkResult<()> {
        let epoch = epoch_record.epoch;

        // Both full and partial epoch packs are typed-sync-only (#739, step 9c): the
        // legacy `StreamEpoch`/`StreamEpochPartial` raw-stream fallback was removed, so
        // a fetch hard-fails (and the caller retries) when no connected peer serves the
        // `/tn-primary-sync` protocol, rather than syncing over the legacy stream path.
        // This forces peers to upgrade. `request_epoch_pack_sync` selects the full pack
        // for `None` and the verifiable prefix for `Some(n)`.
        self.request_epoch_pack_sync(EpochPackSyncRequest {
            epoch,
            last_consensus_number,
            epoch_record,
            previous_epoch,
            consensus_chain,
            record_timeout,
        })
        .await
    }

    /// Attempt to fetch and import a full or partial epoch pack over the typed sync protocol.
    ///
    /// Probes every connected peer not cached unsyncable this epoch, one at a time,
    /// opening a `/tn-primary-sync` stream whose opening frame carries the request.
    /// Returns `Ok(())` as soon as one peer serves a pack that imports; otherwise `Err`
    /// (there is no legacy fallback, so the caller retries). A peer that does not answer
    /// a full-pack request is cached unsyncable (skipping its probe next time); a
    /// partial-pack `Unsupported` is ambiguous and is not cached. A probe that never
    /// reaches `Ack` is penalty-exempt; an import fault after `Ack` that is attributable
    /// to the peer's bytes is penalised. Every phase of a probe is bounded (stream open,
    /// the opening request write under `SYNC_REQUEST_WRITE_TIMEOUT`, the `Ack` read, and
    /// the reader's per-frame timeout plus throughput bound after it), and the last peer
    /// that served is probed first only until it fails a probe, so one stalled peer costs
    /// one bounded probe per walk rather than the walk. Only a serve at the target rate makes
    /// a peer the preferred server; a slower completed serve marks it for the epoch
    /// (`record_sync_served_slowly`), so a peer that serves at the floor cannot capture the
    /// walk. Every `SYNC_PREFERENCE_EXPLORE_EVERY`-th walk probes the preferred peer last, and
    /// when no peer serves, the peers the reader cut at the target are probed again at the
    /// floor (`walk_with_floor_fallback`, #1787).
    async fn request_epoch_pack_sync(&self, sync: EpochPackSyncRequest<'_>) -> NetworkResult<()> {
        let EpochPackSyncRequest { epoch, .. } = sync;
        let peers = self.handle.connected_peers().await?;
        // Shuffle, put the last peer that served first, or last on an exploration walk
        // (`exploration_walk`), and put the peers marked for this epoch last: a peer that
        // failed once for this epoch is probed after every fresh peer, so a Byzantine peer
        // fixed in stable `HashMap` order cannot stall the front of every one of state-sync's
        // retries for the same epoch (see `order_probe_peers`). `walk_with_floor_fallback` then
        // probes one peer at a time, each at its own bound, stops at the first pack that
        // imports, and probes the peers the first pass cut at the target again at the floor
        // (#1787). A peer that does not serve loses the preference (`forget_sync_server`), and
        // every probe's opening write is bounded by `SYNC_REQUEST_WRITE_TIMEOUT`. The
        // preference and its generation are read in one statement, whose guard drops before
        // any await, and the failure set's guard drops at the end of the ordering statement,
        // before any probe.
        let SyncPreference { peer: preferred, generation } = *self.last_sync_server.lock();
        let walk = ProbeWalk { generation, explore: self.exploration_walk() };
        let peers = order_probe_peers(
            peers,
            &self.epoch_sync_failed.lock(),
            &self.epoch_sync_busy.lock(),
            epoch,
            preferred,
            walk.explore,
            &mut rand::rng(),
        );
        self.walk_with_floor_fallback(peers, epoch, move |peer, bound| {
            self.probe_epoch_pack(peer, sync, bound, walk)
        })
        .await
        .ok_or_else(|| {
            NetworkError::RPCError(
                "no peer served the epoch pack over the sync protocol".to_string(),
            )
        })
    }

    /// Probe `peer` once for the epoch pack `sync` names, reading it at `bound`, and classify
    /// the exchange for `walk_probes` (#1787).
    ///
    /// An import records the peer by its measured speed for `sync.epoch` on `walk`
    /// (`record_sync_served` or `record_sync_served_slowly`) and is `Served`. A peer that does
    /// not answer is cached unsyncable only for a full pack and is `Missed`. A `Busy` is `Missed`
    /// with no failure mark, so the peer keeps its preference, but the peer is marked busy for
    /// the epoch with when it answered (`mark_sync_busy`). A failed exchange marks the peer for
    /// the epoch (`mark_sync_failed`) and is `CutAtTarget` when the reader cut the peer for
    /// falling below the target bound, else `Missed`.
    async fn probe_epoch_pack(
        &self,
        peer: BlsPublicKey,
        sync: EpochPackSyncRequest<'_>,
        bound: SyncRateBound,
        walk: ProbeWalk,
    ) -> ProbeVerdict<()> {
        let EpochPackSyncRequest { epoch, last_consensus_number, .. } = sync;
        let meter = SyncServeMeter::default();
        let started = tokio::time::Instant::now();
        let attempt = self.sync_epoch_pack_from_peer(peer, sync, bound, meter.clone()).await;
        self.settle_epoch_pack_probe(
            peer,
            (epoch, last_consensus_number),
            walk,
            attempt,
            &meter,
            started.elapsed(),
        )
    }

    /// Classify one finished epoch-pack exchange against `peer` for `walk_probes`, and record
    /// what the exchange shows about the peer (`probe_epoch_pack`).
    ///
    /// `target` holds the requested epoch and the last consensus number of a partial request
    /// (`None` for a full pack). `meter` and `elapsed` measure the exchange.
    fn settle_epoch_pack_probe(
        &self,
        peer: BlsPublicKey,
        target: (Epoch, Option<u64>),
        walk: ProbeWalk,
        attempt: EpochPackAttempt,
        meter: &SyncServeMeter,
        elapsed: Duration,
    ) -> ProbeVerdict<()> {
        let (epoch, last_consensus_number) = target;
        match attempt {
            EpochPackAttempt::Imported => {
                let speed = meter.speed(elapsed);
                match speed {
                    SyncServeSpeed::Target => self.record_sync_served(peer, epoch, walk),
                    SyncServeSpeed::Slow => self.record_sync_served_slowly(peer, epoch),
                }
                info!(
                    target: "primary::network",
                    %peer,
                    epoch,
                    bytes = meter.bytes(),
                    elapsed_ms = elapsed.as_millis(),
                    ?speed,
                    "streamed epoch pack file over sync protocol"
                );
                ProbeVerdict::Served(())
            }
            EpochPackAttempt::Unsupported => {
                // Only a FULL-pack `Unsupported` authoritatively proves the peer
                // does not speak `/tn-primary-sync`. A PARTIAL `Unsupported` is
                // ambiguous: the peer may be on an earlier item that serves full
                // packs but cannot decode the newer `EpochPackPartial` variant, so
                // it must not cache `false` and hide that peer from full-pack sync.
                // (Partial still honors a `false` a full probe wrote and caches
                // `true` on success, so it dedups without poisoning.)
                if last_consensus_number.is_none() {
                    self.sync_capability.lock().insert(peer, false);
                }
                // it did not serve, so it loses the probe-first preference if it held it
                self.forget_sync_server(peer);
                debug!(
                    target: "primary::network",
                    %peer,
                    partial = last_consensus_number.is_some(),
                    "peer did not answer epoch pack sync; skipping this probe"
                );
                ProbeVerdict::Missed
            }
            EpochPackAttempt::Busy(answer) => {
                // the peer is serving this key or its hold budget is spent: retry later. No
                // failure mark; the preference and the capability stay as they are, but later
                // walks of this epoch probe it after every fresh peer, and a late answer with the
                // failure-marked peers
                self.mark_sync_busy(peer, epoch, answer);
                debug!(
                    target: "primary::network",
                    %peer,
                    epoch,
                    ?answer,
                    "sync server busy, retry later; skipping this probe"
                );
                ProbeVerdict::Missed
            }
            EpochPackAttempt::Failed(e) => {
                // the peer speaks sync but this exchange failed; keep it
                // sync-capable, drop its probe-first preference, and try the
                // next peer. Remember it failed THIS epoch so the retries for the
                // same epoch probe it last and at the floor (a drip/slow peer no
                // longer starves every attempt).
                self.mark_sync_failed(peer, epoch);
                warn!(
                    target: "primary::network",
                    %peer,
                    epoch,
                    ?e,
                    "epoch pack sync exchange failed; trying next peer"
                );
                if meter.cut_at_target() {
                    ProbeVerdict::CutAtTarget
                } else {
                    ProbeVerdict::Missed
                }
            }
        }
    }

    /// Run one epoch-pack sync exchange against `peer`, flattening the classified
    /// outcome into a single [`EpochPackAttempt`].
    ///
    /// `bound` is the rate the reader (`sync_codec::sync_pack_reader`) holds the peer to and
    /// `meter` counts the bytes it delivers, so the walk can judge the serve's rate.
    async fn sync_epoch_pack_from_peer(
        &self,
        peer: BlsPublicKey,
        sync: EpochPackSyncRequest<'_>,
        bound: SyncRateBound,
        meter: SyncServeMeter,
    ) -> EpochPackAttempt {
        self.try_sync_epoch_pack_exchange(peer, sync, bound, meter)
            .await
            .map_or_else(|attempt| attempt, |()| EpochPackAttempt::Imported)
    }

    /// Open a `/tn-primary-sync` stream, write the epoch-pack request in the opening
    /// frame, and stream the pack into the consensus chain. `last_consensus_number`
    /// selects the transfer: `None` requests the full pack ([`PrimarySyncRequest::EpochPack`])
    /// and imports it in place via [`ConsensusChain::stream_import`]; `Some(number)`
    /// requests a verifiable prefix ([`PrimarySyncRequest::EpochPackPartial`]) and imports
    /// it into a side staging dir via [`ConsensusChain::import_partial_to_staging`].
    ///
    /// `Err(EpochPackAttempt::Unsupported)` means the peer does not speak the sync
    /// protocol. The open is lazy and proves nothing about the peer: a peer without the
    /// protocol fails the first read with an error that
    /// `tn_network_libp2p::is_unsupported_protocol` recognises (an open that fails with
    /// `UpgradeFailed` means the same). For a full pack the caller caches the peer unsyncable
    /// and skips it on later probes this epoch. For a partial request only a rejection within
    /// `SYNC_BUSY_DENY_WINDOW` is `Unsupported`; a later one is `Failed` (`late_no_answer`).
    /// `Err(EpochPackAttempt::Busy)` means the peer is serving this key or the key's hold
    /// budget is spent, so the caller retries later with no failure mark; it carries whether the
    /// answer came within `SYNC_BUSY_DENY_WINDOW`. `Err(EpochPackAttempt::Failed(_))`
    /// means a transient or exchange-level error, so the caller keeps the peer sync-capable and
    /// tries the next peer. A transport I/O error during the open (`UpgradeIo`) is transient
    /// rather than a protocol mismatch, so it maps to `Failed` instead of poisoning the
    /// capability cache.
    ///
    /// `bound` is the rate the reader (`sync_codec::sync_pack_reader`) holds the peer to and
    /// `meter` counts the bytes it delivers, so the walk can judge the serve's rate.
    async fn try_sync_epoch_pack_exchange(
        &self,
        peer: BlsPublicKey,
        sync: EpochPackSyncRequest<'_>,
        bound: SyncRateBound,
        meter: SyncServeMeter,
    ) -> Result<(), EpochPackAttempt> {
        // open the sync stream, flattening the command-channel and stream-open
        // results. The open is lazy: it returns before the peer confirms the protocol, so a
        // successful open proves nothing about the peer and the first read below carries
        // the capability signal. An `UpgradeFailed` here still means the peer lacks the
        // protocol -> Unsupported (penalty-exempt, cached unsyncable this epoch). A
        // transient upgrade I/O error or any other open error is not proof the peer lacks
        // sync -> try next peer.
        let stream = self.handle.open_stream(peer).await.and_then(|s| s).map_err(|e| match () {
            () if matches!(e, NetworkError::Stream(StreamError::UpgradeFailed)) => {
                EpochPackAttempt::Unsupported
            }
            () => EpochPackAttempt::Failed(e),
        })?;
        self.epoch_pack_exchange_on(stream, peer, sync, bound, meter).await
    }

    /// The epoch-pack exchange of [`Self::try_sync_epoch_pack_exchange`] on an opened `stream`:
    /// write the request, read and classify the first frame, then stream the pack into the
    /// consensus chain. Generic over the stream so tests can drive it with a scripted
    /// responder; production passes the libp2p stream.
    async fn epoch_pack_exchange_on<S>(
        &self,
        mut stream: S,
        peer: BlsPublicKey,
        sync: EpochPackSyncRequest<'_>,
        bound: SyncRateBound,
        meter: SyncServeMeter,
    ) -> Result<(), EpochPackAttempt>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let EpochPackSyncRequest {
            epoch,
            last_consensus_number,
            epoch_record,
            previous_epoch,
            consensus_chain,
            record_timeout,
        } = sync;
        // write the request in the opening frame, bounded by `SYNC_REQUEST_WRITE_TIMEOUT`.
        // The lazy open sends the protocol proposal with this frame, so a peer without the
        // protocol fails the first read below, not this write. A write failure or a write
        // still pending at the deadline (a peer that grants no receive credit) is transient
        // -> try next.
        let max_frame = sync_codec::MAX_SYNC_PACK_FRAME_SIZE;
        // full pack vs a verifiable partial prefix: select the request variant through
        // the `Option`'s combinator (no Some/None branch).
        let request = SyncFrame::Req(
            last_consensus_number.map_or(PrimarySyncRequest::EpochPack { epoch }, |number| {
                PrimarySyncRequest::EpochPackPartial { epoch, last_consensus_number: number }
            }),
        );
        write_sync_request(&mut stream, &request, max_frame).await.map_err(|e| {
            EpochPackAttempt::Failed(NetworkError::RPCRetryable(format!(
                "failed to write epoch pack sync request frame: {e}"
            )))
        })?;
        // the prompt-`Busy` window (`SYNC_BUSY_DENY_WINDOW`) starts once the request is written
        let waiting = tokio::time::Instant::now();

        // read the responder's first frame. This read carries the capability signal: a
        // peer without the protocol fails it with an error that `is_unsupported_protocol`
        // recognises -> Unsupported (penalty-exempt; for a full pack the caller caches the
        // peer unsyncable this epoch). A missing `Ack` (timeout) or any other read error is
        // a transient exchange failure, not a capability signal, so it maps to `Failed`
        // (try the next peer, keep the peer sync-capable) rather than `Unsupported`, which
        // for a full pack would cache the peer unsyncable for the whole epoch with no
        // fallback (#739 completed the sync-only cutover). A rejection of a partial request
        // that comes later than `SYNC_BUSY_DENY_WINDOW` is Failed too (`late_no_answer`): a
        // partial `Unsupported` leaves no mark, so a peer could otherwise hold every partial probe
        // for most of `SYNC_ACK_TIMEOUT` and stay unmarked. A full-pack rejection stays
        // Unsupported at any time, because it caches the peer unsyncable and every walk skips it
        // until rotation. A decoded frame proves the peer speaks sync.
        let (mut decode_buffer, mut compressed_buffer) = (Vec::new(), Vec::new());
        let first = tokio::time::timeout(
            SYNC_ACK_TIMEOUT,
            read_frame::<_, PrimarySyncRequest>(
                &mut stream,
                &mut decode_buffer,
                &mut compressed_buffer,
                max_frame,
            ),
        )
        .await
        .map_err(|_elapsed| {
            EpochPackAttempt::Failed(NetworkError::RPCRetryable(
                "timed out reading epoch pack sync ack frame".to_string(),
            ))
        })?
        .map_err(|e| {
            if tn_network_libp2p::is_unsupported_protocol(&e) {
                debug!(
                    target: "primary::network",
                    %peer,
                    epoch,
                    "peer rejected the sync protocol on the first read"
                );
                last_consensus_number
                    .and_then(|_| late_no_answer(waiting.elapsed(), &e))
                    .map_or(EpochPackAttempt::Unsupported, EpochPackAttempt::Failed)
            } else {
                EpochPackAttempt::Failed(NetworkError::RPCRetryable(format!(
                    "failed to read epoch pack sync ack frame: {e}"
                )))
            }
        })?;
        // the peer answered with a sync frame, so it speaks the protocol
        self.sync_capability.lock().insert(peer, true);

        match first {
            // accepted: reassemble the `Data`/`End` frames into a contiguous reader
            // and import it. A full pack imports in place; a partial prefix imports to
            // a side staging dir so it cannot race the in-order build of the current
            // epoch's main pack (matching the legacy responder split). A bad pack is
            // the peer's fault on the legacy path, but the sync path is metrics-only
            // during rollout: classify it `Failed` (try next peer) without a penalty.
            SyncFrame::Ack => {
                let reader = sync_codec::sync_pack_reader(stream, bound, meter);
                // The reader's own per-frame timeout and throughput floor cut a stalled or
                // dribbling peer; the per-record timeout must not cut a transfer the floor admits.
                let record_timeout = record_timeout.max(sync_codec::SYNC_RECORD_TIMEOUT);
                // Decided here, from this node's tier and the peer's stake: the storage crate
                // knows neither.
                let deadline = self.epoch_pack_transfer_deadline(&peer);
                // Pick the import target on `last_consensus_number.is_some()`; both resolve to
                // `Result<(), ConsensusChainError>`, so box to unify the future types while keeping
                // the TYPED error (a peer-caused stream fault must be penalised before it is
                // flattened into `Failed`). A partial prefix imports to a side
                // staging dir so it cannot race the in-order build of the current
                // epoch's main pack; a full pack imports in place.
                let import: futures::future::BoxFuture<'_, Result<(), ConsensusChainError>> =
                    if last_consensus_number.is_some() {
                        consensus_chain
                            .import_partial_to_staging(
                                reader,
                                epoch_record,
                                previous_epoch,
                                record_timeout,
                                deadline,
                            )
                            .boxed()
                    } else {
                        consensus_chain
                            .stream_import(
                                reader,
                                epoch_record,
                                previous_epoch,
                                record_timeout,
                                deadline,
                            )
                            .boxed()
                    };
                // The reader (`sync_pack_reader`) bounds the transfer's rate, not its length: it
                // enforces a rate bound over a rolling window plus a per-frame timeout. A fresh
                // peer must sustain `SYNC_TARGET_MIN_BYTES` per window and a de-prioritised peer
                // the floor, both prorated over the real window length, and the `End` frame is
                // checked too, so one slow probe costs about one window; the probe-first
                // preference needs a target-rate serve. On such an error the
                // future resolves `Err`, which unwinds `stream_import` so its
                // `ImportPath` guard removes the import dir, releases the epoch's claim, and the
                // epoch is retryable against another peer. The responder applies
                // `PUBLIC_EPOCH_PACK_SERVE_TIMEOUT` to a public requester's serve, so a pack cut
                // there ends the stream before its `End` frame (the reader reports an early EOF as
                // `ConnectionAborted`), and the requester retries from the next peer. The import
                // itself is bounded by what it writes, not by the bytes the reader counts: it must
                // write at least its progress bound per window (`ImportStalled`, charged Mild
                // below) and re-checks the free-space floor on a clock (`StorageFull`, local).
                // None of these bounds how long a peer that keeps them streams. `deadline` does,
                // on every exchange in which this node is a public-tier requester or the peer is
                // not staked: the transfer stops `EPOCH_PACK_TRANSFER_DEADLINE` after it started
                // (`ImportDeadline`, charged Mild below), never during the install that follows.
                // A committee-tier requester served by a staked peer gets none, as honest
                // responders bound that serve by pack length only, so nothing but the pack's end
                // or the free-space floor ends that import.
                match import.await {
                    Ok(()) => Ok(()),
                    Err(e) => {
                        // Charge the peer only for a fault attributable SOLELY to its streamed
                        // bytes (never our local storage/IO).
                        // Committee peers stay score-exempt for liveness. Operator trust alone
                        // does not exempt these protocol penalties. Still classified `Failed`
                        // so the probe moves to the next peer, regardless of scoring policy.
                        if Self::import_fault_is_peer_caused(&e) {
                            if let Some(penalty) = Self::consensus_chain_error_to_penalty(&e) {
                                self.report_penalty(peer, penalty).await;
                            }
                        }
                        Err(EpochPackAttempt::Failed(NetworkError::RPCError(format!(
                            "failed to import epoch pack over sync stream: {e}"
                        ))))
                    }
                }
            }
            // sync-capable, but serving this key or out of hold budget: retry later. A late
            // `Busy` ranks with the failure-marked peers, so a peer cannot answer `Busy` near the
            // end of `SYNC_ACK_TIMEOUT` and keep the busy rank (`busy_answer`)
            SyncFrame::Deny(DenyReason::Busy) => {
                Err(EpochPackAttempt::Busy(busy_answer(waiting.elapsed())))
            }
            // sync-capable, but shedding load or lacking the pack: try next peer
            SyncFrame::Deny(reason @ (DenyReason::AtCapacity | DenyReason::Unavailable)) => {
                Err(EpochPackAttempt::Failed(NetworkError::RPCRetryable(format!(
                    "peer denied epoch pack sync request: {reason:?}"
                ))))
            }
            SyncFrame::Err(err) => Err(EpochPackAttempt::Failed(NetworkError::RPCError(format!(
                "peer aborted epoch pack sync exchange: {err:?}"
            )))),
            // a well-behaved responder never opens with these
            SyncFrame::Req(_) | SyncFrame::Data(_) | SyncFrame::End => {
                Err(EpochPackAttempt::Failed(NetworkError::ProtocolError(
                    "unexpected opening sync frame from peer".to_string(),
                )))
            }
        }
    }

    /// Helper to convert a consensus chain error to penalty.
    /// This error does not have network knowledge so do it here for the
    /// streaming case vs with the error.
    fn consensus_chain_error_to_penalty(error: &ConsensusChainError) -> Option<Penalty> {
        match error {
            ConsensusChainError::PackError(pack_error) => match pack_error {
                PackError::MissingBatch
                | PackError::NotConsensus
                | PackError::NotBatch
                | PackError::NotEpoch
                // A record out of place or not what the header declares, or one that frames but
                // fails its CRC/decode: the sender's bytes are bad. Medium, not Severe: an honest
                // peer serving a pack damaged at rest on its own disk produces the same bytes.
                | PackError::UnexpectedRecord(_)
                | PackError::UndecodableRecord(_) => Some(Penalty::Medium),
                PackError::InvalidConsensusChain
                | PackError::ExtraBatches
                | PackError::MissingBatches
                | PackError::TooManyBatches(_)
                | PackError::CorruptPack(_)
                | PackError::UnexpectedConsensusDigest { .. }
                | PackError::EmptySubDag
                // An oversized batch is peer misbehavior (the batch validator caps legitimate
                // batches at `max_batch_size`); charge Severe.
                | PackError::BatchTooLarge { .. }
                // A crafted output whose buffered batches exceed the per-output decoded-memory budget
                // is peer misbehavior (a memory-exhaustion attempt); charge Severe.
                | PackError::OutputTooLarge { .. }
                // A non-advancing / gapped / over-`final` consensus number is peer misbehavior (a peer
                // trying to wedge a fetch/import with a non-advancing chain); charge Severe.
                | PackError::InvalidConsensusNumber(_, _)
                | PackError::InvalidEpoch(_, _) => Some(Penalty::Severe),
                // A stream that stores far less than its progress bound while the reader holds the
                // peer to its throughput bound: its records store to almost nothing, which an
                // honest pack's do not. Mild: the cut also marks the peer for the epoch.
                PackError::ImportStalled { .. }
                // A transfer that outlived `EPOCH_PACK_TRANSFER_DEADLINE`. Mild, like a stall: an
                // honest unstaked peer's long serve to a committee-tier requester is cut too.
                | PackError::ImportDeadline { .. } => Some(Penalty::Mild),
                PackError::IO(_)
                | PackError::BatchLoad(_)
                | PackError::EpochLoad(_)
                | PackError::Append(_)
                | PackError::IndexAppend(_)
                | PackError::Fetch(_)
                | PackError::Open(_)
                | PackError::ReadOnly
                | PackError::ReadError(_)
                | PackError::MissingAuthority
                // The caller's committee or previous record is for another epoch: local state.
                | PackError::LocalEpochMismatch { .. }
                | PackError::SendFailed
                | PackError::ReceiveFailed
                | PackError::PersistError(_)
                | PackError::ConsensusNumberAlreadyAdded
                | PackError::ConflictingOutput { .. }
                | PackError::ConsensusNumberTooLow
                | PackError::InvalidVersion(_, _)
                | PackError::ConsensusNumberTooHigh => None,
            },
            ConsensusChainError::EpochMismatch
            | ConsensusChainError::PrevCommitteeEpochMismatch
            | ConsensusChainError::CrcError => Some(Penalty::Mild),
            ConsensusChainError::StreamUnavailable
            | ConsensusChainError::NoCurrentEpoch
            | ConsensusChainError::EpochDbError(_)
            | ConsensusChainError::InvalidPackEpoch(_, _)
            | ConsensusChainError::CantSaveAndNotAvailable(_)
            | ConsensusChainError::LiveEpochImport(_)
            // The documented cause is LOCAL state (a resume that collapsed this node's
            // "latest"), not peer misbehavior, so no penalty is charged to the peer.
            | ConsensusChainError::NonMonotonicConsensusNumber { .. }
            | ConsensusChainError::IO(_) => None,
        }
    }

    /// Whether an epoch-pack IMPORT failure can be attributed SOLELY to the peer's streamed bytes,
    /// so it is safe to charge the peer a penalty (via
    /// [`Self::consensus_chain_error_to_penalty`]).
    ///
    /// The import builds a fresh pack from a single peer's stream, so a structural/framing fault in
    /// that stream is unambiguously the peer's fault. But the same error types are ALSO produced by
    /// local storage/IO during the import (a full disk, a failed mmap, an index write), and those
    /// must never ban an honest peer. This whitelist admits only the peer-stream-caused
    /// variants and excludes every local/ambiguous one — notably `CorruptPack` (also produced
    /// by local recovery), all IO/Append/Persist/Open/EpochDb variants, and the
    /// local-chain-state mismatches. Exhaustive so a new error variant forces a deliberate
    /// classification here.
    fn import_fault_is_peer_caused(error: &ConsensusChainError) -> bool {
        match error {
            ConsensusChainError::PackError(pack_error) => match pack_error {
                // The peer's streamed pack is structurally malformed / mis-framed / over a resource
                // bound: solely attributable to the bytes it sent.
                PackError::MissingBatch
                | PackError::NotConsensus
                | PackError::NotBatch
                | PackError::NotEpoch
                | PackError::UnexpectedRecord(_)
                | PackError::UndecodableRecord(_)
                | PackError::InvalidConsensusChain
                | PackError::ExtraBatches
                | PackError::MissingBatches
                | PackError::TooManyBatches(_)
                | PackError::UnexpectedConsensusDigest { .. }
                | PackError::EmptySubDag
                | PackError::BatchTooLarge { .. }
                | PackError::OutputTooLarge { .. }
                | PackError::InvalidConsensusNumber(_, _)
                | PackError::InvalidEpoch(_, _)
                | PackError::ImportStalled { .. }
                | PackError::ImportDeadline { .. } => true,
                // Local storage / IO / decode-of-our-own-state, or ambiguous: never charge the
                // peer. `CorruptPack` is excluded deliberately — it is also
                // produced by local recovery, so on the import path it is treated
                // as possibly-local.
                PackError::CorruptPack(_)
                | PackError::IO(_)
                | PackError::BatchLoad(_)
                | PackError::EpochLoad(_)
                | PackError::Append(_)
                | PackError::IndexAppend(_)
                | PackError::Fetch(_)
                | PackError::Open(_)
                | PackError::ReadOnly
                | PackError::ReadError(_)
                | PackError::MissingAuthority
                // The caller's committee or previous record is for another epoch: local state.
                | PackError::LocalEpochMismatch { .. }
                | PackError::SendFailed
                | PackError::ReceiveFailed
                | PackError::PersistError(_)
                | PackError::ConsensusNumberAlreadyAdded
                | PackError::ConflictingOutput { .. }
                | PackError::ConsensusNumberTooLow
                | PackError::InvalidVersion(_, _)
                | PackError::ConsensusNumberTooHigh => false,
            },
            // Local chain state, our own storage, or a benign mismatch: never charge the peer.
            ConsensusChainError::EpochMismatch
            | ConsensusChainError::PrevCommitteeEpochMismatch
            | ConsensusChainError::CrcError
            | ConsensusChainError::StreamUnavailable
            | ConsensusChainError::NoCurrentEpoch
            | ConsensusChainError::EpochDbError(_)
            | ConsensusChainError::InvalidPackEpoch(_, _)
            | ConsensusChainError::CantSaveAndNotAvailable(_)
            | ConsensusChainError::LiveEpochImport(_)
            | ConsensusChainError::NonMonotonicConsensusNumber { .. }
            | ConsensusChainError::IO(_) => false,
        }
    }
}

/// Why the opening request frame of an outbound sync stream was not delivered.
#[derive(Debug)]
enum SyncRequestWriteError {
    /// The write or the flush did not finish within [`SYNC_REQUEST_WRITE_TIMEOUT`].
    TimedOut,
    /// The write or the flush failed.
    Io(std::io::Error),
}

impl std::fmt::Display for SyncRequestWriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TimedOut => write!(f, "timed out after {SYNC_REQUEST_WRITE_TIMEOUT:?}"),
            Self::Io(e) => write!(f, "{e}"),
        }
    }
}

/// Write and flush `frame` as the opening request of an outbound sync stream, bounded by
/// [`SYNC_REQUEST_WRITE_TIMEOUT`]. A timeout drops the in-flight write; the caller drops the
/// stream, which resets it, and treats the peer as a failed probe.
async fn write_sync_request<S, R>(
    stream: &mut S,
    frame: &SyncFrame<R>,
    max_frame: usize,
) -> Result<(), SyncRequestWriteError>
where
    S: AsyncWrite + Unpin + Send,
    R: serde::Serialize + Sync,
{
    let (mut encode_buffer, mut compressed_buffer) = (Vec::new(), Vec::new());
    tokio::time::timeout(SYNC_REQUEST_WRITE_TIMEOUT, async {
        write_frame(stream, frame, &mut encode_buffer, &mut compressed_buffer, max_frame).await?;
        stream.flush().await
    })
    .await
    .map_err(|_elapsed| SyncRequestWriteError::TimedOut)
    .and_then(|written| written.map_err(SyncRequestWriteError::Io))
}

/// Order the candidate peers for a sync probe: shuffle for an unbiased base order, then stably
/// sort them into groups, each keeping its shuffled order. On an ordinary walk the groups are:
/// the `preferred` peer (the last one that served) if it is fresh, the other fresh peers, the
/// `preferred` peer if it is marked for THIS `epoch` in `failed` (it failed, timed out, was cut,
/// or served below the target rate on a probe for this epoch), and the other peers marked for
/// this epoch. On an exploration walk (`explore`, see `SYNC_PREFERENCE_EXPLORE_EVERY`) the
/// holder goes last: the other fresh peers, the other marked peers, then the `preferred` peer,
/// so the holder is probed only after every other peer, marked peers included, failed to serve
/// (#1787). A mark for another epoch does not count. A `preferred` peer that is not in `peers`
/// changes nothing. Pure so it is unit-testable with a seeded rng.
///
/// The shuffle defeats the stable-`HashMap`-order starvation (a Byzantine peer fixed at the
/// front of every walk), and the de-prioritisation keeps a slow/drip peer that failed one call
/// from being probed first again on the retries for the same epoch, without dropping it (a
/// small network whose only peer had a transient failure is still retried, just last). A stale
/// `preferred` peer costs at most one probe per walk until another peer serves and takes the
/// preference; once a probe to it fails it also sorts behind every fresh peer for the rest of
/// the epoch. The holder-last exploration order means a holder cannot keep the front of every
/// walk by being the only unmarked peer: an exploration walk reaches the marked peers before it.
///
/// A peer in `busy` for `epoch` answered `Busy` to an earlier probe for that epoch
/// (GHSA-2fh9-q846-r7vw). After a prompt answer ([`BusyAnswer::Prompt`]) it ranks between the
/// fresh and the failure-marked peers, so a peer that answers `Busy` on every retry is probed
/// only after every fresh peer. After a late answer ([`BusyAnswer::Late`]) it ranks with the
/// failure-marked peers, in their shuffled order: not ahead of them, because honest servers are
/// often among them (every serve to a requester whose own link is below the target marks the
/// server), and a late-`Busy` peer ahead of them would cost every such walk its full answer
/// time. A mark in `failed` outranks a busy mark. So the groups are fresh (0), prompt busy (1),
/// and failed or late busy (2).
fn order_probe_peers(
    mut peers: Vec<BlsPublicKey>,
    failed: &HashSet<(BlsPublicKey, Epoch)>,
    busy: &HashMap<(BlsPublicKey, Epoch), BusyAnswer>,
    epoch: Epoch,
    preferred: Option<BlsPublicKey>,
    explore: bool,
    rng: &mut impl Rng,
) -> Vec<BlsPublicKey> {
    peers.shuffle(rng);
    // `sort_by_key` is stable. The rank is 0 for a fresh peer, 1 for a peer that answered a
    // prompt `Busy` and 2 for a failure-marked peer or one that answered `Busy` late. On an
    // ordinary walk the groups come out as fresh preferred, fresh, busy preferred, busy, marked
    // preferred, marked; on an exploration walk as fresh, busy, marked, preferred, each keeping
    // its shuffled order.
    peers.sort_by_key(|p| {
        let pair = (*p, epoch);
        let rank: u8 = match busy.get(&pair) {
            _ if failed.contains(&pair) => 2,
            Some(BusyAnswer::Late) => 2,
            Some(BusyAnswer::Prompt) => 1,
            None => 0,
        };
        let held = u8::from(Some(*p) == preferred);
        if explore {
            (held, rank)
        } else {
            (rank, 1 - held)
        }
    });
    peers
}

/// Classify a [`DenyReason::Busy`] first frame that arrived `waited` after the requester wrote
/// its request (GHSA-2fh9-q846-r7vw): prompt within `SYNC_BUSY_DENY_WINDOW`, late after it.
fn busy_answer(waited: Duration) -> BusyAnswer {
    if waited > SYNC_BUSY_DENY_WINDOW {
        BusyAnswer::Late
    } else {
        BusyAnswer::Prompt
    }
}

/// Classify a protocol rejection, a clean close or a reset `e` on the first read of a sync
/// exchange that came `waited` after the requester wrote its request (GHSA-2fh9-q846-r7vw).
/// `None` within `SYNC_BUSY_DENY_WINDOW`: the caller keeps it as the capability signal it is
/// for an honest peer, which rejects at once or closes as soon as it fails to decode the
/// request. Past the window: the error that makes the probe `Failed`, so the peer is marked for
/// the epoch like a peer that sends no first frame.
fn late_no_answer(waited: Duration, e: &std::io::Error) -> Option<NetworkError> {
    (waited > SYNC_BUSY_DENY_WINDOW).then(|| {
        NetworkError::RPCRetryable(format!(
            "peer closed or rejected the sync stream after {waited:?}, past the \
             {SYNC_BUSY_DENY_WINDOW:?} window: {e}"
        ))
    })
}

/// Handle inter-node communication between primaries.
#[derive(Debug)]
pub struct PrimaryNetwork<DB, Events> {
    /// Receiver for network events.
    network_events: Events,
    /// Network handle to send commands.
    network_handle: PrimaryNetworkHandle,
    /// Request handler to process requests and return responses.
    request_handler: RequestHandler<DB>,
    /// The type to spawn tasks.
    task_spawner: TaskSpawner,
    /// Hold a reference to the consensus chain.
    consensus_chain: ConsensusChain,
    /// Opening-phase admission for inbound sync streams: the per-peer cap on in-flight streams
    /// across every phase ([`MAX_PENDING_REQUESTS_PER_PEER`], a slot held for the whole life of
    /// the stream task), the opening-read pool ([`MAX_CONCURRENT_OPENING_READS`] public permits
    /// plus [`COMMITTEE_RESERVED_OPENING_READS`] permits per committee key, which only that key
    /// may take, a permit held only while the opening request frame is read, bounded by
    /// [`opening_read_bound`], 1 s public, 5 s committee) and the opening hold budget of each
    /// public key ([`PUBLIC_OPENING_HOLD_BUDGET`] per [`PUBLIC_OPENING_HOLD_WINDOW`]).
    /// Built once per node ([`PrimarySyncLedgers`]), so its books survive epoch changes.
    sync_admission: OpeningAdmission,
    /// Serve budgets for inbound sync requests: one pool and one public hold budget per
    /// [`SyncClass`], and the per-key public serve cap ([`PUBLIC_SYNC_SERVES_PER_PEER`]). A grant
    /// is held only while its request is served.
    /// Built once per node ([`PrimarySyncLedgers`]), so its books survive epoch changes.
    sync_serve: SyncServePools,
    /// Per-peer cap on gossip in signature verification, at [`MAX_PENDING_GOSSIP_PER_PEER`]
    /// (#1772). A slot is held from admission until the handler's verdict.
    gossip_slots: GossipSlots,
    /// BLS keys of the current and the next committee, captured when the network is built for
    /// the epoch. A peer in this set may take the committee reserve of every sync budget.
    reserved_peers: ReservedPeers,
    /// Semaphore bounding concurrent shed tasks for denied sync streams.
    ///
    /// A permit is held for the lifetime of a shed task (the bounded
    /// `Deny` write), so [`MAX_CONCURRENT_SHED_TASKS`] caps the
    /// spawn fan-out from over-cap substream bursts.
    shed_task_semaphore: Arc<Semaphore>,
    /// Semaphore bounding concurrent `EpochRecord` request-response serves.
    ///
    /// Separate from the inbound sync budgets (`sync_admission`, `sync_serve`) so an epoch-record
    /// flood and the stream-serving paths never starve one another. See
    /// [`MAX_CONCURRENT_EPOCH_RECORD_REQUESTS`].
    epoch_record_semaphore: Arc<Semaphore>,
    /// Per-peer count of in-flight `EpochRecord` request-response serves, capped at
    /// [`MAX_PENDING_REQUESTS_PER_PEER`].
    epoch_record_peers: Arc<Mutex<HashMap<BlsPublicKey, usize>>>,
    /// Counts the `EpochRecord` requests dropped at the admission cap, in the primary network's
    /// `inbound_requests_shed_total{class="epoch_record", reason="admission"}` series.
    epoch_record_admission_shed: AdmissionShed,
}

impl<DB, Events> PrimaryNetwork<DB, Events>
where
    DB: Database,
    Events: TnReceiver<NetworkEvent<Req, Res>> + 'static,
{
    /// Create a new instance of Self.
    ///
    /// `ledgers` are the inbound sync ledgers of the node ([`PrimarySyncLedgers`]), built once
    /// per node process and shared by the network of every epoch, so an epoch boundary does not
    /// refill the public hold budgets or the per-key serve cap. The committee tier is captured
    /// here, per epoch.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        network_events: Events,
        network_handle: PrimaryNetworkHandle,
        ledgers: PrimarySyncLedgers,
        consensus_config: ConsensusConfig<DB>,
        consensus_bus: ConsensusBusApp,
        state_sync: StateSynchronizer<DB>,
        task_spawner: TaskSpawner,
        consensus_chain: ConsensusChain,
    ) -> Self {
        // capture the committee tier before `consensus_config` moves into the request handler:
        // the current and the next committee may take the reserve of every sync budget
        let committee_keys = consensus_config.committee().bls_keys();
        let next_keys = consensus_config.next_committee_keys().iter().copied();
        let staked: HashSet<BlsPublicKey> = committee_keys.into_iter().chain(next_keys).collect();
        let reserved_peers = ReservedPeers::new(staked.iter().copied());
        // this node's tier at a responder follows the same rule, so the probe walks know
        // whether a same-walk floor re-probe of a peer cut at the target can be admitted
        let own_key = consensus_config.key_config().primary_public_key();
        network_handle.set_requester_tier(reserved_peers.tier(&own_key));
        // only a target cut of a staked peer counts toward the floor-only verdict
        // (GHSA-h352-9822-hjqg)
        network_handle.set_staked_peers(staked);
        let request_handler = RequestHandler::new(
            consensus_config,
            consensus_bus,
            state_sync.clone(),
            consensus_chain.clone(),
        );
        // the node's ledgers, shared with the network of every epoch
        let PrimarySyncLedgers { admission: sync_admission, serve: sync_serve } = ledgers;
        Self {
            network_events,
            network_handle,
            request_handler,
            task_spawner,
            consensus_chain,
            sync_admission,
            sync_serve,
            gossip_slots: GossipSlots::new(MAX_PENDING_GOSSIP_PER_PEER),
            reserved_peers,
            shed_task_semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_SHED_TASKS)),
            epoch_record_semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_EPOCH_RECORD_REQUESTS)),
            epoch_record_peers: Arc::new(Mutex::new(HashMap::default())),
            epoch_record_admission_shed: AdmissionShed::epoch_record(),
        }
    }

    pub fn handle(&self) -> &PrimaryNetworkHandle {
        &self.network_handle
    }

    /// Run the network for the epoch.
    pub fn spawn(mut self, epoch_task_spawner: &TaskSpawner) {
        epoch_task_spawner.spawn_critical_task("primary network events", async move {
            loop {
                match self.network_events.recv().await {
                    Some(event) => {
                        self.process_network_event(event);
                    }
                    None => {
                        warn!(target: "primary::network", "critical worker network events channel dropped");
                        break Err(TaskError::from_message("critical worker network events channel dropped"));
                    }
                }
            }
        });
    }

    /// Handle events concurrently.
    fn process_network_event(&mut self, event: NetworkEvent<Req, Res>) {
        // match event
        match event {
            NetworkEvent::Request { peer, request, channel, cancel } => match request {
                PrimaryRequest::Vote { header, parents } => {
                    self.process_vote_request(
                        peer,
                        Arc::unwrap_or_clone(header),
                        parents,
                        channel,
                        cancel,
                    );
                }
                PrimaryRequest::PeerExchange { .. } => {
                    warn!(target: "primary::network", "primary application received unexpected peer exchange message");
                }
                PrimaryRequest::EpochRecord { epoch, hash } => {
                    self.process_epoch_record_request(peer, epoch, hash, channel, cancel)
                }
            },
            NetworkEvent::Gossip(gossip) => {
                self.process_gossip(*gossip);
            }
            NetworkEvent::Error(msg, channel) => {
                let err = PrimaryResponse::Error(PrimaryRPCError(msg));
                let network_handle = self.network_handle.clone();
                self.task_spawner.spawn_task("report request error", async move {
                    let _ = network_handle.handle.send_response(err, channel).await;
                    Ok(())
                });
            }
            NetworkEvent::InboundStream { peer, stream } => {
                self.process_inbound_sync_stream(peer, stream)
            }
        }
    }

    /// Process vote request.
    ///
    /// Spawn a task to evaluate a peer's proposed header and return a response.
    fn process_vote_request(
        &self,
        peer: BlsPublicKey,
        header: Header,
        parents: Vec<Certificate>,
        channel: ResponseChannel<PrimaryResponse>,
        cancel: oneshot::Receiver<()>,
    ) {
        // Serve budget: offer the request to the vote class before any work for it. `None` means
        // the class has no free permit; the shed is already counted under `serve_budget`.
        // Dropping the response channel and the cancel receiver sends no reply, so the swarm
        // also counts the request as an `omitted` failure, exactly as an admission shed does.
        // The default budget is unbounded, so this only observes until an operator sets
        // `serve_budget.vote`. An enforcing vote class also caps each peer at
        // `MAX_PERMITS_PER_PEER`, so one committee peer cannot hold the whole pool while its
        // requests wait in `RequestHandler::vote`: on its author lock, and in the bounded wait for
        // execution before that lock.
        if let Some(serve_permit) =
            self.network_handle.handle.serve_permits().try_acquire(ServiceClass::Vote, peer)
        {
            // clone for spawned tasks
            let request_handler = self.request_handler.clone();
            let network_handle = self.network_handle.clone();
            let task_name = format!("VoteRequest-{}", header.digest());

            self.task_spawner.spawn_task(task_name, async move {
                // hold the serve permit for the task's lifetime, so every exit releases it
                let _serve_permit = serve_permit;
                tokio::select! {
                    vote = request_handler.vote(peer, header, parents) => {
                        // report penalty if any
                        //
                        // votes are consensus-critical, so a peer that returns a penalizable
                        // error must pay the same reputational cost as on every other request
                        // handler. Route the error through the central PrimaryNetworkError →
                        // Penalty table before collapsing it into a response, instead of
                        // silently dropping it.
                        if let Err(ref e) = vote {
                            if let Some(penalty) = e.into() {
                                network_handle.report_penalty(peer, penalty).await;
                            }
                        }

                        let response = vote.into_response();
                        let _ = network_handle.handle.send_response(response, channel).await;
                    }
                    // cancel notification from network layer
                    _ = cancel => (),
                }
                Ok(())
            });
        }
    }

    /// Attempt to retrieve consensus chain header from the database.
    fn process_epoch_record_request(
        &self,
        peer: BlsPublicKey,
        epoch: Option<Epoch>,
        hash: Option<EpochDigest>,
        channel: ResponseChannel<PrimaryResponse>,
        cancel: oneshot::Receiver<()>,
    ) {
        // Admission control: bound concurrent epoch-record serving globally and per peer.
        //
        // This request-response arm is reachable by any peer whose identity resolves (not
        // committee membership) and each serve does real work (a database read) while returning
        // no penalty for an unavailable epoch. Without a bound a peer could spawn unbounded,
        // penalty-free serve tasks. The permit is held for the serve's lifetime. A record without
        // its certificate is answered as unavailable at once (no wait), so that lifetime is only
        // the lookup and the response. See GHSA-vc2r-9cp2-w74j.
        let Some(permit) =
            try_admit_epoch_record(&self.epoch_record_semaphore, &self.epoch_record_peers, peer)
        else {
            // At capacity: shed in O(1) by dropping the response channel rather than spawning
            // work, so a flood beyond the cap costs only a permit try. Dropping the channel sends
            // no rejection over the wire, so the caller (`request_epoch_cert`) rotates to another
            // peer only after its request-response timeout elapses; that is added catch-up latency
            // on a background path, not a hang, and only while this primary is at capacity.
            // Replying "at capacity" instead would reintroduce a per-request task spawn, which is
            // exactly what this bound removes.
            self.epoch_record_admission_shed.record();
            return;
        };

        // Serve budget: after the admission cap, offer the request to the epoch-record class.
        // `None` sheds it the same way as the admission cap does; the shed is already counted
        // under `serve_budget`, and the admission permit releases on return. The default budget
        // is unbounded, so this only observes until an operator sets `serve_budget.epoch_record`.
        if let Some(serve_permit) =
            self.network_handle.handle.serve_permits().try_acquire(ServiceClass::EpochRecord, peer)
        {
            // clone for spawned tasks
            let request_handler = self.request_handler.clone();
            let network_handle = self.network_handle.clone();
            let task_name = format!("ConsensusOutputReq-{peer}");
            self.task_spawner.spawn_task(task_name, async move {
                // hold the admission permit for the serve's lifetime; dropping it on completion
                // (or cancel) frees the global slot and decrements the per-peer count
                let _permit = permit;
                // hold the serve permit for the task's lifetime, so every exit releases it
                let _serve_permit = serve_permit;
                tokio::select! {
                    header =
                        request_handler.retrieve_epoch_record(epoch, hash) => {
                            // penalize peer's reputation for bad request
                            if let Err(err) = &header {
                                if let Some(penalty) = err.into() {
                                    network_handle.report_penalty(peer, penalty).await;
                                }
                            }
                            let response = header.into_response();
                            let _ = network_handle.handle.send_response(response, channel).await;
                        }
                    // cancel notification from network layer
                    _ = cancel => (),
                }
                Ok(())
            });
        }
    }

    /// Process gossip from committee.
    ///
    /// Each message first takes a verification slot keyed by its author, else its relayer, else
    /// one shared bucket for gossip with neither identity resolved, at
    /// [`MAX_PENDING_GOSSIP_PER_PEER`] per key (#1772). With no free slot the message is not
    /// processed: its ticket drops and reports `Ignore`, and no peer is charged. The slot is held
    /// only through decode, the committee lookup and the signature check, and the handler frees it
    /// at the verdict. Downstream work on verified gossip is not bounded here. That is safe because
    /// only signed messages from committee members, and certificates signed by a quorum of the
    /// committee, reach it.
    ///
    /// A fault of the strike class on a frame that the author delivered itself also strikes the
    /// author in [`GossipSlots`] (see [`gossip_author_to_strike`]): that author's
    /// gossip is ignored for [`GOSSIP_AUTHOR_COOLDOWN_BASE`], doubling per strike up to
    /// [`GOSSIP_AUTHOR_COOLDOWN_MAX`], because the peer manager exempts committee keys from
    /// penalties and the cooldown is the cost the author pays.
    fn process_gossip(&self, gossip: GossipPayload<Req, Res>) {
        let GossipPayload { message: msg, relayer, author, validation } = gossip;
        self.gossip_slots.admit(validation, author, relayer).map_or_else(
            || {
                debug!(
                    target: "primary::network",
                    ?author,
                    ?relayer,
                    "gossip verification slots exhausted, ignoring"
                );
            },
            |mut pending| {
                // clone for spawned tasks
                let request_handler = self.request_handler.clone();
                let network_handle = self.network_handle.clone();
                let gossip_slots = self.gossip_slots.clone();
                let relayer_label = relayer
                    .as_ref()
                    .map_or_else(|| "unresolved".to_string(), |bls| bls.to_string());
                let task_name = format!("ProcessGossip-{}-{relayer_label}", msg.topic);
                // spawn task to process gossip
                self.task_spawner.spawn_task(task_name, async move {
                    if let Err(e) = request_handler.process_gossip_with(&msg, &mut pending).await {
                        warn!(target: "primary::network", ?e, "process_gossip");
                        // Read before the settle, which consumes the ticket.
                        let was_pending = pending.is_pending();
                        // Report Reject for an author content fault while the ticket is pending.
                        // Any other error drops the ticket, which reports Ignore (#1772).
                        pending.settle_error(&e).await;
                        // The peer manager exempts committee keys from every penalty, so a fault
                        // of the strike class on the author's own delivery also cools down the
                        // author's gossip here. A relayed frame strikes no one (GHSA-vw36).
                        gossip_author_to_strike(&e, was_pending, author, relayer)
                            .into_iter()
                            .for_each(|struck| {
                                gossip_slots.strike(struck);
                                debug!(
                                    target: "primary::network",
                                    author = %struck,
                                    "author content fault on the author's own delivery, cooling down the author's gossip"
                                );
                            });
                        // Charge the accountable peer, and only once its BLS identity has resolved.
                        // A content-determined fault (malformed payload /
                        // mis-topic) is the message author's: the network
                        // layer forwarded it after a shallow check, so an honest
                        // relayer could not have screened it, and banning the relayer lets a
                        // Byzantine author partition the mesh (issues
                        // #801/#819). Every other fault is the relaying
                        // peer's, as before. `zip` skips the penalty when that peer is unresolved
                        // or the error carries no penalty.
                        let charged = if e.is_author_content_fault() { author } else { relayer };
                        if let Some((peer, penalty)) = charged.zip(Option::<Penalty>::from(&e)) {
                            network_handle.report_penalty(peer, penalty).await;
                        }
                        Err(e.into())
                    } else {
                        Ok(())
                    }
                });
            },
        );
    }

    /// Process an inbound sync stream.
    ///
    /// Admission runs on stream open, ahead of any task spawn (#1308). The stream takes a slot
    /// under the per-peer cap ([`MAX_PENDING_REQUESTS_PER_PEER`]), then, for a public peer, a
    /// lease from the key's opening hold budget ([`PUBLIC_OPENING_HOLD_BUDGET`] per
    /// [`PUBLIC_OPENING_HOLD_WINDOW`]), then a permit from the opening-read budget
    /// ([`MAX_CONCURRENT_OPENING_READS`], plus [`COMMITTEE_RESERVED_OPENING_READS`] per committee
    /// key); see [`OpeningAdmission`]. A stream that misses any of them takes the bounded shed
    /// path ([`Self::shed_inbound_sync_stream`]), which writes `Deny` without reading and without
    /// a charge: [`DenyReason::Busy`] for the per-peer stream cap or the opening hold budget, so
    /// the requester retries later, and [`DenyReason::AtCapacity`] for a full opening-read pool,
    /// so the requester retries elsewhere at once.
    ///
    /// An admitted stream runs [`admit_and_serve_sync_stream`] on its own task. The task reads
    /// the opening request frame (bounded by [`opening_read_bound`]), releases the opening-read
    /// grants lease first, and takes the serve grants of the request's class
    /// ([`SyncServePools`]) before [`RequestHandler`] serves it: a pool permit, and for a public
    /// peer the key's one serve slot ([`PUBLIC_SYNC_SERVES_PER_PEER`]) and a lease from its hold
    /// budget in the class. The per-peer slot is held for the life of the task and the serve
    /// grants only while the serve runs, so a silent peer holds no serve capacity. Each key of
    /// the current or the next committee may take its own reserve in each budget, no other key
    /// can take from it, and a committee key takes no serve slot, lease or hold budget. So
    /// neither peers outside the committee nor other committee keys can stop a lagging validator
    /// from syncing. See GHSA-9h5w-9282-pc3g, issue #1750 and GHSA-jr9x-f54c-2qh5.
    fn process_inbound_sync_stream(&self, peer: BlsPublicKey, stream: Stream) {
        let tier = self.reserved_peers.tier(&peer);
        // take every opening-phase grant before spawning; a stream that misses any of them takes
        // the bounded shed path instead, uncharged, so over-cap substream bursts cannot fan out
        // past the shed budget (#1308) and a public key outside its opening hold budget takes no
        // opening permit (GHSA-jr9x-f54c-2qh5)
        match try_admit_opening(&self.sync_admission, peer, tier) {
            OpeningDecision::Admit(admission) => {
                let serve_pools = self.sync_serve.clone();
                let handle = self.network_handle.clone();
                let request_handler = self.request_handler.clone();
                let consensus_chain = self.consensus_chain.clone();
                let task_name = format!("sync-epoch-pack-{peer}");
                self.task_spawner.spawn_task(task_name, async move {
                    let serve = move |stream, request| async move {
                        serve_sync_request(
                            &request_handler,
                            peer,
                            stream,
                            request,
                            &consensus_chain,
                        )
                        .await
                    };
                    admit_and_serve_sync_stream(stream, *admission, serve_pools, handle, serve)
                        .await;
                    Ok(())
                });
            }
            OpeningDecision::Shed(reason) => self.shed_inbound_sync_stream(peer, stream, reason),
        }
    }

    /// Shed a denied inbound sync stream on a budgeted task.
    ///
    /// Spawns a short-lived task that writes `Deny(reason)` and closes, so the requester learns at
    /// once why it was refused: [`DenyReason::Busy`] for the per-peer stream cap or the opening
    /// hold budget, so it retries later, and [`DenyReason::AtCapacity`] for a full opening-read
    /// pool, so it tries elsewhere. The spawn is
    /// gated by [`MAX_CONCURRENT_SHED_TASKS`]: past that budget the stream is
    /// dropped without spawning (the requester sees a reset), so a burst of
    /// over-cap substreams cannot fan out to unbounded tasks (#1308).
    fn shed_inbound_sync_stream(&self, peer: BlsPublicKey, stream: Stream, reason: DenyReason) {
        try_admit_shed(&self.shed_task_semaphore).map_or_else(
            || {
                debug!(target: "primary::network", %peer, "dropping inbound sync stream: shed budget exhausted");
            },
            |shed_permit| {
                let task_name = format!("shed-sync-epoch-pack-{peer}");
                self.task_spawner.spawn_task(task_name, async move {
                    // hold the shed budget slot for the lifetime of the task
                    let _shed_permit = shed_permit;
                    let mut stream = stream;
                    let (mut encode_buffer, mut compressed_buffer) = (Vec::new(), Vec::new());
                    debug!(
                        target: "primary::network", %peer, ?reason, "denying inbound sync stream"
                    );
                    // bound the best-effort shed write: a peer that applies receive
                    // backpressure and never reads must not pin the shed budget slot.
                    let _ = tokio::time::timeout(SYNC_REQUEST_READ_TIMEOUT, async {
                        let _ = write_frame(
                            &mut stream,
                            &SyncFrame::<PrimarySyncRequest>::Deny(reason),
                            &mut encode_buffer,
                            &mut compressed_buffer,
                            MAX_SYNC_REQUEST_FRAME_SIZE,
                        )
                        .await;
                        let _ = stream.close().await;
                    })
                    .await;
                    Ok(())
                });
            },
        )
    }
}

/// Defines how the network receiver handles incoming workers messages.
///
/// One instance is bound to each worker's `LocalNetwork` with that worker's id: the binding is
/// what establishes the reporting worker's identity. A message whose stamped id disagrees with
/// the instance it arrived on is rejected before it reaches the proposer's digest channel or
/// the payload store, so a mis-wired (or, once workers are remote, misbehaving) worker cannot
/// impersonate another worker's lane.
#[derive(Clone)]
pub(super) struct WorkerReceiverHandler<DB> {
    /// The worker id this instance is bound to.
    worker_id: WorkerId,
    consensus_bus: ConsensusBus,
    payload_store: DB,
}

impl<DB: PayloadStore> WorkerReceiverHandler<DB> {
    /// Create a new instance of Self bound to `worker_id`.
    pub(crate) fn new(worker_id: WorkerId, consensus_bus: ConsensusBus, payload_store: DB) -> Self {
        Self { worker_id, consensus_bus, payload_store }
    }

    /// Reject a message stamped with a different worker id than this instance is bound to.
    fn check_worker_id(&self, message_worker_id: WorkerId) -> eyre::Result<()> {
        if message_worker_id == self.worker_id {
            Ok(())
        } else {
            Err(eyre::eyre!(
                "message stamped with worker id {message_worker_id} arrived on the local network \
                 instance bound to worker id {}",
                self.worker_id
            ))
        }
    }
}

#[async_trait::async_trait]
impl<DB: Database> WorkerToPrimaryClient for WorkerReceiverHandler<DB> {
    async fn report_own_batch(&self, message: WorkerOwnBatchMessage) -> eyre::Result<()> {
        self.check_worker_id(message.worker_id())?;
        let (tx_ack, rx_ack) = oneshot::channel();
        let response = self
            .consensus_bus
            .our_digests()
            .send(OurDigestMessage {
                digest: message.digest(),
                worker_id: message.worker_id(),
                ack_channel: tx_ack,
            })
            .await?;

        // If we are ok, then wait for the ack
        rx_ack.await?;

        Ok(response)
    }

    async fn report_others_batch(&self, message: WorkerOthersBatchMessage) -> eyre::Result<()> {
        self.check_worker_id(message.worker_id())?;
        self.payload_store.write_payload(&message.digest(), &message.worker_id())?;
        Ok(())
    }
}

/// Responses to a vote request.
#[derive(Clone, Debug, PartialEq)]
pub enum RequestVoteResult {
    /// The peer's vote if the peer considered the proposed header valid.
    Vote(Vote),
    /// Missing certificates in order to vote.
    ///
    /// If the peer was unable to verify parents for a proposed header, they respond requesting
    /// the missing certificate by digest.
    MissingParents(Vec<HeaderDigest>),
}

/// Clip peer-supplied error text to its first [`MAX_PEER_ERROR_LEN`] characters.
///
/// Cuts on a character boundary, so multi-byte text never splits mid-character.
fn clip_peer_error(mut error: String) -> String {
    if let Some((end, _)) = error.char_indices().nth(MAX_PEER_ERROR_LEN) {
        error.truncate(end);
    }
    error
}

#[cfg(test)]
mod clip_peer_error_tests {
    use super::{clip_peer_error, MAX_PEER_ERROR_LEN};

    /// Text at or under the limit is kept whole; longer text keeps exactly the first
    /// [`MAX_PEER_ERROR_LEN`] characters, cut on a character boundary when they are multi-byte.
    #[test]
    fn clips_to_the_limit_on_a_char_boundary() {
        let short = "x".repeat(MAX_PEER_ERROR_LEN);
        assert_eq!(clip_peer_error(short.clone()), short);

        let long = "x".repeat(1 << 20);
        assert_eq!(clip_peer_error(long), "x".repeat(MAX_PEER_ERROR_LEN));

        // three bytes per char, so a byte-count cut would land mid-character
        let wide = "€".repeat(MAX_PEER_ERROR_LEN + 1);
        let clipped = clip_peer_error(wide);
        assert_eq!(clipped.chars().count(), MAX_PEER_ERROR_LEN);
        assert_eq!(clipped, "€".repeat(MAX_PEER_ERROR_LEN));
    }
}

/// Tests of the inbound sync admission budgets: the per-peer cap, the opening-read budget, and
/// the per-class serve pools with their committee reserves (GHSA-9h5w-9282-pc3g).
#[cfg(test)]
mod sync_admission_tests {
    use super::{
        admit_and_serve_sync_stream, gossip_author_to_strike, opening_read_bound,
        try_admit_opening, write_frame, DenyReason, GossipSlots, OpeningAdmission,
        PrimaryNetworkError, PrimaryNetworkHandle, Req, Res, ServeGrant, ServeHoldLimit,
        ServeRefusal, SyncClass, SyncFrame, SyncOpening, SyncServeOutcome, SyncServePools,
        COMMITTEE_RESERVED_OPENING_READS, COMMITTEE_RESERVED_SYNC_STREAMS,
        MAX_CONCURRENT_EPOCH_STREAMS, MAX_CONCURRENT_OPENING_READS, MAX_PENDING_GOSSIP_PER_PEER,
        MAX_PENDING_REQUESTS_PER_PEER, MAX_SYNC_REQUEST_FRAME_SIZE,
        PUBLIC_EPOCH_PACK_SERVE_TIMEOUT, PUBLIC_OPENING_HOLD_BUDGET, PUBLIC_OPENING_HOLD_WINDOW,
        PUBLIC_SYNC_REQUEST_READ_TIMEOUT, PUBLIC_SYNC_SERVES_PER_PEER,
        PUBLIC_SYNC_SERVE_HOLD_WINDOW, PUBLIC_SYNC_SERVE_TIMEOUT, SYNC_REQUEST_READ_TIMEOUT,
    };
    use crate::error::CertManagerError;
    use futures::{io::Cursor, AsyncRead, AsyncWrite, StreamExt as _};
    use rand::{rngs::StdRng, SeedableRng as _};
    use std::{
        future::Future,
        io,
        pin::Pin,
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
        task::{Context, Poll},
        time::{Duration, Instant},
    };
    use tn_network_libp2p::{
        types::NetworkCommand, PeerSlots, PeerTier, Penalty, PrimarySyncRequest, ReservedPeers,
        ReservedPool,
    };
    use tn_types::{
        error::CertificateError, BlsKeypair, BlsPublicKey, ConsensusHeaderDigest, HeaderDigest,
    };
    use tokio::{sync::mpsc, task::JoinHandle};

    /// Every serve class.
    const CLASSES: [SyncClass; 3] =
        [SyncClass::EpochPack, SyncClass::MissingCertificates, SyncClass::ConsensusOutput];

    /// A deterministic BLS public key for `seed`.
    fn key(seed: u64) -> BlsPublicKey {
        *BlsKeypair::generate(&mut StdRng::seed_from_u64(seed)).public()
    }

    /// True when the serve pool of `class` still has its whole public share.
    fn public_share_whole(pools: &SyncServePools, class: SyncClass) -> bool {
        pools.pool(class).available_public() == MAX_CONCURRENT_EPOCH_STREAMS
    }

    /// True when every serve pool still has all of its public permits and all of the reserved
    /// permits of `committee`.
    fn serve_pools_untouched(pools: &SyncServePools, committee: &BlsPublicKey) -> bool {
        let whole = |class: SyncClass| {
            let pool = pools.pool(class);
            pool.available_public() == MAX_CONCURRENT_EPOCH_STREAMS
                && pool.available_reserved(committee) == COMMITTEE_RESERVED_SYNC_STREAMS
        };
        CLASSES.into_iter().all(whole)
    }

    /// The opening-read budget at its production sizes.
    fn opening_pool() -> ReservedPool {
        ReservedPool::new(MAX_CONCURRENT_OPENING_READS, COMMITTEE_RESERVED_OPENING_READS)
    }

    /// Let the spawned tasks run until each one waits on the paused clock or finishes.
    async fn settle() {
        futures::stream::iter(0..16).for_each(|_| tokio::task::yield_now()).await;
    }

    /// The peer of a mild penalty report, or `None` for a different command.
    fn mild_penalty_peer(command: NetworkCommand<Req, Res>) -> Option<BlsPublicKey> {
        if let NetworkCommand::ReportPenalty { peer, penalty: Penalty::Mild } = command {
            Some(peer)
        } else {
            None
        }
    }

    /// A requester that opens a sync stream and never sends its request frame. Reads stay
    /// pending; writes and the close succeed at once.
    #[derive(Debug)]
    struct SilentStream;

    impl AsyncRead for SilentStream {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for SilentStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    /// A requester that sends `wire` as its opening bytes only after `delay`. Reads stay pending
    /// until the delay ends and then drain `wire`; writes, flushes and the close succeed at once,
    /// and every written byte is kept in `written`.
    #[derive(Debug)]
    struct DelayedStream {
        /// The wait before the opening bytes arrive.
        delay: Pin<Box<tokio::time::Sleep>>,
        /// The opening bytes.
        wire: Cursor<Vec<u8>>,
        /// Every byte the responder wrote, shared with the handle that [`Self::written`] gives.
        written: Arc<std::sync::Mutex<Vec<u8>>>,
    }

    impl DelayedStream {
        /// A stream whose opening bytes `wire` arrive after `delay`.
        fn new(delay: Duration, wire: Vec<u8>) -> Self {
            Self {
                delay: Box::pin(tokio::time::sleep(delay)),
                wire: Cursor::new(wire),
                written: Arc::default(),
            }
        }

        /// A handle to the bytes the responder writes to this stream.
        fn written(&self) -> Arc<std::sync::Mutex<Vec<u8>>> {
            self.written.clone()
        }
    }

    impl AsyncRead for DelayedStream {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            std::task::ready!(this.delay.as_mut().poll(cx));
            Pin::new(&mut this.wire).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for DelayedStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.written.lock().into_iter().for_each(|mut written| written.extend_from_slice(buf));
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    /// The inbound sync admission state of one responder, wired the way the primary network
    /// wires it.
    struct Responder {
        /// The committee tier.
        reserved: ReservedPeers,
        /// The opening-phase budgets: the per-peer cap, the opening-read pool and the public
        /// opening hold budget.
        admission: OpeningAdmission,
        /// The per-class serve pools.
        pools: SyncServePools,
        /// The handle that receives penalty reports.
        handle: PrimaryNetworkHandle,
        /// Set when any stream reaches its serve.
        served: Arc<AtomicBool>,
    }

    impl Responder {
        /// A responder whose committee tier is `committee`, and the receiver of its commands.
        fn new(committee: BlsPublicKey) -> (Self, mpsc::Receiver<NetworkCommand<Req, Res>>) {
            let (sender, commands) = mpsc::channel(64);
            let responder = Self {
                reserved: ReservedPeers::new([committee]),
                admission: OpeningAdmission::new(),
                pools: SyncServePools::new(),
                handle: PrimaryNetworkHandle::new_for_test(sender),
                served: Arc::new(AtomicBool::new(false)),
            };
            (responder, commands)
        }

        /// Admit a silent stream from `peer` the way the primary network does and drive it on a
        /// task. `None` when the stream would be shed.
        fn open_silent_stream(&self, peer: BlsPublicKey) -> Option<JoinHandle<()>> {
            let tier = self.reserved.tier(&peer);
            try_admit_opening(&self.admission, peer, tier).admitted().map(|grant| {
                let (pools, net) = (self.pools.clone(), self.handle.clone());
                let served = self.served.clone();
                let serve = move |_stream: SilentStream, _request: PrimarySyncRequest| {
                    served.store(true, Ordering::SeqCst);
                    std::future::ready(SyncServeOutcome::Completed)
                };
                tokio::spawn(admit_and_serve_sync_stream(SilentStream, grant, pools, net, serve))
            })
        }

        /// Admit `stream` from `peer` the way the primary network does and drive it on a task
        /// with `serve`. `None` when the stream would be shed.
        fn open_stream<S, F, Fut>(
            &self,
            peer: BlsPublicKey,
            stream: S,
            serve: F,
        ) -> Option<JoinHandle<()>>
        where
            S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
            F: FnOnce(S, PrimarySyncRequest) -> Fut + Send + 'static,
            Fut: Future<Output = SyncServeOutcome> + Send + 'static,
        {
            let tier = self.reserved.tier(&peer);
            try_admit_opening(&self.admission, peer, tier).admitted().map(|grant| {
                let (pools, net) = (self.pools.clone(), self.handle.clone());
                tokio::spawn(admit_and_serve_sync_stream(stream, grant, pools, net, serve))
            })
        }

        /// The in-flight stream count of each of `peers`.
        fn in_flight(&self, peers: &[BlsPublicKey]) -> Vec<usize> {
            peers.iter().map(|peer| self.admission.slots.in_flight(peer)).collect()
        }

        /// The opening-read pool.
        fn opening(&self) -> &ReservedPool {
            &self.admission.pool
        }
    }

    /// A quarter of the public opening-read bound: the spacing of the silent-stream opens.
    fn opening_step() -> Duration {
        opening_read_bound(PeerTier::Public) / 4
    }

    /// Open a silent stream from `peer`, let the responder task start, then let one opening step
    /// pass.
    async fn open_then_wait(responder: &Responder, peer: BlsPublicKey) -> Option<JoinHandle<()>> {
        let task = responder.open_silent_stream(peer);
        settle().await;
        tokio::time::advance(opening_step()).await;
        task
    }

    /// A requester that sends `wire` as its opening bytes and then grants no receive credit:
    /// reads drain `wire` and then report the end of the stream, while writes, flushes and the
    /// close stay pending.
    #[derive(Debug)]
    struct StuckWriterStream {
        /// The opening bytes.
        wire: Cursor<Vec<u8>>,
    }

    impl StuckWriterStream {
        /// A stuck writer whose opening bytes are `wire`.
        fn new(wire: Vec<u8>) -> Self {
            Self { wire: Cursor::new(wire) }
        }
    }

    impl AsyncRead for StuckWriterStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.wire).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for StuckWriterStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Pending
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }

        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    /// A serve that records in `served` that it started and then never finishes.
    fn pending_serve<S: 'static>(
        served: Arc<AtomicBool>,
    ) -> impl FnOnce(S, PrimarySyncRequest) -> std::future::Pending<SyncServeOutcome> + Send + 'static
    {
        move |_stream: S, _request: PrimarySyncRequest| {
            served.store(true, Ordering::SeqCst);
            std::future::pending()
        }
    }

    /// A serve that records in `served` that it ran and then completes at once.
    fn completed_serve<S: 'static>(
        served: Arc<AtomicBool>,
    ) -> impl FnOnce(S, PrimarySyncRequest) -> std::future::Ready<SyncServeOutcome> + Send + 'static
    {
        move |_stream: S, _request: PrimarySyncRequest| {
            served.store(true, Ordering::SeqCst);
            std::future::ready(SyncServeOutcome::Completed)
        }
    }

    /// The wire bytes of `frame`.
    async fn encoded(frame: SyncFrame<PrimarySyncRequest>) -> Vec<u8> {
        let (mut wire, mut encode_buffer, mut compressed_buffer) =
            (Vec::new(), Vec::new(), Vec::new());
        let written = write_frame(
            &mut wire,
            &frame,
            &mut encode_buffer,
            &mut compressed_buffer,
            MAX_SYNC_REQUEST_FRAME_SIZE,
        )
        .await;
        assert!(written.is_ok());
        wire
    }

    /// Open one stuck-writer stream per peer of `peers`, each with the opening bytes `wire`, and
    /// check that every opening permit is released as soon as the opening read ends, while the
    /// bounded close or control write is still pending. Returns the mild penalties, in order,
    /// once every task has ended.
    async fn open_stuck_streams(
        responder: &Responder,
        commands: &mut mpsc::Receiver<NetworkCommand<Req, Res>>,
        peers: &[BlsPublicKey],
        wire: &[u8],
    ) -> Vec<Option<BlsPublicKey>> {
        let opened: Option<Vec<JoinHandle<()>>> = peers
            .iter()
            .map(|&peer| {
                let stream = StuckWriterStream::new(wire.to_vec());
                responder.open_stream(peer, stream, pending_serve(responder.served.clone()))
            })
            .collect();
        settle().await;
        // the opening read ended at once, and its permit is free while the close or the control
        // write is still pending
        assert_eq!(responder.opening().available_public(), MAX_CONCURRENT_OPENING_READS);
        let reserves: Vec<_> =
            peers.iter().map(|peer| responder.opening().available_reserved(peer)).collect();
        assert_eq!(reserves, vec![COMMITTEE_RESERVED_OPENING_READS; peers.len()]);
        assert!(opened.as_ref().is_some_and(|tasks| tasks.iter().all(|task| !task.is_finished())));
        assert_eq!(responder.in_flight(peers), vec![1; peers.len()]);
        // the bounded close or control write gives up, and the task ends
        let bound =
            SYNC_REQUEST_READ_TIMEOUT.saturating_mul(2).saturating_add(Duration::from_millis(1));
        tokio::time::advance(bound).await;
        settle().await;
        assert!(opened.is_some_and(|tasks| tasks.iter().all(JoinHandle::is_finished)));
        assert_eq!(responder.in_flight(peers), vec![0; peers.len()]);
        assert!(!responder.served.load(Ordering::SeqCst));
        std::iter::from_fn(|| commands.try_recv().ok()).map(mild_penalty_peer).collect()
    }

    /// Public keys that fill the public share of a serve class cannot lock out a committee key,
    /// and one committee key cannot take the reserve of another (issue #1750). Three public keys
    /// at the per-peer cap (two, two and one streams) fill the share of five, and a fourth public
    /// key is refused. A committee key is served from its own reserve until that reserve is empty,
    /// and then it is refused. A second committee key still has its whole reserve and is served.
    /// The other classes keep their whole share, and released permits refill the public share.
    #[test]
    fn committee_key_is_served_when_public_keys_fill_a_serve_class() {
        let (committee, other) = (key(1), key(4));
        let reserved = ReservedPeers::new([committee, other]);
        let slots = PeerSlots::new(MAX_PENDING_REQUESTS_PER_PEER);
        let pools = SyncServePools::new();
        let pool = pools.pool(SyncClass::EpochPack);
        let held: Option<Vec<_>> = [(key(10), 2), (key(11), 2), (key(12), 1)]
            .into_iter()
            .flat_map(|(peer, count)| std::iter::repeat_n(peer, count))
            .map(|peer| slots.try_take(peer).zip(pool.try_acquire(&peer, reserved.tier(&peer))))
            .collect();
        assert_eq!(held.as_ref().map(Vec::len), Some(MAX_CONCURRENT_EPOCH_STREAMS));
        assert_eq!(pool.available_public(), 0);
        // a third stream from a public key at the per-peer cap is refused by its slot
        assert!(slots.try_take(key(10)).is_none());
        // a fourth public key has a free slot but no serve permit
        assert!(slots.try_take(key(13)).is_some());
        assert!(pool.try_acquire(&key(13), reserved.tier(&key(13))).is_none());
        // the committee key is served from its own reserve until that reserve is empty
        assert_eq!(reserved.tier(&committee), PeerTier::Committee);
        let committee_permits: Option<Vec<_>> =
            std::iter::repeat_with(|| pool.try_acquire(&committee, reserved.tier(&committee)))
                .take(COMMITTEE_RESERVED_SYNC_STREAMS)
                .collect();
        assert!(committee_permits.is_some());
        assert_eq!(pool.available_reserved(&committee), 0);
        assert!(pool.try_acquire(&committee, reserved.tier(&committee)).is_none());
        // a second committee key keeps its whole reserve and is still served
        assert_eq!(pool.available_reserved(&other), COMMITTEE_RESERVED_SYNC_STREAMS);
        let other_permit = pool.try_acquire(&other, reserved.tier(&other));
        assert!(other_permit.is_some());
        assert_eq!(
            pool.available_reserved(&other),
            COMMITTEE_RESERVED_SYNC_STREAMS.saturating_sub(1)
        );
        // a flood of one class does not touch the other classes
        assert!(public_share_whole(&pools, SyncClass::MissingCertificates));
        assert!(public_share_whole(&pools, SyncClass::ConsensusOutput));
        // released permits refill the public share
        drop(held);
        assert_eq!(pool.available_public(), MAX_CONCURRENT_EPOCH_STREAMS);
        assert!(pool.try_acquire(&key(13), reserved.tier(&key(13))).is_some());
    }

    /// Opening reads draw only on the opening-read budget. Four public keys at the per-peer cap
    /// fill its public share of eight, and a fifth public key is refused. A committee key opens
    /// from its own reserve until that reserve is empty, and then it is refused. A second
    /// committee key still has its whole reserve and opens from it (issue #1750). Every serve
    /// pool stays whole.
    #[test]
    fn opening_reads_leave_the_serve_pools_untouched() {
        let (committee, other) = (key(2), key(5));
        let reserved = ReservedPeers::new([committee, other]);
        let slots = PeerSlots::new(MAX_PENDING_REQUESTS_PER_PEER);
        let opening = opening_pool();
        let pools = SyncServePools::new();
        let held: Option<Vec<_>> = (20..24)
            .flat_map(|seed| std::iter::repeat_n(key(seed), MAX_PENDING_REQUESTS_PER_PEER))
            .map(|peer| slots.try_take(peer).zip(opening.try_acquire(&peer, reserved.tier(&peer))))
            .collect();
        assert_eq!(held.as_ref().map(Vec::len), Some(MAX_CONCURRENT_OPENING_READS));
        assert_eq!(opening.available_public(), 0);
        assert!(opening.try_acquire(&key(24), reserved.tier(&key(24))).is_none());
        // the committee key opens from its own reserve until that reserve is empty
        let committee_opening: Option<Vec<_>> =
            std::iter::repeat_with(|| opening.try_acquire(&committee, reserved.tier(&committee)))
                .take(COMMITTEE_RESERVED_OPENING_READS)
                .collect();
        assert!(committee_opening.is_some());
        assert_eq!(opening.available_reserved(&committee), 0);
        assert!(opening.try_acquire(&committee, reserved.tier(&committee)).is_none());
        // a second committee key keeps its whole reserve and still opens
        assert_eq!(opening.available_reserved(&other), COMMITTEE_RESERVED_OPENING_READS);
        let other_opening = opening.try_acquire(&other, reserved.tier(&other));
        assert!(other_opening.is_some());
        assert!(serve_pools_untouched(&pools, &committee));
        assert!(serve_pools_untouched(&pools, &other));
        drop((held, committee_opening, other_opening));
        assert_eq!(opening.available_public(), MAX_CONCURRENT_OPENING_READS);
        assert_eq!(opening.available_reserved(&committee), COMMITTEE_RESERVED_OPENING_READS);
        assert_eq!(opening.available_reserved(&other), COMMITTEE_RESERVED_OPENING_READS);
    }

    /// A struck author gets no gossip slot during its cooldown, the hold doubles per strike, and
    /// it stops at the cap. Other authors are not affected (#1772).
    #[test]
    fn gossip_author_cooldown_ignores_struck_author() {
        let slots = GossipSlots::new(MAX_PENDING_GOSSIP_PER_PEER);
        let t0 = Instant::now();
        let s = Duration::from_secs;
        slots.strike_at(key(1), t0);
        assert!(slots.take_at(Some(key(1)), None, t0).is_none());
        // a resolved relayer does not give a struck author a slot
        assert!(slots.take_at(Some(key(1)), Some(key(2)), t0).is_none());
        assert!(slots.take_at(Some(key(2)), None, t0).is_some());
        assert!(slots.take_at(Some(key(1)), None, t0 + s(9)).is_none());
        // the first hold is over
        assert!(slots.take_at(Some(key(1)), None, t0 + s(10)).is_some());
        // the second strike holds for 20 s
        slots.strike_at(key(1), t0 + s(10));
        assert!(slots.take_at(Some(key(1)), None, t0 + s(29)).is_none());
        assert!(slots.take_at(Some(key(1)), None, t0 + s(30)).is_some());
        // more strikes stop at the cap
        (0..5).for_each(|_| slots.strike_at(key(1), t0 + s(30)));
        assert_eq!(slots.cooldown_until(&key(1)), Some(t0 + s(30) + s(160)));
    }

    /// Only the author's own delivery of a pending frame strikes the author, and only for a fault
    /// of the strike class. A relayed frame, an unresolved relayer and a settled ticket strike no
    /// one (#1772, GHSA-vw36).
    #[test]
    fn gossip_author_strike_needs_own_pending_delivery() {
        let (author, relayer) = (key(40), key(41));
        let strike = |e: &PrimaryNetworkError, was_pending: bool, from: Option<BlsPublicKey>| {
            gossip_author_to_strike(e, was_pending, Some(author), from)
        };
        let forged = PrimaryNetworkError::Certificate(CertManagerError::Certificate(
            CertificateError::InvalidSignature,
        ));
        // own delivery
        assert_eq!(strike(&forged, true, Some(author)), Some(author));
        // relayed
        assert_eq!(strike(&forged, true, Some(relayer)), None);
        // unresolved relayer
        assert_eq!(strike(&forged, true, None), None);
        // already settled
        assert_eq!(strike(&forged, false, Some(author)), None);
        // a consensus result with a bad signature strikes, though its penalty is mild
        let forged_result =
            PrimaryNetworkError::UnknownConsensusHeaderCert(ConsensusHeaderDigest::default());
        assert_eq!(strike(&forged_result, true, Some(author)), Some(author));
        // a mild certificate fault does not strike
        let too_old = PrimaryNetworkError::Certificate(CertManagerError::Certificate(
            CertificateError::TooOld(HeaderDigest::default(), 1, 2),
        ));
        assert_eq!(strike(&too_old, true, Some(author)), None);
    }

    /// Silent streams hold only the opening-read budget, and only until the opening read for
    /// their tier times out (one second for a public peer, five for the committee peer). The
    /// serve pools stay whole, each stream frees its opening permit and its peer slot at its own
    /// timeout, nothing is served, and each public peer (but not the committee peer) is charged
    /// one mild penalty.
    #[tokio::test(start_paused = true)]
    async fn silent_streams_hold_only_the_opening_budget_and_are_charged() {
        let (committee, first, second, third) = (key(3), key(30), key(31), key(32));
        let peers = [committee, first, second, third];
        let (open_cap, open_reserve) =
            (MAX_CONCURRENT_OPENING_READS, COMMITTEE_RESERVED_OPENING_READS);
        let (responder, mut commands) = Responder::new(committee);
        let mut charged = || {
            let reports = std::iter::from_fn(|| commands.try_recv().ok());
            reports.map(mild_penalty_peer).collect::<Vec<_>>()
        };
        // the committee stream and the first public stream open at 0 ms, the others one and two
        // opening steps (250 ms each) later
        let opened = [
            responder.open_silent_stream(committee),
            open_then_wait(&responder, first).await,
            open_then_wait(&responder, second).await,
            open_then_wait(&responder, third).await,
        ];
        let tasks: Option<Vec<JoinHandle<()>>> = opened.into_iter().collect();
        assert!(tasks.is_some());

        // 750 ms: four opening reads are in flight, and no serve permit is taken
        assert_eq!(responder.opening().available_public(), open_cap.saturating_sub(3));
        assert_eq!(
            responder.opening().available_reserved(&committee),
            open_reserve.saturating_sub(1)
        );
        assert_eq!(responder.in_flight(&peers), vec![1, 1, 1, 1]);
        assert!(serve_pools_untouched(&responder.pools, &committee));

        // 1125 ms: only the first public read timed out, and only its peer is charged
        tokio::time::advance(opening_step().saturating_add(opening_step() / 2)).await;
        settle().await;
        assert_eq!(responder.opening().available_public(), open_cap.saturating_sub(2));
        assert_eq!(
            responder.opening().available_reserved(&committee),
            open_reserve.saturating_sub(1)
        );
        assert_eq!(responder.in_flight(&peers), vec![1, 0, 1, 1]);
        assert!(serve_pools_untouched(&responder.pools, &committee));
        assert_eq!(charged(), vec![Some(first)]);

        // 1625 ms: the other public reads timed out, and the public share is whole again
        tokio::time::advance(opening_step().saturating_mul(2)).await;
        settle().await;
        assert_eq!(responder.opening().available_public(), open_cap);
        assert_eq!(
            responder.opening().available_reserved(&committee),
            open_reserve.saturating_sub(1)
        );
        assert_eq!(responder.in_flight(&peers), vec![1, 0, 0, 0]);
        assert!(serve_pools_untouched(&responder.pools, &committee));
        let later = charged();
        assert_eq!(later.len(), 2);
        assert!(later.contains(&Some(second)) && later.contains(&Some(third)));

        // the committee read times out at its own, longer bound: every budget is whole, nothing
        // is served, and the committee peer is not charged
        tokio::time::advance(opening_read_bound(PeerTier::Committee)).await;
        settle().await;
        assert_eq!(responder.opening().available_public(), open_cap);
        assert_eq!(responder.opening().available_reserved(&committee), open_reserve);
        assert_eq!(responder.in_flight(&peers), vec![0, 0, 0, 0]);
        assert!(tasks.is_some_and(|tasks| tasks.iter().all(JoinHandle::is_finished)));
        assert!(serve_pools_untouched(&responder.pools, &committee));
        assert!(!responder.served.load(Ordering::SeqCst));
        assert!(charged().is_empty());
    }

    /// A stream whose opening frame is unreadable (the requester ends its write side at once, so
    /// the read ends early) frees its opening permit as soon as the read ends, holds no serve
    /// permit while its close is pending, and costs a public peer one mild penalty. The committee
    /// peer is not charged.
    #[tokio::test(start_paused = true)]
    async fn unreadable_openings_free_the_budget_and_are_charged() {
        let (committee, public) = (key(4), key(40));
        let (responder, mut commands) = Responder::new(committee);
        let peers = [committee, public];
        let charged = open_stuck_streams(&responder, &mut commands, &peers, &[]).await;
        assert_eq!(charged, vec![Some(public)]);
        assert!(serve_pools_untouched(&responder.pools, &committee));
    }

    /// A stream whose opening frame is not a request frees its opening permit as soon as the
    /// read ends, holds no serve permit while its malformed-frame answer is pending, and costs a
    /// public peer one mild penalty. The committee peer is not charged.
    #[tokio::test(start_paused = true)]
    async fn unexpected_openings_free_the_budget_and_are_charged() {
        let (committee, public) = (key(5), key(50));
        let (responder, mut commands) = Responder::new(committee);
        let peers = [committee, public];
        let wire = encoded(SyncFrame::Ack).await;
        let charged = open_stuck_streams(&responder, &mut commands, &peers, &wire).await;
        assert_eq!(charged, vec![Some(public)]);
        assert!(serve_pools_untouched(&responder.pools, &committee));
    }

    /// A request for a class whose public share is full is refused: it frees its opening permit
    /// as soon as the read ends, holds no serve permit while its refusal is pending, and is not
    /// charged.
    #[tokio::test(start_paused = true)]
    async fn at_capacity_openings_free_the_budget_without_a_charge() {
        let (committee, first, second) = (key(6), key(60), key(61));
        let (responder, mut commands) = Responder::new(committee);
        let pool = responder.pools.pool(SyncClass::EpochPack);
        let held: Option<Vec<_>> =
            std::iter::repeat_with(|| pool.try_acquire(&key(62), PeerTier::Public))
                .take(MAX_CONCURRENT_EPOCH_STREAMS)
                .collect();
        assert_eq!(held.as_ref().map(Vec::len), Some(MAX_CONCURRENT_EPOCH_STREAMS));
        let wire = encoded(SyncFrame::Req(PrimarySyncRequest::EpochPack { epoch: 0 })).await;
        let peers = [first, second];
        let charged = open_stuck_streams(&responder, &mut commands, &peers, &wire).await;
        assert_eq!(charged, vec![]);
        assert_eq!(pool.available_reserved(&committee), COMMITTEE_RESERVED_SYNC_STREAMS);
        drop(held);
        assert!(serve_pools_untouched(&responder.pools, &committee));
    }

    /// A valid request that arrives in the second half of the public opening window is admitted
    /// and served, but charged, so four identities cannot park eight opening permits for free.
    #[tokio::test(start_paused = true)]
    async fn late_valid_public_openings_are_charged() {
        let committee = key(9);
        let (responder, mut commands) = Responder::new(committee);
        let peers = [key(90), key(91), key(92), key(93)];
        let late = PUBLIC_SYNC_REQUEST_READ_TIMEOUT.saturating_sub(Duration::from_millis(1));
        let wire = encoded(SyncFrame::Req(PrimarySyncRequest::EpochPack { epoch: 0 })).await;
        // each public key opens two streams whose request arrives just inside the window
        let opened: Option<Vec<JoinHandle<()>>> = peers
            .iter()
            .flat_map(|&peer| std::iter::repeat_n(peer, MAX_PENDING_REQUESTS_PER_PEER))
            .map(|peer| {
                let stream = DelayedStream::new(late, wire.clone());
                responder.open_stream(peer, stream, completed_serve(responder.served.clone()))
            })
            .collect();
        assert_eq!(opened.as_ref().map(Vec::len), Some(MAX_CONCURRENT_OPENING_READS));
        settle().await;
        // the eight openings hold the whole public opening share, and nothing is charged yet
        assert_eq!(responder.opening().available_public(), 0);
        assert!(opened.as_ref().is_some_and(|tasks| tasks.iter().all(|task| !task.is_finished())));
        assert!(commands.try_recv().is_err());
        // the requests arrive late: each one is admitted and served, and every budget is whole
        tokio::time::advance(late).await;
        settle().await;
        assert!(opened.is_some_and(|tasks| tasks.iter().all(JoinHandle::is_finished)));
        assert!(responder.served.load(Ordering::SeqCst));
        assert_eq!(responder.opening().available_public(), MAX_CONCURRENT_OPENING_READS);
        assert_eq!(
            responder.opening().available_reserved(&committee),
            COMMITTEE_RESERVED_OPENING_READS
        );
        assert_eq!(responder.in_flight(&peers), vec![0; peers.len()]);
        assert!(serve_pools_untouched(&responder.pools, &committee));
        // every late opening costs one mild penalty, two per key
        let reports = std::iter::from_fn(|| commands.try_recv().ok());
        let charged: Vec<_> = reports.map(mild_penalty_peer).collect();
        assert_eq!(charged.len(), MAX_CONCURRENT_OPENING_READS);
        let per_key: Vec<_> = peers
            .iter()
            .map(|&peer| charged.iter().filter(|charge| **charge == Some(peer)).count())
            .collect();
        assert_eq!(per_key, vec![MAX_PENDING_REQUESTS_PER_PEER; peers.len()]);
    }

    /// The whole-serve timeout is a stall, as is a timed-out write, and a finished serve is
    /// complete.
    #[tokio::test]
    async fn a_whole_serve_timeout_is_a_stall() {
        let elapsed = tokio::time::timeout(Duration::ZERO, std::future::pending::<()>())
            .await
            .expect_err("a zero timeout elapses");
        let io_error = |kind: io::ErrorKind| PrimaryNetworkError::StdIo(io::Error::from(kind));
        assert_eq!(
            SyncServeOutcome::of(&Err(PrimaryNetworkError::Timeout(elapsed))),
            SyncServeOutcome::Stalled
        );
        assert_eq!(
            SyncServeOutcome::of(&Err(io_error(io::ErrorKind::TimedOut))),
            SyncServeOutcome::Stalled
        );
        assert_eq!(SyncServeOutcome::of(&Ok(())), SyncServeOutcome::Completed);
    }

    /// A requester that stops or closes the stream during the serve is a stall, as on the worker.
    /// Any other I/O failure is a plain failure.
    #[test]
    fn a_reset_or_closed_stream_during_the_serve_is_a_stall() {
        let classify = |kind: io::ErrorKind| {
            SyncServeOutcome::of(&Err(PrimaryNetworkError::StdIo(io::Error::from(kind))))
        };
        assert_eq!(classify(io::ErrorKind::ConnectionReset), SyncServeOutcome::Stalled);
        assert_eq!(classify(io::ErrorKind::NotConnected), SyncServeOutcome::Stalled);
        assert_eq!(classify(io::ErrorKind::TimedOut), SyncServeOutcome::Stalled);
        assert_eq!(classify(io::ErrorKind::InvalidData), SyncServeOutcome::Failed);
    }

    /// A public-tier epoch-pack serve is cut at the hold limit: it holds its serve permit up to
    /// the limit, then the serve is dropped, the permit and the slot are freed, and the peer is
    /// charged one mild penalty.
    #[tokio::test(start_paused = true)]
    async fn public_epoch_pack_serves_are_cut_at_the_hold_limit() {
        let (committee, public) = (key(7), key(70));
        let (responder, mut commands) = Responder::new(committee);
        let wire = encoded(SyncFrame::Req(PrimarySyncRequest::EpochPack { epoch: 0 })).await;
        let stream = StuckWriterStream::new(wire);
        let serve = pending_serve(responder.served.clone());
        let task = responder.open_stream(public, stream, serve);
        assert!(task.is_some());
        settle().await;
        // the serve started: it holds one public epoch-pack permit and no opening permit
        assert!(responder.served.load(Ordering::SeqCst));
        let pool = responder.pools.pool(SyncClass::EpochPack);
        assert_eq!(pool.available_public(), MAX_CONCURRENT_EPOCH_STREAMS.saturating_sub(1));
        assert_eq!(responder.opening().available_public(), MAX_CONCURRENT_OPENING_READS);
        // just short of the limit the serve still holds its permit, and nothing is charged
        let almost = PUBLIC_EPOCH_PACK_SERVE_TIMEOUT.saturating_sub(Duration::from_millis(1));
        tokio::time::advance(almost).await;
        settle().await;
        assert_eq!(pool.available_public(), MAX_CONCURRENT_EPOCH_STREAMS.saturating_sub(1));
        assert!(task.as_ref().is_some_and(|task| !task.is_finished()));
        assert!(commands.try_recv().is_err());
        // at the limit the serve is cut, every budget is whole, and the peer is charged
        tokio::time::advance(Duration::from_millis(2)).await;
        settle().await;
        assert!(task.is_some_and(|task| task.is_finished()));
        assert!(serve_pools_untouched(&responder.pools, &committee));
        assert_eq!(responder.in_flight(&[public]), vec![0]);
        let reports = std::iter::from_fn(|| commands.try_recv().ok());
        let charged: Vec<_> = reports.map(mild_penalty_peer).collect();
        assert_eq!(charged, vec![Some(public)]);
    }

    /// Every public-tier serve has a hold limit, the public serve bound of its class: an epoch
    /// pack is cut at `PUBLIC_EPOCH_PACK_SERVE_TIMEOUT` and the two smaller classes at
    /// `PUBLIC_SYNC_SERVE_TIMEOUT` (GHSA-jr9x-f54c-2qh5). Committee-tier serves keep their own
    /// bounds.
    #[test]
    fn committee_epoch_pack_serves_keep_the_floor_deadline() {
        let limits: Vec<_> = [PeerTier::Committee, PeerTier::Public]
            .into_iter()
            .flat_map(|tier| CLASSES.into_iter().map(move |class| ServeHoldLimit::of(tier, class)))
            .collect();
        let (pack, small, unbounded) = (
            ServeHoldLimit::Bounded(PUBLIC_EPOCH_PACK_SERVE_TIMEOUT),
            ServeHoldLimit::Bounded(PUBLIC_SYNC_SERVE_TIMEOUT),
            ServeHoldLimit::Unbounded,
        );
        assert_eq!(limits, vec![unbounded, unbounded, unbounded, pack, small, small]);
    }

    /// A full epoch-pack request.
    fn epoch_pack() -> PrimarySyncRequest {
        PrimarySyncRequest::EpochPack { epoch: 0 }
    }

    /// A missing-certificates request.
    fn missing_certificates() -> PrimarySyncRequest {
        PrimarySyncRequest::MissingCertificates {
            exclusive_lower_bound: 0,
            skip_rounds: Vec::new(),
        }
    }

    /// A consensus-output request.
    fn consensus_output() -> PrimarySyncRequest {
        PrimarySyncRequest::ConsensusOutput { number: 0 }
    }

    /// The step that a prompt `request` from `peer`, a peer of `tier`, takes against `pools` now.
    fn serve_step(
        pools: &SyncServePools,
        peer: &BlsPublicKey,
        tier: PeerTier,
        request: PrimarySyncRequest,
    ) -> SyncOpening {
        let now = tokio::time::Instant::now();
        SyncOpening::of_frame(SyncFrame::Req(request), pools, peer, tier, now)
    }

    /// The serve grants of an admitted step, or `None` for a different step.
    fn admitted_grant(step: SyncOpening) -> Option<ServeGrant> {
        if let SyncOpening::Admitted { grant, .. } = step {
            Some(grant)
        } else {
            None
        }
    }

    /// The class and the reason of a refused step, or `None` for a different step.
    fn refusal(step: &SyncOpening) -> Option<(SyncClass, ServeRefusal)> {
        if let SyncOpening::AtCapacity(class, reason) = step {
            Some((*class, *reason))
        } else {
            None
        }
    }

    /// Open a stream from `peer` whose `request` arrives at once and whose serve would complete
    /// at once, and let it run to its end. Asserts that the stream was answered with exactly one
    /// `Deny(expected)` frame. True when the stream was admitted to its opening read, ended, and
    /// was not served: its request was refused.
    async fn prompt_refused(
        responder: &Responder,
        peer: BlsPublicKey,
        request: PrimarySyncRequest,
        expected: DenyReason,
    ) -> bool {
        let served = Arc::new(AtomicBool::new(false));
        let wire = encoded(SyncFrame::Req(request)).await;
        let stream = DelayedStream::new(Duration::ZERO, wire);
        let written = stream.written();
        let task = responder.open_stream(peer, stream, completed_serve(served.clone()));
        settle().await;
        tokio::time::advance(Duration::from_millis(1)).await;
        settle().await;
        let answer = written.lock().map(|bytes| bytes.clone()).unwrap_or_default();
        assert_eq!(answer, encoded(SyncFrame::Deny(expected)).await);
        task.is_some_and(|task| task.is_finished()) && !served.load(Ordering::SeqCst)
    }

    /// Open one stream from `peer` whose request `wire` arrives after `hold` and whose serve
    /// completes at once. An admitted stream holds its opening read for `hold` and then runs to
    /// its end; a shed stream takes no time. `None` when the stream was shed, else whether its
    /// task ended.
    async fn cycle_opening(
        responder: &Responder,
        peer: BlsPublicKey,
        hold: Duration,
        wire: &[u8],
    ) -> Option<bool> {
        let stream = DelayedStream::new(hold, wire.to_vec());
        let task = responder.open_stream(peer, stream, completed_serve(responder.served.clone()));
        settle().await;
        tokio::time::advance(task.as_ref().map_or(Duration::ZERO, |_| hold)).await;
        settle().await;
        task.map(|task| task.is_finished())
    }

    /// Run `count` opening cycles of `peer` back to back, in order, each one as
    /// `cycle_opening` runs it.
    async fn cycle_openings(
        responder: &Responder,
        peer: BlsPublicKey,
        hold: Duration,
        wire: &[u8],
        count: usize,
    ) -> Vec<Option<bool>> {
        futures::stream::iter(0..count)
            .then(move |_| cycle_opening(responder, peer, hold, wire))
            .collect::<Vec<_>>()
            .await
    }

    /// A public key holds at most one serve at a time, across every class (GHSA-jr9x-f54c-2qh5).
    /// While an epoch-pack serve of the key holds its grants, a missing-certificates request
    /// from the same key is refused at the per-key serve cap: it takes no permit and no hold
    /// budget, and on the wire it is answered at once, without a serve and without a charge.
    /// Once the first grants are released, the same key is admitted again.
    #[tokio::test(start_paused = true)]
    async fn public_key_holds_one_serve_permit_at_a_time() {
        let (committee, public) = (key(15), key(150));
        let (responder, mut commands) = Responder::new(committee);
        let pools = &responder.pools;
        // the key is admitted for an epoch-pack serve and holds its one serve slot
        let first = admitted_grant(serve_step(pools, &public, PeerTier::Public, epoch_pack()));
        assert!(first.is_some());
        assert_eq!(pools.public_serves.in_flight(&public), PUBLIC_SYNC_SERVES_PER_PEER);
        // a request of another class from the same key is refused at the per-key serve cap
        let class = SyncClass::MissingCertificates;
        let refused = serve_step(pools, &public, PeerTier::Public, missing_certificates());
        assert_eq!(refusal(&refused), Some((class, ServeRefusal::PeerCap)));
        // the refusal takes no permit and no hold budget of the class
        assert!(public_share_whole(pools, class));
        let now = tokio::time::Instant::now();
        assert_eq!(pools.public_hold(class).remaining(&public, now), PUBLIC_SYNC_SERVE_TIMEOUT);
        // on the wire the same refusal is answered `Deny(Busy)` at once, unserved and uncharged
        assert!(prompt_refused(&responder, public, missing_certificates(), DenyReason::Busy).await);
        assert!(commands.try_recv().is_err());
        assert_eq!(pools.public_serves.in_flight(&public), PUBLIC_SYNC_SERVES_PER_PEER);
        // once the first grants are released, the same key is admitted again
        first.into_iter().for_each(ServeGrant::release);
        assert_eq!(pools.public_serves.in_flight(&public), 0);
        let next =
            admitted_grant(serve_step(pools, &public, PeerTier::Public, missing_certificates()));
        assert!(next.is_some());
        next.into_iter().for_each(ServeGrant::release);
        assert!(commands.try_recv().is_err());
    }

    /// A late opening that is refused gets its `Deny` before its charge (GHSA-2fh9-q846-r7vw).
    /// With the swarm command channel full, the `Deny(Busy)` is already on the wire while the
    /// charge waits for room, and the charge follows once there is room. A requester ranks a
    /// `Busy` that reaches it late behind the peers that answered in time, so the charge must not
    /// hold the answer back.
    #[tokio::test(start_paused = true)]
    async fn a_refused_late_opening_is_denied_before_it_is_charged() {
        let (committee, public, filler) = (key(16), key(160), key(161));
        let (responder, mut commands) = Responder::new(committee);
        let pools = &responder.pools;
        // the key holds its one serve slot, so its next request is refused at the per-key cap
        let first = admitted_grant(serve_step(pools, &public, PeerTier::Public, epoch_pack()));
        assert!(first.is_some());
        // fill the command channel, so a charge has to wait for room
        let mut filled = 0;
        while tokio::time::timeout(
            Duration::ZERO,
            responder.handle.report_penalty(filler, Penalty::Mild),
        )
        .await
        .is_ok()
        {
            filled += 1;
        }
        assert!(filled > 0);
        // the request arrives in the second half of the public opening window, so it is charged
        let late = PUBLIC_SYNC_REQUEST_READ_TIMEOUT / 2 + Duration::from_millis(100);
        let wire = encoded(SyncFrame::Req(missing_certificates())).await;
        let stream = DelayedStream::new(late, wire);
        let written = stream.written();
        let task = responder.open_stream(public, stream, completed_serve(responder.served.clone()));
        settle().await;
        tokio::time::advance(late).await;
        settle().await;
        let answer = written.lock().map(|bytes| bytes.clone()).unwrap_or_default();
        assert_eq!(answer, encoded(SyncFrame::Deny(DenyReason::Busy)).await);
        assert!(task.as_ref().is_some_and(|task| !task.is_finished()), "the charge must wait");
        // once the channel has room, the charge goes out and the task ends
        let fillers = std::iter::from_fn(|| commands.try_recv().ok()).take(filled);
        assert_eq!(fillers.map(mild_penalty_peer).collect::<Vec<_>>(), vec![Some(filler); filled]);
        settle().await;
        let charged: Vec<_> =
            std::iter::from_fn(|| commands.try_recv().ok()).map(mild_penalty_peer).collect();
        assert_eq!(charged, vec![Some(public)]);
        assert!(task.is_some_and(|task| task.is_finished()));
        assert!(!responder.served.load(Ordering::SeqCst));
        first.into_iter().for_each(ServeGrant::release);
    }

    /// A full serve pool answers `Deny(AtCapacity)`, while the per-key serve cap and the hold
    /// budget answer `Deny(Busy)` (GHSA-jr9x-f54c-2qh5). With the public share of a class held by
    /// another key, a public request of that class is refused at the pool, answered
    /// `Deny(AtCapacity)` at once, not served and not charged, and it holds no serve slot after.
    #[tokio::test(start_paused = true)]
    async fn full_serve_pool_answers_at_capacity() {
        let (committee, public, filler) = (key(14), key(140), key(141));
        let (responder, mut commands) = Responder::new(committee);
        let (pools, class) = (&responder.pools, SyncClass::MissingCertificates);
        let pool = pools.pool(class);
        let held: Vec<_> =
            std::iter::from_fn(|| pool.try_acquire(&filler, PeerTier::Public)).collect();
        assert!(!held.is_empty());
        assert_eq!(pool.available_public(), 0);
        let refused = serve_step(pools, &public, PeerTier::Public, missing_certificates());
        assert_eq!(refusal(&refused), Some((class, ServeRefusal::PoolFull)));
        let answered =
            prompt_refused(&responder, public, missing_certificates(), DenyReason::AtCapacity);
        assert!(answered.await);
        assert!(commands.try_recv().is_err());
        assert_eq!(pools.public_serves.in_flight(&public), 0);
        drop(held);
        assert!(public_share_whole(pools, class));
    }

    /// A public key that used its serve hold budget in a class is refused there until the budget
    /// leaks back (GHSA-jr9x-f54c-2qh5). A consensus-output serve runs past
    /// `PUBLIC_SYNC_SERVE_TIMEOUT`, is cut and is charged. An immediate retry by the same key is
    /// refused by its hold budget and is not charged, while another public key is admitted. One
    /// second short of `PUBLIC_SYNC_SERVE_HOLD_WINDOW` after the cut the key is still refused,
    /// and one second past it the key is admitted again.
    #[tokio::test(start_paused = true)]
    async fn public_serve_hold_budget_refuses_a_key_until_the_window_leaks() {
        let (committee, public, other) = (key(16), key(160), key(161));
        let (responder, mut commands) = Responder::new(committee);
        let (pools, class) = (&responder.pools, SyncClass::ConsensusOutput);
        let wire = encoded(SyncFrame::Req(consensus_output())).await;
        let serve = pending_serve(responder.served.clone());
        let task = responder.open_stream(public, StuckWriterStream::new(wire), serve);
        settle().await;
        assert!(responder.served.load(Ordering::SeqCst));
        // the serve outlives the public bound by one millisecond: it is cut and charged
        let almost = PUBLIC_SYNC_SERVE_TIMEOUT.saturating_sub(Duration::from_millis(1));
        tokio::time::advance(almost).await;
        settle().await;
        assert!(task.as_ref().is_some_and(|task| !task.is_finished()));
        tokio::time::advance(Duration::from_millis(2)).await;
        settle().await;
        assert!(task.is_some_and(|task| task.is_finished()));
        let charged: Vec<_> =
            std::iter::from_fn(|| commands.try_recv().ok()).map(mild_penalty_peer).collect();
        assert_eq!(charged, vec![Some(public)]);
        // an immediate retry by the same key is refused by its hold budget
        let retry = serve_step(pools, &public, PeerTier::Public, consensus_output());
        assert_eq!(refusal(&retry), Some((class, ServeRefusal::HoldBudget)));
        // the refusal holds no serve slot and no permit
        assert_eq!(pools.public_serves.in_flight(&public), 0);
        assert!(public_share_whole(pools, class));
        // on the wire the same refusal is answered `Deny(Busy)` at once, unserved and uncharged
        assert!(prompt_refused(&responder, public, consensus_output(), DenyReason::Busy).await);
        assert!(commands.try_recv().is_err());
        // another public key keeps its own budget and is admitted
        let admitted =
            admitted_grant(serve_step(pools, &other, PeerTier::Public, consensus_output()));
        assert!(admitted.is_some());
        admitted.into_iter().for_each(ServeGrant::release);
        // one second short of the window after the cut the key is still refused
        let short = PUBLIC_SYNC_SERVE_HOLD_WINDOW.saturating_sub(Duration::from_secs(1));
        tokio::time::advance(short).await;
        let still = serve_step(pools, &public, PeerTier::Public, consensus_output());
        assert_eq!(refusal(&still), Some((class, ServeRefusal::HoldBudget)));
        // one second past the window the whole budget has leaked back, and the key is admitted
        tokio::time::advance(Duration::from_secs(2)).await;
        let again =
            admitted_grant(serve_step(pools, &public, PeerTier::Public, consensus_output()));
        assert!(again.is_some());
        again.into_iter().for_each(ServeGrant::release);
        assert!(commands.try_recv().is_err());
    }

    /// A public key that opens a stream, holds its opening read for just under half of the
    /// public read bound (so it is never late and never charged), and opens the next one at once
    /// is shed by its opening hold budget (GHSA-jr9x-f54c-2qh5). Each opening books its read
    /// time, and a key is admitted only while one whole public read bound of budget is left, so
    /// with `PUBLIC_OPENING_HOLD_BUDGET` the key is shed after about nineteen openings, without
    /// a charge, and stays shed while it keeps cycling. A committee key under the same cycle takes
    /// no hold budget and is admitted every time. After `PUBLIC_OPENING_HOLD_WINDOW` the public
    /// key is admitted again.
    #[tokio::test(start_paused = true)]
    async fn public_opening_hold_budget_refuses_a_cycling_key() {
        let (committee, public) = (key(17), key(170));
        let (responder, mut commands) = Responder::new(committee);
        let hold = (PUBLIC_SYNC_REQUEST_READ_TIMEOUT / 2).saturating_sub(Duration::from_millis(1));
        let wire = encoded(SyncFrame::Req(epoch_pack())).await;
        let cycles = 40;
        let budget = &responder.admission.public_hold;
        let now = tokio::time::Instant::now();
        assert_eq!(budget.remaining(&public, now), PUBLIC_OPENING_HOLD_BUDGET);
        // the public key is shed after about nineteen openings, and then stays shed
        let public_runs = cycle_openings(&responder, public, hold, &wire, cycles).await;
        let admitted = public_runs.iter().take_while(|run| run.is_some()).count();
        assert!((18..=20).contains(&admitted), "admitted {admitted} openings");
        assert_eq!(public_runs.iter().flatten().count(), admitted);
        assert!(public_runs.iter().flatten().all(|ended| *ended));
        let now = tokio::time::Instant::now();
        assert!(budget.remaining(&public, now) < PUBLIC_SYNC_REQUEST_READ_TIMEOUT);
        // no opening was late, so nothing is charged
        assert!(commands.try_recv().is_err());
        // a committee key under the same cycle takes no hold budget and is admitted every time
        let committee_runs = cycle_openings(&responder, committee, hold, &wire, cycles).await;
        assert_eq!(committee_runs, vec![Some(true); cycles]);
        assert!(commands.try_recv().is_err());
        // once the window has passed, the public key has its budget back and is admitted
        tokio::time::advance(PUBLIC_OPENING_HOLD_WINDOW).await;
        let later = cycle_openings(&responder, public, hold, &wire, 1).await;
        assert_eq!(later, vec![Some(true)]);
        assert!(commands.try_recv().is_err());
        assert_eq!(responder.in_flight(&[public, committee]), vec![0, 0]);
    }

    /// A committee key takes no public hold budget (GHSA-jr9x-f54c-2qh5). With its public
    /// opening and serve ledgers spent, so that a public peer with the same key is refused at
    /// both phases, its committee-tier openings and serves are still admitted, it takes no
    /// public serve slot, and it is never charged.
    #[tokio::test(start_paused = true)]
    async fn committee_tier_takes_no_public_hold_budget() {
        let committee = key(18);
        let (responder, mut commands) = Responder::new(committee);
        let (pools, class) = (&responder.pools, SyncClass::EpochPack);
        // spend the public ledgers of the key: a serve lease and an opening lease held 200 s
        let now = tokio::time::Instant::now();
        let leases = pools
            .public_hold(class)
            .try_lease(committee, now)
            .zip(responder.admission.public_hold.try_lease(committee, now));
        assert!(leases.is_some());
        tokio::time::advance(PUBLIC_EPOCH_PACK_SERVE_TIMEOUT).await;
        drop(leases);
        let now = tokio::time::Instant::now();
        assert_eq!(pools.public_hold(class).remaining(&committee, now), Duration::ZERO);
        assert_eq!(responder.admission.public_hold.remaining(&committee, now), Duration::ZERO);
        // as a public peer the key is now refused at both phases
        let shed = try_admit_opening(&responder.admission, committee, PeerTier::Public);
        assert_eq!(shed.shed_reason(), Some(DenyReason::Busy));
        let public_step = serve_step(pools, &committee, PeerTier::Public, epoch_pack());
        assert_eq!(refusal(&public_step), Some((class, ServeRefusal::HoldBudget)));
        // as the committee peer it is admitted at both phases and takes no public serve slot
        let opening =
            try_admit_opening(&responder.admission, committee, PeerTier::Committee).admitted();
        assert!(opening.is_some());
        drop(opening);
        let grant =
            admitted_grant(serve_step(pools, &committee, PeerTier::Committee, epoch_pack()));
        assert!(grant.is_some());
        assert_eq!(pools.public_serves.in_flight(&committee), 0);
        let reserve_left = COMMITTEE_RESERVED_SYNC_STREAMS.saturating_sub(1);
        assert_eq!(pools.pool(class).available_reserved(&committee), reserve_left);
        grant.into_iter().for_each(ServeGrant::release);
        // a committee stream on the wire is served, takes no public serve slot, is not charged
        let wire = encoded(SyncFrame::Req(epoch_pack())).await;
        let serve = pending_serve(responder.served.clone());
        let task = responder.open_stream(committee, StuckWriterStream::new(wire), serve);
        settle().await;
        assert!(task.as_ref().is_some_and(|task| !task.is_finished()));
        assert!(responder.served.load(Ordering::SeqCst));
        assert_eq!(pools.public_serves.in_flight(&committee), 0);
        assert_eq!(pools.pool(class).available_reserved(&committee), reserve_left);
        assert!(public_share_whole(pools, class));
        assert!(commands.try_recv().is_err());
        task.iter().for_each(|task| task.abort());
    }

    /// How a scripted public serve ends once its hold is over.
    #[derive(Clone, Copy, Debug)]
    enum Ending {
        /// The serve completes.
        Completed,
        /// The requester resets the stream mid-serve, which the serve reports as a stall.
        RequesterCut,
        /// The serve meets an error, answers an `Err` frame and fails.
        ErrFrame,
        /// The responder closes the stream and the serve completes.
        ResponderClose,
    }

    impl Ending {
        /// The bytes that a serve which ends this way writes to the requester.
        async fn answer(self) -> Vec<u8> {
            use super::SyncFrameError;
            match self {
                Self::ErrFrame => encoded(SyncFrame::Err(SyncFrameError::Malformed)).await,
                Self::Completed | Self::RequesterCut | Self::ResponderClose => Vec::new(),
            }
        }

        /// End a serve on `stream` this way and return its outcome. A failed write or close ends
        /// the serve as a stall.
        async fn finish(self, stream: &mut DelayedStream) -> SyncServeOutcome {
            use futures::AsyncWriteExt as _;
            match self {
                Self::Completed => SyncServeOutcome::Completed,
                Self::RequesterCut => SyncServeOutcome::Stalled,
                Self::ErrFrame => {
                    let sent = stream.write_all(&self.answer().await).await;
                    sent.map_or(SyncServeOutcome::Stalled, |()| SyncServeOutcome::Failed)
                }
                Self::ResponderClose => {
                    let closed = stream.close().await;
                    closed.map_or(SyncServeOutcome::Stalled, |()| SyncServeOutcome::Completed)
                }
            }
        }

        /// The mild penalties that `peer` earns when a serve ends this way: only a stall is
        /// charged.
        fn penalties(self, peer: BlsPublicKey) -> Vec<Option<BlsPublicKey>> {
            match self {
                Self::RequesterCut => vec![Some(peer)],
                Self::Completed | Self::ErrFrame | Self::ResponderClose => Vec::new(),
            }
        }
    }

    /// The boxed future of a scripted serve.
    type ScriptedServe = Pin<Box<dyn Future<Output = SyncServeOutcome> + Send>>;

    /// A serve that keeps its grants through `hold` of the paused clock and then ends as `ending`
    /// says. It stores in `measured` the time that it held them.
    fn scripted_serve(
        hold: Duration,
        ending: Ending,
        measured: Arc<std::sync::Mutex<Duration>>,
    ) -> impl FnOnce(DelayedStream, PrimarySyncRequest) -> ScriptedServe + Send + 'static {
        move |mut stream: DelayedStream, _request: PrimarySyncRequest| -> ScriptedServe {
            Box::pin(async move {
                let start = tokio::time::Instant::now();
                tokio::time::sleep(hold).await;
                let outcome = ending.finish(&mut stream).await;
                let held = start.elapsed();
                measured.lock().into_iter().for_each(|mut slot| *slot = held);
                outcome
            })
        }
    }

    /// Open a public stream from `peer` whose `request` is already buffered, and serve it with a
    /// serve that keeps its grants through `hold` of the paused clock and then ends as `ending`
    /// says. Asserts that the opening is admitted, that the stream stays open through the whole
    /// hold, and that it ends then. Returns the hold that the serve measured and the bytes that
    /// the responder wrote.
    async fn timed_serve(
        responder: &Responder,
        peer: BlsPublicKey,
        request: PrimarySyncRequest,
        hold: Duration,
        ending: Ending,
    ) -> (Duration, Vec<u8>) {
        let measured = Arc::new(std::sync::Mutex::new(Duration::ZERO));
        let stream = DelayedStream::new(Duration::ZERO, encoded(SyncFrame::Req(request)).await);
        let written = stream.written();
        let serve = scripted_serve(hold, ending, measured.clone());
        let task = responder.open_stream(peer, stream, serve);
        settle().await;
        assert!(task.as_ref().is_some_and(|task| !task.is_finished()));
        tokio::time::advance(hold).await;
        settle().await;
        assert!(task.is_some_and(|task| task.is_finished()));
        let held = measured.lock().map(|held| *held).unwrap_or_default();
        let answer = written.lock().map(|bytes| bytes.clone()).unwrap_or_default();
        (held, answer)
    }

    /// One case of `public_serve_hold_is_booked_whatever_the_outcome`: the seed of its keys, the
    /// serve class and its request, how the serve ends, and the hold in seconds.
    type HoldCase = (u64, SyncClass, fn() -> PrimarySyncRequest, Ending, u64);

    /// Serve one public request of `class` that holds `secs` seconds and then ends as `ending`
    /// says, and check that its hold is booked: the key is refused in the class, uncharged, until
    /// five times the hold has leaked away. Only a stall is charged.
    async fn check_hold_case((seed, class, request, ending, secs): HoldCase) {
        let hold = Duration::from_secs(secs);
        let (committee, public) = (key(seed), key(seed.saturating_add(1000)));
        let (responder, mut commands) = Responder::new(committee);
        let pools = &responder.pools;
        let (held, answer) = timed_serve(&responder, public, request(), hold, ending).await;
        assert_eq!(held, hold, "{ending:?}");
        assert_eq!(answer, ending.answer().await, "{ending:?}");
        // the serve freed its grants, and only a stall is charged
        assert_eq!(pools.public_serves.in_flight(&public), 0, "{ending:?}");
        assert!(public_share_whole(pools, class), "{ending:?}");
        let charged: Vec<_> =
            std::iter::from_fn(|| commands.try_recv().ok()).map(mild_penalty_peer).collect();
        assert_eq!(charged, ending.penalties(public), "{ending:?}");
        // the hold is booked against the key in its class
        let now = tokio::time::Instant::now();
        let left = class.public_serve_bound().saturating_sub(hold);
        assert_eq!(pools.public_hold(class).remaining(&public, now), left, "{ending:?}");
        // an immediate reopen in the class is refused by the hold budget, unserved and uncharged
        let retry = serve_step(pools, &public, PeerTier::Public, request());
        assert_eq!(refusal(&retry), Some((class, ServeRefusal::HoldBudget)), "{ending:?}");
        assert!(prompt_refused(&responder, public, request(), DenyReason::Busy).await);
        assert!(commands.try_recv().is_err(), "{ending:?}");
        // the hold leaks back at one fifth of a second each second
        tokio::time::advance(hold.saturating_mul(5).saturating_sub(Duration::from_secs(1))).await;
        let still = serve_step(pools, &public, PeerTier::Public, request());
        assert_eq!(refusal(&still), Some((class, ServeRefusal::HoldBudget)), "{ending:?}");
        tokio::time::advance(Duration::from_secs(2)).await;
        let again = admitted_grant(serve_step(pools, &public, PeerTier::Public, request()));
        assert!(again.is_some(), "{ending:?}");
        again.into_iter().for_each(ServeGrant::release);
        assert!(commands.try_recv().is_err(), "{ending:?}");
    }

    /// Check the cases of `cases` in order, each as `check_hold_case` checks it: the first case,
    /// and then the rest.
    fn run_hold_cases(cases: &[HoldCase]) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        let next = cases.split_first().map(|(&case, rest)| async move {
            check_hold_case(case).await;
            run_hold_cases(rest).await;
        });
        Box::pin(async move {
            futures::future::OptionFuture::from(next).await;
        })
    }

    /// A public serve books its hold against the key in its class whatever way it ends
    /// (GHSA-jr9x-f54c-2qh5). This covers the reopen vector of the advisory: a serve that ends
    /// just inside the public bound, then an immediate reopen. A lease that dropped without its
    /// booking on a completed or failed serve would let the key reopen at once. The serve
    /// completes, is cut by the requester, fails with an `Err` frame, or is closed by the
    /// responder. After each one, the key is refused in the class, answered `Deny(Busy)` and not
    /// charged, until five times the hold has leaked away. Only the requester cut is charged.
    #[tokio::test(start_paused = true)]
    async fn public_serve_hold_is_booked_whatever_the_outcome() {
        let cases: [HoldCase; 4] = [
            (200, SyncClass::ConsensusOutput, consensus_output, Ending::Completed, 30),
            (201, SyncClass::MissingCertificates, missing_certificates, Ending::RequesterCut, 30),
            (202, SyncClass::MissingCertificates, missing_certificates, Ending::ErrFrame, 30),
            (203, SyncClass::EpochPack, epoch_pack, Ending::ResponderClose, 100),
        ];
        run_hold_cases(&cases).await;
    }

    /// One prompt fetch by `peer`: the request `wire` is already buffered when the stream opens,
    /// and the serve completes at once. `None` when the opening was shed, else whether the stream
    /// was served, wrote no refusal, and ended.
    async fn prompt_fetch(responder: &Responder, peer: BlsPublicKey, wire: &[u8]) -> Option<bool> {
        let served = Arc::new(AtomicBool::new(false));
        let stream = DelayedStream::new(Duration::ZERO, wire.to_vec());
        let written = stream.written();
        let task = responder.open_stream(peer, stream, completed_serve(served.clone()));
        settle().await;
        tokio::time::advance(Duration::from_millis(1)).await;
        settle().await;
        let quiet = written.lock().is_ok_and(|bytes| bytes.is_empty());
        task.map(|task| task.is_finished() && quiet && served.load(Ordering::SeqCst))
    }

    /// An honest public tip walk is never refused at the opening (GHSA-jr9x-f54c-2qh5). The
    /// opening hold budget must meter slow openings only, not an honest node that follows the
    /// chain tip. One public key fetches consensus outputs at the light-load output rate of the
    /// chain, one each 2 s over 600 s. Each request is already buffered when its stream opens, so
    /// the opening takes no round trip. All 300 openings are admitted and served, none is
    /// answered with a refusal or charged, and in total the key books far less than
    /// `PUBLIC_OPENING_HOLD_BUDGET` of opening hold.
    #[tokio::test(start_paused = true)]
    async fn honest_public_tip_walk_is_never_refused_at_the_opening() {
        let (committee, public) = (key(20), key(210));
        let (responder, mut commands) = Responder::new(committee);
        let wire = encoded(SyncFrame::Req(consensus_output())).await;
        let (responder, wire, fetches) = (&responder, &wire, 300_usize);
        let budget = &responder.admission.public_hold;
        // each fetch takes 1 ms of the paused clock, and the next one opens 2 s after it opened
        let pause = Duration::from_secs(2).saturating_sub(Duration::from_millis(1));
        let charged = futures::stream::iter(0..fetches)
            .fold(Duration::ZERO, |charged, fetch| async move {
                // an opening is admitted only when `try_admit_opening(..).admitted()` is some
                let fetched = prompt_fetch(responder, public, wire).await;
                assert_eq!(fetched, Some(true), "fetch {fetch} was shed, refused or not served");
                let left = budget.remaining(&public, tokio::time::Instant::now());
                tokio::time::advance(pause).await;
                charged.saturating_add(PUBLIC_OPENING_HOLD_BUDGET.saturating_sub(left))
            })
            .await;
        assert!(charged < PUBLIC_OPENING_HOLD_BUDGET / 10, "charged {charged:?}");
        let now = tokio::time::Instant::now();
        assert_eq!(budget.remaining(&public, now), PUBLIC_OPENING_HOLD_BUDGET);
        let class = SyncClass::ConsensusOutput;
        let serve_left = responder.pools.public_hold(class).remaining(&public, now);
        assert_eq!(serve_left, PUBLIC_SYNC_SERVE_TIMEOUT);
        assert_eq!(responder.in_flight(&[public]), vec![0]);
        assert_eq!(responder.pools.public_serves.in_flight(&public), 0);
        assert!(commands.try_recv().is_err());
    }

    /// A public-tier consensus-output serve is cut at the public serve bound of its class
    /// (GHSA-jr9x-f54c-2qh5): it holds its serve permit and the key's one serve slot up to
    /// `PUBLIC_SYNC_SERVE_TIMEOUT`, then the serve is dropped, every grant is freed, the hold is
    /// booked against the key, and the peer is charged one mild penalty.
    #[tokio::test(start_paused = true)]
    async fn public_small_class_serve_is_cut_at_the_public_bound_and_charged() {
        let (committee, public) = (key(19), key(190));
        let (responder, mut commands) = Responder::new(committee);
        let class = SyncClass::ConsensusOutput;
        let wire = encoded(SyncFrame::Req(consensus_output())).await;
        let stream = StuckWriterStream::new(wire);
        let serve = pending_serve(responder.served.clone());
        let task = responder.open_stream(public, stream, serve);
        assert!(task.is_some());
        settle().await;
        // the serve started: it holds one public consensus-output permit and the key's serve slot
        assert!(responder.served.load(Ordering::SeqCst));
        let pool = responder.pools.pool(class);
        assert_eq!(pool.available_public(), MAX_CONCURRENT_EPOCH_STREAMS.saturating_sub(1));
        assert_eq!(responder.pools.public_serves.in_flight(&public), PUBLIC_SYNC_SERVES_PER_PEER);
        assert_eq!(responder.opening().available_public(), MAX_CONCURRENT_OPENING_READS);
        // one second short of the bound the serve still holds its grants, and nothing is charged
        let almost = PUBLIC_SYNC_SERVE_TIMEOUT.saturating_sub(Duration::from_secs(1));
        tokio::time::advance(almost).await;
        settle().await;
        assert_eq!(pool.available_public(), MAX_CONCURRENT_EPOCH_STREAMS.saturating_sub(1));
        assert!(task.as_ref().is_some_and(|task| !task.is_finished()));
        assert!(commands.try_recv().is_err());
        // one second past the bound the serve is cut, every grant is free, and the peer is charged
        tokio::time::advance(Duration::from_secs(2)).await;
        settle().await;
        assert!(task.is_some_and(|task| task.is_finished()));
        assert!(serve_pools_untouched(&responder.pools, &committee));
        assert_eq!(responder.pools.public_serves.in_flight(&public), 0);
        assert_eq!(responder.in_flight(&[public]), vec![0]);
        // the cut hold is booked: the key has less than one public serve bound left in the class
        let now = tokio::time::Instant::now();
        let left = responder.pools.public_hold(class).remaining(&public, now);
        assert!(left < PUBLIC_SYNC_SERVE_TIMEOUT);
        let charged: Vec<_> =
            std::iter::from_fn(|| commands.try_recv().ok()).map(mild_penalty_peer).collect();
        assert_eq!(charged, vec![Some(public)]);
    }
}

/// Tests of the outbound sync request write deadline (GHSA-qf73-5cfc-3jgc): the opening request
/// frame of every client path is written under [`SYNC_REQUEST_WRITE_TIMEOUT`].
#[cfg(test)]
mod sync_request_write_tests {
    use super::{
        read_frame, write_sync_request, PrimarySyncRequest, SyncFrame, SyncRequestWriteError,
        SYNC_REQUEST_WRITE_TIMEOUT,
    };
    use futures::AsyncWrite;
    use std::{
        io,
        pin::Pin,
        task::{Context, Poll},
    };

    /// A responder that negotiated the stream and then grants no receive credit: every write
    /// and every flush stays pending forever.
    #[derive(Debug)]
    struct StalledStream;

    impl AsyncWrite for StalledStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Pending
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }

        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    /// The request frame every test writes.
    fn request() -> SyncFrame<PrimarySyncRequest> {
        SyncFrame::Req(PrimarySyncRequest::EpochPack { epoch: 1 })
    }

    /// A write that never completes is cut after exactly [`SYNC_REQUEST_WRITE_TIMEOUT`] and
    /// reported as a timeout, so the probe walk moves on instead of waiting on the connection.
    #[tokio::test(start_paused = true)]
    async fn stalled_stream_times_out_the_request_write() {
        let start = tokio::time::Instant::now();
        let mut stream = StalledStream;
        let written = write_sync_request(
            &mut stream,
            &request(),
            super::sync_codec::MAX_SYNC_PACK_FRAME_SIZE,
        )
        .await;
        assert!(matches!(written, Err(SyncRequestWriteError::TimedOut)));
        assert_eq!(start.elapsed(), SYNC_REQUEST_WRITE_TIMEOUT);
    }

    /// A ready writer receives the frame inside the deadline, and the bytes decode back to the
    /// same request.
    #[tokio::test]
    async fn ready_stream_delivers_the_request_frame() {
        let mut stream = futures::io::Cursor::new(Vec::new());
        let written = write_sync_request(
            &mut stream,
            &request(),
            super::sync_codec::MAX_SYNC_PACK_FRAME_SIZE,
        )
        .await;
        assert!(written.is_ok());
        let bytes = stream.into_inner();
        assert!(!bytes.is_empty());

        let mut reader = futures::io::Cursor::new(bytes);
        let (mut decode_buffer, mut compressed_buffer) = (Vec::new(), Vec::new());
        let decoded = read_frame::<_, PrimarySyncRequest>(
            &mut reader,
            &mut decode_buffer,
            &mut compressed_buffer,
            super::sync_codec::MAX_SYNC_PACK_FRAME_SIZE,
        )
        .await
        .expect("frame decodes");
        assert_eq!(decoded, request());
    }
}

/// Tests of how the requester settles an epoch-pack probe: a `Busy` deny asks it to retry
/// later, so the peer keeps its preference and gets no failure mark.
#[cfg(test)]
mod sync_busy_deny_tests {
    use super::{
        busy_answer, order_probe_peers, write_frame, BusyAnswer, ConsensusOutputAttempt,
        ConsensusOutputSyncRequest, DenyReason, EpochPackAttempt, EpochPackSyncRequest, HashMap,
        HashSet, NetworkError, PrimaryNetworkHandle, PrimarySyncRequest, ProbeVerdict, ProbeWalk,
        SyncFrame, SyncRateBound, SyncServeMeter, MAX_SYNC_REQUEST_FRAME_SIZE, SYNC_ACK_TIMEOUT,
        SYNC_BUSY_DENY_WINDOW,
    };
    use futures::{io::Cursor, AsyncRead, AsyncWrite};
    use rand::{rngs::StdRng, SeedableRng as _};
    use std::{
        future::Future as _,
        io,
        pin::Pin,
        task::{Context, Poll},
        time::Duration,
    };
    use tempfile::TempDir;
    use tn_network_libp2p::unsupported_protocol_error;
    use tn_storage::{consensus::ConsensusChain, mem_db::MemDatabase};
    use tn_test_utils_committee::CommitteeFixture;
    use tn_types::{BlsKeypair, BlsPublicKey, ConsensusHeaderDigest, Epoch, EpochRecord};
    use tokio::sync::mpsc;

    /// The epoch the scripted exchanges fetch.
    const EPOCH: Epoch = 3;

    /// A first-frame answer that counts as prompt.
    const PROMPT: Duration = Duration::from_millis(10);

    /// What a scripted responder does once its delay has passed.
    enum Answer {
        /// Send these bytes, then end the stream.
        Bytes(Vec<u8>),
        /// End the stream (a clean close).
        Close,
        /// Fail the read with this error.
        Fail(io::Error),
        /// Never answer.
        Silent,
    }

    /// A responder as the requester sees it: writes, flushes and the close succeed at once, and
    /// a read waits until `delay` after the stream was made, then gives the scripted answer.
    struct ScriptedResponder {
        /// The wait before the answer.
        delay: Pin<Box<tokio::time::Sleep>>,
        /// The answer, taken by the first read after the delay.
        answer: Option<Answer>,
        /// The bytes still to read.
        wire: Cursor<Vec<u8>>,
    }

    impl ScriptedResponder {
        /// A responder that gives `answer` once `delay` has passed.
        fn new(answer: Answer, delay: Duration) -> Self {
            Self {
                delay: Box::pin(tokio::time::sleep(delay)),
                answer: Some(answer),
                wire: Cursor::new(Vec::new()),
            }
        }
    }

    impl AsyncRead for ScriptedResponder {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            std::task::ready!(this.delay.as_mut().poll(cx));
            match this.answer.take() {
                Some(Answer::Bytes(bytes)) => this.wire = Cursor::new(bytes),
                Some(Answer::Fail(e)) => return Poll::Ready(Err(e)),
                Some(Answer::Silent) => {
                    this.answer = Some(Answer::Silent);
                    return Poll::Pending;
                }
                Some(Answer::Close) | None => {}
            }
            Pin::new(&mut this.wire).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for ScriptedResponder {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    /// A consensus chain for `EPOCH`'s committee in `dir`; the scripted exchanges never reach
    /// it, but the requests carry it.
    async fn chain(dir: &TempDir) -> ConsensusChain {
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let built = ConsensusChain::new_for_test(dir.path().to_owned(), fixture.committee()).await;
        built.expect("a test consensus chain")
    }

    /// The wire bytes of a `Deny(Busy)` first frame.
    async fn encoded_busy() -> Vec<u8> {
        let (mut wire, mut encode_buffer, mut compressed_buffer) =
            (Vec::new(), Vec::new(), Vec::new());
        let frame = SyncFrame::<PrimarySyncRequest>::Deny(DenyReason::Busy);
        let written = write_frame(
            &mut wire,
            &frame,
            &mut encode_buffer,
            &mut compressed_buffer,
            MAX_SYNC_REQUEST_FRAME_SIZE,
        )
        .await;
        assert!(written.is_ok());
        wire
    }

    /// The name of a consensus-output attempt, for assertions.
    fn output_kind(attempt: &ConsensusOutputAttempt) -> &'static str {
        match attempt {
            ConsensusOutputAttempt::Fetched(_) => "fetched",
            ConsensusOutputAttempt::Unsupported => "unsupported",
            ConsensusOutputAttempt::Busy(_) => "busy",
            ConsensusOutputAttempt::Failed(_) => "failed",
        }
    }

    /// The name of an epoch-pack attempt, for assertions.
    fn pack_kind(attempt: &EpochPackAttempt) -> &'static str {
        match attempt {
            EpochPackAttempt::Imported => "imported",
            EpochPackAttempt::Unsupported => "unsupported",
            EpochPackAttempt::Busy(_) => "busy",
            EpochPackAttempt::Failed(_) => "failed",
        }
    }

    /// A handle on which `peer` is the preferred sync server.
    fn handle_preferring(peer: BlsPublicKey) -> PrimaryNetworkHandle {
        let (sender, _receiver) = mpsc::channel(1);
        let handle = PrimaryNetworkHandle::new_for_test(sender);
        handle.record_sync_served(peer, EPOCH, walk(&handle));
        handle
    }

    /// Run the consensus-output exchange for `EPOCH` against a responder that gives `answer`
    /// `after` the request write, settle it on `handle` for `peer`, and return the attempt's
    /// name.
    async fn probe_output(
        handle: &PrimaryNetworkHandle,
        peer: BlsPublicKey,
        answer: Answer,
        after: Duration,
    ) -> &'static str {
        let dir = TempDir::new().expect("a temp dir");
        let consensus_chain = chain(&dir).await;
        let request = ConsensusOutputSyncRequest {
            number: 1,
            epoch: EPOCH,
            expected_hash: ConsensusHeaderDigest::default(),
            consensus_chain: &consensus_chain,
        };
        let meter = SyncServeMeter::default();
        let stream = ScriptedResponder::new(answer, after);
        let attempt = handle
            .consensus_output_exchange_on(
                stream,
                peer,
                request,
                SyncRateBound::Target,
                meter.clone(),
            )
            .await
            .map_or_else(|attempt| attempt, ConsensusOutputAttempt::Fetched);
        let kind = output_kind(&attempt);
        let verdict = handle.settle_consensus_output_probe(
            peer,
            (1, EPOCH),
            walk(handle),
            attempt,
            &meter,
            after,
        );
        assert!(matches!(verdict, ProbeVerdict::Missed));
        kind
    }

    /// Run the epoch-pack exchange for `EPOCH`, partial when `partial`, against a responder that
    /// gives `answer` `after` the request write, settle it on `handle` for `peer`, and return
    /// the attempt's name.
    async fn probe_pack(
        handle: &PrimaryNetworkHandle,
        peer: BlsPublicKey,
        partial: bool,
        answer: Answer,
        after: Duration,
    ) -> &'static str {
        let dir = TempDir::new().expect("a temp dir");
        let consensus_chain = chain(&dir).await;
        let record = EpochRecord::default();
        let last_consensus_number = partial.then_some(5);
        let sync = EpochPackSyncRequest {
            epoch: EPOCH,
            last_consensus_number,
            epoch_record: &record,
            previous_epoch: &record,
            consensus_chain: &consensus_chain,
            record_timeout: SYNC_ACK_TIMEOUT,
        };
        let meter = SyncServeMeter::default();
        let stream = ScriptedResponder::new(answer, after);
        let attempt = handle
            .epoch_pack_exchange_on(stream, peer, sync, SyncRateBound::Target, meter.clone())
            .await
            .map_or_else(|attempt| attempt, |()| EpochPackAttempt::Imported);
        let kind = pack_kind(&attempt);
        let target = (EPOCH, last_consensus_number);
        let verdict =
            handle.settle_epoch_pack_probe(peer, target, walk(handle), attempt, &meter, after);
        assert!(matches!(verdict, ProbeVerdict::Missed));
        kind
    }

    /// Order `peer` for the next ordinary walk of `EPOCH` on `handle` between a fresh peer and a
    /// failure-marked peer, with no preference, shuffled from `seed`.
    fn next_walk(
        handle: &PrimaryNetworkHandle,
        peer: BlsPublicKey,
        seed: u64,
    ) -> Vec<BlsPublicKey> {
        let (fresh, marked) = (key(90), key(91));
        let mut failed = handle.epoch_sync_failed.lock().clone();
        failed.insert((marked, EPOCH));
        order_probe_peers(
            vec![marked, peer, fresh],
            &failed,
            &handle.epoch_sync_busy.lock(),
            EPOCH,
            None,
            false,
            &mut StdRng::seed_from_u64(seed),
        )
    }

    /// True when `peer` ranks with the failure-marked peers on the next walk of `EPOCH`: behind
    /// the fresh peer on every shuffle, and behind the marked peer on some.
    fn ranks_last(handle: &PrimaryNetworkHandle, peer: BlsPublicKey) -> bool {
        let walks: Vec<_> = (0..32).map(|seed| next_walk(handle, peer, seed)).collect();
        walks.iter().all(|order| order.first() == Some(&key(90)))
            && walks.iter().any(|order| order.last() == Some(&peer))
    }

    /// True when `peer` ranks ahead of the failure-marked peers on the next walk of `EPOCH`,
    /// on every shuffle.
    fn ranks_ahead(handle: &PrimaryNetworkHandle, peer: BlsPublicKey) -> bool {
        (0..32).all(|seed| next_walk(handle, peer, seed).last() == Some(&key(91)))
    }

    /// The consensus-output exchange keeps a prompt rejection, close or reset as the
    /// capability signal it is for an honest peer: `Unsupported`, no mark, nothing cached, only
    /// the preference is lost. The same answer after `SYNC_BUSY_DENY_WINDOW` is a failed probe
    /// that marks the peer for the epoch, so a peer cannot hold every probe for most of
    /// `SYNC_ACK_TIMEOUT` and then close to stay among the fresh peers (GHSA-2fh9-q846-r7vw).
    #[tokio::test(start_paused = true)]
    async fn consensus_output_late_close_reset_or_rejection_is_a_failed_probe() {
        let late = SYNC_BUSY_DENY_WINDOW + Duration::from_millis(1);
        let answers: [fn() -> Answer; 3] = [
            || Answer::Close,
            || Answer::Fail(io::Error::from(io::ErrorKind::ConnectionReset)),
            || Answer::Fail(unsupported_protocol_error()),
        ];
        for (index, answer) in answers.into_iter().enumerate() {
            let peer = key(index as u64 + 1);
            let handle = handle_preferring(peer);
            assert_eq!(probe_output(&handle, peer, answer(), PROMPT).await, "unsupported");
            assert!(!handle.epoch_sync_failed.lock().contains(&(peer, EPOCH)));
            assert_eq!(handle.last_sync_server.lock().peer, None);
            assert!(ranks_ahead(&handle, peer), "a prompt answer {index} must leave no mark");

            let handle = handle_preferring(peer);
            assert_eq!(probe_output(&handle, peer, answer(), late).await, "failed");
            assert!(handle.epoch_sync_failed.lock().contains(&(peer, EPOCH)));
            assert_eq!(handle.last_sync_server.lock().peer, None);
            assert!(ranks_last(&handle, peer), "a late answer {index} must mark the peer");
        }
    }

    /// A consensus-output responder that sends nothing until `SYNC_ACK_TIMEOUT` is a failed
    /// probe, and the peer ranks with the failure-marked peers on the next walk.
    #[tokio::test(start_paused = true)]
    async fn consensus_output_silence_is_a_failed_probe() {
        let peer = key(4);
        let handle = handle_preferring(peer);
        assert_eq!(probe_output(&handle, peer, Answer::Silent, SYNC_ACK_TIMEOUT).await, "failed");
        assert!(handle.epoch_sync_failed.lock().contains(&(peer, EPOCH)));
        assert!(ranks_last(&handle, peer));
    }

    /// On the epoch-pack exchange only a rejection is `Unsupported`. A full-pack rejection
    /// stays `Unsupported` at any time and caches the peer unsyncable, so every walk skips it
    /// until rotation. A rejection of a partial request caches nothing, so it is `Unsupported`
    /// only within `SYNC_BUSY_DENY_WINDOW` and a failed probe that marks the peer after it. A
    /// close and silence are failed probes at any time, as before.
    #[tokio::test(start_paused = true)]
    async fn epoch_pack_late_partial_rejection_is_a_failed_probe() {
        let late = SYNC_BUSY_DENY_WINDOW + Duration::from_millis(1);
        let peer = key(5);
        let rejected = || Answer::Fail(unsupported_protocol_error());

        let handle = handle_preferring(peer);
        assert_eq!(probe_pack(&handle, peer, true, rejected(), PROMPT).await, "unsupported");
        assert!(!handle.epoch_sync_failed.lock().contains(&(peer, EPOCH)));
        assert_eq!(handle.sync_capability.lock().get(&peer), Some(&true));
        assert!(ranks_ahead(&handle, peer));

        let handle = handle_preferring(peer);
        assert_eq!(probe_pack(&handle, peer, true, rejected(), late).await, "failed");
        assert!(handle.epoch_sync_failed.lock().contains(&(peer, EPOCH)));
        assert_eq!(handle.last_sync_server.lock().peer, None);
        assert!(ranks_last(&handle, peer));

        for after in [PROMPT, late] {
            let handle = handle_preferring(peer);
            assert_eq!(probe_pack(&handle, peer, false, rejected(), after).await, "unsupported");
            assert_eq!(handle.sync_capability.lock().get(&peer), Some(&false));
            assert!(handle.is_known_unsyncable(&peer));
        }

        for (answer, after) in
            [(Answer::Close, PROMPT), (Answer::Close, late), (Answer::Silent, SYNC_ACK_TIMEOUT)]
        {
            let handle = handle_preferring(peer);
            assert_eq!(probe_pack(&handle, peer, true, answer, after).await, "failed");
            assert!(ranks_last(&handle, peer));
        }
    }

    /// A deterministic BLS public key for `seed`.
    fn key(seed: u64) -> BlsPublicKey {
        *BlsKeypair::generate(&mut StdRng::seed_from_u64(seed)).public()
    }

    /// The context of an ordinary (non-exploration) walk that starts now on `handle`.
    fn walk(handle: &PrimaryNetworkHandle) -> ProbeWalk {
        ProbeWalk { generation: handle.last_sync_server.lock().generation, explore: false }
    }

    /// A `Busy` probe misses with no failure mark: the peer keeps its preference and its
    /// capability. A failed probe of the same peer then marks it for the epoch and drops the
    /// preference, so the two outcomes stay apart.
    #[test]
    fn busy_epoch_pack_probe_leaves_no_failure_mark() {
        let (sender, _receiver) = mpsc::channel(1);
        let handle = PrimaryNetworkHandle::new_for_test(sender);
        let peer = key(1);
        handle.record_sync_served(peer, 3, walk(&handle));
        let meter = SyncServeMeter::default();

        let busy = handle.settle_epoch_pack_probe(
            peer,
            (3, None),
            walk(&handle),
            EpochPackAttempt::Busy(BusyAnswer::Prompt),
            &meter,
            Duration::ZERO,
        );
        assert!(matches!(busy, ProbeVerdict::Missed));
        assert!(!handle.epoch_sync_failed.lock().contains(&(peer, 3)));
        assert_eq!(handle.epoch_sync_busy.lock().get(&(peer, 3)), Some(&BusyAnswer::Prompt));
        assert_eq!(handle.last_sync_server.lock().peer, Some(peer));
        assert_eq!(handle.sync_capability.lock().get(&peer), Some(&true));

        let failed = handle.settle_epoch_pack_probe(
            peer,
            (3, None),
            walk(&handle),
            EpochPackAttempt::Failed(NetworkError::RPCRetryable("refused".to_string())),
            &meter,
            Duration::ZERO,
        );
        assert!(matches!(failed, ProbeVerdict::Missed));
        assert!(handle.epoch_sync_failed.lock().contains(&(peer, 3)));
        assert_eq!(handle.last_sync_server.lock().peer, None);
    }

    /// A `Busy` is prompt within `SYNC_BUSY_DENY_WINDOW` of the request write and late just past
    /// it (GHSA-2fh9-q846-r7vw).
    #[test]
    fn busy_deny_is_prompt_only_within_the_window() {
        assert_eq!(busy_answer(Duration::ZERO), BusyAnswer::Prompt);
        assert_eq!(busy_answer(SYNC_BUSY_DENY_WINDOW), BusyAnswer::Prompt);
        assert_eq!(busy_answer(SYNC_BUSY_DENY_WINDOW + Duration::from_millis(1)), BusyAnswer::Late);
        assert_eq!(busy_answer(SYNC_ACK_TIMEOUT - Duration::from_millis(100)), BusyAnswer::Late);
    }

    /// A `Busy` sent just inside `SYNC_ACK_TIMEOUT` settles with a late busy mark and no failure
    /// mark: the peer keeps its preference and its rate bound, and ranks with the
    /// failure-marked peers on the next walk of the epoch.
    #[test]
    fn late_busy_epoch_pack_probe_ranks_the_peer_with_the_marked_peers() {
        let peer = key(1);
        let handle = handle_preferring(peer);
        let attempt =
            EpochPackAttempt::Busy(busy_answer(SYNC_ACK_TIMEOUT - Duration::from_millis(100)));

        let verdict = handle.settle_epoch_pack_probe(
            peer,
            (EPOCH, None),
            walk(&handle),
            attempt,
            &SyncServeMeter::default(),
            Duration::ZERO,
        );
        assert!(matches!(verdict, ProbeVerdict::Missed));
        assert!(!handle.epoch_sync_failed.lock().contains(&(peer, EPOCH)));
        assert_eq!(handle.epoch_sync_busy.lock().get(&(peer, EPOCH)), Some(&BusyAnswer::Late));
        assert_eq!(handle.last_sync_server.lock().peer, Some(peer));
        assert_eq!(handle.probe_bound(peer, EPOCH), SyncRateBound::Target);
        assert!(ranks_last(&handle, peer));
    }

    /// A serve for the epoch clears the busy mark for that epoch only, a prompt or a late one.
    #[test]
    fn a_serve_clears_the_busy_mark() {
        let (sender, _receiver) = mpsc::channel(1);
        let handle = PrimaryNetworkHandle::new_for_test(sender);
        let peer = key(1);
        handle.mark_sync_busy(peer, 3, BusyAnswer::Late);
        handle.mark_sync_busy(peer, 4, BusyAnswer::Prompt);
        handle.record_sync_served(peer, 3, walk(&handle));
        assert!(!handle.epoch_sync_busy.lock().contains_key(&(peer, 3)));
        assert!(handle.epoch_sync_busy.lock().contains_key(&(peer, 4)));
    }

    /// The worse `Busy` answer is kept for the (peer, epoch): a later prompt answer does not lift
    /// a late one, so a peer that alternates late and prompt answers cannot regain the prompt
    /// rank. A serve at the target and rotation clear the mark.
    #[test]
    fn a_late_busy_mark_holds_until_a_serve_or_rotation() {
        let (sender, _receiver) = mpsc::channel(1);
        let handle = PrimaryNetworkHandle::new_for_test(sender);
        let (peer, other) = (key(1), key(2));
        handle.mark_sync_busy(peer, EPOCH, BusyAnswer::Late);
        handle.mark_sync_busy(peer, EPOCH, BusyAnswer::Prompt);
        handle.mark_sync_busy(other, EPOCH, BusyAnswer::Prompt);
        handle.mark_sync_busy(other, EPOCH, BusyAnswer::Late);
        assert_eq!(handle.epoch_sync_busy.lock().get(&(peer, EPOCH)), Some(&BusyAnswer::Late));
        assert_eq!(handle.epoch_sync_busy.lock().get(&(other, EPOCH)), Some(&BusyAnswer::Late));
        assert!(ranks_last(&handle, peer));

        handle.record_sync_served(peer, EPOCH, walk(&handle));
        assert!(!handle.epoch_sync_busy.lock().contains_key(&(peer, EPOCH)));
        handle.clear_sync_capability();
        assert!(handle.epoch_sync_busy.lock().is_empty());
    }

    /// Both exchanges classify a `Deny(Busy)` by when it arrives. A prompt one marks the peer
    /// busy, so the next walk probes it after the fresh peers and before the failure-marked
    /// ones. A late one ranks it with the failure-marked peers. Neither is a failure: the peer
    /// keeps its preference and its rate bound (GHSA-2fh9-q846-r7vw).
    #[tokio::test(start_paused = true)]
    async fn both_exchanges_rank_a_busy_peer_by_when_it_answered() {
        let busy = encoded_busy().await;
        let late = SYNC_BUSY_DENY_WINDOW + Duration::from_millis(1);
        let peer = key(6);
        for (after, expected) in [(PROMPT, BusyAnswer::Prompt), (late, BusyAnswer::Late)] {
            let output = handle_preferring(peer);
            let kind = probe_output(&output, peer, Answer::Bytes(busy.clone()), after).await;
            let pack = handle_preferring(peer);
            let pack_kind =
                probe_pack(&pack, peer, false, Answer::Bytes(busy.clone()), after).await;
            assert_eq!((kind, pack_kind), ("busy", "busy"));
            for handle in [output, pack] {
                assert_eq!(handle.epoch_sync_busy.lock().get(&(peer, EPOCH)), Some(&expected));
                assert!(!handle.epoch_sync_failed.lock().contains(&(peer, EPOCH)));
                assert_eq!(handle.last_sync_server.lock().peer, Some(peer));
                assert_eq!(handle.probe_bound(peer, EPOCH), SyncRateBound::Target);
                match expected {
                    BusyAnswer::Prompt => {
                        assert_eq!(next_walk(&handle, peer, 11), vec![key(90), peer, key(91)]);
                        assert!(ranks_ahead(&handle, peer));
                    }
                    BusyAnswer::Late => assert!(ranks_last(&handle, peer)),
                }
            }
        }
    }

    /// The order of a walk does not depend on the shuffle where the ranks decide it: a prompt
    /// busy peer goes after a fresh peer, a failure mark outranks a busy mark, a late busy peer
    /// goes after a prompt busy one, and a busy mark for another epoch does not count. A late
    /// busy peer shares the rank of the failure-marked peers, so the shuffle orders the two.
    #[test]
    fn order_probe_peers_ranks_busy_answers_by_epoch_and_lateness() {
        let (fresh, prompt, late, failed_peer, both, other_epoch) =
            (key(1), key(2), key(3), key(4), key(5), key(6));
        let failed = HashSet::from([(failed_peer, EPOCH), (both, EPOCH)]);
        let busy = HashMap::from([
            ((prompt, EPOCH), BusyAnswer::Prompt),
            ((late, EPOCH), BusyAnswer::Late),
            ((both, EPOCH), BusyAnswer::Prompt),
            ((other_epoch, EPOCH + 1), BusyAnswer::Late),
        ]);
        let order = |peers: Vec<BlsPublicKey>, seed: u64| {
            order_probe_peers(
                peers,
                &failed,
                &busy,
                EPOCH,
                None,
                false,
                &mut StdRng::seed_from_u64(seed),
            )
        };
        for seed in 0..16 {
            assert_eq!(order(vec![prompt, fresh], seed), vec![fresh, prompt]);
            assert_eq!(order(vec![both, prompt], seed), vec![prompt, both]);
            assert_eq!(order(vec![late, prompt], seed), vec![prompt, late]);
            assert_eq!(order(vec![late, fresh], seed), vec![fresh, late]);
            assert_eq!(order(vec![prompt, other_epoch], seed), vec![other_epoch, prompt]);
        }
        let late_first = (0..64).filter(|&seed| order(vec![failed_peer, late], seed)[0] == late);
        let count = late_first.count();
        assert!(count > 0 && count < 64, "a late busy peer must share the failed rank: {count}");
    }

    /// A busy peer sorts after every fresh peer and before every failure-marked peer, on an
    /// ordinary walk and on an exploration walk; a failure mark outranks a busy mark, and a busy
    /// mark for another epoch does not count.
    #[test]
    fn order_probe_peers_puts_a_busy_peer_between_fresh_and_failed() {
        let (fresh, busy_peer, failed_peer, both) = (key(1), key(2), key(3), key(4));
        let failed = HashSet::from([(failed_peer, 3), (both, 3)]);
        let busy = HashMap::from([
            ((busy_peer, 3), BusyAnswer::Prompt),
            ((both, 3), BusyAnswer::Prompt),
            ((fresh, 4), BusyAnswer::Prompt),
        ]);
        [false, true].into_iter().for_each(|explore| {
            let ordered = order_probe_peers(
                vec![both, failed_peer, busy_peer, fresh],
                &failed,
                &busy,
                3,
                None,
                explore,
                &mut StdRng::seed_from_u64(7),
            );
            assert_eq!(ordered.first(), Some(&fresh));
            assert_eq!(ordered.get(1), Some(&busy_peer));
            assert_eq!(ordered.len(), 4);
        });
    }
}

/// Tests of the preferred sync server bookkeeping (GHSA-qf73-5cfc-3jgc): the last peer that
/// served is probed first only until it fails a probe.
#[cfg(test)]
mod sync_server_preference_tests {
    use super::{
        order_probe_peers, PeerTier, PrimaryNetworkHandle, ProbeVerdict, ProbeWalk, SyncRateBound,
        FLOOR_ONLY_TTL,
    };
    use parking_lot::Mutex;
    use rand::{rngs::StdRng, SeedableRng as _};
    use std::collections::{HashMap, HashSet};
    use tn_types::{BlsKeypair, BlsPublicKey, Epoch};
    use tokio::sync::mpsc;

    /// A deterministic BLS public key for `seed`.
    fn key(seed: u64) -> BlsPublicKey {
        *BlsKeypair::generate(&mut StdRng::seed_from_u64(seed)).public()
    }

    /// A handle whose command channel is never read; these tests only touch its caches.
    fn handle() -> PrimaryNetworkHandle {
        let (sender, _receiver) = mpsc::channel(1);
        PrimaryNetworkHandle::new_for_test(sender)
    }

    /// The context of an ordinary (non-exploration) walk that starts now on `handle`: it reads
    /// the preference slot's current generation, so its serve is current.
    fn walk(handle: &PrimaryNetworkHandle) -> ProbeWalk {
        ProbeWalk { generation: handle.last_sync_server.lock().generation, explore: false }
    }

    /// The context of an exploration walk that starts now on `handle`.
    fn exploration(handle: &PrimaryNetworkHandle) -> ProbeWalk {
        ProbeWalk { explore: true, ..walk(handle) }
    }

    /// The preferred sync server on record.
    fn preferred(handle: &PrimaryNetworkHandle) -> Option<BlsPublicKey> {
        handle.last_sync_server.lock().peer
    }

    /// Whether the floor-only verdict holds on `handle` now, so its walks read every peer at the
    /// floor.
    fn floor_only(handle: &PrimaryNetworkHandle) -> bool {
        handle.floor_only()
    }

    /// Set the floor-only verdict on `handle` for `FLOOR_ONLY_TTL` from now.
    fn set_floor_only(handle: &PrimaryNetworkHandle) {
        handle.link_speed.lock().floor_only_until =
            tokio::time::Instant::now().checked_add(FLOOR_ONLY_TTL);
    }

    /// Mark `peers` as staked on `handle`.
    fn stake(handle: &PrimaryNetworkHandle, peers: &[BlsPublicKey]) {
        handle.set_staked_peers(peers.iter().copied().collect());
    }

    /// The scripted verdict of one probe for the `walk_with_floor_fallback` tests: a probe
    /// listed in `serves` serves, a peer listed in `cut` and read at the target is cut at the
    /// target, and every other probe misses.
    fn scripted(
        serves: &[(BlsPublicKey, SyncRateBound)],
        cut: &[BlsPublicKey],
        peer: BlsPublicKey,
        bound: SyncRateBound,
    ) -> ProbeVerdict<()> {
        if serves.contains(&(peer, bound)) {
            ProbeVerdict::Served(())
        } else if cut.contains(&peer) && bound == SyncRateBound::Target {
            ProbeVerdict::CutAtTarget
        } else {
            ProbeVerdict::Missed
        }
    }

    /// Run `walk_with_floor_fallback` over `peers` for `epoch` with the `scripted` probe and no
    /// network; returns the walk result and every probe in the order it ran.
    async fn scripted_walk(
        handle: &PrimaryNetworkHandle,
        peers: Vec<BlsPublicKey>,
        epoch: Epoch,
        serves: &[(BlsPublicKey, SyncRateBound)],
        cut: &[BlsPublicKey],
    ) -> (Option<()>, Vec<(BlsPublicKey, SyncRateBound)>) {
        let calls = Mutex::new(Vec::new());
        let served = handle
            .walk_with_floor_fallback(peers, epoch, |peer, bound| {
                let calls = &calls;
                async move {
                    calls.lock().push((peer, bound));
                    scripted(serves, cut, peer, bound)
                }
            })
            .await;
        (served, calls.into_inner())
    }

    /// Forgetting a peer other than the recorded one keeps the preference; forgetting the
    /// recorded one clears it, and forgetting with nothing on record stays empty. Forgetting does
    /// not bump the generation, so the walk whose preferred peer failed can still record the next
    /// peer that serves it (#1787).
    #[test]
    fn forget_sync_server_drops_only_the_recorded_peer() {
        let handle = handle();
        let (served, other) = (key(1), key(2));
        let current = walk(&handle);
        handle.record_sync_served(served, 0, current);
        assert_eq!(preferred(&handle), Some(served));

        handle.forget_sync_server(other);
        assert_eq!(preferred(&handle), Some(served));

        handle.forget_sync_server(served);
        assert_eq!(preferred(&handle), None);

        handle.forget_sync_server(served);
        assert_eq!(preferred(&handle), None);

        assert_eq!(handle.last_sync_server.lock().generation, current.generation);
        handle.record_sync_served(other, 0, current);
        assert_eq!(preferred(&handle), Some(other));
    }

    /// With a preference the preferred peer leads the walk; without one the walk is the seeded
    /// shuffle alone, so no peer is pinned to the front.
    #[test]
    fn order_probe_peers_puts_no_peer_first_without_a_preference() {
        let peers: Vec<BlsPublicKey> = (0..6).map(key).collect();
        let preferred = key(3);
        let failed = HashSet::new();

        let with_preference = order_probe_peers(
            peers.clone(),
            &failed,
            &HashMap::new(),
            0,
            Some(preferred),
            false,
            &mut StdRng::seed_from_u64(7),
        );
        assert_eq!(with_preference.first(), Some(&preferred));
        assert_eq!(with_preference.len(), peers.len());
        assert!(peers.iter().all(|p| with_preference.contains(p)));

        let without = order_probe_peers(
            peers.clone(),
            &failed,
            &HashMap::new(),
            0,
            None,
            false,
            &mut StdRng::seed_from_u64(7),
        );
        let shuffle_only = order_probe_peers(
            peers.clone(),
            &failed,
            &HashMap::new(),
            0,
            None,
            false,
            &mut StdRng::seed_from_u64(7),
        );
        assert_eq!(without, shuffle_only);
        assert_eq!(without.len(), peers.len());
        assert!(peers.iter().all(|p| without.contains(p)));
    }

    /// A completed serve below the target rate keeps the peer sync-capable but drops its
    /// preference and de-prioritises it for the epoch (GHSA-8fj9-xc3h-gmxm).
    #[test]
    fn record_sync_served_slowly_demotes_and_forgets_the_peer() {
        let handle = handle();
        let peer = key(1);
        handle.record_sync_served(peer, 3, walk(&handle));
        handle.record_sync_served_slowly(peer, 3);
        assert_eq!(preferred(&handle), None);
        assert!(handle.epoch_sync_failed.lock().contains(&(peer, 3)));
        assert_eq!(handle.sync_capability.lock().get(&peer), Some(&true));
    }

    /// A later target-rate serve for the same epoch clears a slow mark and restores the
    /// preference.
    #[test]
    fn record_sync_served_clears_a_slow_mark() {
        let handle = handle();
        let peer = key(1);
        handle.record_sync_served_slowly(peer, 3);
        handle.record_sync_served(peer, 3, walk(&handle));
        assert_eq!(preferred(&handle), Some(peer));
        assert!(!handle.epoch_sync_failed.lock().contains(&(peer, 3)));
    }

    /// A slow server marked for the epoch sorts behind every fresh peer even while it holds the
    /// recorded preference.
    #[test]
    fn order_probe_peers_puts_a_slow_server_behind_fresh_peers() {
        let peers: Vec<BlsPublicKey> = (0..6).map(key).collect();
        let slow = key(3);
        let failed = HashSet::from([(slow, 3)]);
        let ordered = order_probe_peers(
            peers.clone(),
            &failed,
            &HashMap::new(),
            3,
            Some(slow),
            false,
            &mut StdRng::seed_from_u64(7),
        );
        assert_eq!(ordered.last(), Some(&slow));
        assert_eq!(ordered.len(), peers.len());
    }

    /// A target-rate serve for epoch 4 sets the preference but keeps the slow mark for epoch 3:
    /// the peer is read at the floor and probed last for epoch 3, and read at the target and
    /// probed first for epoch 4 (#1787).
    #[test]
    fn a_serve_on_another_epoch_keeps_this_epochs_floor() {
        let handle = handle();
        let peers: Vec<BlsPublicKey> = (0..6).map(key).collect();
        let peer = key(3);
        handle.record_sync_served_slowly(peer, 3);
        handle.record_sync_served(peer, 4, walk(&handle));
        assert_eq!(handle.probe_bound(peer, 3), SyncRateBound::Floor);
        assert_eq!(handle.probe_bound(peer, 4), SyncRateBound::Target);
        assert_eq!(preferred(&handle), Some(peer));

        let held = preferred(&handle);
        let failed = handle.epoch_sync_failed.lock();
        let on_three = order_probe_peers(
            peers.clone(),
            &failed,
            &HashMap::new(),
            3,
            held,
            false,
            &mut StdRng::seed_from_u64(7),
        );
        let on_four = order_probe_peers(
            peers,
            &failed,
            &HashMap::new(),
            4,
            held,
            false,
            &mut StdRng::seed_from_u64(7),
        );
        assert_eq!(on_three.last(), Some(&peer));
        assert_eq!(on_four.first(), Some(&peer));
    }

    /// Rotation drops the probe-first preference with the capability cache and the marks, bumps
    /// the slot's generation and ends the floor-only verdict (#1787).
    #[test]
    fn clear_sync_capability_drops_the_preference() {
        let handle = handle();
        let (served, slow) = (key(1), key(2));
        handle.record_sync_served(served, 3, walk(&handle));
        handle.record_sync_served_slowly(slow, 3);
        set_floor_only(&handle);
        let before = handle.last_sync_server.lock().generation;
        handle.clear_sync_capability();
        assert_eq!(preferred(&handle), None);
        assert_eq!(handle.last_sync_server.lock().generation, before.wrapping_add(1));
        assert!(handle.epoch_sync_failed.lock().is_empty());
        assert!(handle.sync_capability.lock().is_empty());
        assert!(!floor_only(&handle));
    }

    /// A serve that lands after an exploration serve, from a walk that started under the old
    /// holder, keeps the explorer: the exploration serve bumped the generation, so the stale
    /// walk's serve is fenced. A walk started after the displacement records as usual (#1787).
    #[test]
    fn a_stale_walks_serve_after_an_exploration_serve_keeps_the_explorer() {
        let handle = handle();
        let (holder, explorer, next) = (key(1), key(2), key(3));
        handle.record_sync_served(holder, 3, walk(&handle));
        // a walk starts under the holder; then another peer serves an exploration walk
        let stale = walk(&handle);
        handle.record_sync_served(explorer, 3, exploration(&handle));
        assert_eq!(preferred(&handle), Some(explorer));
        // the holder serves the stale walk afterwards: it does not take the slot back
        handle.record_sync_served(holder, 3, stale);
        assert_eq!(preferred(&handle), Some(explorer));
        assert_eq!(handle.sync_capability.lock().get(&holder), Some(&true));
        // a walk that started after the displacement records as usual
        handle.record_sync_served(next, 3, walk(&handle));
        assert_eq!(preferred(&handle), Some(next));
    }

    /// A serve that completes after rotation, from a walk that started before it, does not set
    /// the slot: the clear bumped the generation. A walk started in the new epoch records as
    /// usual (#1787).
    #[test]
    fn a_serve_that_completes_after_rotation_does_not_set_the_slot() {
        let handle = handle();
        let peer = key(1);
        let before_rotation = walk(&handle);
        handle.clear_sync_capability();
        handle.record_sync_served(peer, 3, before_rotation);
        assert_eq!(preferred(&handle), None);
        assert_eq!(handle.sync_capability.lock().get(&peer), Some(&true));
        handle.record_sync_served(peer, 3, walk(&handle));
        assert_eq!(preferred(&handle), Some(peer));
    }

    /// Rotation ends the floor-only verdict, so the new epoch reads fresh peers at the target
    /// again (#1787, Gap 4).
    #[test]
    fn clear_sync_capability_ends_the_floor_only_verdict() {
        let handle = handle();
        set_floor_only(&handle);
        assert!(floor_only(&handle));
        handle.clear_sync_capability();
        assert!(!floor_only(&handle));
    }

    /// Exactly the last walk of every run of `SYNC_PREFERENCE_EXPLORE_EVERY` is an exploration
    /// walk (#1787).
    #[test]
    fn exploration_walk_fires_every_nth_walk() {
        let handle = handle();
        let fired: Vec<bool> = (0..32).map(|_| handle.exploration_walk()).collect();
        let fired_at: Vec<usize> =
            fired.iter().enumerate().filter_map(|(walk, hit)| hit.then_some(walk)).collect();
        assert_eq!(fired_at, vec![15, 31]);
    }

    /// An exploration walk puts the holder last and keeps the seeded shuffle for every other
    /// peer: with the same seed the other peers come out exactly as on a walk with no preference
    /// (#1787).
    #[test]
    fn order_probe_peers_exploration_walk_puts_the_holder_last() {
        let peers: Vec<BlsPublicKey> = (0..6).map(key).collect();
        let holder = key(3);
        let failed = HashSet::new();
        let exploring = order_probe_peers(
            peers.clone(),
            &failed,
            &HashMap::new(),
            0,
            Some(holder),
            true,
            &mut StdRng::seed_from_u64(7),
        );
        let unpreferred = order_probe_peers(
            peers,
            &failed,
            &HashMap::new(),
            0,
            None,
            false,
            &mut StdRng::seed_from_u64(7),
        );
        let others_then_holder: Vec<BlsPublicKey> =
            unpreferred.into_iter().filter(|p| *p != holder).chain(Some(holder)).collect();
        assert_eq!(exploring, others_then_holder);
    }

    /// On an exploration walk the holder is probed last even when every other peer is marked for
    /// the epoch, so a holder cannot keep the front of every walk by being the only fresh peer;
    /// on an ordinary walk the same holder leads (#1787).
    #[test]
    fn order_probe_peers_exploration_walk_puts_the_holder_behind_marked_peers() {
        let peers: Vec<BlsPublicKey> = (0..6).map(key).collect();
        let holder = key(3);
        let failed: HashSet<(BlsPublicKey, Epoch)> =
            peers.iter().filter(|p| **p != holder).map(|p| (*p, 3)).collect();
        let exploring = order_probe_peers(
            peers.clone(),
            &failed,
            &HashMap::new(),
            3,
            Some(holder),
            true,
            &mut StdRng::seed_from_u64(7),
        );
        assert_eq!(exploring.last(), Some(&holder));
        assert_eq!(exploring.len(), peers.len());
        let ordinary = order_probe_peers(
            peers,
            &failed,
            &HashMap::new(),
            3,
            Some(holder),
            false,
            &mut StdRng::seed_from_u64(7),
        );
        assert_eq!(ordinary.first(), Some(&holder));
    }

    /// A peer the first pass cut at the target is probed again at the floor, after every peer
    /// of the first pass, and its floor serve ends the walk (#1787).
    #[tokio::test]
    async fn walk_with_floor_fallback_reprobes_target_cut_peers_at_the_floor() {
        let handle = handle();
        let (a, b) = (key(1), key(2));
        let (served, calls) =
            scripted_walk(&handle, vec![a, b], 0, &[(a, SyncRateBound::Floor)], &[a]).await;
        assert_eq!(served, Some(()));
        assert_eq!(
            calls,
            vec![(a, SyncRateBound::Target), (b, SyncRateBound::Target), (a, SyncRateBound::Floor),]
        );
        assert!(!floor_only(&handle), "one cut must not set the floor-only verdict");
    }

    /// A public-tier requester does not probe again at the floor, in the same walk, a peer that
    /// the walk cut at the target, because the responder's hold budget would refuse it. The walk
    /// ends unserved and the cut peer is left for a later walk (#1787, GHSA-jr9x).
    #[tokio::test]
    async fn public_requester_skips_the_same_walk_floor_reprobe() {
        let handle = handle();
        handle.set_requester_tier(PeerTier::Public);
        let (a, b) = (key(1), key(2));
        let (served, calls) =
            scripted_walk(&handle, vec![a, b], 0, &[(a, SyncRateBound::Floor)], &[a]).await;
        assert_eq!(served, None);
        assert!(!calls.contains(&(a, SyncRateBound::Floor)), "a cut peer must not be re-probed");
        assert_eq!(calls, vec![(a, SyncRateBound::Target), (b, SyncRateBound::Target)]);
        assert!(!floor_only(&handle), "one cut must not set the floor-only verdict");
    }

    /// After two staked cuts in one walk, a public-tier requester still reads the peers not yet
    /// probed at the floor, but not the two peers that the walk cut (#1787, GHSA-jr9x).
    #[tokio::test]
    async fn public_requester_still_reads_unprobed_peers_at_the_floor() {
        let handle = handle();
        handle.set_requester_tier(PeerTier::Public);
        let (a, b, c) = (key(1), key(2), key(3));
        stake(&handle, &[a, b]);
        let serves =
            [(a, SyncRateBound::Floor), (b, SyncRateBound::Floor), (c, SyncRateBound::Floor)];
        let (served, calls) = scripted_walk(&handle, vec![a, b, c], 0, &serves, &[a, b]).await;
        assert_eq!(served, Some(()));
        assert_eq!(
            calls,
            vec![(a, SyncRateBound::Target), (b, SyncRateBound::Target), (c, SyncRateBound::Floor)]
        );
        assert!(!calls.contains(&(a, SyncRateBound::Floor)), "a cut peer must not be re-probed");
        assert!(!calls.contains(&(b, SyncRateBound::Floor)), "a cut peer must not be re-probed");
        assert!(floor_only(&handle), "two staked cuts in one walk must set the floor-only verdict");
    }

    /// The first serve ends the walk: no peer past it is probed and no floor pass runs, even
    /// when an earlier peer was cut at the target (#1787).
    #[tokio::test]
    async fn walk_with_floor_fallback_stops_at_the_first_serve() {
        let handle = handle();
        let (a, b, c) = (key(1), key(2), key(3));
        let (served, calls) =
            scripted_walk(&handle, vec![a, b, c], 0, &[(b, SyncRateBound::Target)], &[a]).await;
        assert_eq!(served, Some(()));
        assert_eq!(calls, vec![(a, SyncRateBound::Target), (b, SyncRateBound::Target)]);
    }

    /// A peer marked for the epoch is read at the floor from its first probe (#1787).
    #[tokio::test]
    async fn walk_with_floor_fallback_reads_a_marked_peer_at_the_floor() {
        let handle = handle();
        let (a, b) = (key(1), key(2));
        handle.record_sync_served_slowly(a, 5);
        let (served, calls) =
            scripted_walk(&handle, vec![a, b], 5, &[(a, SyncRateBound::Floor)], &[]).await;
        assert_eq!(served, Some(()));
        assert_eq!(calls.first(), Some(&(a, SyncRateBound::Floor)));
        assert_eq!(calls, vec![(a, SyncRateBound::Floor)]);
    }

    /// With every probe missed and no peer cut at the target, the walk fails after one pass
    /// (#1787).
    #[tokio::test]
    async fn walk_with_floor_fallback_returns_none_when_nothing_is_cut() {
        let handle = handle();
        let (a, b) = (key(1), key(2));
        let (served, calls) = scripted_walk(&handle, vec![a, b], 0, &[], &[]).await;
        assert_eq!(served, None);
        assert_eq!(calls, vec![(a, SyncRateBound::Target), (b, SyncRateBound::Target)]);
    }

    /// Two distinct staked peers cut at the target in one walk stop the target pass there: the
    /// rest of the walk (the peers not yet probed, then the cut peers) is read at the floor, and
    /// the handle reads every peer at the floor for `FLOOR_ONLY_TTL` (#1787, Gap 4,
    /// GHSA-h352-9822-hjqg).
    #[tokio::test]
    async fn walk_with_floor_fallback_stops_the_target_pass_at_the_second_cut() {
        let handle = handle();
        let (a, b, c, d) = (key(1), key(2), key(3), key(4));
        stake(&handle, &[a, b]);
        let (served, calls) =
            scripted_walk(&handle, vec![a, b, c, d], 0, &[(c, SyncRateBound::Floor)], &[a, b])
                .await;
        assert_eq!(served, Some(()));
        assert_eq!(
            calls,
            vec![(a, SyncRateBound::Target), (b, SyncRateBound::Target), (c, SyncRateBound::Floor)]
        );
        assert!(floor_only(&handle), "two staked cuts in one walk must set the floor-only verdict");
    }

    /// While the floor-only verdict holds, the next walk plans every peer at the floor and reads
    /// nothing at the target, a fresh peer included (#1787, Gap 4).
    #[tokio::test]
    async fn walk_with_floor_fallback_plans_every_peer_at_the_floor_once_the_link_is_slow() {
        let handle = handle();
        set_floor_only(&handle);
        let (a, b) = (key(1), key(2));
        let (served, calls) =
            scripted_walk(&handle, vec![a, b], 0, &[(b, SyncRateBound::Floor)], &[a]).await;
        assert_eq!(served, Some(()));
        assert_eq!(calls, vec![(a, SyncRateBound::Floor), (b, SyncRateBound::Floor)]);
    }

    /// A target cut of a peer that is not staked never counts toward the link verdict, so two
    /// such cuts do not stop the target pass and set no verdict (GHSA-h352-9822-hjqg).
    #[tokio::test]
    async fn walk_with_floor_fallback_ignores_cuts_of_peers_that_are_not_staked() {
        let handle = handle();
        let (a, b, c) = (key(1), key(2), key(3));
        let (served, calls) =
            scripted_walk(&handle, vec![a, b, c], 0, &[(c, SyncRateBound::Target)], &[a, b]).await;
        assert_eq!(served, Some(()));
        assert_eq!(
            calls,
            vec![
                (a, SyncRateBound::Target),
                (b, SyncRateBound::Target),
                (c, SyncRateBound::Target)
            ]
        );
        assert!(!floor_only(&handle), "cuts of peers that are not staked must not set the verdict");
    }

    /// A serve at the target inside `FLOOR_ONLY_EVIDENCE_WINDOW` contradicts two staked cuts:
    /// the walk still reads its rest at the floor, but no verdict is set (GHSA-h352-9822-hjqg).
    #[tokio::test]
    async fn a_recent_target_serve_blocks_the_floor_only_verdict() {
        let handle = handle();
        let (a, b, c, d) = (key(1), key(2), key(3), key(4));
        stake(&handle, &[a, b]);
        handle.record_sync_served(d, 0, walk(&handle));
        let (served, calls) =
            scripted_walk(&handle, vec![a, b, c], 0, &[(c, SyncRateBound::Floor)], &[a, b]).await;
        assert_eq!(served, Some(()));
        assert_eq!(
            calls,
            vec![(a, SyncRateBound::Target), (b, SyncRateBound::Target), (c, SyncRateBound::Floor)]
        );
        assert!(!floor_only(&handle), "a recent serve at the target must block the verdict");
    }

    /// The floor-only verdict ends `FLOOR_ONLY_TTL` after it is set, so a later walk reads at
    /// the target again, and a serve at the target ends a verdict at once
    /// (GHSA-h352-9822-hjqg).
    #[tokio::test(start_paused = true)]
    async fn the_floor_only_verdict_expires_and_a_target_serve_ends_it() {
        let handle = handle();
        let (a, b, c) = (key(1), key(2), key(3));
        stake(&handle, &[a, b]);
        let (served, _) = scripted_walk(&handle, vec![a, b], 0, &[], &[a, b]).await;
        assert_eq!(served, None);
        assert!(floor_only(&handle), "two staked cuts must set the verdict");

        tokio::time::advance(FLOOR_ONLY_TTL).await;
        assert!(!floor_only(&handle), "the verdict must end after FLOOR_ONLY_TTL");
        let (served, calls) =
            scripted_walk(&handle, vec![c], 0, &[(c, SyncRateBound::Target)], &[]).await;
        assert_eq!(served, Some(()));
        assert_eq!(calls, vec![(c, SyncRateBound::Target)]);

        scripted_walk(&handle, vec![a, b], 0, &[], &[a, b]).await;
        assert!(floor_only(&handle), "two staked cuts must set the verdict again");
        handle.record_sync_served(c, 0, walk(&handle));
        assert!(!floor_only(&handle), "a serve at the target must end the verdict");
    }

    /// After a stop at the second staked cut, a `Committee` requester reads the peers not yet
    /// probed before the cut peers, so the peers that just cut the walk are read last
    /// (GHSA-h352-9822-hjqg).
    #[tokio::test]
    async fn walk_with_floor_fallback_reads_the_cut_peers_last_after_a_link_stop() {
        let handle = handle();
        let (a, b, c, d) = (key(1), key(2), key(3), key(4));
        stake(&handle, &[a, b]);
        let (served, calls) =
            scripted_walk(&handle, vec![a, b, c, d], 0, &[(b, SyncRateBound::Floor)], &[a, b])
                .await;
        assert_eq!(served, Some(()));
        assert_eq!(
            calls,
            vec![
                (a, SyncRateBound::Target),
                (b, SyncRateBound::Target),
                (c, SyncRateBound::Floor),
                (d, SyncRateBound::Floor),
                (a, SyncRateBound::Floor),
                (b, SyncRateBound::Floor),
            ]
        );
    }

    /// An epoch-pack transfer gets the whole-transfer deadline on every exchange in which this
    /// node is a public-tier requester or the serving peer is not staked; a committee-tier
    /// requester served by a staked peer gets none. The deadline is the public-tier serve cut plus
    /// one rate window (the serve deadline of an empty pack).
    #[test]
    fn epoch_pack_transfer_deadline_follows_tier_and_stake() {
        use super::{
            sync_codec::pack_serve_deadline, EPOCH_PACK_TRANSFER_DEADLINE,
            PUBLIC_EPOCH_PACK_SERVE_TIMEOUT,
        };

        assert_eq!(
            EPOCH_PACK_TRANSFER_DEADLINE,
            PUBLIC_EPOCH_PACK_SERVE_TIMEOUT + pack_serve_deadline(0)
        );
        assert_eq!(EPOCH_PACK_TRANSFER_DEADLINE, std::time::Duration::from_secs(230));
        let handle = handle();
        let (staked, unstaked) = (key(1), key(2));
        stake(&handle, &[staked]);
        let deadline = Some(EPOCH_PACK_TRANSFER_DEADLINE);
        // A committee-tier requester (the default).
        assert_eq!(handle.epoch_pack_transfer_deadline(&staked), None, "staked: no length bound");
        assert_eq!(handle.epoch_pack_transfer_deadline(&unstaked), deadline, "unstaked peer");
        handle.set_requester_tier(PeerTier::Public);
        assert_eq!(handle.epoch_pack_transfer_deadline(&staked), deadline, "public requester");
        assert_eq!(handle.epoch_pack_transfer_deadline(&unstaked), deadline, "public, unstaked");
    }
}
