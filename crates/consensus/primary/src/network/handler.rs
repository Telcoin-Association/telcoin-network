//! Handle specific request types received from the network.

use super::{PendingGossip, PrimaryResponse, SyncServeOutcome};
use crate::{
    consensus::gc_round,
    error::{CertManagerError, PrimaryNetworkError, PrimaryNetworkResult},
    metrics::{record_mode_transition, ModeTransitionReason, VoteStage, VoteStageHandles},
    network::message::{PrimaryGossip, PrimaryRPCError},
    state_sync::{CertificateCollector, StateSynchronizer},
    ConsensusBusApp, ExecutionCheck, ExecutionCheckError, NodeMode,
};
use futures::AsyncWriteExt as _;
use lru::LruCache;
use parking_lot::Mutex;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tn_config::{ConsensusConfig, VOTE_EXECUTION_WAIT};
use tn_network_libp2p::{
    write_frame, GossipMessage, PrimarySyncRequest, Stream, SyncFrame, SyncFrameError,
};
use tn_storage::{consensus::ConsensusChain, tables::Votes, CertificateStore, VoteDigestStore};
use tn_types::{
    ceil_secs, ensure,
    error::{CertificateError, HeaderError, HeaderResult},
    forks::subsecond_timestamp_active,
    now_ms, to_intent_message, try_decode, AuthorityIdentifier, BlsPublicKey, Certificate,
    ConsensusResult, ConsensusResultDigest, Database, Epoch, EpochCertificate, EpochDigest,
    EpochRecord, EpochSeedMessage, Hash as _, Header, HeaderDigest, ProtocolSignature, Round,
    SignatureVerificationState, TnSender as _, Vote,
};
use tokio::{sync::Mutex as TokioMutex, time::timeout};
use tracing::{debug, error, info, warn};

/// Total timeout for sending a 16kb buffer of pack file data.
/// Prevents slow-reader attacks where a peer accepts a stream but never reads.
/// Set to an arbitrary 10 seconds to read 16kb buffer.
const SEND_STREAM_BUFFER_TIMEOUT: Duration = Duration::from_secs(10);

/// Wall-clock cap on sending one consensus-output sync pack to a peer, for every tier.
///
/// It bounds a single message, not a whole epoch pack. It is not the public cap: the admission
/// layer (`ServeHoldLimit` in the network module) cuts a public consensus-output serve at 60 s
/// (`PUBLIC_SYNC_SERVE_TIMEOUT`) and a public epoch-pack serve at 200 s
/// (`PUBLIC_EPOCH_PACK_SERVE_TIMEOUT`). Committee serves are unbounded there, so for a committee
/// peer this timeout is what caps the admission slot of one consensus-output serve.
const SEND_SYNC_PACK_TIMEOUT: Duration = Duration::from_secs(200);

/// Total timeout for serving a missing-certificates response over the sync protocol.
///
/// The streaming collector is already bounded by its DB-read time limit, but the
/// number of frames and a slow reader are not, so this backstops the whole serve
/// (and the admission slot it holds).
const SEND_SYNC_CERTS_TIMEOUT: Duration = Duration::from_secs(200);

/// Capacity of the cache of certificate digests this node verified recently (#1772).
///
/// 4096 digests are enough for a committee of 64 across a 64-round GC window. A replay found
/// in the cache is ignored without a second aggregate check. When the cache is full, a new
/// digest replaces the oldest one.
const RECENTLY_VERIFIED_CERTIFICATES: NonZeroUsize = NonZeroUsize::MIN.saturating_add(4095);

/// Minimum interval between two `behind the gc window inside the rejoin grace; holding demotion`
/// lines from one handler. Every hold is still counted in `rejoin_grace_holds_total`.
const REJOIN_GRACE_LOG_INTERVAL: Duration = Duration::from_secs(1);

/// Map to hold vote info to detect invalid votes, equivocation and cache responses in case of
/// rerequests.
type AuthEquivocationMap = HashMap<AuthorityIdentifier, TokioMutex<AuthVoteState>>;

/// The last header this node decided on for one author: its epoch, round and digest, with the
/// response this node gave for it.
type AuthLastVote = Option<(Epoch, Round, HeaderDigest, Option<PrimaryResponse>)>;

/// What this node holds in memory about one author's vote requests, under that author's lock.
#[derive(Debug, Default)]
pub(crate) struct AuthVoteState {
    /// The last decision, for the early equivocation check and the cached one-shot responses.
    last: AuthLastVote,
    /// This node's latest vote for a header of the author.
    ///
    /// Kept apart from `last` because any other decision about the author replaces that entry or
    /// drops the response cached in it, and a repeat of the voted header would then sign again
    /// (issue #1836). Only this node's vote for a newer header of the author replaces it, and the
    /// handler is rebuilt at each epoch start, so this is at most one vote per committee member
    /// per epoch.
    cast: Option<Vote>,
}

/// The committee that may sign a `ConsensusResult` for one epoch, with the bound a certified
/// epoch record puts on the result's consensus number. See issue #1771.
struct ConsensusResultCommittee {
    /// Keys whose signatures count towards the f+1 threshold.
    keys: BTreeSet<BlsPublicKey>,
    /// `final_consensus.number` of the certified epoch record for the epoch, when this node holds
    /// one: no output of that epoch is numbered above it.
    final_number: Option<u64>,
}

/// A pending consensus-result signature tally.
///
/// See the `consensus_certs` field, GHSA-2r5c-c4h7-gp5h, and GHSA-pvhw-9pmg-q2hg.
#[derive(Default, Debug)]
struct ConsensusCertTally {
    /// Monotonic recency sequence, bumped every time a new distinct signer is added. Used for
    /// least-recently-updated (LRU) eviction.
    seq: u64,
    /// The consensus number this tally is for. Used to rate-limit equivocation per
    /// `(signer, number)`: an honest validator signs exactly one result per consensus number.
    number: u64,
    /// The committee members that have signed this result.
    signers: HashSet<BlsPublicKey>,
}

/// Dedup key for an epoch vote at ingress: `(author, epoch)`. See the
/// `epoch_votes_seen` field and issue #898.
/// Note we only accept votes for the epoch record digest we expect so do not store it here.
type EpochVoteKey = (BlsPublicKey, Epoch);

/// The parent certificates this node has asked authors for, keyed by `(parent round, digest)`,
/// with every author it asked for each one.
///
/// A vote request whose header cites a parent this node does not hold gets that digest back as
/// `MissingParents`, and the author is recorded under the parent's key. A parent that arrives
/// with a later vote request is processed only when it was asked of that request's author, which
/// is the protection against unsolicited certificates: a certificate nobody asked for is never
/// processed from a vote request.
///
/// Every author whose header cites a parent is recorded, not only the first one (issue #1797).
/// With one owner per parent, an author that withheld its own certificate after citing it kept
/// every other author that cited the same certificate from supplying it: the voter answered
/// those authors with no missing parents, dropped the certificate when they attached it, and
/// waited out the vote timeout on each retry. With f to 2f honest proposers trapped that way no
/// round quorum formed, and one committee member was enough to cause it. The set per parent is
/// bounded by the committee size, since only committee authors reach the vote path.
#[derive(Debug, Default)]
pub(crate) struct RequestedParents(BTreeMap<(Round, HeaderDigest), BTreeSet<AuthorityIdentifier>>);

impl RequestedParents {
    /// Record `author` as an author this node asked for the parent `digest` at `round`.
    pub(crate) fn record(
        &mut self,
        round: Round,
        digest: HeaderDigest,
        author: &AuthorityIdentifier,
    ) {
        self.0.entry((round, digest)).or_default().insert(author.clone());
    }

    /// Whether this node asked `author` for the parent `digest` at `round`.
    pub(crate) fn asked(
        &self,
        round: Round,
        digest: HeaderDigest,
        author: &AuthorityIdentifier,
    ) -> bool {
        self.0.get(&(round, digest)).is_some_and(|authors| authors.contains(author))
    }

    /// Drop every parent whose round is below `round`.
    pub(crate) fn drop_below(&mut self, round: Round) {
        self.0.retain(|(parent_round, _), _| *parent_round >= round);
    }
}

/// The type that handles requests from peers.
#[derive(Clone, Debug)]
pub(crate) struct RequestHandler<DB> {
    /// Consensus config with access to database.
    consensus_config: ConsensusConfig<DB>,
    /// Inner-processs channel bus.
    consensus_bus: ConsensusBusApp,
    /// Synchronize state between peers.
    state_sync: StateSynchronizer<DB>,
    /// The parents this node has asked authors for, with every author it asked.
    ///
    /// Missing parents are requested from the authors whose headers cite them. This local map
    /// tracks those in-flight requests so that a parent attached to a vote request is processed
    /// only when it was asked of that author, which prevents unsolicited certificate attacks. See
    /// [`RequestedParents`] and issue #1797 for why every citing author is recorded.
    requested_parents: Arc<Mutex<RequestedParents>>,
    /// Map of the last epoch and round each authority requested a vote for.
    /// Used to stop validator equivocation early.
    auth_last_vote: Arc<AuthEquivocationMap>,
    /// Track consensus headers until we hit a simple quorum then send on.
    consensus_certs: Arc<Mutex<HashMap<ConsensusResultDigest, ConsensusCertTally>>>,
    /// Deduplicate epoch votes at ingress, keyed on `(author, epoch, epoch-record hash)`.
    ///
    /// The value is a monotonic recency sequence used to evict the least-recently-seen entry
    /// once the map reaches [`MAX_EPOCH_VOTES`](super::MAX_EPOCH_VOTES), bounding memory
    /// against a vote flood. A key is inserted only after its signature verifies, so this gate
    /// skips repeated verifies of an already-accepted vote without letting a bad-signature vote
    /// poison the slot of the real author. The `epoch` field is part of the key even though it is
    /// not covered by the vote signature: this ensures a replay that tampers with `vote.epoch`
    /// lands on a different key and cannot evict/pre-empt the real vote's slot. See the
    /// `PrimaryGossip::EpochVote` handler and issue #898.
    epoch_votes_seen: Arc<Mutex<HashMap<EpochVoteKey, u64>>>,
    /// The latest `(epoch, round)` each author was warned about for a vote deferred because its
    /// header was created too far ahead of the local clock.
    ///
    /// The proposer retries a deferred request until the lead has passed, and every retry lands
    /// in the same branch, so this keeps the warning to once per author per round. Only headers
    /// whose author passed committee validation get that far, so every key is a committee member.
    deferred_vote_warned: Arc<Mutex<HashMap<AuthorityIdentifier, (Epoch, Round)>>>,
    /// The newest `(epoch, round)` of a vote request received from each author.
    ///
    /// A request of the same epoch and a lower round is refused as superseded before the
    /// per-author lock, or once it takes it. An entry moves only for a request whose peer is its
    /// author, so no peer can raise another author's mark, and only for a header of this epoch
    /// at most `gc_depth` rounds past the committed round, so a far-future header cannot hold
    /// back the author's real ones. Only committee members get that far, so the map holds one
    /// entry per member at most. The lock is never held across an await.
    newest_vote_requests: Arc<Mutex<HashMap<AuthorityIdentifier, (Epoch, Round)>>>,
    /// Digests of certificates this node verified recently, bounded by
    /// [`RECENTLY_VERIFIED_CERTIFICATES`].
    ///
    /// The certificate gossip arm checks it before the aggregate verify, so a replay of a
    /// certificate that is not in storage yet is ignored without a second verify (#1772). A hit
    /// never reports Accept: the digest covers the header, not the signature.
    recent_verified_certs: Arc<Mutex<LruCache<HeaderDigest, ()>>>,
    /// Access to the consensus chain data.
    consensus_chain: ConsensusChain,
    /// Vote path metric handles, resolved once for this handler's epoch.
    vote_metrics: Arc<VoteStageHandles>,
    /// Rate limit for the line logged when a demotion is held inside the rejoin grace.
    rejoin_grace_log: Arc<Mutex<RejoinGraceLog>>,
    /// True while the rejoin grace holds a demotion: set by a hold, cleared once an incoming round
    /// is inside the activity window again. A demotion while it is set is the held one taking
    /// effect at the end of the grace, so the rejoin it follows counts as failed.
    rejoin_grace_holding: Arc<AtomicBool>,
}

impl<DB> RequestHandler<DB>
where
    DB: Database,
{
    /// Create a new instance of Self.
    pub(crate) fn new(
        consensus_config: ConsensusConfig<DB>,
        consensus_bus: ConsensusBusApp,
        state_sync: StateSynchronizer<DB>,
        consensus_chain: ConsensusChain,
    ) -> Self {
        let mut auth_last_vote: AuthEquivocationMap = Default::default();
        // Preload with each committee auth id.
        // This is so we can lock each authority individually when processing votes.
        for auth in consensus_config.committee().authorities() {
            auth_last_vote.insert(auth.id(), TokioMutex::default());
        }
        // zero for a new epoch; a handler rebuilt by a mode change keeps the epoch's value
        consensus_bus
            .metrics()
            .start_epoch_entry_rounds_behind(consensus_config.committee().epoch());
        Self {
            consensus_config,
            consensus_bus,
            state_sync,
            requested_parents: Default::default(),
            auth_last_vote: Arc::new(auth_last_vote),
            consensus_certs: Default::default(),
            epoch_votes_seen: Default::default(),
            deferred_vote_warned: Default::default(),
            newest_vote_requests: Default::default(),
            recent_verified_certs: Arc::new(Mutex::new(LruCache::new(
                RECENTLY_VERIFIED_CERTIFICATES,
            ))),
            consensus_chain,
            vote_metrics: Arc::new(VoteStageHandles::new()),
            rejoin_grace_log: Default::default(),
            rejoin_grace_holding: Default::default(),
        }
    }

    /// The garbage-collection round. Certificates below it are no longer needed.
    ///
    /// It uses the same committed round and GC depth as the state-sync certificate validator.
    fn gc_round(&self) -> Round {
        gc_round(self.consensus_bus.committed_round(), self.consensus_config.parameters().gc_depth)
    }

    /// Expose the handlers consensus chain- useful for testing.
    #[cfg(test)]
    pub(super) fn consensus_chain(&self) -> &ConsensusChain {
        &self.consensus_chain
    }

    /// Detect if we are too far behind the given epoch, round and switch to CVV inactive if we are
    /// active. This will put us in a "catch up" mode until we have caught up enough to rejoin
    /// consensus.
    ///
    /// For [`tn_types::REJOIN_DEMOTION_GRACE`] after a rejoin in this epoch, and while the incoming
    /// round leads the effective round by at most `ROUNDS_TO_KEEP - gc_depth`, a demotion for the
    /// activity window is held instead: logged, counted in `rejoin_grace_holds_total`, and
    /// answered as not behind. A demotion for an epoch behind is never held.
    ///
    /// A certificate of the epoch after the one this node last executed demotes it only past the
    /// rebuild window ([`tn_types::dag_rebuild_window`]), counted from that epoch's first round: a
    /// member late to a close under load enters the next epoch active as long as peers still hold
    /// the rounds it rebuilds from.
    ///
    /// A demotion settles the latest rejoin in the rejoin state: it failed when the demotion came
    /// inside the grace, or was the one the grace held taking effect when the grace ended.
    pub(crate) async fn behind_consensus(
        &self,
        epoch: Epoch,
        round: Round,
        number: Option<u64>,
    ) -> bool {
        // Need to be an active cvv to have fallen behind.
        if !self.consensus_bus.is_active_cvv() {
            return false;
        }
        // Last consensus block we have executed, use this to determine if we are
        // too far behind.
        let (exec_number, exec_epoch, exec_round) = self
            .consensus_bus
            .with_last_consensus_block(&self.consensus_chain, |h| {
                (h.number, h.sub_dag.leader_epoch(), h.sub_dag.leader_round())
            })
            .await
            .inspect_err(|e| {
                // A failed lookup is logged loudly but degrades to the same conservative
                // "nothing executed" reading a legitimately-absent header gets: this path only
                // decides whether to drop into catch-up mode, so liveness is preserved while
                // the storage failure is surfaced instead of silently swallowed.
                error!(target: "primary", "failed to load last consensus block while checking if this node is behind: {e}");
            })
            .ok()
            .flatten()
            .unwrap_or((0, 0, 0));
        // When empty outputs are skipped by execution, no new EVM block is produced.
        // In that case, rely on the most recent consensus round processed by the engine.
        let processed_consensus_round = self.consensus_bus.last_consensus_round();
        // The committed round is updated by the consensus core (Bullshark) as soon as it commits
        // certificates, before the async engine pipeline processes them: commits do not wait for
        // local execution and may run ahead of it by up to `MAX_COMMIT_RUN_AHEAD_ROUNDS`. On an
        // active node it therefore leads the two execution rounds above, and the window test
        // below measures how far this node's commits lag the committee, not its execution lag.
        let committed_round = self.consensus_bus.committed_round();
        let effective_exec_round = exec_round.max(processed_consensus_round).max(committed_round);
        let (_last_consensus_epoch, last_consensus_number, _) =
            self.consensus_bus.published_consensus_num_hash();
        // Use GC depth to bound how many rounds our commits may trail the incoming round.
        // Subtract `GC_ACTIVITY_BUFFER` here so if we are right on the GC depth we will still go
        // inactive (small safety buffer).  The buffer is arbitrary but should make sure we are
        // comfortably within the current DAG. Trying to ride the GC window exactly can lead to
        // subtle races (allow some time to get going).  On a production node
        // `Parameters::validate_operational_floors` keeps the configured `gc_depth` above this
        // buffer, so the window is positive.  `saturating_sub` still guards the test-fixture path,
        // where that floor is intentionally not enforced and a small `gc_depth` can zero the
        // window.  The rejoin rule in the executor's subscriber derives its window from the same
        // helper, so promotion always sits inside this demotion window.
        let gc_depth = tn_types::gc_activity_window(self.consensus_config.parameters().gc_depth);
        // is our round outside the GC window
        // Will be false when not the same epoch (can't compare rounds) but
        // epoch_behind will work in that case.
        let outside_gc_window = epoch == exec_epoch && (effective_exec_round + gc_depth) < round;
        // are we on older epoch?
        // note, we need to make sure we are not at the epoch boundary otherwise
        // we can get false positives
        let epoch_behind = if let Some(number) = number {
            // Throw this max() in so we can avoid races when execution is behind consensus at an
            // epoch boundary.
            // `saturating_add` keeps the test total when the watch holds a far-future number.
            epoch > exec_epoch && exec_number.max(last_consensus_number).saturating_add(1) < number
        } else if exec_epoch + 1 == epoch {
            // A certificate (no number) of the epoch after the one this node last executed: the
            // node is still executing the previous epoch's last outputs, as a slow executor does
            // after a close under load, or it has entered this epoch and executed nothing of it
            // yet. Once it enters, it rebuilds this epoch's DAG from peers, starting at the first
            // round, as a promoted node does. That works while peers still hold the rounds the
            // rebuild needs, so the bound is the rebuild window (78 rounds at a `gc_depth` of 50),
            // not the activity window: at the activity window (40) a member that finished its
            // drain about 30 s after the committee was demoted into minutes of catch-up (#1806).
            // Having the number is better: a consensus result passes one only after f + 1
            // distinct committee members signed it.
            // the gauge shows how far this node trails the committee in an epoch it has not
            // executed any of yet
            self.consensus_bus.metrics().record_epoch_entry_rounds_behind(epoch, round);
            let entry_window =
                tn_types::dag_rebuild_window(self.consensus_config.parameters().gc_depth);
            round > entry_window.max(6)
        } else {
            epoch > exec_epoch
        };
        if outside_gc_window {
            // a promoted node commits again only once its dag is refilled from peers; until then
            // the window measures the rejoin, not a new fall behind. an epoch behind is never
            // held, nor a lag past the rounds peers still keep, which no refill can recover
            let rebuild_bound =
                tn_types::dag_rebuild_window(self.consensus_config.parameters().gc_depth);
            // the epoch the subscriber's `promote` stamped: both come from this epoch's config
            // (see `RejoinState`)
            let since_promotion = self
                .consensus_bus
                .rejoin_state()
                .borrow()
                .promoted_at(self.consensus_config.committee().epoch())
                .map(|promoted_at| promoted_at.elapsed());
            if let Some(since_promotion) = since_promotion.filter(|since| {
                *since < tn_types::REJOIN_DEMOTION_GRACE
                    && round.saturating_sub(effective_exec_round) <= rebuild_bound
            }) {
                self.consensus_bus.metrics().rejoin_grace_holds_total.increment(1);
                self.rejoin_grace_holding.store(true, Ordering::Relaxed);
                // every certificate past the window is held, about twenty a second under load,
                // so the line is rate limited and carries the holds it stands for
                let due = self.rejoin_grace_log.lock().record_hold(tokio::time::Instant::now());
                if let Some(holds_since_last_line) = due {
                    warn!(
                        target: "primary",
                        round,
                        effective_round = effective_exec_round,
                        since_promotion_ms = millis(since_promotion),
                        holds_since_last_line,
                        "behind the gc window inside the rejoin grace; holding demotion"
                    );
                }
                return false;
            }
        } else if epoch == exec_epoch {
            // a round of the executed epoch inside the window: a hold, if any, has ended without
            // a demotion
            self.rejoin_grace_holding.store(false, Ordering::Relaxed);
        }
        if outside_gc_window || epoch_behind {
            // We seem to be too far behind to be an active CVV, try to go
            // inactive to catch up.
            // the two tests exclude each other: the gc window test needs the executed epoch and
            // the epoch test a later one
            let reason = if outside_gc_window {
                ModeTransitionReason::OutsideGcWindow
            } else {
                ModeTransitionReason::EpochBehind
            };
            // the newest consensus header this node knows, from its watch: on an active node the
            // subscriber's newest save, but the state-sync fetchers also write it while the node
            // follows consensus. the handler never reads the pack here
            let newest_header_number = self
                .consensus_bus
                .last_consensus_header()
                .borrow()
                .as_ref()
                .map_or(0, |header| header.number);
            let primary_round = self.consensus_bus.primary_round();
            warn!(
                target: "primary",
                epoch,
                exec_epoch,
                ?number,
                exec_number,
                exec_round,
                processed_consensus_round,
                committed_round,
                round,
                effective_exec_round,
                gc_window = gc_depth,
                reason = reason.as_str(),
                newest_header_number,
                backlog_outputs = newest_header_number.saturating_sub(exec_number),
                // the engine's processed round covers a failed or empty header lookup, as the
                // `consensus_exec_lag_rounds` gauge does
                exec_lag_rounds =
                    committed_round.saturating_sub(exec_round.max(processed_consensus_round)),
                commit_lag_rounds = primary_round.saturating_sub(committed_round),
                "we are behind, go to catchup mode!"
            );
            let previous = self.consensus_bus.node_mode().send_replace(NodeMode::CvvInactive);
            record_mode_transition(previous, NodeMode::CvvInactive, reason);
            // settle the latest rejoin now rather than when the catch-up loop restarts, which
            // waits for the engine to drain the outputs already sequenced
            let released_hold =
                outside_gc_window && self.rejoin_grace_holding.load(Ordering::Relaxed);
            let committee_epoch = self.consensus_config.committee().epoch();
            let now = tokio::time::Instant::now();
            self.consensus_bus.rejoin_state().send_if_modified(|state| {
                state.record_demotion(committee_epoch, now, released_hold)
            });
            self.consensus_config.shutdown().notify();
            true
        } else {
            false
        }
    }

    async fn get_committee(&self, epoch: Epoch) -> Option<BTreeSet<BlsPublicKey>> {
        if epoch == self.consensus_config.committee().epoch() {
            Some(self.consensus_config.committee().bls_keys())
        } else if epoch == self.consensus_config.committee().epoch() + 1 {
            Some(self.consensus_config.next_committee_keys().iter().copied().collect())
        } else {
            self.consensus_chain.epochs().get_committee_keys(epoch).await
        }
    }

    /// The committee that may sign a `ConsensusResult` for `epoch`, with the bound a certified
    /// epoch record puts on the result's consensus number (issue #1771).
    ///
    /// Signers are accepted from the previous, current or next committee only: the same window the
    /// gossip layer authorises publishers from (`boundary_publishers` in the node's epoch start,
    /// issues #898 and #912). An older stored committee is never consulted, because its keys are
    /// retired and carry no stake, so f+1 of them would cost an attacker nothing. When this node
    /// holds the certified epoch record for `epoch`, the record's `final_consensus.number` bounds
    /// the numbers that epoch can have produced. Returns `None` for an epoch outside the window,
    /// for the previous epoch when its committee is not stored yet, and for the previous epoch
    /// while its record has no certificate (issue #1796). That epoch is closed, so every number
    /// it produced is at or below the record's `final_consensus.number`, and a node that has
    /// opened the current epoch has executed all of them: nothing is lost by waiting. Until the
    /// certificate is stored the bound is unknown, so f+1 signers of the previous committee could
    /// otherwise pin the last-published watch to any number; the caller asks the record collector
    /// for the certificate instead, and the certified record then bounds the epoch.
    async fn consensus_result_committee(&self, epoch: Epoch) -> Option<ConsensusResultCommittee> {
        let current = self.consensus_config.committee().epoch();
        // `epoch` is peer-supplied, so the window test never adds to it; `checked_sub` keeps the
        // previous-epoch test total at epoch 0.
        let previous = current.checked_sub(1) == Some(epoch);
        let in_window = epoch == current || epoch == current + 1 || previous;
        let keys = if in_window { self.get_committee(epoch).await } else { None }?;
        let final_number = self
            .consensus_chain
            .epochs()
            .get_epoch_by_number(epoch)
            .await
            .and_then(|(record, cert)| cert.map(|_| record.final_consensus.number));
        // The previous epoch is verified against its certified record only.
        (!previous || final_number.is_some())
            .then_some(ConsensusResultCommittee { keys, final_number })
    }

    /// True if a vote for this `(author, epoch, epoch-record)` has already been verified and
    /// forwarded.
    ///
    /// Cheap read used as a pre-verify gate: an accepted vote is re-gossiped by its author on a
    /// timer and duplicated by the gossip mesh, so this caps repeated BLS verifies of the same
    /// valid vote. See [`RequestHandler::record_epoch_vote`] and issue #898.
    fn epoch_vote_seen(&self, author: BlsPublicKey, epoch: Epoch) -> bool {
        self.epoch_votes_seen.lock().contains_key(&(author, epoch))
    }

    /// Record a verified `(author, epoch)` vote so later replays are dropped before
    /// the signature check.
    ///
    /// Callers MUST invoke this only after [`EpochVote::check_signature`] succeeds: recording a
    /// bad-signature vote would let a Byzantine committee publisher poison the slot of the real
    /// author and suppress their vote. Eviction is least-recently-seen once the map reaches
    /// [`MAX_EPOCH_VOTES`](super::MAX_EPOCH_VOTES), so a flood of distinct keys cannot grow it
    /// without bound; a false negative after eviction only costs one extra verify (the collector
    /// dedups per signer downstream), never a dropped honest vote.
    fn record_epoch_vote(&self, author: BlsPublicKey, epoch: Epoch) {
        let key = (author, epoch);
        let mut guard = self.epoch_votes_seen.lock();
        let next_seq = guard.values().copied().max().unwrap_or(0) + 1;
        if guard.len() >= super::MAX_EPOCH_VOTES && !guard.contains_key(&key) {
            let evict = guard.iter().min_by_key(|entry| *entry.1).map(|entry| *entry.0);
            if let Some(evict) = evict {
                guard.remove(&evict);
            }
        }
        guard.insert(key, next_seq);
    }

    /// Process gossip with no ticket to report, for direct handler calls in tests.
    #[cfg(test)]
    pub(crate) async fn process_gossip(&self, msg: &GossipMessage) -> PrimaryNetworkResult<()> {
        let mut pending = PendingGossip::detached();
        self.process_gossip_with(msg, &mut pending).await
    }

    /// Process gossip from the committee.
    ///
    /// Peers gossip the HeaderDigest so peers can request the Certificate. This waits until
    /// the certificate can be retrieved and timesout after some time. It's important to give up
    /// after enough time to limit the DoS attack surface. Peers who timeout must lose reputation.
    ///
    /// The handler reports `Accept` on `pending` right after the signature check and before any
    /// downstream work (#1772). A failed check returns an error and leaves the ticket pending, so
    /// the caller settles it with `PendingGossip::settle_error`. Gossip that cannot be verified, or
    /// that is a duplicate, returns `Ok(())` with the ticket pending, and dropping the ticket
    /// reports `Ignore`. A certificate for an earlier epoch is ignored before any verification.
    /// Observers and ExEx get those certificates through epoch-pack sync. A certificate this node
    /// already holds or verified recently, or one below the GC round, is ignored before the
    /// aggregate check and is never forwarded. Only a current-epoch certificate whose aggregate
    /// fails is a fault. A next-epoch certificate that fails is ignored, because the provisional
    /// next committee can differ from the committee that signed it.
    pub(crate) async fn process_gossip_with(
        &self,
        msg: &GossipMessage,
        pending: &mut PendingGossip,
    ) -> PrimaryNetworkResult<()> {
        // deconstruct message
        let GossipMessage { data, topic, .. } = msg;

        // gossip is uncompressed
        let gossip = try_decode(data)?;

        match gossip {
            PrimaryGossip::Certificate(mut cert) => {
                ensure!(
                    topic.to_string().eq(&tn_config::LibP2pConfig::primary_topic(
                        self.consensus_config.chain_id()
                    )),
                    PrimaryNetworkError::InvalidTopic
                );
                // process certificate
                cert.validate_received().map_err(CertManagerError::from)?;

                let epoch = cert.header().epoch();
                let current_epoch = self.consensus_config.committee().epoch();
                // A certificate for an earlier epoch is ignored before any verification. The
                // ticket stays pending, so it reports Ignore, is not forwarded and charges no
                // peer. Observers and ExEx get earlier-epoch certificates through epoch-pack sync.
                if epoch < current_epoch {
                    debug!(
                        target: "primary",
                        epoch,
                        current_epoch,
                        "certificate for an earlier epoch, ignoring"
                    );
                    return Ok(());
                }
                // Cheap known-certificate check before the aggregate verify (#1772 review).
                // Only current and later epochs reach it. A replay of a certificate this node
                // already holds or verified recently, or one below the GC round, returns with
                // the ticket pending, so it reports Ignore and is not forwarded. It is never
                // accepted here: the digest covers the header, not the signature. After this
                // check only a current-epoch certificate whose aggregate fails is a fault. A
                // next-epoch failure is ignored, because the provisional next committee can
                // differ from the committee that signed it.
                let digest = cert.digest();
                let known_in_epoch = epoch == current_epoch
                    && (cert.round() < self.gc_round()
                        || matches!(
                            self.consensus_config.node_storage().contains(&digest),
                            Ok(true)
                        ));
                if known_in_epoch || self.recent_verified_certs.lock().contains(&digest) {
                    debug!(target: "primary", ?digest, "known or garbage-collected certificate, ignoring replay");
                    return Ok(());
                }
                // Early verify so we can detect we are behind.
                // The verification is cached in the cert so this should not be too expensive.
                if let Some(committee) = self.get_committee(epoch).await {
                    match cert.verify_cert(&committee) {
                        Ok(()) => {
                            // Record the digest before the accept, so a racing replay is caught.
                            self.recent_verified_certs.lock().put(digest, ());
                            // Report Accept right after the signature check and before downstream
                            // work, so gossipsub forwards only verified
                            // certificates (#1772).
                            pending.accept().await;
                            // Only active CVVs run the certificate-manager path.
                            // Inactive CVVs have no certificate manager subscribed, so
                            // process_peer_certificate would only fail with
                            // CertificateManagerOneshot (issue #1516).
                            if self.consensus_bus.is_active_cvv() {
                                if self.behind_consensus(epoch, cert.header().round(), None).await {
                                    warn!(target: "primary", "certificate indicates we are behind, go to catchup mode!");
                                    return Ok(());
                                }
                                self.state_sync.process_peer_certificate(&mut cert).await?;
                            }
                            // Do NOT write gossiped certificates while inactive.
                            // The certificate store must stay causally complete (every
                            // stored certificate has its parents stored), because DAG
                            // recovery trusts it without a parent check
                            // (consensus/state.rs construct_dag_from_cert_store).
                            // An inactive node cannot check parents — its certificate
                            // manager is not running. Writing here would create store
                            // gaps and risk a divergent DAG on promotion/rejoin.
                            //
                            // ExEx delivery runs on consensus-following nodes
                            // (Observer + inactive CVV), never on the active
                            // validator hot path. The certificate verified against
                            // its committee just above, so emit it as the earliest
                            // lifecycle signal for any installed ExEx.
                            if !self.consensus_bus.is_active_cvv() {
                                self.consensus_bus.notify_exex_certificate(&cert);
                            }
                        }
                        Err(e) => {
                            // A failed aggregate in the current epoch is the author's fault: the
                            // caller reports Reject and charges the author (#1772).
                            if epoch == current_epoch {
                                warn!(target: "primary", "Recieved invalid cert {e}");
                                return Err(CertManagerError::from(e).into());
                            }
                            // The next committee is provisional until its epoch starts, so it can
                            // differ from the committee that signed. Ignore with no charge.
                            debug!(
                                target: "primary",
                                %e,
                                epoch,
                                "next-epoch certificate failed against the provisional committee, ignoring"
                            );
                            return Ok(());
                        }
                    }
                } else {
                    // If we can't find this cert's committee then it's bogus or we are
                    // catching up. Ignore for now otherwise if we go inactive that could open
                    // an attack surface since we can not verify the cert without the
                    // committee.
                    warn!(target: "primary", "failed to get committee for epoch {epoch}, ignoring certificate!", );
                }
            }
            PrimaryGossip::Consensus(result) => {
                ensure!(
                    topic.to_string().eq(&tn_config::LibP2pConfig::consensus_output_topic(
                        self.consensus_config.chain_id()
                    )),
                    PrimaryNetworkError::InvalidTopic
                );
                // We want to confirm all the data (including but not limited to the consensus
                // header hash) against the signature.
                // Used to track signature counts as well to avoid any mismatched data errors.
                let consensus_result_hash = result.digest();
                let ConsensusResult { epoch, round, number, hash, validator: key, signature } =
                    *result;
                let (_old_epoch, old_number, old_hash) =
                    self.consensus_bus.published_consensus_num_hash();
                if hash == old_hash || old_number >= number {
                    // We have already dealt with this hash or we are past this output.
                    return Ok(());
                }
                if let Some(ConsensusResultCommittee { keys: committee, final_number }) =
                    self.consensus_result_committee(epoch).await
                {
                    // Signers come from the previous, current or next committee only, the same
                    // window the gossip layer authorises publishers from; an older committee's
                    // keys are retired and never verify a result (issue #1771). Without the
                    // committee the message is ignored for now: another one will be along soon
                    // and epochs sync in the background.
                    ensure!(
                        committee.contains(&key),
                        PrimaryNetworkError::PeerNotInCommittee(Box::new(key))
                    );
                    let sigs;
                    let enough_sigs;
                    {
                        // Trying to walk the line on keeping this lock non-async, held as short as
                        // possible and don't want to do the cert verify if we can
                        // skip it.  So this seems like the place.  And of course
                        // close any windows to double counting a signature.
                        // A certified epoch record fixes the last consensus number of its epoch,
                        // so a result numbered past it cannot be real. It is dropped here, before
                        // the BLS verify (cheap-first), so a bogus number never costs a verify or
                        // pins the last-published watch (issue #1771).
                        let past_certified_record =
                            final_number.is_some_and(|final_number| number > final_number);
                        if past_certified_record {
                            debug!(target: "primary", epoch, number, ?final_number, "consensus result numbered past its certified epoch record, ignoring (issue #1771)");
                        }
                        // Bind only the result so no lock guard is alive at the verdict await
                        // below.
                        let seen = past_certified_record
                            || self
                                .consensus_certs
                                .lock()
                                .get(&consensus_result_hash)
                                .and_then(|tally| tally.signers.get(&key))
                                .is_some();
                        if seen {
                            // We have already counted this signature, or the number is impossible
                            // for its epoch, so ignore.
                            return Ok(());
                        }
                        // Drop the lock for the expensive verify op. If a dup gets through the Set
                        // will still only count it once.
                        ensure!(
                            signature
                                .verify_secure(&to_intent_message(consensus_result_hash), &key),
                            PrimaryNetworkError::UnknownConsensusHeaderCert(hash)
                        );
                        // The signature is valid: report Accept before downstream work (#1772).
                        pending.accept().await;
                        // f + 1 distinct committee signers guarantee at least one honest one under
                        // `n >= 3f + 1`. For a non-empty set, `n.div_ceil(3)` is `(n - 1) / 3 + 1`,
                        // the same value as `Committee::validity_threshold` with one vote per
                        // member. An empty set gives 0 where `validity_threshold` floors at 1, but
                        // the membership check above refuses every signer then, so this line is
                        // never reached. `n / 3 + 1` asked for f + 2 when `n` is a multiple of 3
                        // (issue #646).
                        enough_sigs = committee.len().div_ceil(3);
                        // The tally map is hard-capped so a flood of validly-signed but non-quorum
                        // results cannot grow it without bound. The cap SCALES with committee size
                        // (with `MAX_CONSENSUS_CERTS` as a floor): the number of Byzantine members
                        // `f` grows with `n`, and the per-number equivocation limit below lets
                        // those `f` members occupy at most `f *
                        // MAX_TALLIES_PER_SIGNER_PER_NUMBER` tallies
                        // for any one consensus number, which stays below `max_certs` for every
                        // committee size. A fixed cap would be exceeded once `f` passed
                        // `cap / MAX_TALLIES_PER_SIGNER_PER_NUMBER`, reactivating eviction and
                        // reopening the GHSA-pvhw liveness residual.
                        let max_certs = committee.len().max(super::MAX_CONSENSUS_CERTS);
                        let mut guard = self.consensus_certs.lock();
                        // Per-publisher equivocation limit (GHSA-pvhw-9pmg-q2hg). The cap above
                        // bounds the map's memory; it does not protect liveness. A Byzantine member
                        // can sign many distinct hashes for the SAME consensus number, and a flood
                        // of those fresh digests can evict an honest tally still climbing to
                        // quorum; honest validators gossip each result only
                        // once, so an evicted honest signature is lost for
                        // good and that result can never reach quorum.
                        //
                        // An honest validator signs exactly ONE result (one hash) per consensus
                        // number. A signer already present in `MAX_TALLIES_PER_SIGNER_PER_NUMBER`
                        // distinct live tallies for THIS number is equivocating; drop its further
                        // fresh digests for the number. The limit is per `(signer, number)`, NOT
                        // per signer, so an honest validator that is the
                        // first to gossip several consecutive un-quorumed
                        // numbers is never throttled. Joining an existing
                        // tally is always allowed (it never grows the map).
                        //
                        // Residual (documented follow-up): a single member fabricating one hash
                        // each for many distinct FUTURE numbers is not
                        // bounded here and is indistinguishable from an
                        // honest validator racing ahead. See
                        // GHSA-pvhw-9pmg-q2hg.
                        if !guard.contains_key(&consensus_result_hash) {
                            let signer_tallies_for_number = guard
                                .values()
                                .filter(|tally| {
                                    tally.number == number && tally.signers.contains(&key)
                                })
                                .count();
                            if signer_tallies_for_number >= super::MAX_TALLIES_PER_SIGNER_PER_NUMBER
                            {
                                return Ok(());
                            }
                        }
                        // Eviction is by least-recently-updated (LRU), NOT by signer count. A real
                        // consensus result is signed once by each honest validator in a burst as
                        // the network commits it, so its tally is bumped to most-recently-used on
                        // every distinct signer and is never the eviction victim while it climbs to
                        // quorum. Evicting by fewest-signers instead would be steerable. See
                        // GHSA-2r5c-c4h7-gp5h.
                        let next_seq = guard.values().map(|tally| tally.seq).max().unwrap_or(0) + 1;
                        if guard.len() >= max_certs && !guard.contains_key(&consensus_result_hash) {
                            let evict = guard
                                .iter()
                                .min_by_key(|(_, tally)| tally.seq)
                                .map(|(digest, _)| *digest);
                            if let Some(evict) = evict {
                                guard.remove(&evict);
                            }
                        }
                        let tally = guard.entry(consensus_result_hash).or_default();
                        tally.seq = next_seq;
                        tally.number = number;
                        tally.signers.insert(key);
                        sigs = tally.signers.len();
                    }
                    if sigs >= enough_sigs {
                        if self.behind_consensus(epoch, round, Some(number)).await {
                            warn!(target: "primary", "consensus result indicates we are behind, go to catchup mode!");
                            self.consensus_certs.lock().clear();
                            return Ok(());
                        }

                        // Make sure we don't get old gossip and go backwards.
                        // number has to be greater than old_number due to an early check so
                        // this is safe Only send this when we are
                        // sure it is valid. Receivers will count on
                        // this being verified.
                        info!(target: "primary", "got new consensus {number}/{hash}");
                        self.consensus_bus.publish_consensus_num_hash_if_newer(epoch, number, hash);
                        self.consensus_certs.lock().clear();
                    }
                } else if epoch >= self.consensus_config.committee().epoch().saturating_sub(1) {
                    // The previous epoch without its certified record (issues #1771 and #1796), or
                    // an epoch past the next one: this node may be missing epoch records or a
                    // certificate, so nudge the sync. If the epoch is bogus the code to handle it
                    // should be fine, it stops when out of epochs.
                    self.consensus_bus.set_request_missing_epoch_if_newer(epoch);
                } else {
                    // An epoch below the committee window: its signers are retired, so the result
                    // is dropped rather than verified against a stored committee (issue #1771).
                    debug!(target: "primary", epoch, number, "consensus result for an epoch below the committee window, ignoring (issue #1771)");
                }
            }
            PrimaryGossip::EpochVote(vote) => {
                // Uniform gate ordering (issue #898): run the cheap, attacker-independent checks
                // before the expensive BLS verify so unauthorized or duplicate votes are dropped
                // without consuming verification resources.

                // 1. Topic must match.
                ensure!(
                    topic.to_string().eq(&tn_config::LibP2pConfig::epoch_vote_topic(
                        self.consensus_config.chain_id()
                    )),
                    PrimaryNetworkError::InvalidTopic
                );
                // 2. Only accept votes for EpochRecords we expect, that are not yet certified and
                //    have committee membership BEFORE crypto. An epoch vote is signed by a member
                //    of the committee for `vote.epoch` (see `EpochVote` and `manage_epoch_votes`),
                //    so a non-member is rejected without a signature check. Committee resolves the
                //    one stored on our EpochRecord. A non-member yields the benign, non-penalizing
                //    `PeerNotInCommittee` rather than the `Fatal` `PeerNotAuthor`, which on the
                //    gossip path is charged to the honest relayer rather than the author
                //    (GHSA-j2g4-553f-875r). Mirrors the `Consensus` arm.
                if let Some((record, None)) =
                    self.consensus_chain.epochs().get_epoch_by_number(vote.epoch).await
                {
                    // Note that forcing the epoch record to be locally generated before accepting
                    // votes may lead to lagging nodes missing early votes.
                    // There is a small delay in publishing and a republish
                    // schedule that should alleviate issues with this.
                    // The alternative would involve a lot of bookkeeping to track future votes so
                    // the simplicity of this solution is deliberately selected.
                    // Make sure this is a vote for the same digest we expect for EpochRecord.
                    ensure!(
                        record.digest() == vote.epoch_hash,
                        PrimaryNetworkError::InvalidEpochVote(
                            vote.epoch,
                            vote.epoch_hash,
                            record.digest()
                        )
                    );
                    ensure!(
                        record.committee.contains(&vote.public_key),
                        PrimaryNetworkError::PeerNotInCommittee(Box::new(vote.public_key))
                    );
                    // 3. Drop votes already verified and forwarded for this (author, record).
                    if !self.epoch_vote_seen(vote.public_key, vote.epoch) {
                        // 4. Signature check LAST — the most expensive gate.
                        ensure!(
                            vote.check_signature(),
                            PrimaryNetworkError::InvalidHeader(HeaderError::PeerNotAuthor)
                        );
                        // The signature is valid: report Accept before downstream work (#1772).
                        pending.accept().await;
                        // Record only AFTER a valid signature so a bad-signature vote cannot
                        // poison the dedup slot for the real author.
                        self.record_epoch_vote(vote.public_key, vote.epoch);
                        // Fire-and-forget: no oneshot, no blocking.
                        let _ = self.consensus_bus.new_epoch_votes().send(*vote).await;
                    }
                } else {
                    // We hold no uncertified record for this epoch: either it is not known yet (we
                    // are behind, or the epoch is bogus) or it is already certified (no more votes
                    // needed). Drop without penalty and without writing request state from an
                    // unverified, attacker-controlled epoch number; the author re-gossips its vote
                    // and the epoch is learned via consensus / epoch-record sync.
                    debug!(
                        target: "primary",
                        epoch = vote.epoch,
                        author = ?vote.public_key,
                        "dropping epoch vote for unknown OR already certified epoch record"
                    );
                }
            }
        }

        Ok(())
    }

    /// Evaluate request to possibly issue a vote in support of peer's header.
    ///
    /// [`Self::vote_request`] decides the request. This wrapper times it by stage, records the
    /// vote metrics and logs one `vote path timing` line per request.
    pub(crate) async fn vote(
        &self,
        peer: BlsPublicKey,
        header: Header,
        parents: Vec<Certificate>,
    ) -> PrimaryNetworkResult<PrimaryResponse> {
        let author = header.author().clone();
        let (epoch, round) = (header.epoch(), header.round());
        let mut timing = VoteTiming::new();
        self.vote_metrics.record_request();
        let res = self.vote_request(peer, header, parents, &mut timing).await;
        self.observe_vote(&author, epoch, round, &res, timing);
        res
    }

    /// Record the metrics and log the `vote path timing` line for a finished vote request.
    fn observe_vote(
        &self,
        author: &AuthorityIdentifier,
        epoch: Epoch,
        round: Round,
        res: &PrimaryNetworkResult<PrimaryResponse>,
        mut timing: VoteTiming,
    ) {
        let total = timing.finish_at(Instant::now());
        let outcome = VoteOutcome::of(res, &timing);
        self.vote_metrics.record_outcome(outcome);
        match outcome {
            VoteOutcome::Created => {
                self.vote_metrics.record_created();
                self.consensus_bus.record_vote_signed(epoch, round);
            }
            VoteOutcome::Recast => self.vote_metrics.record_recast(),
            _ => {}
        }
        if let Some(waited) = timing.lock {
            self.vote_metrics.record_lock_wait(waited);
        }
        for stage in VoteStage::ALL {
            if let Some(spent) = timing.stage(stage) {
                self.vote_metrics.record_stage(stage, spent);
            }
        }
        debug!(
            target: "primary::network",
            author = %author,
            round,
            epoch,
            outcome = outcome.as_str(),
            prelock_wait_ms = timing.stage_ms(VoteStage::PreLockWait),
            lock_ms = timing.lock.map_or(0, millis),
            validate_ms = timing.stage_ms(VoteStage::Validate),
            exec_wait_ms = timing.stage_ms(VoteStage::ExecWait),
            parents_ms = timing.stage_ms(VoteStage::Parents),
            lead_ms = timing.stage_ms(VoteStage::LeadSleep),
            batches_ms = timing.stage_ms(VoteStage::SyncBatches),
            store_ms = timing.stage_ms(VoteStage::VoteStore),
            persist_ms = timing.stage_ms(VoteStage::Persist),
            total_ms = millis(total),
            "vote path timing"
        );
    }

    /// Decide a vote request for `header`, stamping each stage into `timing`.
    async fn vote_request(
        &self,
        peer: BlsPublicKey,
        header: Header,
        parents: Vec<Certificate>,
        timing: &mut VoteTiming,
    ) -> PrimaryNetworkResult<PrimaryResponse> {
        // Sanity check the peer is the author and bounce quick if not.
        // This should keep a malicious validator from corrupting another
        // nodes vote cache.
        // This relies on libp2p to manage peer ids that are used to get the bls key.
        let committee_peer = header.author().clone();
        let auth_id: AuthorityIdentifier = peer.into();
        if let Some(auth) = self.consensus_config.committee().authority(&committee_peer) {
            // We err on the side of caution here, if auths peer id is not known fail but we
            // should know it (got a vote request from them).
            ensure!(auth_id == auth.id(), HeaderError::PeerNotAuthor.into());
        } else {
            return Err(HeaderError::UnknownAuthority(committee_peer.to_string()).into());
        }
        let digest = header.digest();
        // whether this node already cast a vote for this header, as its stored vote info records
        let voted_for_header = || {
            self.consensus_config
                .node_storage()
                .read_vote_info(&auth_id)
                .ok()
                .flatten()
                .is_some_and(|vote_info| vote_info.vote_digest == digest.into())
        };
        // a node that is not an active cvv (an inactive node catching up, or an observer) has no
        // live dag to check the header's parents against and must not sign a new vote. refuse
        // here, before the per-author lock and the execution wait, so the requester learns at once
        // instead of waiting out the vote timeout. a vote this node already cast for this header
        // is still returned: it is not refused here and is served under the lock below, from
        // `cast` or by the stored-vote recast. only an inactive node reads its stored vote here,
        // and nothing is signed before the lock. `vote_inner` checks again before it signs
        if !self.consensus_bus.is_active_cvv() && !voted_for_header() {
            self.consensus_bus.metrics().votes_refused_inactive_total.increment(1);
            return Err(HeaderError::NotActiveCvv.into());
        }
        // a request queued behind the author lock waits out the execution wait under it, one
        // request after another. wait here instead, side by side with the author's other
        // requests, and refuse the ones a newer request supersedes. a header outside the
        // window on arrival neither moves the mark nor waits: `vote_inner` refuses it before
        // its execution check, unless the committed round moved it inside the window while
        // it queued on the lock, when it is checked without a wait (a recoverable
        // `ExecutionBehind` if its block is not executed yet). a header that fails the
        // stateless checks of `Header::validate` skips the wait too: `vote_inner` refuses it
        // before its execution check whatever its block, so it goes straight to the author
        // lock, where it is refused with the same error and penalty and leaves the same entry
        // as after the wait (only a newer request of its author arriving during the wait it no
        // longer makes would have turned that into `SupersededRequest`). the window already
        // keeps a round-0 header and one of another epoch from waiting. every other check of
        // `vote_inner` (the attached parents, the drift tier, the seed signature) stays under
        // the lock, so a header that fails only one of those still waits
        let in_window = self.in_vote_window(&header);
        self.refuse_superseded_request(&header, in_window)?;
        if in_window && header.validate(self.consensus_config.committee()).is_ok() {
            timing.enter(VoteStage::PreLockWait);
            let waited = timeout(
                VOTE_EXECUTION_WAIT,
                self.consensus_bus.wait_for_execution(header.latest_execution_block()),
            )
            .await;
            timing.close_at(Instant::now());
            // every other outcome is decided again by `vote_inner`, which checks execution
            // under the lock without a wait and so without a watch to find closed
            if matches!(waited, Ok(Err(ExecutionCheckError::Closed))) {
                return Err(HeaderError::ClosedWatchChannel.into());
            }
            // a newer request from the author may have arrived during the wait
            self.refuse_superseded_request(&header, false)?;
        }
        // We have already verified committee membership with the peer check but this will double
        // check. Each committee member has it's own lock so different authorities can be
        // voted on in parallel but only one vote for an authority can proceed at a time.
        if let Some(auth_lock) = self.auth_last_vote.get(header.author()) {
            // Check for validator equivocation early and reject if so
            let lock_wait = Instant::now();
            let mut auth_vote_state = auth_lock.lock().await;
            timing.lock_acquired(lock_wait);
            let AuthVoteState { last: auth_last_vote, cast } = &mut *auth_vote_state;
            // a repeat of the header this node voted for gets the same vote back from memory: the
            // vote passed the durability barrier when it was cast, so the repeat needs no new
            // signature and no new barrier (issue #1836)
            if let Some(vote) = cast.as_ref().filter(|vote| vote.header_digest() == digest) {
                return Ok(PrimaryResponse::Vote(vote.clone()));
            }
            // A vote this node already cast for this header but holds only on disk (after a
            // restart, or after a request that ended once its vote was written) is recast here,
            // under the author lock and inside the vote timeout like any other vote request. The
            // recast vote then fills `cast`, so repeats of one header sign at most once and queue
            // on this lock instead of each signing in parallel (issue #1836).
            if voted_for_header() {
                let (epoch, round) = (header.epoch(), header.round());
                let vote = match tokio::time::timeout(
                    self.consensus_config.config().parameters.vote_timeout,
                    self.recast_stored_vote(&header, timing),
                )
                .await
                {
                    Ok(res) => res,
                    Err(elapsed) => {
                        let now = Instant::now();
                        let stage = timing.timed_out_at(now);
                        self.vote_metrics.record_timeout(stage);
                        warn!(
                            target: "primary::network",
                            author = %committee_peer,
                            round,
                            epoch,
                            stage = stage.as_str(),
                            elapsed_ms = millis(now.saturating_duration_since(timing.started)),
                            "vote timeout fired"
                        );
                        Err(elapsed.into())
                    }
                }?;
                *cast = Some(vote.clone());
                // keep a decision on a newer header of this author: moving the entry back would
                // let other headers for that newer slot past the early refusal below and drop a
                // cached parents request for it
                if auth_last_vote.as_ref().is_none_or(|(last_epoch, last_round, ..)| {
                    (*last_epoch, *last_round) <= (epoch, round)
                }) {
                    *auth_last_vote =
                        Some((epoch, round, digest, Some(PrimaryResponse::Vote(vote.clone()))));
                }
                return Ok(PrimaryResponse::Vote(vote));
            }
            // a newer request from the author may have arrived while this one queued on the
            // lock: refuse it before any decision below, leaving the entry untouched. it comes
            // after the two answers above, which hand back a vote already cast for this header
            // and sign nothing new for an older one
            self.refuse_superseded_request(&header, false)?;
            // put back below when this request ends without a decision on the header
            let previous_vote = auth_last_vote.clone();
            if let Some((last_epoch, last_round, last_digest, last_response)) =
                auth_last_vote.take()
            {
                if last_digest == header.digest() {
                    match last_response {
                        None | Some(PrimaryResponse::RecoverableError(_)) => {}
                        Some(PrimaryResponse::MissingParents(missing)) => {
                            if parents.is_empty() {
                                // Proposer retried with a fresh request (no parents provided).
                                // Re-issue the missing parents request so the proposer knows
                                // what to provide on the next attempt. This avoids a deadlock
                                // where the proposer's certifier restarts (losing the missing
                                // parent hint) and the cached state here causes a fatal
                                // WrongNumberOfParents error on every subsequent attempt.
                                *auth_last_vote = Some((
                                    last_epoch,
                                    last_round,
                                    last_digest,
                                    Some(PrimaryResponse::MissingParents(missing.clone())),
                                ));
                                return Ok(PrimaryResponse::MissingParents(missing));
                            }
                            // A proper response to missing parents will include exactly the missing
                            // parents.
                            if parents.len() == missing.len() {
                                for parent in parents.iter().map(|p| p.digest()) {
                                    if !missing.contains(&parent) {
                                        *auth_last_vote = Some((
                                            last_epoch,
                                            last_round,
                                            last_digest,
                                            Some(PrimaryResponse::MissingParents(missing)),
                                        ));
                                        return Err(HeaderError::InvalidParents.into());
                                    }
                                }
                            } else {
                                let missing_len = missing.len();
                                *auth_last_vote = Some((
                                    last_epoch,
                                    last_round,
                                    last_digest,
                                    Some(PrimaryResponse::MissingParents(missing)),
                                ));
                                return Err(HeaderError::WrongNumberOfParents(
                                    missing_len,
                                    parents.len(),
                                )
                                .into());
                            }
                        }
                        Some(res) => return Ok(res),
                    }
                } else if header.epoch() < last_epoch
                    || (last_epoch == header.epoch() && last_round >= header.round())
                {
                    *auth_last_vote = Some((last_epoch, last_round, last_digest, None));
                    return Err(HeaderError::AlreadyVotedForLaterRound {
                        theirs: header.round(),
                        ours: last_round,
                    }
                    .into());
                }
            }
            // put the entry back while the request is evaluated: the network layer drops this
            // future on an inbound failure (the transport's request timeout, a closed connection)
            // or at shutdown, and a dropped request must leave the guard as it found it. a
            // requester's cancel does not reach this node: the request runs on until it is
            // answered or the transport times it out. an empty entry would let another header
            // from this author at the same round past the check above and into
            // `check_for_missing_parents`
            *auth_last_vote = previous_vote.clone();
            let epoch = header.epoch();
            let round = header.round();
            // Bound the whole evaluation, including a wait for a future-dated header's lead, by the
            // vote timeout rather than the header cadence (see `Parameters::vote_timeout`).
            let res = match tokio::time::timeout(
                self.consensus_config.config().parameters.vote_timeout,
                self.vote_inner(header, parents, timing),
            )
            .await
            {
                Ok(res) => res,
                Err(elapsed) => {
                    let now = Instant::now();
                    let stage = timing.timed_out_at(now);
                    self.vote_metrics.record_timeout(stage);
                    warn!(
                        target: "primary::network",
                        author = %committee_peer,
                        round,
                        epoch,
                        stage = stage.as_str(),
                        elapsed_ms = millis(now.saturating_duration_since(timing.started)),
                        "vote timeout fired"
                    );
                    Err(elapsed.into())
                }
            };
            // Do this to cache the "full" response.
            // If pulling from the cache it is fine to already be converted
            // but sometimes we want the full error (basically tests) so return
            // res when we have a non-converted error.
            let cached_res: PrimaryResponse = match &res {
                Ok(msg) => msg.clone(),
                Err(e) => PrimaryResponse::into_error_ref(e),
            };
            if matches!(cached_res, PrimaryResponse::RecoverableError(_)) {
                // a recoverable outcome (a timeout, a header too far ahead to wait out yet, an
                // epoch race) decides nothing about this header, so keep the previous entry:
                // recording this header would fail any other header from this author at or
                // before its epoch and round as `AlreadyVotedForLaterRound` although this node
                // never voted for it
                *auth_last_vote = previous_vote;
            } else {
                *auth_last_vote = Some((epoch, round, digest, Some(cached_res)));
            }
            if let Ok(PrimaryResponse::Vote(vote)) = &res {
                *cast = Some(vote.clone());
            }
            res
        } else {
            Err(HeaderError::UnknownAuthority(header.author().to_string()).into())
        }
    }

    /// Recast the vote this node already cast for `header`, as its stored vote info records.
    ///
    /// The caller holds the author's vote lock and has checked that the stored vote digest is the
    /// header's digest. BLS signatures are deterministic, so the new signature is the same vote.
    /// The durability barrier is stamped into `timing` as the persist stage.
    async fn recast_stored_vote(
        &self,
        header: &Header,
        timing: &mut VoteTiming,
    ) -> PrimaryNetworkResult<Vote> {
        let author = self.consensus_config.authority_id().ok_or(HeaderError::NotCommitteeMember)?;

        // A recast must be gated on the same durability barrier as a first vote. If any epoch-DB
        // write or sync has failed, the `Votes` guard for this author/round may be readable
        // without ever having reached disk, so recasting here would risk the same
        // self-inflicted equivocation on restart that the first-vote barrier guards against.
        // The store's failure latch fails this barrier after any failed write or sync; end the
        // epoch rather than recast a non-durable vote (issue #975), after which `run_epoch`
        // finds the store unable to make writes durable and stops the node.
        //
        // The barrier comes before the signature, so a recast that times out or is dropped ends
        // before it signs: the next repeat pays a barrier again but no wasted signature.
        timing.enter(VoteStage::Persist);
        self.consensus_config
            .node_storage()
            .persist::<Votes>()
            .await
            .inspect_err(|e| {
                error!(target: "primary", "epoch DB durable barrier failed on stored vote recast; ending the epoch (the node stops if its stores cannot write): {e}");
                self.consensus_config.shutdown().notify();
            })?;
        let vote = Vote::new(header, author, self.consensus_config.key_config());
        info!(target: "primary", "Recast vote {vote:?} for {} at round {}", header, header.round());
        Ok(vote)
    }

    /// Whether the in-memory vote guard for `author` holds this node's vote for `digest`.
    #[cfg(test)]
    pub(crate) async fn author_guard_holds_vote(
        &self,
        author: &AuthorityIdentifier,
        digest: HeaderDigest,
    ) -> bool {
        futures::future::OptionFuture::from(self.auth_last_vote.get(author).map(|lock| lock.lock()))
            .await
            .is_some_and(|state| {
                state.cast.as_ref().is_some_and(|vote| vote.header_digest() == digest)
            })
    }

    /// Hold the vote lock for `author`, as an in-flight vote request from that author does.
    #[cfg(test)]
    pub(crate) async fn lock_author_vote(
        &self,
        author: &AuthorityIdentifier,
    ) -> Option<tokio::sync::MutexGuard<'_, AuthVoteState>> {
        futures::future::OptionFuture::from(self.auth_last_vote.get(author).map(|lock| lock.lock()))
            .await
    }

    /// Whether a deferred vote request for `header` is its author's first at the header's
    /// `(epoch, round)`, recording that round if so.
    ///
    /// Retries of a round already recorded, and stale requests for an earlier round, return
    /// `false`.
    fn first_deferral_this_round(&self, header: &Header) -> bool {
        let round = (header.epoch(), header.round());
        let mut warned = self.deferred_vote_warned.lock();
        let first = warned.get(header.author()).is_none_or(|last| *last < round);
        if first {
            warned.insert(header.author().clone(), round);
        }
        first
    }

    /// Whether `header`'s epoch and round are ones this node votes on now: this committee's epoch
    /// and a round from 1 up to the committed round plus `gc_depth`, the bound `vote_inner` refuses
    /// as too new above.
    fn in_vote_window(&self, header: &Header) -> bool {
        let max_round = self
            .consensus_bus
            .committed_round()
            .saturating_add(self.consensus_config.parameters().gc_depth);
        header.epoch() == self.consensus_config.committee().epoch()
            && header.round() != 0
            && header.round() <= max_round
    }

    /// Refuse a vote request for `header` when its author has sent a newer one, and with `record`
    /// make this request the author's newest.
    ///
    /// Only a request of the newest one's epoch and a strictly lower round is refused, so a retry
    /// of the same header and the resend that carries missing parents pass, and a header of
    /// another epoch is never refused here and gets the answer the later checks give it. The
    /// mark refuses any lower round of its author without checking the header, so a malformed
    /// header below the mark (a round-0 one, say) is answered `SupersededRequest` without the
    /// penalty its own check would bring; only the author's own requests get that far. The caller
    /// has checked that the peer is the header's author, and records only a header inside
    /// [`Self::in_vote_window`]: one past it is never voted on, and a mark it set would refuse the
    /// author's real headers until its rounds caught up. It is asked on arrival, after the wait
    /// before the author lock and once the lock is taken. The refusal is `SupersededRequest`:
    /// recoverable, without a penalty, and never written to the author's vote state.
    ///
    /// On arrival it comes before the author lock, so ahead of the cached-vote answer and the
    /// stored-vote recast that run under it: a repeat of an older header this node voted for,
    /// arriving after a newer request of the same author, is refused instead of getting its vote
    /// back. Nothing is signed and the cached vote stays; the author abandoned that header when it
    /// proposed the newer one.
    fn refuse_superseded_request(&self, header: &Header, record: bool) -> PrimaryNetworkResult<()> {
        let mut newest = self.newest_vote_requests.lock();
        match newest.get(header.author()).copied() {
            Some((newest_epoch, newest_round))
                if header.epoch() == newest_epoch && header.round() < newest_round =>
            {
                Err(PrimaryNetworkError::SupersededRequest {
                    epoch: header.epoch(),
                    round: header.round(),
                    newest_epoch,
                    newest_round,
                })
            }
            _ => {
                // every recorded header is of this committee's epoch, so this only raises the mark
                if record {
                    newest.insert(header.author().clone(), (header.epoch(), header.round()));
                }
                Ok(())
            }
        }
    }

    /// Decide a vote request's drift tier from how far `header`'s `created_at` leads the local
    /// clock.
    ///
    /// Tier 1, a lead within `max_header_time_drift_tolerance`, is `HeaderLead::Tolerated` with
    /// the lead for the caller to wait out. The lead is zero for a header that is not ahead:
    /// there is no lower bound on `created_at` (see the parent timestamp rule in
    /// `Self::vote_inner`). Tier 2, a lead within the tolerance plus `vote_timeout`, is
    /// `HeaderLead::Deferred` with the reason for a recoverable response. Tier 3, anything
    /// further ahead, is an `InvalidTimestamp` error.
    ///
    /// `subsecond_active` is the sub-second timestamp fork gate for the header's epoch; while it
    /// is off, the lead is compared in whole seconds against the tolerance rounded up.
    ///
    /// Each call reads the clock afresh and consults nothing but the header, the clock and the
    /// node's config, so the vote path can decide the tier before its signature check and waits
    /// and again after them.
    fn check_header_lead(
        &self,
        header: &Header,
        subsecond_active: bool,
    ) -> PrimaryNetworkResult<HeaderLead> {
        let tolerance =
            self.consensus_config.network_config().sync_config().max_header_time_drift_tolerance;
        let now = now_ms();
        let created_at = header.created_at_ms();
        let ahead_ms = created_at.as_millis().saturating_sub(now.as_millis());
        let within_tolerance = if subsecond_active {
            u128::from(ahead_ms) <= tolerance.as_millis()
        } else {
            // whole-second timestamps: compare seconds against the rounded-up tolerance
            header.created_at().saturating_sub(now.secs()) <= ceil_secs(tolerance)
        };
        if within_tolerance {
            // tier 1: ordinary clock drift between validators. the caller waits out the exact
            // lead, in milliseconds in every epoch, so the header is no longer in the future when
            // this node votes; sleeping whole seconds would outlast a sub-second round
            Ok(HeaderLead::Tolerated(Duration::from_millis(ahead_ms)))
        } else if u128::from(ahead_ms)
            <= tolerance.saturating_add(self.consensus_config.parameters().vote_timeout).as_millis()
        {
            // tier 2: too far ahead to wait out now, but within the tolerance plus the time a
            // vote request stays open, so the lead may be honest skew a retry can outlast.
            // answer with a recoverable response: it carries no penalty, `Self::vote` keeps the
            // author's previous vote-cache entry, and the proposer retries the same request
            self.consensus_bus.metrics().votes_deferred_future_header_total.increment(1);
            debug!(
                target: "primary",
                ?header,
                ahead_ms,
                "header created ahead of the local clock beyond the drift tolerance; not voting yet"
            );
            if self.first_deferral_this_round(header) {
                warn!(
                    target: "primary",
                    author = %header.author(),
                    epoch = header.epoch(),
                    round = header.round(),
                    ahead_ms,
                    "deferring vote: header created ahead of the local clock beyond the drift tolerance"
                );
            }
            Ok(HeaderLead::Deferred(PrimaryRPCError(format!(
                "header {} created {ahead_ms} ms ahead of the local clock, beyond the drift \
                 tolerance of {tolerance:?}",
                header.digest()
            ))))
        } else {
            // tier 3: further ahead than the tolerance plus the time a vote request stays open,
            // reject this header for good: `Self::vote` caches the error for its digest.
            // Clock skew can be local to either peer, so rejection carries no score penalty.
            warn!(
                target: "primary",
                "Rejected header {:?} due to timestamp {created_at} ms newer than {now} ms",
                header,
            );

            Err(HeaderError::InvalidTimestamp { created: created_at, received: now }.into())
        }
    }

    /// Evaluate request to possibly issue a vote in support of peer's header.
    ///
    /// Each stage is stamped into `timing`, which outlives this future when the vote timeout
    /// drops it mid-stage.
    async fn vote_inner(
        &self,
        header: Header,
        parents: Vec<Certificate>,
        timing: &mut VoteTiming,
    ) -> PrimaryNetworkResult<PrimaryResponse> {
        timing.enter(VoteStage::Validate);
        // current committee
        let committee = self.consensus_config.committee();

        // validate header
        header.validate(committee)?;

        // once this epoch's consensus has stopped (its close, a demotion or the node stopping),
        // its certificate manager answers no more and no vote can be built, so refuse before the
        // seed check, the parents' signature checks and their batch syncs. a stop after this
        // check is caught at the certificate-manager round trips (`refuse_if_consensus_stopped`)
        ensure!(
            !self.consensus_config.shutdown().is_notified(),
            HeaderError::EpochConsensusStopped(header.epoch()).into()
        );

        // A proposed header is always at round >= 1; round 0 is reserved for genesis certificates
        // and is never voted on. Reject a round-0 header here, before parent tracking, so
        // `check_for_missing_parents` never evaluates `header.round() - 1` at round 0 (see #789).
        ensure!(header.round() != 0, HeaderError::InvalidRound(header.digest()).into());

        let committed_round = self.consensus_bus.committed_round();
        let max_round = committed_round + self.consensus_config.parameters().gc_depth;
        // Make sure the header is not unreasonable in the future.
        if header.round() > max_round {
            self.vote_metrics.record_too_new();
            debug!(
                target: "primary::network",
                author = %header.author(),
                round = header.round(),
                max_round,
                committed_round,
                "vote refused: header too new"
            );
            return Err(HeaderError::TooNew {
                digest: header.digest(),
                header_round: header.round(),
                max_round,
            }
            .into());
        }

        // validate parents
        let num_parents = parents.len();
        ensure!(
            num_parents <= committee.size(),
            HeaderError::TooManyParents(num_parents, committee.size()).into()
        );

        // the header's own epoch selects the timestamp rules, never the local committee's
        let subsecond_active = subsecond_timestamp_active(header.epoch());

        // decide the drift tier before the seed verify and every wait below, since it needs only
        // the header and the local clock. a tier-2 answer is uncached and carries no penalty, so
        // an author can make this node repeat it at will, with the same header or with a new one
        // for the same round; decided here, each repeat costs no signature verify, no execution
        // wait (it has already paid the bounded wait before the author lock) and no parent reads.
        // a lead within the tolerance is waited out after the parent checks instead, because the
        // time they take uses up part of it
        if let HeaderLead::Deferred(reason) = self.check_header_lead(&header, subsecond_active)? {
            return Ok(PrimaryResponse::RecoverableError(reason));
        }

        // Verify the author's seed signature over the canonical per-`(author, round)` seed message
        // before any blocking wait or state mutation. A certificate needs 2f+1 votes, so refusing
        // to vote here guarantees every certified header carries at least ONE honest attestation
        // that its seed signature is valid: with an honest author the 2f+1 can be the author's own
        // self-vote (see `certifier.rs`, which bypasses `vote_inner`) plus f Byzantine voters plus
        // f honest voters, so f+1 honest attestations are not guaranteed. One honest attestation is
        // enough for the property that matters - the epoch seed chain the closing leader feeds
        // cannot be forked or forged (#1032).
        //
        // The accessor is the fork gate (#1086): `Header::seed_signature` is `Some` exactly when
        // `tn_types::forks::seed_signature_active` holds for the header's epoch. Pre-fork headers
        // carry no seed signature on the wire (the decoded legacy default is unreachable through
        // the accessor), so verification is skipped entirely for them and their vote path is
        // identical to origin/main.
        let author = committee
            .authority(header.author())
            .ok_or_else(|| HeaderError::UnknownAuthority(header.author().to_string()))?;
        let seed_message = EpochSeedMessage::new(
            committee.epoch(),
            header.round(),
            self.consensus_config.prior_epoch_record(),
        );
        header.seed_signature().map_or(Ok(()), |seed_signature| -> PrimaryNetworkResult<()> {
            ensure!(
                seed_message.verify(seed_signature, author.protocol_key()),
                HeaderError::InvalidSeedSignature.into()
            );
            Ok(())
        })?;

        // if peer is ahead, wait for execution to catch up
        // NOTE: this doesn't hurt since this node shouldn't vote until execution is caught up
        // ensure execution results match if this succeeds.
        // the wait is bounded by `VOTE_EXECUTION_WAIT`, well inside the vote timeout: a voter
        // further behind refuses with a recoverable `ExecutionBehind` instead of holding the
        // request, so the requester asks again soon and votes once execution has caught up
        timing.enter(VoteStage::ExecWait);
        let header_block = header.latest_execution_block();
        // `None` is a voter behind on execution
        // `vote_request` already waited before the author lock: check without waiting again,
        // so requests queued on the lock are not held a second time each. a block not readable
        // from the canonical database at or below the tip is behind, never a fork
        let execution = match self.consensus_bus.check_execution_block(header_block) {
            ExecutionCheck::Match => Some(Ok(())),
            ExecutionCheck::Fork => Some(Err(ExecutionCheckError::Fork)),
            ExecutionCheck::BelowFloor { floor } => {
                Some(Err(ExecutionCheckError::BelowFloor { floor }))
            }
            ExecutionCheck::NotYet | ExecutionCheck::Unconfirmed => None,
        };
        match execution {
            Some(Ok(())) => {}
            Some(Err(ExecutionCheckError::Fork)) => {
                error!(
                    target: "primary",
                    peer_hash = ?header_block,
                    expected = ?self.consensus_bus.latest_execution_block_num_hash(),
                    "unexpected execution result received"
                );
                return Err(HeaderError::UnknownExecutionResult(header_block).into());
            }
            Some(Err(ExecutionCheckError::BelowFloor { floor })) => {
                // a snapshot-restored voter holds no block below its floor, so it can neither
                // confirm nor refute the header's and never will: a final refusal without a
                // penalty, not a fork
                warn!(
                    target: "primary",
                    header_block = header_block.number,
                    floor,
                    "header's execution block is below the restored-state floor; not voting"
                );
                return Err(HeaderError::BelowRestoreFloor {
                    header_block: header_block.number,
                    floor,
                }
                .into());
            }
            Some(Err(ExecutionCheckError::Closed)) => {
                return Err(HeaderError::ClosedWatchChannel.into());
            }
            None => {
                self.consensus_bus.metrics().votes_refused_execution_behind_total.increment(1);
                return Err(HeaderError::ExecutionBehind {
                    header_block: header_block.number,
                    local_block: self.consensus_bus.latest_execution_block_num_hash().number,
                }
                .into());
            }
        }
        timing.enter(VoteStage::Parents);
        debug!(target: "primary", ?header, round = header.round(), "Processing vote request from peer");

        // certifier optimistically sends header without parents
        // however, peers may request missing certificates from a proposer
        // when this happens, the proposer sends a new vote request with the missing parents
        // requested by this peer
        //
        // NOTE: this is a latency optimization and is not required for liveness
        //
        // both branches ask the certificate manager, which stops with this epoch's consensus while
        // this handler still takes the epoch's requests (see `refuse_if_consensus_stopped`)
        if parents.is_empty() {
            // check if any parents missing
            let missing_parents = self
                .check_for_missing_parents(&header)
                .await
                .map_err(|e| self.refuse_if_consensus_stopped(&header, e.into()))?;
            if !missing_parents.is_empty() {
                // return request for missing parents
                debug!(
                    target: "primary::network",
                    "Received vote request for {:?} with unknown parents {:?}",
                    header, missing_parents
                );
                return Ok(PrimaryResponse::MissingParents(missing_parents));
            }
        } else {
            // validate parent signatures are present and set verification state to unverified
            let verified = parents
                .into_iter()
                .map(|mut cert| {
                    let sig =
                        cert.aggregated_signature().ok_or(HeaderError::ParentMissingSignature)?;
                    cert.set_signature_verification_state(SignatureVerificationState::Unverified(
                        sig,
                    ));
                    Ok(cert)
                })
                .collect::<HeaderResult<Vec<Certificate>>>()?;

            // try to accept parent certificates
            self.try_accept_unknown_certs(&header, verified)
                .await
                .map_err(|e| self.refuse_if_consensus_stopped(&header, e))?;
        }

        // Confirm all parents are accepted. If any are missing, this call will wait until they are
        // stored in the db. Eventually, this method will timeout or get cancelled for certificates
        // that never arrive.
        //
        // NOTE: this check is necessary for correctness.
        let parents = self.state_sync.notify_read_parent_certificates(&header).await?;

        // Verify parent certs. Ensure the parents:
        // - are from the previous round
        // - created before the header
        // - are from unique authorities
        // - form a quorum through staked weight
        let mut parent_authorities = BTreeSet::new();
        let mut stake = 0;
        for parent in parents.iter() {
            ensure!(
                parent.epoch() == header.epoch(),
                HeaderError::InvalidEpoch { theirs: parent.epoch(), ours: header.epoch() }.into()
            );
            ensure!(parent.round() + 1 == header.round(), HeaderError::InvalidParentRound.into());

            // once sub-second timestamps are active for the header's epoch, the header must be
            // strictly newer than each parent on the combined millisecond timestamp. before that,
            // timestamps are whole seconds and several rounds can share one second, so the header
            // only has to be no older than each parent.
            //
            // there is deliberately no lower bound on `created_at`: after a restart the proposer
            // re-proposes its stored header for the current round unchanged, so an honest header
            // can be far older than this node's clock
            let parent_created_at = parent.header().created_at_ms();
            let newer_than_parent = if subsecond_active {
                header.created_at_ms() > parent_created_at
            } else {
                header.created_at() >= parent.header().created_at()
            };
            ensure!(
                newer_than_parent,
                HeaderError::InvalidParentTimestamp {
                    header: header.created_at_ms(),
                    parent: parent_created_at,
                }
                .into()
            );

            ensure!(
                parent_authorities.insert(parent.header().author()),
                HeaderError::DuplicateParents.into()
            );

            stake += committee.voting_power_by_id(parent.origin());
        }

        // verify aggregate signatures form quorum
        let threshold = committee.quorum_threshold();
        ensure!(
            stake >= threshold,
            CertManagerError::from(CertificateError::Inquorate { stake, threshold }).into()
        );

        // the header passed the drift tier check on arrival; wait out what is left of a lead
        // within the tolerance so the header is no longer in the future when this node votes.
        // the checks above take time, so the tier is decided again on a fresh clock reading: the
        // lead is usually smaller now, and if the local clock stepped back meanwhile the header
        // is still deferred or rejected. this runs before the batch sync so a refusal costs no
        // batch fetches
        timing.enter(VoteStage::LeadSleep);
        match self.check_header_lead(&header, subsecond_active)? {
            HeaderLead::Tolerated(lead) => {
                if !lead.is_zero() {
                    tokio::time::sleep(lead).await;
                }
            }
            HeaderLead::Deferred(reason) => return Ok(PrimaryResponse::RecoverableError(reason)),
        }

        // parents valid - now verify batches
        // NOTE: this blocks until batches become available
        timing.enter(VoteStage::SyncBatches);
        self.state_sync.sync_header_batches(&header, false, 0).await?;

        // Check if node should vote for this header:
        // 1. when there is no existing vote for this public key for the epoch/round
        // 2. when there is a vote for this public key & epoch/round, and the vote is the same
        //
        // The only time the node shouldn't vote is:
        // - there is a digest for the public key for this epoch/round and it does not match the
        //   vote digest
        // - if this header is older than the previously voted on header matching the epoch/round
        //
        // check storage for a previous vote
        //
        // if a vote already exists for this author:
        // - ensure correct epoch
        // - ensure previous vote is older than current header round
        // - check if digests match to avoid voting twice for header in the same round
        timing.enter(VoteStage::VoteStore);
        let previous_vote = self
            .consensus_config
            .node_storage()
            .read_vote_info(header.author())
            .map_err(HeaderError::Storage)?;
        if let Some(vote_info) = previous_vote {
            ensure!(
                header.epoch() >= vote_info.epoch(),
                HeaderError::InvalidEpoch { theirs: header.epoch(), ours: vote_info.epoch() }
                    .into()
            );
            if header.epoch() == vote_info.epoch() {
                ensure!(
                    header.round() >= vote_info.round(),
                    HeaderError::AlreadyVotedForLaterRound {
                        theirs: header.round(),
                        ours: vote_info.round()
                    }
                    .into()
                );
                if header.round() == vote_info.round() {
                    // Make sure we don't vote twice for the same authority in the same epoch/round.
                    let vote = Vote::new(
                        &header,
                        self.consensus_config
                            .authority_id()
                            .ok_or(HeaderError::NotCommitteeMember)?,
                        self.consensus_config.key_config(),
                    );
                    if vote.digest() != vote_info.vote_digest() {
                        // We have already signed a *different* vote for this author at
                        // this (epoch, round); refuse to sign a second one.
                        //
                        // The previous behavior re-voted whenever `read_by_index` found no
                        // certificate for the earlier vote. That probe is unsound across a
                        // crash: the certificate tables are `TableHint::Epoch`, written
                        // non-durably through the layered epoch DB, so a certificate that
                        // *was* formed can be lost on restart and read back as absent,
                        // letting the node sign a distinct vote for a slot already
                        // aggregated into a live certificate. (`.unwrap_or(None)` also
                        // failed a storage error open into the same branch.) A `false` or
                        // errored read cannot prove the earlier vote was never certified,
                        // so the only safe action is to refuse. See #934, #963.
                        warn!(
                            "Authority {} submitted a different header {:?} for a round it was \
                             already voted on; refusing to re-vote to avoid equivocation",
                            header.author(),
                            header,
                        );
                        return Err(
                            HeaderError::AlreadyVoted(header.digest(), header.round()).into()
                        );
                    } else {
                        debug!(
                            target: "primary::network",
                            "Resending vote {vote:?} for {} at round {}",
                            header,
                            header.round()
                        );
                        // Recast of a prior matching vote. If any epoch-DB write or sync has since
                        // failed, the `Votes` guard for this author/round may be readable without
                        // ever having reached disk, so resending it here would risk the same
                        // self-inflicted equivocation on restart. The store's failure latch fails
                        // this barrier after any failed write or sync; end the epoch rather than
                        // recast a non-durable vote (issue #975), and `run_epoch` then stops the
                        // node.
                        timing.enter(VoteStage::Persist);
                        self.consensus_config
                            .node_storage()
                            .persist::<Votes>()
                            .await
                            .inspect_err(|e| {
                                error!(target: "primary", "epoch DB durable barrier failed on vote recast; ending the epoch (the node stops if its stores cannot write): {e}");
                                self.consensus_config.shutdown().notify();
                            })?;
                        return Ok(PrimaryResponse::Vote(vote));
                    }
                }
            }
        }

        // this node hasn't voted yet. read the mode again: a node demoted while this request
        // waited on execution, parents or batches must not sign a new vote
        if !self.consensus_bus.is_active_cvv() {
            self.consensus_bus.metrics().votes_refused_inactive_total.increment(1);
            return Err(HeaderError::NotActiveCvv.into());
        }
        let vote = Vote::new(
            &header,
            self.consensus_config.authority_id().ok_or(HeaderError::NotCommitteeMember)?,
            self.consensus_config.key_config(),
        );

        debug!(target: "primary", "Created vote {vote:?} for {} at round {}", header, header.round());

        // Update the vote digest store with the vote we just sent.
        self.consensus_config.node_storage().write_vote(&vote)?;

        // Wait for the `Votes` record to be durable before returning the vote to the peer. The
        // epoch DB persists asynchronously, so `write_vote` returns before the record hits disk;
        // returning the vote first would let a crash in that window lose the record. On restart the
        // recast guard would then read nothing and could sign a *different* vote for the same
        // author/round while the pre-crash vote is already held by the peer: equivocation from an
        // ordinary crash. See issue #934.
        //
        // If the barrier reports a failed commit (disk full, `EIO`, checksum), the vote is not on
        // disk, so returning it would risk that same self-inflicted equivocation. Refuse to return
        // the vote and end the epoch: `run_epoch` then finds the store unable to make writes
        // durable and stops the node. The error maps to `PrimaryNetworkError::Storage`,
        // which carries no peer penalty: this is our local disk failure, not the peer's fault
        // (issue #975).
        timing.enter(VoteStage::Persist);
        self.consensus_config
            .node_storage()
            .persist::<Votes>()
            .await
            .inspect_err(|e| {
                error!(target: "primary", "epoch DB durable barrier failed for vote; ending the epoch (the node stops if its stores cannot write): {e}");
                self.consensus_config.shutdown().notify();
            })?;

        timing.vote_created();
        Ok(PrimaryResponse::Vote(vote))
    }

    /// Helper method to retrieve parents for header.
    ///
    /// Certificates are considered "known" if they are in local storage or pending. Every unknown
    /// parent is returned, and the header's author is recorded as one this node asked for it, so
    /// that the author may attach it to its next vote request. The reply does not depend on which
    /// author cited the parent first: with one owner per parent, an author that withheld its own
    /// certificate kept every other author that cited it from supplying it (issue #1797).
    async fn check_for_missing_parents(&self, header: &Header) -> HeaderResult<Vec<HeaderDigest>> {
        // identify parents that are neither in storage nor pending
        let unknown_certs = self.state_sync.identify_unkown_parents(header).await?;

        // ensure header is not too old
        let limit = self.consensus_bus.primary_round().saturating_sub(
            self.consensus_config.network_config().sync_config().max_proposed_header_age_limit,
        );
        ensure!(
            limit <= header.round(),
            HeaderError::TooOld {
                digest: header.digest(),
                header_round: header.round(),
                max_round: limit,
            }
        );

        // lock to ensure consistency between limit_round and where parent_digests are gc'ed
        let mut current_requests = self.requested_parents.lock();

        // remove entries that are past the limit
        //
        // NOTE: the minimum parent round is the limit - 1
        current_requests.drop_below(limit.saturating_sub(1));

        // record this author as one this node asked for every unknown parent; a parent another
        // author cited first stays in the reply, so this author can supply it too (issue #1797)
        //
        // `saturating_sub` matches the style used for `limit` above and keeps this helper
        // underflow-safe on its own; `vote_inner` already rejects round 0 (see #789).
        let parent_round = header.round().saturating_sub(1);
        unknown_certs
            .iter()
            .for_each(|digest| current_requests.record(parent_round, *digest, header.author()));

        Ok(unknown_certs)
    }

    /// Try to accept parents included with peer's request for vote.
    ///
    /// Parents are expected with a vote request after this node rejects a proposed header due to
    /// missing parents. A certificate is only processed if this node has asked the header's
    /// author for it, which every author whose header cited it has been (issue #1797). The
    /// certificate then passes the usual verification before it is stored.
    async fn try_accept_unknown_certs(
        &self,
        header: &Header,
        parents: Vec<Certificate>,
    ) -> PrimaryNetworkResult<()> {
        // sanitize request: keep only the parents this node asked this author for
        let mut parents: Vec<Certificate> = {
            let requested_parents = self.requested_parents.lock();
            parents
                .into_iter()
                .filter(|cert| {
                    requested_parents.asked(cert.round(), cert.digest(), header.author())
                })
                .collect()
        };

        // skip the parents this node already stores or holds as pending: the copy held has the
        // same header (a certificate's digest is its header's), which is all the vote reads, and
        // the parent wait in `vote_inner` covers a pending one. every author whose header cites a
        // missing parent may attach it, so without this each copy would be verified again until
        // the parent is stored. a copy still being verified is not skipped: if that copy were
        // bad, skipping on it would drop the honest copies
        let digests: Vec<HeaderDigest> = parents.iter().map(|cert| cert.digest()).collect();
        let unknown = self.state_sync.identify_unknown_certificates(digests.iter()).await?;
        parents.retain(|cert| unknown.contains(&cert.digest()));

        // try to accept; a parent parked as pending (verified, its own parents not stored yet) is
        // accepted here: `notify_read_parent_certificates` in `vote_inner` waits for it, bounded
        // by `vote_timeout`, whose expiry is a recoverable, uncached error. returning `Pending`
        // instead would end the vote in an error the proposer treats as final for this voter
        // until it re-sends the header, although parking the parent already started its fetch
        for parent in parents.iter_mut() {
            match self.state_sync.process_peer_certificate(parent).await {
                Ok(()) | Err(CertManagerError::Pending(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }

        Ok(())
    }

    /// Turn `err`, the failure of a certificate-manager round trip on the vote path for `header`,
    /// into [`HeaderError::EpochConsensusStopped`] when the round trip got no reply because this
    /// epoch's consensus has stopped.
    ///
    /// The certificate manager returns as soon as the epoch's consensus shutdown is notified:
    /// when the epoch's boundary output is identified, or when the node leaves the epoch for
    /// another reason (a demotion, or the node stopping). From then on a command sent to it is
    /// dropped with its reply channel. This handler keeps taking the epoch's vote requests until
    /// the epoch's tasks are aborted, after the closing block has executed. `vote_inner` refuses a
    /// request that arrives after the stop; one already past that check when the stop comes
    /// reaches this mapping instead. Either way the requester gets the refusal, which carries no
    /// penalty, instead of an internal error (issue #1877).
    ///
    /// A missing reply while the epoch still runs is an internal failure, and so is every other
    /// error: both are returned unchanged.
    fn refuse_if_consensus_stopped(
        &self,
        header: &Header,
        err: PrimaryNetworkError,
    ) -> PrimaryNetworkError {
        if certificate_manager_gave_no_reply(&err) && self.consensus_config.shutdown().is_notified()
        {
            HeaderError::EpochConsensusStopped(header.epoch()).into()
        } else {
            err
        }
    }

    /// Retrieve the raw (serialized) consensus output bytes from local storage.
    ///
    /// Returns the full pack-file encoded output for `number` so a peer can reconstruct the
    /// [`tn_types::ConsensusOutput`] (batches + consensus header) without a separate batch fetch.
    /// The bytes are streamed to the requesting peer over the typed sync protocol (see
    /// `process_sync_consensus_output_stream`), because a single output can exceed the
    /// request/response message-size limit.
    ///
    /// The answer comes only from data that is available now. A number past the local consensus
    /// tip is reported as [`PrimaryNetworkError::UnknownConsensusOutput`] at once, without a pack
    /// read and without a wait. The caller holds a sync-stream permit, so a wait here would hold
    /// that permit while it waits. The requester retries the output (with its own backoff) at
    /// another peer. The storage layer saves an output before it advances the latest consensus
    /// number, so an output can be in the pack and still past that number for a while. That
    /// happens during its save, for instance, and after the epoch's teardown cut its save off:
    /// until the epoch manager's `finish_epoch` raises the number to the pack's tip, or, where that
    /// raise does not run or misses the output, until a later save reaches it or the restart's
    /// replay saves it again. The requester's retry covers that window.
    pub(super) async fn consensus_output_bytes(
        &self,
        number: u64,
    ) -> PrimaryNetworkResult<Vec<u8>> {
        if number > self.consensus_chain.latest_consensus_number() {
            return Err(PrimaryNetworkError::UnknownConsensusOutput(number));
        }
        match self.consensus_chain.consensus_output_bytes_by_number(number).await {
            Ok(Some(bytes)) => Ok(bytes),
            // Missing locally, or the requested number is outside the pack's range.
            Ok(None) => Err(PrimaryNetworkError::UnknownConsensusOutput(number)),
            Err(e) => Err(PrimaryNetworkError::ConsensusChainError(e)),
        }
    }

    /// Retrieve an epoch record from local storage.
    pub(super) async fn retrieve_epoch_record(
        &self,
        epoch: Option<Epoch>,
        hash: Option<EpochDigest>,
    ) -> PrimaryNetworkResult<PrimaryResponse> {
        let (record, certificate) = match (epoch, hash) {
            (_, Some(hash)) => self.get_epoch_by_hash(hash).await?,
            (Some(epoch), _) => self.get_epoch_by_number(epoch).await?,
            (None, None) => return Err(PrimaryNetworkError::InvalidEpochRequest),
        };

        Ok(PrimaryResponse::EpochRecord { record, certificate })
    }

    /// Retrieve the epoch record and its certificate by epoch number.
    ///
    /// A record without its certificate is reported as [`PrimaryNetworkError::UnavailableEpoch`]
    /// at once, without a wait, so the serve does not hold its epoch-record permit while the
    /// certificate is missing. The requester retries (with its own backoff).
    async fn get_epoch_by_number(
        &self,
        epoch: Epoch,
    ) -> PrimaryNetworkResult<(EpochRecord, EpochCertificate)> {
        self.consensus_chain
            .epochs()
            .get_epoch_by_number(epoch)
            .await
            .and_then(|(record, cert)| cert.map(|cert| (record, cert)))
            .ok_or(PrimaryNetworkError::UnavailableEpoch(epoch))
    }

    /// Retrieve the epoch record and its certificate by epoch-record digest.
    ///
    /// A record without its certificate is reported as
    /// [`PrimaryNetworkError::UnavailableEpochDigest`] at once, without a wait, so the serve does
    /// not hold its epoch-record permit while the certificate is missing. The requester retries
    /// (with its own backoff).
    async fn get_epoch_by_hash(
        &self,
        hash: EpochDigest,
    ) -> PrimaryNetworkResult<(EpochRecord, EpochCertificate)> {
        self.consensus_chain
            .epochs()
            .get_epoch_by_hash(hash)
            .await
            .and_then(|(record, cert)| cert.map(|cert| (record, cert)))
            .ok_or(PrimaryNetworkError::UnavailableEpochDigest(hash))
    }

    /// Number of tracked consensus-result digests. Test-only accessor used to assert the
    /// `consensus_certs` eviction bound (see the `PrimaryGossip::Consensus` handler).
    #[cfg(test)]
    pub(crate) fn consensus_certs_len(&self) -> usize {
        self.consensus_certs.lock().len()
    }

    /// Whether a tally for the given consensus-result digest is currently live. Test-only
    /// accessor used to assert per-(signer, number) equivocation behaviour and eviction.
    #[cfg(test)]
    pub(crate) fn consensus_certs_has(&self, digest: &ConsensusResultDigest) -> bool {
        self.consensus_certs.lock().contains_key(digest)
    }

    /// Serve an inbound epoch-pack sync exchange.
    ///
    /// The exchange has already been admitted against the concurrency caps and its
    /// opening request frame read by the caller. This streams the pack via
    /// [`send_sync_epoch_pack_over_stream`], which bounds a slow reader with a per-frame write
    /// timeout, a rolling throughput floor and a total deadline sized from the pack length. A
    /// send failure is logged and best-effort signalled with [`SyncFrame::Err`] so the requester
    /// stops waiting.
    ///
    /// Returns [`SyncServeOutcome::Completed`] when the pack was sent or shed with `Deny`,
    /// [`SyncServeOutcome::Stalled`] when a write timed out (the caller may charge a public-tier
    /// peer), and [`SyncServeOutcome::Failed`] for any other error.
    ///
    /// [`send_sync_epoch_pack_over_stream`]: crate::network::sync_codec::send_sync_epoch_pack_over_stream
    pub(super) async fn process_sync_epoch_pack_stream(
        &self,
        peer: BlsPublicKey,
        mut stream: Stream,
        epoch: Epoch,
        stop_number: Option<u64>,
        consensus_chain: &ConsensusChain,
    ) -> SyncServeOutcome {
        debug!(target: "primary::network", %peer, epoch, ?stop_number, "serving inbound sync epoch pack stream");
        let max_frame = crate::network::sync_codec::MAX_SYNC_PACK_FRAME_SIZE;

        // `send_sync_epoch_pack_over_stream` bounds the serve three ways: a per-frame write
        // timeout (`SEND_STREAM_BUFFER_TIMEOUT`), a rolling-window throughput floor, and a total
        // deadline (`pack_serve_deadline`) of one floor window per started MiB of pack plus one.
        // A large honest pack at or above the floor finishes inside the deadline; a drip reader
        // that keeps resetting the per-frame timer is cut by the floor or, at the latest, by the
        // deadline.
        let served = crate::network::sync_codec::send_sync_epoch_pack_over_stream(
            &mut stream,
            consensus_chain,
            epoch,
            stop_number,
            SEND_STREAM_BUFFER_TIMEOUT,
            peer,
        )
        .await;

        // a send failure or timeout is logged and best-effort signalled so the requester stops
        // waiting; a timed-out write is classified `Stalled` so the admission layer can charge a
        // public-tier peer
        let outcome = SyncServeOutcome::of(&served);
        if let Err(e) = served {
            warn!(target: "primary::network", %peer, ?e, "failed to serve sync epoch pack stream");
            // bound the best-effort error write: a peer that read the `Ack` then
            // stopped reading would otherwise pin this responder task.
            let (mut encode_buffer, mut compressed_buffer) = (Vec::new(), Vec::new());
            let _ = timeout(crate::network::SYNC_REQUEST_READ_TIMEOUT, async {
                let _ = write_frame(
                    &mut stream,
                    &SyncFrame::<PrimarySyncRequest>::Err(SyncFrameError::Internal),
                    &mut encode_buffer,
                    &mut compressed_buffer,
                    max_frame,
                )
                .await;
            })
            .await;
        }

        // attempt to close the stream gracefully, bounded so a peer that stops
        // reading cannot pin this responder task on the FIN flush
        let _ = timeout(crate::network::SYNC_REQUEST_READ_TIMEOUT, stream.close()).await;

        outcome
    }

    /// Serve an inbound missing-certificates sync exchange.
    ///
    /// The exchange has already been admitted against the concurrency caps and its
    /// opening `Req(MissingCertificates { .. })` frame read by the caller. A streaming
    /// [`CertificateCollector`] (no aggregate response-size cap, only its DB-read time
    /// limit), which serves only certificates whose signature this node has checked,
    /// drives [`send_sync_certificates_over_stream`], which writes [`SyncFrame::Ack`]
    /// then the matching certificates as batched `Data` frames terminated by
    /// [`SyncFrame::End`]. This is the streamed replacement for the legacy
    /// request-response `RequestedCertificates` reply, without its `max_response_size`
    /// coupling.
    ///
    /// A request whose `skip_rounds` is out of bounds fails the collector build and is
    /// declined with [`SyncFrame::Err`]`(`[`SyncFrameError::Malformed`]`)` before any
    /// `Ack`; any later serve failure is logged and best-effort signalled with
    /// `SyncFrame::Err`.
    ///
    /// Returns [`SyncServeOutcome::Completed`] when the certificates were sent,
    /// [`SyncServeOutcome::Stalled`] when a write timed out (the caller may charge a public-tier
    /// peer), and [`SyncServeOutcome::Failed`] for a malformed request, an overall serve timeout
    /// or any other error.
    ///
    /// [`send_sync_certificates_over_stream`]: crate::network::sync_codec::send_sync_certificates_over_stream
    pub(super) async fn process_sync_missing_certs_stream(
        &self,
        peer: BlsPublicKey,
        mut stream: Stream,
        exclusive_lower_bound: Round,
        skip_rounds: Vec<(AuthorityIdentifier, Vec<u8>)>,
    ) -> SyncServeOutcome {
        debug!(target: "primary::network", %peer, exclusive_lower_bound, "serving inbound sync missing certificates stream");
        let max_frame = crate::network::sync_codec::MAX_SYNC_CERT_FRAME_SIZE;
        let (mut encode_buffer, mut compressed_buffer) = (Vec::new(), Vec::new());

        // build the streaming collector. An out-of-bounds `skip_rounds` (or an
        // undecodable bitmap) is a malformed request: decline with `Err(Malformed)`
        // before any `Ack` and drop (metrics-only, no penalty during rollout).
        let Ok(collector) = CertificateCollector::new(
            exclusive_lower_bound,
            skip_rounds,
            self.consensus_config.clone(),
        ) else {
            warn!(target: "primary::network", %peer, "rejecting malformed sync missing certificates request");
            let _ = timeout(crate::network::SYNC_REQUEST_READ_TIMEOUT, async {
                let _ = write_frame(
                    &mut stream,
                    &SyncFrame::<PrimarySyncRequest>::Err(SyncFrameError::Malformed),
                    &mut encode_buffer,
                    &mut compressed_buffer,
                    max_frame,
                )
                .await;
                stream.close().await
            })
            .await;
            return SyncServeOutcome::Failed;
        };

        // bound the whole serve; flatten the timeout's outer Result into the send's
        let served = timeout(
            SEND_SYNC_CERTS_TIMEOUT,
            crate::network::sync_codec::send_sync_certificates_over_stream(
                &mut stream,
                collector.into_verified_stream(),
                SEND_STREAM_BUFFER_TIMEOUT,
            ),
        )
        .await
        .map_err(PrimaryNetworkError::from)
        .and_then(|served| served);

        // a serve failure or timeout is logged and best-effort signalled so the requester stops
        // waiting; a timed-out write is classified `Stalled` so the admission layer can charge a
        // public-tier peer
        let outcome = SyncServeOutcome::of(&served);
        if let Err(e) = served {
            warn!(target: "primary::network", %peer, ?e, "failed to serve sync missing certificates stream");
            // bound the best-effort error write: a peer that read the `Ack` then
            // stopped reading would otherwise pin this responder task.
            let _ = timeout(crate::network::SYNC_REQUEST_READ_TIMEOUT, async {
                let _ = write_frame(
                    &mut stream,
                    &SyncFrame::<PrimarySyncRequest>::Err(SyncFrameError::Internal),
                    &mut encode_buffer,
                    &mut compressed_buffer,
                    max_frame,
                )
                .await;
            })
            .await;
        }

        // attempt to close the stream gracefully, bounded so a peer that stops
        // reading cannot pin this responder task on the FIN flush
        let _ = timeout(crate::network::SYNC_REQUEST_READ_TIMEOUT, stream.close()).await;

        outcome
    }

    /// Serve an inbound single-consensus-output sync exchange.
    ///
    /// The exchange has already been admitted against the concurrency caps and its
    /// opening `Req(ConsensusOutput { number })` frame read by the caller. This
    /// resolves the output bytes from local data only, without a wait (via
    /// [`Self::consensus_output_bytes`]), and streams them with
    /// [`send_sync_consensus_output_over_stream`]: an available output is sent as
    /// `Ack` + `Data`* + `End`; a benign miss (unknown number, or one not yet built
    /// during catch-up) sheds with a [`SyncFrame::Deny`]`(Unavailable)` frame so the
    /// requester retries elsewhere. A send failure is logged and best-effort signalled
    /// with [`SyncFrame::Err`].
    ///
    /// Returns [`SyncServeOutcome::Completed`] when the output was sent or shed with `Deny`,
    /// [`SyncServeOutcome::Stalled`] when a write timed out (the caller may charge a public-tier
    /// peer), and [`SyncServeOutcome::Failed`] for an overall serve timeout or any other error.
    ///
    /// [`send_sync_consensus_output_over_stream`]: crate::network::sync_codec::send_sync_consensus_output_over_stream
    pub(super) async fn process_sync_consensus_output_stream(
        &self,
        peer: BlsPublicKey,
        mut stream: Stream,
        number: u64,
    ) -> SyncServeOutcome {
        debug!(target: "primary::network", %peer, number, "serving inbound sync consensus output stream");
        let max_frame = crate::network::sync_codec::MAX_SYNC_PACK_FRAME_SIZE;

        // resolve the output bytes; a benign miss is shed with `Deny(Unavailable)`
        // inside the serve helper (not a peer fault), so drop the error into `None`.
        let bytes = self.consensus_output_bytes(number).await.ok();

        // bound the whole serve; flatten the timeout's outer Result into the send's
        let served = timeout(
            SEND_SYNC_PACK_TIMEOUT,
            crate::network::sync_codec::send_sync_consensus_output_over_stream(
                &mut stream,
                bytes,
                SEND_STREAM_BUFFER_TIMEOUT,
                peer,
                number,
            ),
        )
        .await
        .map_err(PrimaryNetworkError::from)
        .and_then(|served| served);

        // a send failure or timeout is logged and best-effort signalled so the requester stops
        // waiting; a timed-out write is classified `Stalled` so the admission layer can charge a
        // public-tier peer
        let outcome = SyncServeOutcome::of(&served);
        if let Err(e) = served {
            warn!(target: "primary::network", %peer, ?e, "failed to serve sync consensus output stream");
            // bound the best-effort error write: a peer that read the `Ack` then
            // stopped reading would otherwise pin this responder task.
            let (mut encode_buffer, mut compressed_buffer) = (Vec::new(), Vec::new());
            let _ = timeout(crate::network::SYNC_REQUEST_READ_TIMEOUT, async {
                let _ = write_frame(
                    &mut stream,
                    &SyncFrame::<PrimarySyncRequest>::Err(SyncFrameError::Internal),
                    &mut encode_buffer,
                    &mut compressed_buffer,
                    max_frame,
                )
                .await;
            })
            .await;
        }

        // attempt to close the stream gracefully, bounded so a peer that stops
        // reading cannot pin this responder task on the FIN flush
        let _ = timeout(crate::network::SYNC_REQUEST_READ_TIMEOUT, stream.close()).await;

        outcome
    }
}

/// The drift tier `RequestHandler::check_header_lead` found for a vote request's header, when
/// the header is not rejected outright.
#[derive(Debug)]
enum HeaderLead {
    /// Tier 1: the lead is within the drift tolerance, and the vote may go ahead once this much
    /// time has passed (zero when the header is not ahead of the local clock).
    Tolerated(Duration),
    /// Tier 2: too far ahead to vote on now. The request ends with a recoverable response
    /// carrying this reason, and the proposer retries.
    Deferred(PrimaryRPCError),
}

/// Stage stamps for one vote request, owned by the stack of [`RequestHandler::vote`].
///
/// `RequestHandler::vote_inner` runs under the vote timeout, which drops it mid-stage when it
/// fires, so the stamps live with the caller and `vote_inner` only borrows them: the stage in
/// progress is still known after a timeout.
#[derive(Debug)]
struct VoteTiming {
    /// When the request reached [`RequestHandler::vote`].
    started: Instant,
    /// The wait for the author's vote lock, once the lock was acquired.
    lock: Option<Duration>,
    /// The stage in progress and when it began.
    current: Option<(VoteStage, Instant)>,
    /// Time spent per stage, indexed by [`VoteStage::index`]; `None` for a stage not reached.
    stages: [Option<Duration>; VoteStage::COUNT],
    /// Whether this request signed, stored and made durable a new vote.
    created: bool,
    /// The stage in progress when the vote timeout fired.
    timed_out: Option<VoteStage>,
}

impl VoteTiming {
    /// Start timing a request that arrived now.
    fn new() -> Self {
        Self::started_at(Instant::now())
    }

    /// Start timing a request that arrived at `started`.
    fn started_at(started: Instant) -> Self {
        Self {
            started,
            lock: None,
            current: None,
            stages: [None; VoteStage::COUNT],
            created: false,
            timed_out: None,
        }
    }

    /// Record the wait for the author's vote lock, which began at `waiting_since`.
    fn lock_acquired(&mut self, waiting_since: Instant) {
        self.lock = Some(waiting_since.elapsed());
    }

    /// End the stage in progress, if any, and begin `stage` now.
    fn enter(&mut self, stage: VoteStage) {
        self.enter_at(stage, Instant::now());
    }

    /// End the stage in progress, if any, and begin `stage` at `now`.
    fn enter_at(&mut self, stage: VoteStage, now: Instant) {
        self.close_at(now);
        self.current = Some((stage, now));
    }

    /// Mark that this request returns a new vote.
    fn vote_created(&mut self) {
        self.created = true;
    }

    /// Record that the vote timeout fired at `now`, ending the stage in progress and returning it.
    ///
    /// `vote_inner` enters [`VoteStage::Validate`] on its first poll, which the timeout runs
    /// before checking its deadline, so a stage is always in progress here; `Validate` is the
    /// fallback all the same.
    fn timed_out_at(&mut self, now: Instant) -> VoteStage {
        let stage = self.current.map_or(VoteStage::Validate, |(stage, _)| stage);
        self.close_at(now);
        self.timed_out = Some(stage);
        stage
    }

    /// End the stage in progress, if any, and return the request's total time at `now`.
    fn finish_at(&mut self, now: Instant) -> Duration {
        self.close_at(now);
        now.saturating_duration_since(self.started)
    }

    /// End the stage in progress, if any, at `now`, adding its time to the stage's total.
    fn close_at(&mut self, now: Instant) {
        if let Some((stage, since)) = self.current.take() {
            let spent = now.saturating_duration_since(since);
            let total = &mut self.stages[stage.index()];
            *total = Some(total.map_or(spent, |prior| prior.saturating_add(spent)));
        }
    }

    /// The time spent in `stage`, or `None` if the request never reached it.
    fn stage(&self, stage: VoteStage) -> Option<Duration> {
        self.stages[stage.index()]
    }

    /// The whole milliseconds spent in `stage`, zero if the request never reached it.
    fn stage_ms(&self, stage: VoteStage) -> u64 {
        self.stage(stage).map_or(0, millis)
    }
}

/// How a vote request ended: the `outcome` field of the `vote path timing` line and the
/// `outcome` label of `tn_primary_vote_outcomes_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VoteOutcome {
    /// A new vote was signed, made durable and returned.
    Created,
    /// A vote signed earlier for this header was returned again.
    Recast,
    /// The header's parents are unknown here and the response asks the proposer for them.
    MissingParents,
    /// A recoverable "not yet" response: the header leads the local clock beyond the drift
    /// tolerance.
    Deferred,
    /// The header round is beyond the committed round plus the gc depth.
    TooNew,
    /// A recoverable refusal because this node is not ready to vote: it is not an active committee
    /// validator, or its execution did not reach the header's block within the voter's execution
    /// wait.
    Behind,
    /// A recoverable refusal because a newer request from the same author had arrived.
    Superseded,
    /// The request or its header failed a check, or a cached refusal was returned.
    Rejected,
    /// The vote timeout fired before a decision.
    Timeout,
    /// A local failure (storage, the durability barrier, a channel, batch sync) ended the request.
    Error,
    /// A final refusal because this node has stopped consensus for the header's epoch, as at an
    /// epoch close (#1877). The proposer is not at fault: it reached the close later than this
    /// node did.
    Stopped,
}

impl VoteOutcome {
    /// The number of outcomes.
    pub(crate) const COUNT: usize = 11;

    /// Every outcome. An outcome's position here is its [`Self::index`].
    pub(crate) const ALL: [Self; Self::COUNT] = [
        Self::Created,
        Self::Recast,
        Self::MissingParents,
        Self::Deferred,
        Self::TooNew,
        Self::Behind,
        Self::Superseded,
        Self::Rejected,
        Self::Timeout,
        Self::Error,
        Self::Stopped,
    ];

    /// The position of this outcome in [`Self::ALL`], for per-outcome arrays.
    ///
    /// The match is exhaustive, so a new outcome does not build until it gets a position here.
    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Created => 0,
            Self::Recast => 1,
            Self::MissingParents => 2,
            Self::Deferred => 3,
            Self::TooNew => 4,
            Self::Behind => 5,
            Self::Superseded => 6,
            Self::Rejected => 7,
            Self::Timeout => 8,
            Self::Error => 9,
            Self::Stopped => 10,
        }
    }

    /// Classify a finished vote request from its result and stage stamps.
    fn of(res: &PrimaryNetworkResult<PrimaryResponse>, timing: &VoteTiming) -> Self {
        if timing.timed_out.is_some() {
            return Self::Timeout;
        }
        match res {
            Ok(PrimaryResponse::Vote(_)) if timing.created => Self::Created,
            Ok(PrimaryResponse::Vote(_)) => Self::Recast,
            Ok(PrimaryResponse::MissingParents(_)) => Self::MissingParents,
            Ok(PrimaryResponse::RecoverableError(_)) => Self::Deferred,
            // a refusal cached for this header's digest
            Ok(_) => Self::Rejected,
            Err(PrimaryNetworkError::InvalidHeader(HeaderError::TooNew { .. })) => Self::TooNew,
            Err(PrimaryNetworkError::InvalidHeader(
                HeaderError::NotActiveCvv | HeaderError::ExecutionBehind { .. },
            )) => Self::Behind,
            Err(PrimaryNetworkError::SupersededRequest { .. }) => Self::Superseded,
            Err(PrimaryNetworkError::Timeout(_)) => Self::Timeout,
            Err(PrimaryNetworkError::InvalidHeader(HeaderError::EpochConsensusStopped(_))) => {
                Self::Stopped
            }
            Err(PrimaryNetworkError::InvalidHeader(
                HeaderError::Storage(_)
                | HeaderError::ClosedWatchChannel
                | HeaderError::NotCommitteeMember
                | HeaderError::BelowRestoreFloor { .. }
                | HeaderError::SyncBatches(_)
                | HeaderError::TNSend(_)
                | HeaderError::PendingCertificateOneshot,
            )) => Self::Error,
            Err(
                PrimaryNetworkError::InvalidHeader(_)
                | PrimaryNetworkError::Certificate(_)
                | PrimaryNetworkError::PeerNotInCommittee(_)
                | PrimaryNetworkError::InvalidRequest(_)
                | PrimaryNetworkError::Decode(_),
            ) => Self::Rejected,
            Err(_) => Self::Error,
        }
    }

    /// The static `outcome` field value and metric label.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Recast => "recast",
            Self::MissingParents => "missing_parents",
            Self::Deferred => "deferred",
            Self::TooNew => "too_new",
            Self::Behind => "behind",
            Self::Superseded => "superseded",
            Self::Rejected => "rejected",
            Self::Timeout => "timeout",
            Self::Error => "error",
            Self::Stopped => "stopped",
        }
    }
}

// compile-time check that `ALL` holds each outcome at its `index`, as for `VoteStage::ALL`, with
// the same limits: an outcome given a position at or past `COUNT` passes it and still needs `COUNT`
// raised and `ALL` extended by hand (until then `record_outcome` indexes past its counters and
// panics the first time the outcome is recorded, as `record_stage` would), and an outcome given a
// position another outcome already holds passes it too, and would count under that outcome's label
const _: () = {
    let mut position = 0;
    while position < VoteOutcome::COUNT {
        assert!(VoteOutcome::ALL[position].index() == position, "VoteOutcome::ALL out of order");
        position += 1;
    }
};

/// Rate limit for the `behind the gc window inside the rejoin grace; holding demotion` line: one
/// line per [`REJOIN_GRACE_LOG_INTERVAL`] at most, carrying the holds counted since the previous
/// line. The lines add up to every hold up to the last one logged; holds after it appear on the
/// next line, or only in `rejoin_grace_holds_total` if the node is demoted or the handler rebuilt
/// first.
///
/// Locked only to record a hold, never across an await. Stamps use the tokio clock so a paused
/// test clock drives the interval.
#[derive(Debug, Default)]
struct RejoinGraceLog {
    /// When the last line was logged.
    last_logged: Option<tokio::time::Instant>,
    /// Holds recorded since the last line.
    holds: u64,
}

impl RejoinGraceLog {
    /// Record a hold at `now`. When a line is due, returns the holds it reports (this one and the
    /// ones not logged since the previous line) and restarts the interval; otherwise `None`.
    fn record_hold(&mut self, now: tokio::time::Instant) -> Option<u64> {
        self.holds = self.holds.saturating_add(1);
        let due = self.last_logged.is_none_or(|logged_at| {
            now.saturating_duration_since(logged_at) >= REJOIN_GRACE_LOG_INTERVAL
        });
        if !due {
            return None;
        }
        self.last_logged = Some(now);
        Some(std::mem::take(&mut self.holds))
    }
}

/// Whole milliseconds in `duration`, saturating at `u64::MAX`.
fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Whether `err` is a certificate-manager round trip of the vote path whose reply was dropped:
/// the filter of unknown parents (`HeaderValidator::identify_unknown_certificates`) or the
/// acceptance of an attached parent (`CertificateValidator::process_peer_certificate`).
fn certificate_manager_gave_no_reply(err: &PrimaryNetworkError) -> bool {
    matches!(
        err,
        PrimaryNetworkError::InvalidHeader(HeaderError::PendingCertificateOneshot)
            | PrimaryNetworkError::Certificate(CertManagerError::CertificateManagerOneshot)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tn_storage::mem_db::MemDatabase;
    use tn_test_utils_committee::CommitteeFixture;

    /// Only a dropped certificate-manager reply can be turned into a closed epoch's refusal: every
    /// other failure of the vote path's parent checks keeps its meaning and its penalty.
    #[test]
    fn test_certificate_manager_gave_no_reply() {
        assert!(certificate_manager_gave_no_reply(&HeaderError::PendingCertificateOneshot.into()));
        assert!(certificate_manager_gave_no_reply(
            &CertManagerError::CertificateManagerOneshot.into()
        ));
        for other in [
            PrimaryNetworkError::from(HeaderError::InvalidParents),
            HeaderError::TNSend("closed".to_string()).into(),
            HeaderError::Storage(eyre::eyre!("disk")).into(),
            CertManagerError::Pending(HeaderDigest::default()).into(),
            CertManagerError::ChannelClosed.into(),
        ] {
            assert!(!certificate_manager_gave_no_reply(&other), "{other}");
        }
    }

    /// Stages accumulate between stamps, a re-entered stage adds up, and a timeout names and
    /// closes the stage in progress.
    #[test]
    fn test_vote_timing_stage_stamps() {
        let t0 = Instant::now();
        let at = |ms: u64| t0 + Duration::from_millis(ms);

        let mut timing = VoteTiming::started_at(t0);
        timing.enter_at(VoteStage::Validate, at(1));
        timing.enter_at(VoteStage::ExecWait, at(4));
        timing.enter_at(VoteStage::Parents, at(10));
        assert_eq!(timing.timed_out_at(at(5_010)), VoteStage::Parents);
        assert_eq!(timing.timed_out, Some(VoteStage::Parents));
        // the timeout closed the stage, so finishing later adds nothing to it
        assert_eq!(timing.finish_at(at(5_011)), Duration::from_millis(5_011));
        assert_eq!(timing.stage_ms(VoteStage::Validate), 3);
        assert_eq!(timing.stage_ms(VoteStage::ExecWait), 6);
        assert_eq!(timing.stage_ms(VoteStage::Parents), 5_000);
        for stage in
            [VoteStage::LeadSleep, VoteStage::SyncBatches, VoteStage::VoteStore, VoteStage::Persist]
        {
            assert_eq!(timing.stage(stage), None, "{} was never entered", stage.as_str());
            assert_eq!(timing.stage_ms(stage), 0);
        }

        // a stage entered twice (the recast path) sums both spans, and finishing closes the last
        let mut timing = VoteTiming::started_at(t0);
        timing.enter_at(VoteStage::Persist, at(2));
        timing.enter_at(VoteStage::VoteStore, at(7));
        timing.enter_at(VoteStage::Persist, at(9));
        assert_eq!(timing.finish_at(at(20)), Duration::from_millis(20));
        assert_eq!(timing.stage(VoteStage::Persist), Some(Duration::from_millis(16)));
        assert_eq!(timing.stage(VoteStage::VoteStore), Some(Duration::from_millis(2)));
        assert_eq!(timing.timed_out, None);

        // a timeout before any stage falls back to the first stage
        let mut timing = VoteTiming::started_at(t0);
        assert_eq!(timing.timed_out_at(at(1)), VoteStage::Validate);

        timing.lock_acquired(t0);
        assert!(timing.lock.is_some());
        assert_eq!(millis(Duration::MAX), u64::MAX);
    }

    /// Every outcome the vote path can produce maps to its static label.
    #[test]
    fn test_vote_outcome_classification() {
        let fixture = CommitteeFixture::builder(MemDatabase::default).build();
        let header = fixture.header_from_last_authority();
        let vote = fixture.authorities().next().expect("committee member").vote(&header);
        let outcome = |res: PrimaryNetworkResult<PrimaryResponse>, timing: &VoteTiming| {
            VoteOutcome::of(&res, timing).as_str()
        };
        let reason = || PrimaryRPCError("reason".to_string());

        let mut timing = VoteTiming::new();
        assert_eq!(outcome(Ok(PrimaryResponse::Vote(vote.clone())), &timing), "recast");
        assert_eq!(
            outcome(Ok(PrimaryResponse::MissingParents(Vec::new())), &timing),
            "missing_parents"
        );
        assert_eq!(outcome(Ok(PrimaryResponse::RecoverableError(reason())), &timing), "deferred");
        assert_eq!(outcome(Ok(PrimaryResponse::Error(reason())), &timing), "rejected");
        let too_new =
            HeaderError::TooNew { digest: HeaderDigest::default(), header_round: 10, max_round: 5 };
        assert_eq!(outcome(Err(too_new.into()), &timing), "too_new");
        assert_eq!(outcome(Err(HeaderError::PeerNotAuthor.into()), &timing), "rejected");
        assert_eq!(outcome(Err(HeaderError::InvalidParentRound.into()), &timing), "rejected");
        assert_eq!(outcome(Err(HeaderError::NotActiveCvv.into()), &timing), "behind");
        let behind = HeaderError::ExecutionBehind { header_block: 12, local_block: 9 };
        assert_eq!(outcome(Err(behind.into()), &timing), "behind");
        let superseded = PrimaryNetworkError::SupersededRequest {
            epoch: 0,
            round: 4,
            newest_epoch: 0,
            newest_round: 6,
        };
        assert_eq!(outcome(Err(superseded), &timing), "superseded");
        // a late proposer at a close is refused without fault: not an invalid header, not an error
        assert_eq!(outcome(Err(HeaderError::EpochConsensusStopped(3).into()), &timing), "stopped");
        let storage = HeaderError::Storage(eyre::eyre!("disk"));
        assert_eq!(outcome(Err(storage.into()), &timing), "error");
        assert_eq!(
            outcome(Err(PrimaryNetworkError::Storage(eyre::eyre!("barrier"))), &timing),
            "error"
        );

        timing.vote_created();
        assert_eq!(outcome(Ok(PrimaryResponse::Vote(vote.clone())), &timing), "created");

        // a fired timeout wins over whatever the result carries
        timing.timed_out_at(Instant::now());
        assert_eq!(outcome(Ok(PrimaryResponse::Vote(vote)), &timing), "timeout");
    }
}
